package com.sfkg.timeseries.graph;

import com.sfkg.timeseries.client.GrpcChannelRegistry;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import sfkg.sparql.v1.AttributeWatchServiceGrpc;
import sfkg.sparql.v1.SparqlRule.*;
import sfkg.sparql.v1.SparqlRuleServiceGrpc;

@Service
public class AttributeWatchService extends AttributeWatchServiceGrpc.AttributeWatchServiceImplBase {
    private static final Logger LOG = LoggerFactory.getLogger(AttributeWatchService.class);
    private record Key(String graph, String property) {
        static Key of(AttributeRef ref) { return new Key(ref.getGraphId(), ref.getPropertyIri()); }
    }
    private final Set<Key> watched = ConcurrentHashMap.newKeySet();
    private final GrpcChannelRegistry channels;
    private final String address;
    private final long timeoutMs;
    private final boolean enabled;

    public AttributeWatchService(GrpcChannelRegistry channels,
            @Value("${timeseries.grpc.sparql-address:localhost:50054}") String address,
            @Value("${timeseries.retry.response-timeout-millis:1000}") long timeoutMs,
            @Value("${timeseries.grpc.sparql-enabled:true}") boolean enabled) {
        this.channels = channels;
        this.address = address;
        this.timeoutMs = timeoutMs;
        this.enabled = enabled;
    }

    public boolean isEnabled() { return enabled; }

    // GrpcServerConfig depends on this bean, so the snapshot precedes incoming deltas.
    @PostConstruct
    void restore() {
        if (!enabled) return;
        try {
            var snapshot = SparqlRuleServiceGrpc.newBlockingStub(channels.getChannel(address))
                    .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                    .getWatchedAttributes(GetWatchedAttributesRequest.getDefaultInstance());
            snapshot.getAttributesList().stream().map(Key::of).forEach(watched::add);
            LOG.info("Restored {} SPARQL attribute subscriptions", watched.size());
        } catch (RuntimeException ex) {
            LOG.warn("SPARQL subscription restore failed; awaiting rule module reconciliation: {}", ex.getMessage());
        }
    }

    @Override
    public void watchAttributes(WatchAttributesRequest request, StreamObserver<WatchAck> response) {
        update(request.getAttributesList(), true, response);
    }

    @Override
    public void unwatchAttributes(UnwatchAttributesRequest request, StreamObserver<WatchAck> response) {
        update(request.getAttributesList(), false, response);
    }

    private void update(List<AttributeRef> refs, boolean add, StreamObserver<WatchAck> response) {
        if (refs.stream().anyMatch(ref -> ref.getGraphId().isBlank() || ref.getPropertyIri().isBlank())) {
            response.onError(Status.INVALID_ARGUMENT.withDescription("graph_id and property_iri required")
                    .asRuntimeException());
            return;
        }
        for (var ref : refs) {
            if (add) watched.add(Key.of(ref));
            else watched.remove(Key.of(ref));
        }
        response.onNext(WatchAck.newBuilder().setSuccess(true).build());
        response.onCompleted();
    }

    // The graph stores the attribute name, while the ontology IRI may use a different local name.
    // SPARQL indexes both predicate formats under the bare name. Dispatch once per committed write.
    private String subscribedProperty(String graph, String name, String ontologyIri) {
        if (watched.contains(new Key(graph, name))) return name;
        String predicate = GraphApiClient.NS + "prop_" + name;
        if (watched.contains(new Key(graph, predicate))) return predicate;
        String legacy = GraphApiClient.NS + "property/" + name;
        if (watched.contains(new Key(graph, legacy))) return legacy;
        return watched.contains(new Key(graph, ontologyIri)) ? ontologyIri : null;
    }

    void notifyWritten(String graph, GraphApiClient.Entity device, String attributeName,
                       String ontologyIri, Object value, long time) {
        if (!enabled) return;
        String property = subscribedProperty(graph, attributeName, ontologyIri);
        if (property == null) return;
        try {
            var typed = TypedValue.newBuilder();
            if (value instanceof Double d) typed.setDoubleValue(d);
            else if (value instanceof Long l) typed.setInt64Value(l);
            else if (value instanceof Boolean b) typed.setBoolValue(b);
            else typed.setStringValue((String) value);
            var event = AttributeUpdateEvent.newBuilder()
                    .setGraphId(graph).setEntityIri(device.iri()).setEntityName(device.name())
                    .setPropertyIri(property).setValue(typed).setTimeMs(time)
                    .setSource(AttributeUpdateSource.ATTRIBUTE_UPDATE_SOURCE_TIMESERIES_SYNC).build();
            SparqlRuleServiceGrpc.newStub(channels.getChannel(address))
                    .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                    .notifyAttributeUpdated(event, new StreamObserver<NotifyAck>() {
                        public void onNext(NotifyAck ack) {
                            if (!ack.getAccepted()) LOG.warn("SPARQL notification rejected: graph={} property={} reason={}",
                                    graph, property, ack.getMessage());
                        }
                        public void onError(Throwable error) {
                            LOG.warn("SPARQL notification failed: graph={} property={} status={}",
                                    graph, property, Status.fromThrowable(error));
                        }
                        public void onCompleted() {}
                    });
        } catch (RuntimeException ex) {
            // The graph write has committed; never retry it because of a notification error.
            LOG.warn("Cannot dispatch SPARQL notification: graph={} property={} reason={}", graph, property, ex.getMessage());
        }
    }
}
