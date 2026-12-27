package com.sfkg.timeseries.graph;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.client.GrpcChannelRegistry;
import com.sfkg.timeseries.config.GraphApiProperties;
import com.sfkg.timeseries.dto.TimeseriesDataSaveRequest.IngestPointDTO;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import sfkg.sparql.v1.AttributeWatchServiceGrpc;
import sfkg.sparql.v1.SparqlRule.*;
import sfkg.sparql.v1.SparqlRuleServiceGrpc;

class AttributeWatchServiceTests {
    @Test
    void restoresFiltersAndNotifiesOnlyCommittedSamples() throws Exception {
        var ref = AttributeRef.newBuilder().setGraphId("g").setPropertyIri("urn:pressure").build();
        var events = new ArrayList<AttributeUpdateEvent>();
        var rules = new SparqlRuleServiceGrpc.SparqlRuleServiceImplBase() {
            @Override public void getWatchedAttributes(GetWatchedAttributesRequest r,
                    StreamObserver<GetWatchedAttributesResponse> out) {
                out.onNext(GetWatchedAttributesResponse.newBuilder().addAttributes(ref).build());
                out.onCompleted();
            }
            @Override public void notifyAttributeUpdated(AttributeUpdateEvent e, StreamObserver<NotifyAck> out) {
                events.add(e);
                out.onNext(NotifyAck.newBuilder().setAccepted(true).build());
                out.onCompleted();
            }
        };
        String name = InProcessServerBuilder.generateName();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        var registry = mock(GrpcChannelRegistry.class);
        when(registry.getChannel(name)).thenReturn(channel);
        var service = new AttributeWatchService(registry, name, 5000, true);
        var server = InProcessServerBuilder.forName(name).directExecutor().addService(rules).addService(service).build().start();
        try {
            service.restore();
            var watch = AttributeWatchServiceGrpc.newBlockingStub(channel);
            String iri = "http://gbuilder.org/knowledge/graph/g/entity/pump";
            var device = new GraphApiClient.Entity(Base64.getUrlEncoder().encodeToString(iri.getBytes()),
                    "Pump", "Equipment", "", Map.of());
            var graph = mock(GraphApiClient.class);
            when(graph.findEntity("g","Pump")).thenReturn(Optional.of(device));
            doThrow(new IllegalStateException("offline")).doNothing().when(graph)
                    .updateAttributes("g", device, Map.of("pressure", 1.5));
            var props = new GraphApiProperties();
            props.setEnabled(true);
            var cache = mock(TimeseriesMemoryCache.class);
            var instance = new TimeseriesInstanceConfig();
            instance.setProjectId("p"); instance.setSequenceId("s"); instance.setGraphId("g");
            instance.setTimeseriesNodeId("node"); instance.setDeviceName("Pump");
            instance.setAttributeName("pressure"); instance.setPropertyIri("urn:pressure");
            when(cache.getInstanceBySequenceId("p","s")).thenReturn(instance);
            var sync = new DeviceGraphSyncService(props,graph,cache,null,new ObjectMapper());
            ReflectionTestUtils.setField(sync,"watches",service);
            var point = new IngestPointDTO();
            point.setProjectId("p"); point.setSequenceId("s"); point.setTime(123L); point.setDoubleValue(1.5);
            sync.recordPoint(point);
            sync.flushSamples();
            assertTrue(events.isEmpty());
            sync.flushSamples();
            sync.flushSamples();
            assertEquals(1, events.size());
            var first = events.get(0);
            assertEquals(iri, first.getEntityIri());
            assertEquals("Pump",first.getEntityName());
            assertEquals("urn:pressure",first.getPropertyIri());
            assertEquals("g",first.getGraphId());
            assertEquals(123L,first.getTimeMs());
            assertEquals(1.5,first.getValue().getDoubleValue());
            assertEquals(AttributeUpdateSource.ATTRIBUTE_UPDATE_SOURCE_TIMESERIES_SYNC,first.getSource());
            for (int i=0;i<2;i++) assertTrue(watch.unwatchAttributes(
                    UnwatchAttributesRequest.newBuilder().addAttributes(ref).build()).getSuccess());
            service.notifyWritten("g",device,"pressure","urn:pressure",1L,124);
            for (int i=0;i<2;i++) assertTrue(watch.watchAttributes(
                    WatchAttributesRequest.newBuilder().addAttributes(ref).build()).getSuccess());
            service.notifyWritten("other",device,"pressure","urn:pressure",1L,125);
            service.notifyWritten("g",device,"flow","urn:flow",1L,126);
            service.notifyWritten("g",device,"pressure","urn:pressure",Long.MAX_VALUE,127);
            service.notifyWritten("g",device,"pressure","urn:pressure",false,128);
            service.notifyWritten("g",device,"pressure","urn:pressure","123",129);
            assertEquals(4, events.size());
            assertEquals(Long.MAX_VALUE, events.get(1).getValue().getInt64Value());
            assertTrue(events.get(2).getValue().hasBoolValue());
            assertFalse(events.get(2).getValue().getBoolValue());
            assertEquals("123",events.get(3).getValue().getStringValue());
            var predicate = ref.toBuilder().setPropertyIri("http://gbuilder.org/knowledge/prop_pressure").build();
            var bare = ref.toBuilder().setPropertyIri("pressure").build();
            var legacy = ref.toBuilder().setPropertyIri("http://gbuilder.org/knowledge/property/pressure").build();
            instance.setPropertyIri("https://example.org/pump#tsPressure");
            for (var alias : List.of(predicate, legacy, bare)) {
                watch.watchAttributes(WatchAttributesRequest.newBuilder().addAttributes(alias).build());
                point.setTime(point.getTime() + 1);
                sync.recordPoint(point);
                sync.flushSamples();
                assertEquals(alias.getPropertyIri(), events.get(events.size()-1).getPropertyIri());
                watch.unwatchAttributes(UnwatchAttributesRequest.newBuilder().addAttributes(alias).build());
            }
            assertEquals(7, events.size());
            watch.watchAttributes(WatchAttributesRequest.newBuilder().addAttributes(predicate)
                    .addAttributes(legacy).addAttributes(bare).build());
            service.notifyWritten("other",device,"pressure","urn:pressure",1L,130);
            service.notifyWritten("g",device,"pressure","urn:pressure",1L,131);
            assertEquals(8, events.size());
            assertEquals("pressure", events.get(7).getPropertyIri());
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }
}
