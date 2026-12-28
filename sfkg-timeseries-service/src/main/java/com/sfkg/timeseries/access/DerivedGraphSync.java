package com.sfkg.timeseries.access;

import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.config.GraphApiProperties;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest.*;
import com.sfkg.timeseries.graph.GraphApiClient;
import com.sfkg.timeseries.mapper.DerivedSequenceCatalog;
import com.sfkg.timeseries.mapper.DerivedSequenceCatalog.Binding;
import java.nio.charset.StandardCharsets;
import java.util.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
class DerivedGraphSync {
    private final GraphApiProperties properties;
    private final GraphApiClient client;
    private final TimeseriesMemoryCache cache;
    private final DerivedSequenceCatalog catalog;
    private final DerivedTemplates templates;

    private record Key(String project, String id) {}
    private record Device(String graph, String id) {}
    private final Set<Key> confirmed = new HashSet<>();

    @Scheduled(fixedDelayString = "${timeseries.graph-api.derived-sync-millis:10000}",
            initialDelayString = "${timeseries.graph-api.derived-sync-millis:10000}")
    synchronized void sync() {
        if (!properties.isEnabled() || !cache.isLoaded(CachedTable.INSTANCE_CONFIG)) return;
        Map<Key, DerivedSeriesConfigItem> configs = new LinkedHashMap<>();
        catalog.forEachConfig((project,item) -> configs.put(new Key(project,item.getDerivedSequenceId()),item));
        Set<Key> pending = new HashSet<>();
        templates.forEachBinding((project,item) -> configs.put(new Key(project,item.getDerivedSequenceId()),item),
                (project,id) -> pending.add(new Key(project,id)));
        Map<Key, Binding> previous = new HashMap<>();
        for (var b : catalog.bindings()) previous.put(new Key(b.project(),b.id()),b);
        var keys = new LinkedHashSet<>(configs.keySet());
        keys.addAll(previous.keySet());
        keys.removeAll(pending);
        for (var key : keys) {
            try {
                reconcile(key,configs.get(key),previous.get(key));
            } catch (RuntimeException ex) {
                log.warn("Derived graph sync will retry project={} sequence={} reason={}",
                        key.project(),key.id(),ex.getMessage());
            }
        }
    }

    private void reconcile(Key key, DerivedSeriesConfigItem item, Binding old) {
        Set<Device> devices = new HashSet<>();
        if (item != null && item.isEnabled()) {
            for (var id : sources(item)) {
                var source = cache.getInstanceBySequenceId(key.project(),id.trim());
                // A pending source must never be ignored when determining ownership.
                if (source == null || blank(source.getGraphId()) || blank(source.getGraphDeviceId())
                        || blank(source.getTimeseriesNodeId())) return;
                devices.add(new Device(source.getGraphId(),source.getGraphDeviceId()));
            }
        }
        var device = devices.size() == 1 ? devices.iterator().next() : null;
        String relation = properties.getDeviceRelation();
        if (old != null) {
            if (device != null && old.graph().equals(device.graph()) && old.device().equals(device.id())
                    && old.relation().equals(relation)) {
                if (!confirmed.contains(key)) link(key,old);
                return;
            }
            client.unlink(old.graph(),old.device(),old.node(),old.relation());
            catalog.forget(old);
            confirmed.remove(key);
        }
        if (device == null) return;
        String name = "derived_" + UUID.nameUUIDFromBytes(
                (key.project()+"\0"+key.id()).getBytes(StandardCharsets.UTF_8)) + "_sequence";
        Map<String,Object> attrs = Map.of("projectId",key.project(),"sequenceId",key.id(),
                "kind","DERIVED","dataType","DOUBLE");
        var node = client.findEntity(device.graph(),name).orElseGet(() ->
                client.createEntity(device.graph(),name,properties.getTimeseriesType(),attrs));
        if (!properties.getTimeseriesType().equals(node.type())
                || !node.attributes().entrySet().containsAll(attrs.entrySet())) {
            throw new IllegalStateException("Derived graph node ownership mismatch");
        }
        var binding = new Binding(key.project(),key.id(),device.graph(),device.id(),node.id(),relation);
        catalog.remember(binding);
        link(key,binding);
    }

    private void link(Key key, Binding b) {
        client.link(b.graph(),List.of(GraphApiClient.relation(b.device(),b.node(),b.relation())));
        confirmed.add(key);
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }

    private static Set<String> sources(DerivedSeriesConfigItem item) {
        Set<String> ids = new LinkedHashSet<>();
        if (item.getWindowAggregation()!=null) ids.add(item.getWindowAggregation().getSequenceId());
        if (item.getMovingAverage()!=null) ids.add(item.getMovingAverage().getSequenceId());
        if (item.getLinearCombination()!=null)
            item.getLinearCombination().getTerms().forEach(term -> ids.add(term.getSequenceId()));
        collect(item.getExpression(),ids);
        return ids;
    }

    private static void collect(DerivedExpressionDTO expr, Set<String> ids) {
        if (expr == null) return;
        if (!blank(expr.getSequenceId())) ids.add(expr.getSequenceId());
        if (expr.getBinary()!=null) {
            collect(expr.getBinary().getLeft(),ids);
            collect(expr.getBinary().getRight(),ids);
        }
    }
}
