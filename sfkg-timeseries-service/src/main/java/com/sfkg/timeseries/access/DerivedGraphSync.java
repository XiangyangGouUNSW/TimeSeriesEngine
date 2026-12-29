package com.sfkg.timeseries.access;

import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.config.GraphApiProperties;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest.*;
import com.sfkg.timeseries.graph.GraphApiClient;
import com.sfkg.timeseries.mapper.DerivedSequenceCatalog;
import com.sfkg.timeseries.mapper.DerivedSequenceCatalog.Binding;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient.DerivedPoint;
import com.sfkg.timeseries.graph.DeviceGraphSyncService;
import com.sfkg.timeseries.graph.DeviceGraphSyncService.DerivedAttribute;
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

    private final TimeseriesCoreGrpcClient core;
    private final DeviceGraphSyncService graphSync;

    private record Target(Key key, Device device, String name, String attribute, String iri) {}
    private record Property(Device device, String attribute) {}
    private static final Set<String> RESERVED = Set.of("__provenance","deviceCode","deviceKey","productKey");
    private final Map<Target,DerivedPoint> written = new HashMap<>();

    private record Key(String project, String id) {}
    private record Device(String graph, String id) {}
    private final Set<Key> confirmed = new HashSet<>();

    @Scheduled(fixedDelayString = "${timeseries.graph-api.derived-sync-millis:1000}",
            initialDelayString = "${timeseries.graph-api.derived-sync-millis:1000}")
    synchronized void sync() {
        if (!properties.isEnabled() || !cache.isLoaded(CachedTable.INSTANCE_CONFIG)) return;
        Map<Key, DerivedSeriesConfigItem> configs = new LinkedHashMap<>();
        catalog.forEachConfig((project,item) -> configs.put(new Key(project,item.getDerivedSequenceId()),item));
        Set<Key> pending = new HashSet<>();
        Map<Key,DerivedTemplates.GraphFormula> formulas = new HashMap<>();
        templates.forEachBinding((project,formula) -> {
            var key = new Key(project,formula.item().getDerivedSequenceId());
            configs.put(key,formula.item());
            formulas.put(key,formula);
        },
                (project,id) -> pending.add(new Key(project,id)));
        Map<Key, Binding> previous = new HashMap<>();
        for (var b : catalog.bindings()) previous.put(new Key(b.project(),b.id()),b);
        var keys = new LinkedHashSet<>(configs.keySet());
        keys.addAll(previous.keySet());
        keys.removeAll(pending);
        List<Target> targets = new ArrayList<>();
        for (var key : keys) {
            try {
                var device = reconcile(key,configs.get(key),previous.get(key));
                if (device == null) continue;
                var source = cache.getInstanceBySequenceId(key.project(),sources(configs.get(key)).iterator().next().trim());
                if (source == null || !device.id().equals(source.getGraphDeviceId())
                        || !device.graph().equals(source.getGraphId())) continue;
                String name = blank(source.getGraphDeviceName()) ? source.getDeviceName() : source.getGraphDeviceName();
                var formula = formulas.get(key);
                String attr = formula == null ? "derived_" + key.id() : formula.key();
                if (!blank(name) && !blank(attr) && !RESERVED.contains(attr))
                    targets.add(new Target(key,device,name,attr,formula == null ? null : formula.iri()));
            } catch (RuntimeException ex) {
                log.warn("Derived graph sync will retry project={} sequence={} reason={}",
                        key.project(),key.id(),ex.getMessage());
            }
        }
        flush(targets);
    }

    private void flush(List<Target> targets) {
        if (targets.isEmpty()) {
            written.clear();
            return;
        }
        Set<Property> occupied = new HashSet<>();
        Set<Property> conflicts = new HashSet<>();
        for (var raw : cache.listInstanceConfigs())
            occupied.add(new Property(new Device(raw.getGraphId(),raw.getGraphDeviceId()),raw.getAttributeName()));
        for (var t : targets) {
            var property = new Property(t.device(),t.attribute());
            if (!occupied.add(property)) conflicts.add(property);
        }
        targets.removeIf(t -> conflicts.contains(new Property(t.device(),t.attribute())));
        written.keySet().retainAll(new HashSet<>(targets));
        Map<String,List<Target>> projects = new HashMap<>();
        for (var t : targets) projects.computeIfAbsent(t.key().project(), k -> new ArrayList<>()).add(t);
        projects.forEach((project,list) -> {
            for (int i = 0; i < list.size(); i += 32) {
                var batch = list.subList(i,Math.min(i+32,list.size()));
                try {
                    flushBatch(project,batch);
                } catch (RuntimeException ex) {
                    log.warn("Derived window read failed project={} reason={}",project,ex.getMessage());
                }
            }
        });
    }

    private void flushBatch(String project,List<Target> batch) {
        Long since = null;
        for (var t : batch) {
            var last = written.get(t);
            if (last == null) {
                since = null;
                break;
            }
            since = since == null ? last.time() : Math.min(since,last.time());
        }
        var latest = core.latestDerivedPoints(project,batch.stream().map(t -> t.key().id()).toList(),since);
        Map<Device,List<Target>> changes = new HashMap<>();
        for (var t : batch) {
            var point = latest.get(t.key().id());
            var last = written.get(t);
            if (point == null || point.equals(last) || (last != null && point.time() < last.time())) continue;
            changes.computeIfAbsent(t.device(), k -> new ArrayList<>()).add(t);
        }
        changes.forEach((device,group) -> {
            var attrs = group.stream().map(t -> {
                var point = latest.get(t.key().id());
                return new DerivedAttribute(t.attribute(),t.iri(),point.value(),point.time());
            }).toList();
            try {
                graphSync.writeDerived(device.graph(),device.id(),group.get(0).name(),attrs);
                for (var t : group) written.put(t,latest.get(t.key().id()));
            } catch (RuntimeException ex) {
                log.warn("Derived attribute write pending retry device={} reason={}",device,ex.getMessage());
            }
        });
    }

    private Device reconcile(Key key, DerivedSeriesConfigItem item, Binding old) {
        Set<Device> devices = new HashSet<>();
        if (item != null && item.isEnabled()) {
            for (var id : sources(item)) {
                var source = cache.getInstanceBySequenceId(key.project(),id.trim());
                // A pending source must never be ignored when determining ownership.
                if (source == null || blank(source.getGraphId()) || blank(source.getGraphDeviceId())
                        || blank(source.getTimeseriesNodeId())) return null;
                devices.add(new Device(source.getGraphId(),source.getGraphDeviceId()));
            }
        }
        var device = devices.size() == 1 ? devices.iterator().next() : null;
        String relation = properties.getDeviceRelation();
        if (old != null) {
            if (device != null && old.graph().equals(device.graph()) && old.device().equals(device.id())
                    && old.relation().equals(relation)) {
                if (!confirmed.contains(key)) link(key,old);
                return device;
            }
            client.unlink(old.graph(),old.device(),old.node(),old.relation());
            catalog.forget(old);
            confirmed.remove(key);
        }
        if (device == null) return null;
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
        return device;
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
