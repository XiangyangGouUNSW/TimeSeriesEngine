package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessCatalog.TEMPLATE;
import static com.sfkg.timeseries.access.AccessModels.*;
import static com.sfkg.timeseries.access.TaskTemplates.keys;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.config.GrpcClientProperties;
import com.sfkg.timeseries.dto.*;
import com.sfkg.timeseries.service.TimeseriesAnomalyTaskService;
import com.sfkg.timeseries.service.TimeseriesForecastTaskService;
import jakarta.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
class TemplateReconciler {
    private final AccessCatalog catalog;
    private final TimeseriesMemoryCache cache;
    private final TimeseriesForecastTaskService forecasts;
    private final TimeseriesAnomalyTaskService anomalies;
    private final GrpcClientProperties grpc;
    private final DeviceCascade cascade;
    @Autowired
    private DerivedTemplates derived;
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor(
            r -> new Thread(r,"task-template-sync"));
    private final Map<String,Long> failures = new ConcurrentHashMap<>();

    @EventListener(ApplicationReadyEvent.class)
    void start() {
        worker.scheduleWithFixedDelay(() -> {
            try { reconcile(); }
            catch (RuntimeException ex) { log.error("Template reconciliation failed",ex); }
        },0,5,TimeUnit.SECONDS);
    }

    @PreDestroy void stop() { worker.shutdownNow(); }

    record Device(String id, String key, Map<String,String> points) {}
    record Child(String id, String device, Long version, String status) {}
    record Index(Map<String,List<Device>> devices, Map<String,Map<String,Child>> children) {}

    Index index(String project) {
        var index = new Index(new HashMap<>(),new HashMap<>());
        var points = new HashMap<String,Map<String,String>>();
        for (var s : cache.listInstanceConfigs(project)) {
            if (s.getDeviceInstanceId()==null || s.getAttributeName()==null || s.getSequenceId()==null) continue;
            points.computeIfAbsent(s.getDeviceInstanceId(),k -> new HashMap<>())
                    .merge(s.getAttributeName(),s.getSequenceId(),(left,right) -> left.equals(right) ? left : "");
        }
        var tables = new HashMap<String,ObjectNode>();
        for (var row : catalog.rows(project,TABLE)) tables.put(row.get("id").asText(),row);
        for (var row : catalog.rows(project,DEVICE)) {
            String product = row.get("productKey").asText(), id = row.get("id").asText();
            var table = tables.get(product);
            if (table==null) continue;
            var mapped = new HashMap<String,String>();
            var actual = points.getOrDefault(id,Map.of());
            table.path("attributes").fields().forEachRemaining(e -> {
                String key = e.getKey();
                String alias = e.getValue().path("graphAttributeName").asText("");
                String seq = actual.get(table.hasNonNull("graphId") && !alias.isEmpty() ? alias : key);
                if (seq!=null && !seq.isBlank()) mapped.put(key,seq);
            });
            index.devices.computeIfAbsent(product,k -> new ArrayList<>())
                    .add(new Device(id,row.get("deviceKey").asText(),mapped));
        }
        for (var t : cache.listForecastTasks(project)) if (t.getTemplateId()!=null)
            index.children.computeIfAbsent(t.getTemplateId(),k -> new HashMap<>()).put(t.getDeviceInstanceId(),
                    new Child(t.getTaskId(),t.getDeviceInstanceId(),t.getTemplateVersion(),t.getStatus()));
        for (var t : cache.listAnomalyTasks(project)) if (t.getTemplateId()!=null)
            index.children.computeIfAbsent(t.getTemplateId(),k -> new HashMap<>()).put(t.getDeviceInstanceId(),
                    new Child(t.getTaskId(),t.getDeviceInstanceId(),t.getTemplateVersion(),t.getStatus()));
        return index;
    }

    private static String text(ObjectNode t,String key) { return t.path(key).asText(null); }
    private static boolean forecast(ObjectNode t) { return "FORECAST".equals(text(t,"taskType")); }
    private static String childId(ObjectNode t,String device) {
        return "tpl_"+stableId(text(t,"projectId"),text(t,"templateId"),device);
    }
    private static List<String> required(ObjectNode t) {
        if (!forecast(t)) return keys(t,"attributeKeys");
        var result = new ArrayList<>(keys(t,"forecastAttributeKeys"));
        result.addAll(keys(t,"featureAttributeKeys"));
        return result;
    }

    private static boolean current(ObjectNode t,Child child) {
        return child!=null && Objects.equals(child.version,t.get("version").asLong())
                && Objects.equals(child.status,text(t,"status"));
    }

    ObjectNode summary(ObjectNode t,Index index) {
        t.remove("id");
        var devices = index.devices.getOrDefault(text(t,"productKey"),List.of());
        var children = index.children.getOrDefault(text(t,"templateId"),Map.of());
        int created=0, failed=0;
        for (var d : devices) {
            if (current(t,children.get(d.id))) created++;
            else if (Objects.equals(failures.get(childId(t,d.id)),t.get("version").asLong())) failed++;
        }
        return t.put("deviceCount",devices.size()).put("createdCount",created)
                .put("failedCount",failed).put("pendingCount",devices.size()-created-failed)
                .put("remainingTaskCount",children.size());
    }

    // One worker keeps gRPC pressure bounded. Rebuild indexes once per project, not per sample.
    private static final int BATCH_SIZE = 32;
    private int cursor;

    void reconcile() {
        var pending = new ArrayList<Runnable>();
        for (String project : catalog.templateProjects()) {
            var index = index(project);
            var templates = catalog.rows(project,TEMPLATE);
            if (templates.stream().anyMatch(DerivedTemplates::derived)) {
                var changes = new ArrayList<Runnable>();
                try {
                    derived.plan(project,null,index,changes);
                } catch (RuntimeException ex) {
                    log.warn("Cannot resolve derived templates project={}",project,ex);
                }
                for (var change : changes) pending.add(() -> {
                    try {
                        synchronized (cascade) { change.run(); }
                    } catch (RuntimeException ex) {
                        log.warn("Derived template sync failed project={}",project,ex);
                    }
                });
            }
            for (var t : templates) {
                if (DerivedTemplates.derived(t)) continue;
                if (Thread.currentThread().isInterrupted()) return;
                String id = text(t,"templateId");
                var children = index.children.getOrDefault(id,Map.of());
                var devices = index.devices.getOrDefault(text(t,"productKey"),List.of());
                var required = required(t);
                boolean deleting = "DELETING".equals(text(t,"status"));
                var keep = new HashSet<String>();
                if (!deleting) for (var d : devices) {
                    if (!d.points.keySet().containsAll(required)) continue;
                    keep.add(d.id);
                    if (!current(t,children.get(d.id))) pending.add(() -> attempt(t,d.id,() -> apply(t,d)));
                }
                for (var child : children.values()) {
                    // Missing registration or a transient cache gap must not erase a running task.
                    if (!deleting && (keep.contains(child.device) || current(t,child)
                            || devices.stream().noneMatch(d -> d.id.equals(child.device)))) continue;
                    pending.add(() -> attempt(t,child.device,() -> {
                        if (forecast(t)) forecasts.deleteGenerated(project,child.id,id);
                        else anomalies.deleteGenerated(project,child.id,id);
                    }));
                }
                if (deleting && children.isEmpty()) {
                    catalog.storeTemplate(project,id,null);
                    devices.forEach(d -> failures.remove(childId(t,d.id)));
                }
            }
        }
        // Rotate across the entire backlog so a persistently failing product cannot starve others.
        int size = pending.size();
        if (size==0) { cursor=0; return; }
        int count = Math.min(size,BATCH_SIZE);
        for (int i=0; i<count; i++) pending.get((cursor+i)%size).run();
        cursor = (cursor+count)%size;
    }

    private void attempt(ObjectNode t,String device,Runnable operation) {
        if (Thread.currentThread().isInterrupted()) return;
        String project = text(t,"projectId"), id = text(t,"templateId"), key = childId(t,device);
        try {
            // Device deletion uses the same monitor. Never hold the SQLite lock during RPC.
            synchronized (cascade) {
                if (catalog.get(project,TEMPLATE,id).get("version").asLong()!=t.get("version").asLong()) return;
                if (!"DELETING".equals(text(t,"status"))) catalog.get(project,DEVICE,device);
                if (!grpc.isAnalysisEnabled()) throw new IllegalStateException("Analysis disabled");
                operation.run();
                failures.remove(key);
            }
        } catch (RuntimeException ex) {
            if (failures.put(key,t.get("version").asLong())==null)
                log.warn("Template sync failed project={} template={} device={}",project,id,device,ex);
        }
    }

    private static Long number(ObjectNode t,String name) {
        return t.has(name) ? t.get(name).longValue() : null;
    }

    private static List<String> resolve(ObjectNode t,String name,Device d) {
        return keys(t,name).stream().map(d.points::get).toList();
    }

    private void apply(ObjectNode t,Device d) {
        var origin = new TemplateOrigin(text(t,"templateId"),text(t,"productKey"),d.id,t.get("version").asLong());
        String project = text(t,"projectId"), id = childId(t,d.id);
        String name = text(t,"templateName")+" ["+origin.productKey()+"/"+d.key+"]";
        Integer minimum = t.has("minimumPoints") ? t.get("minimumPoints").intValue() : null;
        if (forecast(t)) {
            var r = new ForecastTaskSaveRequest();
            r.setProjectId(project);
            r.setTaskId(id);
            r.setTaskName(name);
            r.setForecastObjects(resolve(t,"forecastAttributeKeys",d));
            r.setFeatureSequenceIds(resolve(t,"featureAttributeKeys",d));
            r.setForecastHorizon(text(t,"forecastHorizon"));
            r.setObservationWindowMs(number(t,"observationWindowMs"));
            r.setModelKey(text(t,"modelKey"));
            r.setRunIntervalSeconds(number(t,"runIntervalSeconds"));
            r.setMinimumPoints(minimum);
            r.setWarningRule(text(t,"warningRule"));
            r.setStatus(text(t,"status"));
            forecasts.applyTemplate(r,origin);
        } else {
            var r = new AnomalyTaskSaveRequest();
            r.setProjectId(project);
            r.setTaskId(id);
            r.setTaskName(name);
            r.setSequenceIds(resolve(t,"attributeKeys",d));
            r.setMethods(keys(t,"methods"));
            r.setRunIntervalSeconds(number(t,"runIntervalSeconds"));
            r.setMinimumPoints(minimum);
            r.setSlideStepMs(number(t,"slideStepMs"));
            if (t.has("contextLength")) r.setContextLength(t.get("contextLength").intValue());
            if (t.has("historyStartTime")) {
                r.setHistoryStartTime(LocalDateTime.parse(text(t,"historyStartTime")));
                r.setHistoryEndTime(LocalDateTime.parse(text(t,"historyEndTime")));
            }
            r.setWarningRule(text(t,"warningRule"));
            r.setStatus(text(t,"status"));
            anomalies.applyTemplate(r,origin);
        }
    }
}
