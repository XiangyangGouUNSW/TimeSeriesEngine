package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import com.sfkg.timeseries.cache.TimeseriesCacheLoader;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.client.*;
import com.sfkg.timeseries.config.DataIngestProperties;
import com.sfkg.timeseries.config.GrpcClientProperties;
import java.util.*;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
class DeviceCascade {
    private final AccessCatalog catalog;
    private final TimeseriesCacheLoader store;
    private final TimeseriesMemoryCache cache;
    private final TimeseriesCoreGrpcClient core;
    private final ForecastGrpcClient forecast;
    private final AnomalyGrpcClient anomaly;
    private final DataIngestProperties persistence;
    private final GrpcClientProperties grpc;

    record Impact(Set<String> sequenceIds, Set<String> forecastTaskIds, Set<String> anomalyTaskIds,
                  Set<String> constraintIds, Set<String> eventIds, Set<String> otherDeviceIds) {}

    private static List<String> ids(List<String> values) {
        return values == null ? List.of() : values;
    }

    Impact preview(String project, String id) {
        catalog.get(project, DEVICE, id);
        var sequences = new TreeSet<String>();
        var owners = new HashMap<String,String>();
        for (var item : cache.listInstanceConfigs(project)) {
            owners.put(item.getSequenceId(), item.getDeviceInstanceId());
            if (id.equals(item.getDeviceInstanceId())) sequences.add(item.getSequenceId());
        }
        Set<String> forecasts = new TreeSet<>(), anomalies = new TreeSet<>(), rules = new TreeSet<>();
        Set<String> events = new TreeSet<>(), affected = new TreeSet<>();
        for (var task : cache.listForecastTasks(project)) {
            var inputs = new HashSet<>(ids(task.getForecastObjects()));
            inputs.addAll(ids(task.getFeatureSequenceIds()));
            if (!Collections.disjoint(inputs, sequences)) {
                forecasts.add(task.getTaskId());
                affected.addAll(inputs);
            }
        }
        for (var task : cache.listAnomalyTasks(project)) {
            if (!Collections.disjoint(ids(task.getSequenceIds()), sequences)) {
                anomalies.add(task.getTaskId());
                affected.addAll(task.getSequenceIds());
            }
        }
        // Keep product templates; Core removes their device-specific expansions.
        for (var rule : cache.listConstraints(project)) {
            if (rule.getProductKey() != null || rule.getVariableMapping() == null) continue;
            var inputs = rule.getVariableMapping().values();
            if (!Collections.disjoint(inputs, sequences)) {
                rules.add(rule.getConstraintId());
                affected.addAll(inputs);
            }
        }
        for (var event : cache.listEvents(project)) {
            String task = event.getTaskId();
            if (!Collections.disjoint(ids(event.getRelatedSequences()), sequences)
                    || !Collections.disjoint(ids(event.getRelatedRules()), rules)
                    || (task != null && (forecasts.contains(task) || anomalies.contains(task))))
                events.add(event.getEventId());
        }
        var others = new TreeSet<String>();
        affected.stream().map(owners::get).filter(Objects::nonNull).filter(d -> !d.equals(id)).forEach(others::add);
        return new Impact(sequences, forecasts, anomalies, rules, events, others);
    }

    synchronized void delete(String project, String id) {
        var impact = preview(project, id);
        if (impact.sequenceIds().isEmpty()) {
            conflict(!catalog.sampled(project).contains(id), "Missing sequence mapping");
            catalog.delete(project, DEVICE, id);
            return;
        }
        conflict(!persistence.isEnabled() && !persistence.isReadFromGstore(), "Graph deletion unavailable");
        if (!grpc.isAnalysisEnabled() && (!impact.forecastTaskIds().isEmpty() || !impact.anomalyTaskIds().isEmpty()))
            throw new Failure(503, "Analysis unavailable");
        if (!grpc.isCoreEnabled()) throw new Failure(503, "Core unavailable");

        // Remote operations are idempotent. Keep local identities until all have acknowledged.
        for (String task : impact.forecastTaskIds())
            if (!forecast.updateForecastTaskStatus(project, task, "DELETED").isSuccess())
                throw new Failure(503, "Forecast deletion failed");
        for (String task : impact.anomalyTaskIds())
            if (!anomaly.updateAnomalyTaskStatus(project, task, "DELETED").isSuccess())
                throw new Failure(503, "Anomaly deletion failed");
        DerivedTemplates.detachDevice(catalog,core,project,id);
        if (!core.deleteSequences(project, impact.sequenceIds()).isSuccess())
            throw new Failure(503, "Core deletion failed");

        var events = cache.listEvents().stream().filter(row -> !project.equals(row.getProjectId())
                || !impact.eventIds().contains(row.getEventId())).toList();
        store.persistLocalEvents(events);
        cache.replaceEvents(events);
        var forecasts = cache.listForecastTasks().stream().filter(row -> !project.equals(row.getProjectId())
                || !impact.forecastTaskIds().contains(row.getTaskId())).toList();
        store.persistLocalForecastTasks(forecasts);
        cache.replaceForecastTasks(forecasts);
        var anomalies = cache.listAnomalyTasks().stream().filter(row -> !project.equals(row.getProjectId())
                || !impact.anomalyTaskIds().contains(row.getTaskId())).toList();
        store.persistLocalAnomalyTasks(anomalies);
        cache.replaceAnomalyTasks(anomalies);
        var rules = cache.listConstraints().stream().filter(row -> !project.equals(row.getProjectId())
                || !impact.constraintIds().contains(row.getConstraintId())).toList();
        store.persistLocalConstraints(rules);
        cache.replaceConstraints(rules);
        var instances = cache.listInstanceConfigs().stream().filter(row -> !project.equals(row.getProjectId())
                || !impact.sequenceIds().contains(row.getSequenceId())).toList();
        store.persistLocalInstanceConfigs(instances);
        cache.replaceInstanceConfigs(instances);
        catalog.delete(project, DEVICE, id);
    }
}
