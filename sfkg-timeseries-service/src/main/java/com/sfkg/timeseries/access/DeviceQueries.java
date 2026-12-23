package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import com.sfkg.timeseries.dto.*;
import com.sfkg.timeseries.service.*;
import com.sfkg.timeseries.vo.*;
import java.util.*;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
class DeviceQueries {
    private final AccessCatalog catalog;
    private final TimeseriesInstanceService instances;
    private final TimeseriesForecastTaskService forecasts;
    private final TimeseriesAnomalyTaskService anomalies;
    private final TimeseriesEventService events;
    private final TimeseriesSemanticService semantic;

    private final com.sfkg.timeseries.client.ForecastGrpcClient forecastResults;
    private final com.sfkg.timeseries.client.AnomalyGrpcClient anomalyResults;

    static boolean match(String keyword,String... values) {
        return Arrays.stream(values).anyMatch(s -> s != null && s.toLowerCase(Locale.ROOT).contains(keyword.toLowerCase(Locale.ROOT)));
    }
    private static List<String> ids(List<String> list) { return list == null ? List.of() : list; }

    static class Card {
        public String deviceInstanceId;
        public String displayName;
        public Set<String> deviceKeys = new LinkedHashSet<>();
        public Set<String> deviceNames = new LinkedHashSet<>();
        public List<InstanceConfigVO> sequences = new ArrayList<>();
        @com.fasterxml.jackson.annotation.JsonAnyGetter
        public Map<String,Object> metadata = new LinkedHashMap<>();

        Card(String id) { deviceInstanceId = id; }
        boolean matches(String keyword) {
            return match(keyword,deviceInstanceId,displayName) || deviceKeys.stream().anyMatch(k -> match(keyword,k))
                    || deviceNames.stream().anyMatch(n -> match(keyword,n));
        }
        boolean bound() {
            return metadata.get("ontologyInstanceId") != null || sequences.stream()
                    .anyMatch(s -> s.getGraphDeviceId() != null || s.getTimeseriesNodeId() != null);
        }
    }
    List<Card> cards(String project,String keyword,boolean unbound) {
        Map<String,Card> cards = new LinkedHashMap<>();
        for (var row : catalog.rows(project,DEVICE)) {
            var card = new Card(row.get("id").asText());
            row.fields().forEachRemaining(e -> card.metadata.put(e.getKey(),JSON.convertValue(e.getValue(),Object.class)));
            String linked = row.path("ontologyInstanceName").asText("");
            if (!linked.isBlank()) card.displayName = linked;
            card.deviceKeys.add(row.get("deviceKey").asText());
            card.deviceNames.add(row.get("name").asText());
            cards.put(card.deviceInstanceId,card);
        }
        var q = new InstanceConfigQueryRequest();
        q.setProjectId(project);
        for (var s : instances.queryInstanceConfigs(q)) {
            if (s.getDeviceInstanceId() == null || s.getDeviceInstanceId().isBlank()) continue;
            var card = cards.computeIfAbsent(s.getDeviceInstanceId(),Card::new);
            card.sequences.add(s);
            if (s.getDeviceName()!=null) card.deviceNames.add(s.getDeviceName());
            if (s.getDeviceKey()!=null) card.deviceKeys.add(s.getDeviceKey());
            if (card.displayName == null && s.getGraphDeviceName()!=null) card.displayName = s.getGraphDeviceName();
        }
        for (var c : cards.values()) if (c.displayName == null)
            c.displayName = c.deviceNames.stream().findFirst().orElse(c.deviceInstanceId);
        return cards.values().stream().filter(c -> (!unbound || !c.bound()) && c.matches(keyword)).toList();
    }

    com.fasterxml.jackson.databind.node.ObjectNode tableView(String project,com.fasterxml.jackson.databind.node.ObjectNode row) {
        String linked = row.path("ontologyObjectName").asText("");
        var view = row.deepCopy();
        view.path("attributes").fields().forEachRemaining(e -> {
            if (e.getValue().path("displayName").asText("").isBlank())
                ((com.fasterxml.jackson.databind.node.ObjectNode)e.getValue()).put("displayName",e.getKey());
        });
        view.put("referenced",catalog.referenced(project,row.get("id").asText()));
        return view.put("displayName", linked.isBlank() ? row.path("name").asText() : linked);
    }

    List<Map<String,Object>> tree(String project,String keyword,boolean unboundTables,boolean unboundDevices) {
        var children = cards(project,"",unboundDevices).stream().filter(c -> c.metadata.containsKey("productKey"))
                .collect(Collectors.groupingBy(c -> c.metadata.get("productKey").toString()));
        var result = new ArrayList<Map<String,Object>>();
        for (var row : catalog.rows(project,TABLE)) {
            if (unboundTables && !row.path("ontologyObjectId").asText("").isBlank()) continue;
            String id = row.get("id").asText();
            var devices = children.getOrDefault(id,List.of());
            boolean tableMatch = match(keyword,id,row.get("name").asText(),row.path("ontologyObjectName").asText(null));
            if (!tableMatch) devices = devices.stream().filter(c -> c.matches(keyword)).toList();
            if (devices.isEmpty() && (!tableMatch || unboundDevices)) continue;
            Map<String,Object> node = new LinkedHashMap<>();
            tableView(project,row).fields().forEachRemaining(e -> node.put(e.getKey(),JSON.convertValue(e.getValue(),Object.class)));
            node.put("children",devices);
            result.add(node);
        }
        return result;
    }

    private TaskQueryRequest taskQuery(String project) {
        var q = new TaskQueryRequest();
        q.setProjectId(project);
        return q;
    }
    Map<String,Object> detail(String project,String id,String section) {
        var q = new InstanceConfigQueryRequest();
        q.setProjectId(project); q.setDeviceInstanceId(id);
        var sequences = instances.queryInstanceConfigs(q);
        var keys = sequences.stream().map(InstanceConfigVO::getSequenceId).collect(Collectors.toCollection(TreeSet::new));
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("deviceInstanceId",id);
        if (section == null || keys.isEmpty()) {
            var metadata = catalog.rows(project,DEVICE).stream().filter(r -> id.equals(r.path("id").asText())).findFirst();
            if (metadata.isEmpty() && keys.isEmpty()) throw new Failure(404,"Device not found");
            if (section == null) {
                metadata.ifPresent(row -> row.fields().forEachRemaining(e -> result.put(e.getKey(),JSON.convertValue(e.getValue(),Object.class))));
                result.put("sequences",sequences);
            }
        }
        if (!"events".equals(section)) {
            List<ForecastTaskVO> forecast = keys.isEmpty()?List.of():forecasts.listForecastTasks(taskQuery(project)).stream()
                    .filter(t -> !Collections.disjoint(keys,ids(t.getForecastObjects()))
                            || !Collections.disjoint(keys,ids(t.getFeatureSequenceIds()))).toList();
            List<AnomalyTaskVO> anomaly = keys.isEmpty()?List.of():anomalies.listAnomalyTasks(taskQuery(project)).stream()
                    .filter(t -> !Collections.disjoint(keys,ids(t.getSequenceIds()))).toList();
            result.put("forecastTasks",forecast);
            result.put("anomalyTasks",anomaly);
            if (!forecast.isEmpty() || !anomaly.isEmpty()) {
                Map<String,Integer> counts = new HashMap<>();
                for (var event : projectEvents(project))
                    if (event.getTaskId()!=null) counts.merge(event.getTaskId(),1,Integer::sum);
                for (var t : forecast) {
                    t.setEventCount(counts.getOrDefault(t.getTaskId(),0));
                    var query = new ForecastResultQueryRequest();
                    query.setProjectId(project);
                    query.setTaskId(t.getTaskId());
                    var last = forecastResults.queryForecastResult(query);
                    t.setLastRunId(last.getResultId());
                    t.setLastRunStatus(last.getStatus());
                    t.setLastRunTime(last.getLastRunTime());
                }
                for (var t : anomaly) {
                    t.setEventCount(counts.getOrDefault(t.getTaskId(),0));
                    var query = new AnomalyResultQueryRequest();
                    query.setProjectId(project);
                    query.setTaskId(t.getTaskId());
                    var last = anomalyResults.queryAnomalyResult(query);
                    t.setLastRunId(last.getResultId());
                    t.setLastRunStatus(last.getStatus());
                    t.setLastRunTime(last.getLastRunTime());
                }
            }
        }
        if (!"tasks".equals(section)) {
            var e = new EventQueryRequest();
            e.setProjectId(project); e.setRelatedSequences(List.copyOf(keys));
            result.put("events",keys.isEmpty()?List.of():events.listEvents(e));
        }
        return result;
    }
    private List<EventListVO> projectEvents(String project) {
        var query = new EventQueryRequest();
        query.setProjectId(project);
        return events.listEvents(query);
    }

    Map<String,Object> overview(String project) {
        var f = forecasts.listForecastTasks(taskQuery(project));
        var a = anomalies.listAnomalyTasks(taskQuery(project));
        var devices = cards(project,"",false);
        var sampled = catalog.sampled(project);
        Map<String,Card> owners = new HashMap<>();
        for (var card : devices)
            for (var seq : card.sequences) owners.put(seq.getSequenceId(),card);
        Map<Card,Integer> planCounts = new HashMap<>(), eventCounts = new HashMap<>();
        // Count a task or event once per device, even when multiple points match.
        for (var t : f) java.util.stream.Stream.concat(ids(t.getForecastObjects()).stream(),ids(t.getFeatureSequenceIds()).stream())
                .map(owners::get).filter(Objects::nonNull).distinct().forEach(c -> planCounts.merge(c,1,Integer::sum));
        for (var t : a) ids(t.getSequenceIds()).stream().map(owners::get).filter(Objects::nonNull)
                .distinct().forEach(c -> planCounts.merge(c,1,Integer::sum));
        for (var event : projectEvents(project)) ids(event.getRelatedSequences()).stream().map(owners::get)
                .filter(Objects::nonNull).distinct().forEach(c -> eventCounts.merge(c,1,Integer::sum));
        for (var c : devices) {
            int count = planCounts.getOrDefault(c,0);
            c.metadata.put("planCount",count);
            c.metadata.put("eventCount",eventCounts.getOrDefault(c,0));
            c.metadata.put("deviceStatus",!sampled.contains(c.deviceInstanceId) ? "NO_DATA" :
                    count==0 ? "NO_TASK" : "ANALYZABLE");
        }
        var categories = new CategoryQueryRequest();
        categories.setProjectId(project);
        var groups = new ConstraintQueryRequest();
        groups.setProjectId(project);
        var tables = catalog.rows(project,TABLE).stream()
                .map(row -> JSON.convertValue(tableView(project,row), Object.class)).toList();
        return Map.of("superTables",tables,
                "devices",devices,"deviceCount",devices.size(),
                "deviceIds",devices.stream().map(c -> c.deviceInstanceId).sorted().toList(),
                "categories",semantic.listCategories(categories),"constraintGroups",semantic.listConstraintGroups(groups),
                "forecastTasks",f,"anomalyTasks",a);
    }

    void filterDevice(EventQueryRequest q) {
        var ids = new TreeSet<String>();
        var query = new InstanceConfigQueryRequest();
        query.setProjectId(text(q.getProjectId(),"projectId"));
        query.setDeviceName(text(q.getDeviceName(),"deviceName"));
        instances.queryInstanceConfigs(query).forEach(s -> ids.add(s.getSequenceId()));
        if (q.getProjectId() != null) {
            String project = q.getProjectId();
            for (var row : catalog.rows(project,DEVICE)) {
                if (q.getDeviceName().equals(row.get("name").asText())) {
                    query.setDeviceName(null); query.setDeviceInstanceId(row.get("id").asText());
                    instances.queryInstanceConfigs(query).forEach(s -> ids.add(s.getSequenceId()));
                }
            }
        }
        if (!ids(q.getRelatedSequences()).isEmpty()) ids.retainAll(q.getRelatedSequences());
        q.setRelatedSequences(List.copyOf(ids));
    }
}
