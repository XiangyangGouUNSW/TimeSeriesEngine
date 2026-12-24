package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.dto.ConstraintSaveRequest;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import java.util.*;
import org.springframework.stereotype.Component;

@Component
public class DeviceConstraintBindings {
    private final AccessCatalog catalog;

    public DeviceConstraintBindings(AccessCatalog catalog) { this.catalog = catalog; }

    public void validate(ConstraintSaveRequest request) {
        var mapping = request.getVariableMapping();
        if (mapping == null || mapping.isEmpty() || mapping.entrySet().stream().anyMatch(e ->
                e.getKey().isBlank() || e.getValue() == null || e.getValue().isBlank()))
            throw new BusinessException("variableMapping requires non-empty aliases and property keys");
        try {
            var table = AccessCatalog.decode(catalog.get(request.getProjectId(), TABLE,request.getProductKey()),Table.class);
            for (String key : mapping.values()) {
                var a = table.attributes().get(key);
                if (a == null || !Set.of("DOUBLE","INT64").contains(a.dataType()))
                    throw new BusinessException("Expected numeric property in " + request.getProductKey() + ": " + key);
            }
        } catch (Failure e) { throw new BusinessException(e.getMessage()); }
    }

    public String product(String project,String deviceId) {
        if (deviceId == null || deviceId.isBlank()) return null;
        try { return catalog.get(project,DEVICE,deviceId).path("productKey").asText(); }
        catch (Failure e) {
            if (e.status == 404) return null;
            throw new BusinessException(e.getMessage());
        }
    }

    // Resolve only devices registered under the product in this project. For Kafka
    // prefer the deterministic identity, even when a graph rename hides the raw key.
    public Map<String,Map<String,String>> expand(TimeseriesConstraint c,TimeseriesMemoryCache cache) {
        return expand(c, cache, cache.listConstraints(c.getProjectId()));
    }

    public Map<String,Map<String,String>> expand(TimeseriesConstraint c, TimeseriesMemoryCache cache,
            Collection<TimeseriesConstraint> siblings) {
        String project = c.getProjectId();
        Map<String,Map<String,String>> result = new TreeMap<>();
        var table = AccessCatalog.decode(catalog.get(project,TABLE,c.getProductKey()),Table.class);
        Map<String,List<TimeseriesInstanceConfig>> devices = new HashMap<>();
        for (var s : cache.listInstanceConfigs(project)) {
            if (s.getDeviceInstanceId() != null)
                devices.computeIfAbsent(s.getDeviceInstanceId(),k -> new ArrayList<>()).add(s);
        }
        Set<String> required = new LinkedHashSet<>(c.getVariableMapping().values());
        if (c.getRuleSetId() != null && !c.getRuleSetId().isBlank()) {
            for (var sibling : siblings)
                if (c.getProductKey().equals(sibling.getProductKey()) && c.getRuleSetId().equals(sibling.getRuleSetId()))
                    required.addAll(sibling.getVariableMapping().values());
        }
        for (var device : catalog.rows(project,DEVICE)) {
            String id = device.path("id").asText();
            if (!c.getProductKey().equals(device.path("productKey").asText()) || !devices.containsKey(id)) continue;
            Map<String,String> byKey = new HashMap<>();
            for (String key : required) {
                var attr = table.attributes().get(key);
                if (attr == null) continue;
                String graphKey = table.graphId() == null ? null : attr.graphAttributeName();
                for (var s : devices.get(id)) {
                    boolean kafka = s.getDataSourceId() != null && s.getSequenceId().startsWith("kafka-");
                    boolean match = kafka
                            ? s.getSequenceId().equals("kafka-" + stableId(project,s.getDataSourceId(),
                                    c.getProductKey(),device.path("deviceKey").asText(),key))
                            : key.equals(s.getAttributeName()) || (graphKey != null && graphKey.equals(s.getAttributeName()));
                    if (match && attr.dataType().equalsIgnoreCase(s.getDataType())) {
                        if (byKey.put(key,s.getSequenceId()) != null)
                            throw new BusinessException("Ambiguous device property: " + id + "/" + key);
                    }
                }
            }
            if (!byKey.keySet().containsAll(required)) continue;
            Map<String,String> mapping = new LinkedHashMap<>();
            c.getVariableMapping().forEach((alias,key) -> mapping.put(alias,byKey.get(key)));
            result.put(id,mapping);
        }
        return result;
    }
}
