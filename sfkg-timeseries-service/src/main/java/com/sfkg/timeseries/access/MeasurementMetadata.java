package com.sfkg.timeseries.access;

import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;
import static com.sfkg.timeseries.access.AccessModels.*;

@Component
public class MeasurementMetadata {
    public record Info(String unit, Long interval) {}
    private record Key(String project, String sequence) {}
    private final Map<Key, NavigableSet<Long>> recent = new ConcurrentHashMap<>();
    private final AccessCatalog catalog;

    MeasurementMetadata(AccessCatalog catalog) { this.catalog = catalog; }

    public void observe(String project, String sequence, long time) {
        if (sequence == null || sequence.isBlank() || time < 0) return;
        var times = recent.computeIfAbsent(new Key(project, sequence), k -> new TreeSet<>());
        synchronized (times) {
            times.add(time);
            if (times.size() > 33) times.pollFirst();
        }
    }

    public Long median(String project, String sequence) {
        var times = recent.get(new Key(project, sequence));
        if (times == null) return null;
        long[] gaps;
        synchronized (times) {
            if (times.size() < 2) return null;
            gaps = new long[times.size()-1];
            int i = 0;
            long last = times.first();
            for (long next : times.tailSet(last, false)) {
                gaps[i++] = next-last;
                last = next;
            }
        }
        Arrays.sort(gaps);
        long a = gaps[(gaps.length-1)/2], b = gaps[gaps.length/2];
        return a + (b-a)/2 + (b-a)%2;
    }

    private Map<String,ObjectNode> rows(String project, String kind) {
        var result = new HashMap<String,ObjectNode>();
        for (var row : catalog.rows(project,kind)) result.put(row.path("id").asText(),row);
        return result;
    }

    public Map<String,Info> describe(String project, Collection<TimeseriesInstanceConfig> configs) {
        var devices = rows(project,DEVICE);
        var tables = rows(project,TABLE);
        var result = new HashMap<String,Info>();
        for (var c : configs) {
            String id = c.getSequenceId();
            String unit = null;
            Long interval = median(project,id);
            var device = devices.get(c.getDeviceInstanceId());
            if (device != null) {
                String product = device.path("productKey").asText();
                var table = tables.get(product);
                if (table != null) {
                    var attrs = table.path("attributes").fields();
                    while (attrs.hasNext()) {
                        var entry = attrs.next();
                        var attr = entry.getValue();
                        String key = entry.getKey();
                        boolean match = id.startsWith("kafka-") && c.getDataSourceId()!=null
                            ? id.equals("kafka-"+stableId(project,c.getDataSourceId(),product,device.path("deviceKey").asText(),key))
                            : key.equals(c.getAttributeName()) || attr.path("graphAttributeName").asText("").equals(c.getAttributeName());
                        if (!match) continue;
                        unit = attr.path("unit").asText(null);
                        long configured = attr.path("samplingIntervalMs").asLong();
                        if (configured > 0) interval = configured;
                        break;
                    }
                }
            }
            result.put(id,new Info(unit,interval));
        }
        var templates = new HashMap<String,String>();
        for (var t : catalog.rows(project,AccessCatalog.TEMPLATE))
            templates.put(t.path("id").asText(),t.path("unit").asText(null));
        for (var b : catalog.rows(project,DerivedTemplates.BINDING)) {
            String id = b.path("id").asText();
            result.put(id,new Info(templates.get(b.path("templateId").asText()),median(project,id)));
        }
        return result;
    }
}
