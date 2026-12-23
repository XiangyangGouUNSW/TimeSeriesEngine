package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.sfkg.timeseries.cache.*;
import com.sfkg.timeseries.dto.*;
import com.sfkg.timeseries.dto.TimeseriesDataSaveRequest.IngestPointDTO;
import com.sfkg.timeseries.service.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import org.springframework.stereotype.Service;

@Service
class KafkaIngestService {
    private final AccessCatalog catalog;
    private final TimeseriesInstanceService instances;
    private final TimeseriesDataService data;
    private final TimeseriesMemoryCache cache;
    private final TimeseriesCacheManager manager;
    private final Object[] locks = java.util.stream.Stream.generate(Object::new).limit(64).toArray();

    KafkaIngestService(AccessCatalog catalog, TimeseriesInstanceService instances, TimeseriesDataService data,
                       TimeseriesMemoryCache cache, TimeseriesCacheManager manager) {
        this.catalog = catalog;
        this.instances = instances;
        this.data = data;
        this.cache = cache;
        this.manager = manager;
    }

    private static String field(JsonNode n,String k) {
        check(n.path(k).isTextual(),"Expected text for " + k);
        return text(n.get(k).asText(),k);
    }
    static long timestamp(String raw,ZoneId zone) {
        try {
            String iso = raw.replace(' ','T');
            Instant time;
            if (iso.length() == 10) time = LocalDate.parse(iso).atStartOfDay(zone).toInstant();
            else {
                var parsed = DateTimeFormatter.ISO_DATE_TIME.parseBest(iso,OffsetDateTime::from,LocalDateTime::from);
                time = parsed instanceof OffsetDateTime od ? od.toInstant() : ((LocalDateTime)parsed).atZone(zone).toInstant();
            }
            long ms = time.toEpochMilli();
            if (ms > 0) return ms;
        } catch(DateTimeException | ArithmeticException ignored) {}
        throw new Failure(422,"Invalid device.prop.ts");
    }
    static IngestPointDTO point(String type, JsonNode v) {
        var p = new IngestPointDTO();
        type = com.sfkg.timeseries.common.EnumValues.dataType(type);
        try {
            switch(type) {
                case "DOUBLE" -> {
                    check(v.isNumber() || v.isTextual(),"Expected double");
                    double n = Double.parseDouble(v.asText());
                    check(Double.isFinite(n),"Nonfinite number");
                    p.setDoubleValue(n);
                }
                case "INT64" -> {
                    check(v.isIntegralNumber() || v.isTextual(),"Expected int64");
                    p.setInt64Value(Long.parseLong(v.asText()));
                }
                case "STRING" -> { check(v.isTextual(),"Expected string"); p.setStringValue(v.asText()); }
                case "BOOL" -> { check(v.isBoolean(),"Expected bool"); p.setBoolValue(v.asBoolean()); }
                default -> throw new Failure(422,"Unsupported data type");
            }
        } catch (NumberFormatException e) { throw new Failure(422,"Invalid value for " + type); }
        return p;
    }
    int ingest(RuntimeTask runtime,JsonNode msg) {
        var task = runtime.task();
        String product = field(msg,"productKey"), device = field(msg,"deviceKey"), name = field(msg,"deviceName");
        var table = runtime.products().get(product);
        check(table != null,"Unconfigured productKey");
        var props = msg.path("properties");
        if (props.isTextual()) {
            try { props = JSON.readTree(props.asText()); }
            catch(java.io.IOException e) { throw new Failure(422,"Invalid properties JSON"); }
        }
        check(props.isArray() && !props.isEmpty(),"properties must contain measurements");
        String project = runtime.project();
        String id = "kafka-device-" + stableId(project,task.dataSourceId(),product,device);
        var configs = new LinkedHashMap<String,InstanceConfigSaveRequest>();
        var points = new ArrayList<IngestPointDTO>();
        var zone = ZoneId.of(task.sourceTimeZone());
        for (var prop : props) {
            String key = field(prop,"device.prop.key");
            var attr = table.attributes().get(key);
            check(attr != null,"Unconfigured property " + key);
            var config = configs.computeIfAbsent(key,k -> {
                String seq = "kafka-" + stableId(project,task.dataSourceId(),product,device,k);
                var c = new InstanceConfigSaveRequest();
                c.setProjectId(project); c.setSequenceId(seq); c.setInstanceName(seq); c.setExternalSequenceId(seq);
                c.setDeviceKey(device); c.setDeviceName(name); c.setDeviceInstanceId(id);
                c.setDataSourceId(task.dataSourceId()); c.setCategoryId(attr.categoryId());
                c.setSeriesKind(attr.seriesKind()); c.setDataType(attr.dataType()); c.setAccessStatus("ENABLE");
                c.setGraphId(table.graphId());
                c.setPropertyIri(attr.propertyIri());
                c.setAttributeName(table.graphId() != null && attr.graphAttributeName() != null
                        && !attr.graphAttributeName().isEmpty() ? attr.graphAttributeName() : k);
                return c;
            });
            var p = point(attr.dataType(),prop.path("device.prop.value"));
            p.setSequenceId(config.getSequenceId());
            p.setTime(timestamp(field(prop,"device.prop.ts"),zone));
            points.add(p);
        }
        // No registration or write until every point is valid.
        String actual = runtime.id() == null ? id :
                catalog.register(runtime,id,new Device(runtime.id(),product,device,name,null,null,null));
        configs.values().forEach(c -> c.setDeviceInstanceId(actual));
        manager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        configs.values().forEach(this::ensure);
        var batch = new TimeseriesDataSaveRequest();
        batch.setProjectId(project); batch.setPoints(points);
        if (!String.valueOf(points.size()).equals(data.saveTimeseriesData(batch,true)))
            throw new Failure(502,"Service did not confirm every point");
        if (runtime.id() != null) catalog.confirmed(project,actual);
        return points.size();
    }

    private void ensure(InstanceConfigSaveRequest c) {
        synchronized (locks[Math.floorMod(c.getSequenceId().hashCode(),locks.length)]) {
            var row = cache.getInstanceConfig(c.getProjectId(),c.getSequenceId()).orElse(null);
            if (row == null) {
                instances.createInstanceConfig(c);
                return;
            }
            if (!Objects.equals(c.getCategoryId(),row.getCategoryId()) || !c.getDeviceKey().equals(row.getDeviceKey())
                    || !c.getDataType().equals(row.getDataType()) || !c.getSeriesKind().equals(row.getSeriesKind()))
                throw new Failure(502,"Registered sequence does not match the device mapping");
            if (!c.getDeviceInstanceId().equals(row.getDeviceInstanceId())) {
                if (row.getDeviceInstanceId() != null && !row.getDeviceInstanceId().startsWith("kafka-device-")
                        && row.getGraphDeviceId() == null && row.getTimeseriesNodeId() != null
                        && c.getGraphId() != null && c.getGraphId().equals(row.getGraphId())
                        && c.getAttributeName().equals(row.getAttributeName())
                        && c.getExternalSequenceId().equals(row.getExternalSequenceId())
                        && c.getDataSourceId().equals(row.getDataSourceId())) {
                    c.setInstanceName(row.getInstanceName()); c.setAccessStatus(row.getAccessStatus());
                    c.setDeviceName(row.getDeviceName());
                    instances.saveInstanceConfig(c);
                } else throw new Failure(502,"Device ID mismatch");
            }
        }
    }
}
