package com.sfkg.timeseries.graph;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.config.GraphApiProperties;
import com.sfkg.timeseries.dto.TimeseriesDataSaveRequest.IngestPointDTO;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.mapper.GraphBindingOutbox;
import com.sfkg.timeseries.mapper.GraphEventOutbox;
import com.sfkg.timeseries.mapper.TimeseriesInstanceConfigMapper;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class DeviceGraphSyncService {
    private static final Logger LOG = LoggerFactory.getLogger(DeviceGraphSyncService.class);
    private final GraphApiProperties properties;
    private final GraphApiClient client;
    private final TimeseriesMemoryCache cache;
    private final GraphEventOutbox outbox;
    private final ObjectMapper json;
    @Autowired
    private AttributeWatchService watches;
    private GraphBindingOutbox bindingOutbox;
    private TimeseriesInstanceConfigMapper instanceConfigMapper;
    private final Object[] deviceLocks = new Object[64];
    private final Map<SequenceKey, SampleState> samples = new ConcurrentHashMap<>();

    public DeviceGraphSyncService(GraphApiProperties properties, GraphApiClient client,
            TimeseriesMemoryCache cache, GraphEventOutbox outbox, ObjectMapper json) {
        this.properties = properties;
        this.client = client;
        this.cache = cache;
        this.outbox = outbox;
        this.json = json;
        for (int i = 0; i < deviceLocks.length; i++) deviceLocks[i] = new Object();
    }

    @Autowired
    public void setBindingOutbox(GraphBindingOutbox bindingOutbox) {
        this.bindingOutbox = bindingOutbox;
    }

    @Autowired
    public void setInstanceConfigMapper(TimeseriesInstanceConfigMapper instanceConfigMapper) {
        this.instanceConfigMapper = instanceConfigMapper;
    }

    /** 同步绑定入口，保留给需要立即完成图谱写入的调用方。 */
    public void bindInstance(TimeseriesInstanceConfig instance, TimeseriesInstanceConfig previous) {
        if (!prepareInstanceBinding(instance, previous)) return;
        bindPreparedInstance(instance);
    }

    /**
     * 本地校验并规范化图谱绑定字段，不访问 GraphAPI。
     * 返回 true 表示该实例配置了完整图谱绑定，可以在主请求结束后异步入队。
     */
    public boolean prepareInstanceBinding(TimeseriesInstanceConfig instance, TimeseriesInstanceConfig previous) {
        if (!present(instance.getGraphId()) && !present(instance.getDeviceName())
                && !present(instance.getAttributeName()) && previous != null && hasBinding(previous)) {
            instance.setGraphId(previous.getGraphId());
            instance.setDeviceName(previous.getDeviceName());
            instance.setAttributeName(previous.getAttributeName());
        }
        if (!present(instance.getPropertyIri()) && previous != null) {
            instance.setPropertyIri(previous.getPropertyIri());
        }
        boolean any = present(instance.getGraphId()) || present(instance.getDeviceName())
                || present(instance.getAttributeName());
        if (!any || (present(instance.getDeviceKey()) && !present(instance.getGraphId()))) return false;
        if (!hasBinding(instance)) throw new BusinessException("graphId, deviceName and attributeName must be provided together");
        if (!properties.isEnabled()) throw new BusinessException("enable timeseries.graph-api.enabled before binding a graph device");
        client.validateConfiguration();
        instance.setGraphId(instance.getGraphId().trim());
        instance.setDeviceName(instance.getDeviceName().trim());
        instance.setAttributeName(instance.getAttributeName().trim());
        if (!instance.getGraphId().matches("[A-Za-z0-9_-]{1,200}")
                || instance.getDeviceName().length() > 300 || instance.getAttributeName().length() > 150
                || "__provenance".equals(instance.getAttributeName())) {
            throw new BusinessException("invalid graphId, deviceName or attributeName");
        }
        if (previous != null && hasBinding(previous) && (!Objects.equals(previous.getGraphId(), instance.getGraphId())
                || !Objects.equals(previous.getDeviceName(), instance.getDeviceName())
                || !Objects.equals(previous.getAttributeName(), instance.getAttributeName()))) {
            throw new BusinessException("graph binding cannot be changed in place; create a new sequence for another device attribute");
        }
        // 更新已有绑定时保留已解析的图谱 ID，避免异步绑定完成前查询结果或采样链路短暂丢失 ID。
        if (previous != null && hasBinding(previous)) {
            if (!present(instance.getDeviceKey())) instance.setDeviceKey(previous.getDeviceKey());
            if (!present(instance.getDeviceInstanceId())) {
                instance.setDeviceInstanceId(previous.getDeviceInstanceId());
            }
            if (!present(previous.getGraphDeviceId()) && present(previous.getTimeseriesNodeId())
                    && present(previous.getDeviceInstanceId()) && !previous.getDeviceInstanceId().startsWith("kafka-device-")
                    && !Objects.equals(instance.getDeviceInstanceId(), previous.getDeviceInstanceId())) {
                instance.setGraphDeviceId(previous.getDeviceInstanceId());
                instance.setGraphDeviceName(previous.getDeviceName());
            }
            if (!present(instance.getTimeseriesNodeId())) {
                instance.setTimeseriesNodeId(previous.getTimeseriesNodeId());
            }
        }
        return true;
    }

    /** 主请求落库后调用：仅写本地 outbox，GraphAPI 写入交给后台调度重试。 */
    public void enqueuePreparedBinding(TimeseriesInstanceConfig instance) {
        if (bindingOutbox == null) {
            LOG.warn("Graph binding outbox unavailable; skip async binding: project={} sequence={}",
                    instance.getProjectId(), instance.getSequenceId());
            return;
        }
        bindingOutbox.enqueue(instance);
    }

    private void bindPreparedInstance(TimeseriesInstanceConfig instance) {
        GraphApiClient.Entity device = present(instance.getDeviceKey())
                ? client.findEntityByDeviceKey(instance.getGraphId(), instance.getDeviceKey())
                        .orElseGet(() -> requireMatchingName(instance))
                : requireDevice(instance.getGraphId(), instance.getDeviceName());
        String name = device.name() + "_" + instance.getAttributeName() + "_sequence";
        synchronized (lock(instance.getGraphId(), device.name())) {
            Map<String, Object> metadata = new LinkedHashMap<>();
            metadata.put("projectId", instance.getProjectId());
            metadata.put("sequenceId", instance.getSequenceId());
            metadata.put("deviceName", device.name());
            metadata.put("attributeName", instance.getAttributeName());
            metadata.put("dataType", instance.getDataType());
            GraphApiClient.Entity sequence = client.findEntity(instance.getGraphId(), name).orElseGet(() ->
                    client.createEntity(instance.getGraphId(), name, properties.getTimeseriesType(), metadata));
            requireOwnership(sequence, properties.getTimeseriesType(), instance.getProjectId(), "sequenceId", instance.getSequenceId());
            // 属性已一致时跳过 PUT：图谱写接口单次约 1~1.5s，避免每次绑定多付一次延迟。
            boolean metadataChanged = metadata.entrySet().stream()
                    .anyMatch(entry -> !Objects.equals(entry.getValue(), sequence.attributes().get(entry.getKey())));
            if (metadataChanged) {
                client.updateAttributes(instance.getGraphId(), sequence, metadata);
            }
            client.link(instance.getGraphId(), List.of(GraphApiClient.relation(
                    device.id(), sequence.id(), properties.getDeviceRelation())));
            instance.setGraphDeviceId(device.id());
            instance.setGraphDeviceName(device.name());
            if (!present(instance.getDeviceInstanceId())) instance.setDeviceInstanceId(device.id());
            instance.setTimeseriesNodeId(sequence.id());
            LOG.info("Graph instance binding success: project={} sequence={} graph={}",
                    instance.getProjectId(), instance.getSequenceId(), instance.getGraphId());
        }
    }

    @Scheduled(fixedDelayString = "${timeseries.graph-api.binding-flush-millis:1000}",
            initialDelayString = "${timeseries.graph-api.binding-flush-millis:1000}")
    public void flushBindings() {
        if (bindingOutbox == null || !properties.isEnabled()
                || !cache.isLoaded(CachedTable.INSTANCE_CONFIG)) {
            return;
        }
        for (GraphBindingOutbox.Job job : bindingOutbox.pending(properties.getBindingBatchSize())) {
            try {
                TimeseriesInstanceConfig probe = new TimeseriesInstanceConfig();
                probe.setProjectId(job.getProjectId());
                probe.setSequenceId(job.getSequenceId());
                probe.setGraphId(job.getGraphId());
                probe.setDeviceName(job.getDeviceName());
                probe.setDeviceKey(job.getDeviceKey());
                probe.setAttributeName(job.getAttributeName());
                probe.setDataType(job.getDataType());
                bindPreparedInstance(probe);
                applyBindingResult(job, probe);
                bindingOutbox.complete(job);
                LOG.info("Graph instance binding completed asynchronously: project={} sequence={}",
                        job.getProjectId(), job.getSequenceId());
            } catch (RuntimeException e) {
                LOG.warn("Graph instance binding pending retry: project={} sequence={} reason={}",
                        job.getProjectId(), job.getSequenceId(), e.getMessage());
            }
        }
    }

    private void applyBindingResult(GraphBindingOutbox.Job job, TimeseriesInstanceConfig resolved) {
        TimeseriesInstanceConfig updated = cache.computeInstanceConfig(job.getProjectId(), job.getSequenceId(), current -> {
            if (current == null) return null;
            if (!Objects.equals(current.getGraphId(), job.getGraphId())
                    || !Objects.equals(current.getDeviceName(), job.getDeviceName())
                    || !Objects.equals(current.getAttributeName(), job.getAttributeName())) {
                return null;
            }
            current.setGraphDeviceId(resolved.getGraphDeviceId());
            current.setGraphDeviceName(resolved.getGraphDeviceName());
            if (!present(current.getDeviceInstanceId())) current.setDeviceInstanceId(resolved.getGraphDeviceId());
            current.setTimeseriesNodeId(resolved.getTimeseriesNodeId());
            return current;
        });
        if (updated != null && instanceConfigMapper != null) {
            instanceConfigMapper.insert(updated);
        }
    }

    public record DerivedAttribute(String name, String propertyIri, double value, long time) {}

    public void writeDerived(String graph, String deviceId, String name, List<DerivedAttribute> attributes) {
        GraphApiClient.Entity device;
        synchronized (lock(graph, name)) {
            device = requireDevice(graph, name);
            if (!deviceId.equals(device.id())) throw new IllegalStateException("Graph device binding changed");
            Map<String, Object> patch = new LinkedHashMap<>();
            for (var attr : attributes) patch.put(attr.name(), attr.value());
            client.updateAttributes(graph, device, patch);
        }
        if (watches != null) {
            for (var attr : attributes)
                watches.notifyWritten(graph, device, attr.name(), attr.propertyIri(), attr.value(), attr.time());
        }
    }

    public void recordPoint(IngestPointDTO point) {
        if (!properties.isEnabled()) return;
        TimeseriesInstanceConfig instance = cache.getInstanceBySequenceId(point.getProjectId(), point.getSequenceId());
        if (instance == null || !hasBinding(instance)) return;
        Object value;
        if (point.getDoubleValue() != null) value = point.getDoubleValue();
        else if (point.getInt64Value() != null) value = point.getInt64Value();
        else if (point.getBoolValue() != null) value = point.getBoolValue();
        else value = point.getStringValue();
        if (value == null || point.getTime() == null) return;
        Sample sample = new Sample(instance.getProjectId(), instance.getSequenceId(), instance.getGraphId(),
                instance.getDeviceName(),
                instance.getAttributeName(), present(instance.getPropertyIri())
                        ? instance.getPropertyIri() : instance.getAttributeName(), point.getTime(), value);
        samples.computeIfAbsent(new SequenceKey(point.getProjectId(), point.getSequenceId()), key -> new SampleState())
                .accept(sample);
    }

    @Scheduled(fixedDelayString = "${timeseries.graph-api.update-interval-millis:1000}",
            initialDelayString = "${timeseries.graph-api.update-interval-millis:1000}")
    public synchronized void flushSamples() {
        if (!properties.isEnabled()) return;
        Map<DeviceKey, List<Sample>> groups = new LinkedHashMap<>();
        samples.values().forEach(state -> {
            Sample sample = state.pending();
            if (sample == null) return;
            // 首次上报可能早于异步绑定完成。只保留最新点，绑定完成后使用图谱侧设备名。
            TimeseriesInstanceConfig instance = cache.getInstanceBySequenceId(sample.projectId(), sample.sequenceId());
            if (instance == null || !present(instance.getTimeseriesNodeId())) return;
            if (!sample.graphId().equals(instance.getGraphId()) || !sample.deviceName().equals(instance.getDeviceName())
                    || !sample.attributeName().equals(instance.getAttributeName())) {
                state.complete(sample);
                return;
            }
            String name = present(instance.getGraphDeviceName()) ? instance.getGraphDeviceName() : instance.getDeviceName();
            groups.computeIfAbsent(new DeviceKey(sample.graphId(), name), key -> new ArrayList<>()).add(sample);
        });
        for (var group : groups.entrySet()) {
            try {
                Map<String, Sample> written = new LinkedHashMap<>();
                group.getValue().forEach(sample -> written.merge(sample.attributeName(), sample,
                        (a, b) -> a.time() > b.time() ? a : b));
                GraphApiClient.Entity device;
                synchronized (lock(group.getKey().graphId(), group.getKey().deviceName())) {
                    device = requireDevice(group.getKey().graphId(), group.getKey().deviceName());
                    Map<String, Object> patch = new LinkedHashMap<>();
                    // GBuilder infers the RDF literal type from the JSON value.
                    written.forEach((name, sample) -> patch.put(name, sample.value()));
                    client.updateAttributes(group.getKey().graphId(), device, patch);
                    group.getValue().forEach(sample -> samples.get(new SequenceKey(sample.projectId(), sample.sequenceId())).complete(sample));
                }
                if (watches != null) {
                    written.values().forEach(sample -> watches.notifyWritten(sample.graphId(), device,
                            sample.attributeName(), sample.propertyIri(), sample.value(), sample.time()));
                }
                LOG.info("Graph sampled attribute update success: graph={} device={} attributes={}",
                        group.getKey().graphId(), group.getKey().deviceName(), group.getValue().size());
            } catch (RuntimeException e) {
                LOG.warn("Graph sampled attribute update pending retry: graph={} reason={}", group.getKey().graphId(), e.getMessage());
            }
        }
    }

    @EventListener
    public void onEvent(TimeseriesEvent event) {
        // 所有来源的事件都投影到图谱，不再只限于约束检查事件。
        if (properties.isEnabled() && event != null
                && present(event.getProjectId()) && present(event.getEventId())) {
            outbox.enqueue(event);
        }
    }

    @Scheduled(fixedDelayString = "${timeseries.graph-api.event-flush-millis:1000}",
            initialDelayString = "${timeseries.graph-api.event-flush-millis:1000}")
    public synchronized void flushEvents() {
        if (!properties.isEnabled() || !cache.isLoaded(CachedTable.INSTANCE_CONFIG)) return;
        for (GraphEventOutbox.Job job : outbox.pending(properties.getEventBatchSize(), this::bindingsReady)) {
            try {
                projectEvent(job.getEvent());
                outbox.complete(job);
            } catch (RuntimeException e) {
                LOG.warn("Graph event projection pending retry: project={} event={} reason={}",
                        job.getEvent().getProjectId(), job.getEvent().getEventId(), e.getMessage());
            }
        }
    }

    // 首次上报就可能触发告警。绑定未就绪的事件保留在队列中，不占用本批其他事件的名额。
    private boolean bindingsReady(TimeseriesEvent event) {
        if (event.getRelatedSequences() == null) return true;
        for (String id : event.getRelatedSequences()) {
            TimeseriesInstanceConfig instance = cache.getInstanceBySequenceId(event.getProjectId(), id);
            if (instance != null && hasBinding(instance) && !present(instance.getTimeseriesNodeId())) return false;
        }
        return true;
    }

    private void projectEvent(TimeseriesEvent event) {
        Map<String, List<String>> targets = new LinkedHashMap<>();
        for (String sequenceId : event.getRelatedSequences() == null ? List.<String>of() : event.getRelatedSequences()) {
            TimeseriesInstanceConfig instance = cache.getInstanceBySequenceId(event.getProjectId(), sequenceId);
            if (instance != null && hasBinding(instance) && present(instance.getTimeseriesNodeId())) {
                targets.computeIfAbsent(instance.getGraphId(), key -> new ArrayList<>()).add(instance.getTimeseriesNodeId());
            }
        }
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("projectId", Objects.toString(event.getProjectId(), ""));
        attributes.put("eventId", Objects.toString(event.getEventId(), ""));
        attributes.put("eventName", Objects.toString(event.getEventName(), ""));
        attributes.put("eventType", Objects.toString(event.getEventType(), ""));
        attributes.put("eventSource", Objects.toString(event.getEventSource(), ""));
        attributes.put("eventDescription", Objects.toString(event.getEventDescription(), ""));
        attributes.put("eventLevel", Objects.toString(event.getEventLevel(), ""));
        attributes.put("taskId", Objects.toString(event.getTaskId(), ""));
        attributes.put("confirmStatus", Objects.toString(event.getConfirmStatus(), ""));
        attributes.put("handleStatus", Objects.toString(event.getHandleStatus(), ""));
        attributes.put("ruleSetId", Objects.toString(event.getRuleSetId(), ""));
        attributes.put("ruleInstanceId", Objects.toString(event.getRuleInstanceId(), ""));
        attributes.put("diagnosisResult", Objects.toString(event.getDiagnosisResult(), ""));
        attributes.put("diagnosisBasis", Objects.toString(event.getDiagnosisBasis(), ""));
        attributes.put("disposalResult", Objects.toString(event.getDisposalResult(), ""));
        attributes.put("createTime", Objects.toString(event.getCreateTime(), ""));
        attributes.put("updateTime", Objects.toString(event.getUpdateTime(), ""));
        attributes.put("createUser", Objects.toString(event.getCreateUser(), ""));
        attributes.put("updateUser", Objects.toString(event.getUpdateUser(), ""));
        try {
            attributes.put("relatedRules", json.writeValueAsString(event.getRelatedRules() == null ? List.of() : event.getRelatedRules()));
            attributes.put("relatedSequences", json.writeValueAsString(event.getRelatedSequences() == null ? List.of() : event.getRelatedSequences()));
        } catch (JsonProcessingException e) {
            throw new BusinessException("cannot serialize graph event references");
        }
        attributes.put("eventTime", Objects.toString(event.getEventTime(), ""));
        attributes.put("status", graphEventStatus(event));
        if (event.getRecoveredAt() != null) attributes.put("recoveredAt", event.getRecoveredAt().toString());
        String name = "event_" + event.getProjectId() + "_" + event.getEventId();
        if (name.length() > 500) name = "event_" + UUID.nameUUIDFromBytes(name.getBytes(StandardCharsets.UTF_8));
        for (var group : targets.entrySet()) {
            String graphId = group.getKey();
            GraphApiClient.Entity node = client.findEntity(graphId, name).orElse(null);
            if (node == null) node = client.createEntity(graphId, name, properties.getEventType(), attributes);
            requireOwnership(node, properties.getEventType(), event.getProjectId(), "eventId", event.getEventId());
            client.updateAttributes(graphId, node, attributes);
            List<Map<String, Object>> relations = new ArrayList<>();
            for (String target : group.getValue().stream().distinct().toList()) {
                relations.add(GraphApiClient.relation(node.id(), target, properties.getEventRelation()));
            }
            client.link(graphId, relations);
            LOG.info("Graph constraint event projection success: project={} event={} graph={}",
                    event.getProjectId(), event.getEventId(), graphId);
        }
    }

    private GraphApiClient.Entity requireMatchingName(TimeseriesInstanceConfig instance) {
        GraphApiClient.Entity device = requireDevice(instance.getGraphId(), instance.getDeviceName());
        var attributes = device.attributes();
        if ((attributes.containsKey("deviceKey") || attributes.containsKey("deviceCode"))
                && !instance.getDeviceKey().equals(attributes.get("deviceKey"))
                && !instance.getDeviceKey().equals(attributes.get("deviceCode"))) {
            throw new BusinessException("graph device name matches but device key differs");
        }
        return device;
    }

    private GraphApiClient.Entity requireDevice(String graphId, String name) {
        return client.findEntity(graphId, name).orElseThrow(() -> new BusinessException("graph device not found: " + name));
    }

    private void requireOwnership(GraphApiClient.Entity entity, String type, String projectId, String key, String id) {
        if (!type.equals(entity.type()) || !Objects.equals(projectId, entity.attributes().get("projectId"))
                || !Objects.equals(id, entity.attributes().get(key))) {
            throw new BusinessException("graph node name is already bound to another sequence/event: " + entity.name());
        }
    }

    public static boolean hasBinding(TimeseriesInstanceConfig instance) {
        return present(instance.getGraphId()) && present(instance.getDeviceName()) && present(instance.getAttributeName());
    }

    /**
     * 约束事件沿用 VIOLATED/RECOVERED；其他来源事件用处置状态作为 status。
     */
    private static String graphEventStatus(TimeseriesEvent event) {
        if (event.getRecoveredAt() != null) return "RECOVERED";
        if ("CONSTRAINT_CHECK".equals(event.getEventSource())) return "VIOLATED";
        String handleStatus = event.getHandleStatus();
        return handleStatus == null || handleStatus.isBlank() ? "UNHANDLED" : handleStatus;
    }

    private Object lock(String graphId, String deviceName) {
        return deviceLocks[Math.floorMod(Objects.hash(graphId, deviceName), deviceLocks.length)];
    }

    private static boolean present(String value) { return value != null && !value.isBlank(); }
    private record SequenceKey(String projectId, String sequenceId) {}
    private record DeviceKey(String graphId, String deviceName) {}
    private record Sample(String projectId, String sequenceId, String graphId, String deviceName,
                          String attributeName, String propertyIri, long time, Object value) {}
    private static final class SampleState {
        private long newestTime = Long.MIN_VALUE;
        private Sample sample;
        synchronized void accept(Sample value) {
            if (value.time() > newestTime) { newestTime = value.time(); sample = value; }
        }
        synchronized Sample pending() { return sample; }
        synchronized void complete(Sample sent) { if (sample == sent) sample = null; }
    }
}
