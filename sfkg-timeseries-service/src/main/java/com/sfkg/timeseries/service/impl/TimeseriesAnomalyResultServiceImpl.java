package com.sfkg.timeseries.service.impl;

import com.sfkg.timeseries.common.ApiResult;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.client.AnomalyGrpcClient;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.EntityEnumNormalizer;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.dto.AnomalyResultQueryRequest;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.mapper.TimeseriesEventMapper;
import com.sfkg.timeseries.service.TimeseriesAnomalyResultService;
import com.sfkg.timeseries.vo.AnomalyResultVO;

@Service
public class TimeseriesAnomalyResultServiceImpl implements TimeseriesAnomalyResultService {

    private static final Logger LOGGER = LoggerFactory.getLogger(TimeseriesAnomalyResultServiceImpl.class);

    private final TimeseriesEventMapper eventMapper;
    private final TimeseriesMemoryCache memoryCache;
    private final AnomalyGrpcClient anomalyGrpcClient;
    private final TimeseriesCacheManager cacheManager;

    /**
     * 跨轮去重索引：key = project|taskId|排序后的 sequenceIds|eventTime → 首次创建的 eventId。
     * P 端每轮都会重新报同一批命中的点，这里只允许首次那一轮落库/投影。
     */
    private final ConcurrentHashMap<String, String> eventKeyIndex = new ConcurrentHashMap<>();
    private volatile boolean eventIndexSeeded;
    private final Object eventIndexLock = new Object();

    public TimeseriesAnomalyResultServiceImpl(
            TimeseriesEventMapper eventMapper,
            TimeseriesMemoryCache memoryCache,
            AnomalyGrpcClient anomalyGrpcClient,
            TimeseriesCacheManager cacheManager) {
        this.eventMapper = eventMapper;
        this.memoryCache = memoryCache;
        this.anomalyGrpcClient = anomalyGrpcClient;
        this.cacheManager = cacheManager;
    }

    @Override
    public AnomalyResultVO queryAnomalyResults(AnomalyResultQueryRequest request) {
        validateQuery(request);
        AnomalyResultVO result = anomalyGrpcClient.queryAnomalyResult(request);
        EntityEnumNormalizer.normalize(result);
        return result;
    }

    @Override
    public AnomalyResultVO handleAnomalyResult(Object rawResult) {
        return new AnomalyResultVO();
    }

    @Override
    public boolean isDuplicateEvent(AnomalyResultVO result) {
        if (result == null) {
            return false;
        }
        seedEventIndex();
        List<String> seqIds = result.getSequenceIds() != null && !result.getSequenceIds().isEmpty()
                ? result.getSequenceIds()
                : (result.getSequenceId() != null ? List.of(result.getSequenceId()) : List.of());
        String key = dedupKey(result.getProjectId(), result.getTaskId(), seqIds, result.getEventTime());
        if (key == null) {
            return false;
        }
        String existingEventId = eventKeyIndex.get(key);
        if (existingEventId == null) {
            return false;
        }
        // 事件可能已被 clear_data / 手工清理掉：索引回退成"不存在"，允许重新创建
        if (memoryCache.getEvent(result.getProjectId(), existingEventId).isPresent()) {
            return true;
        }
        eventKeyIndex.remove(key, existingEventId);
        LOGGER.info("anomaly event dedup key dropped (event no longer exists): key={} eventId={}",
                key, existingEventId);
        return false;
    }

    /**
     * 跨轮去重 key：project + taskId + 排序后的 sequenceIds + eventTime。
     * taskId / eventTime 缺失时不参与去重（返回 null）。
     */
    private String dedupKey(String projectId, String taskId, List<String> sequenceIds,
            LocalDateTime eventTime) {
        if (taskId == null || eventTime == null) {
            return null;
        }
        String seqs = sequenceIds == null ? "" : sequenceIds.stream()
                .filter(seq -> seq != null && !seq.isBlank())
                .sorted()
                .collect(Collectors.joining(","));
        return projectId + "|" + taskId + "|" + seqs + "|" + eventTime;
    }

    private void seedEventIndex() {
        if (eventIndexSeeded) {
            return;
        }
        synchronized (eventIndexLock) {
            if (eventIndexSeeded) {
                return;
            }
            try {
                cacheManager.ensureTableLoaded(CachedTable.EVENT);
                for (TimeseriesEvent existing : memoryCache.listEvents()) {
                    String key = dedupKey(existing.getProjectId(), existing.getTaskId(),
                            existing.getRelatedSequences(), existing.getEventTime());
                    if (key != null) {
                        eventKeyIndex.putIfAbsent(key, existing.getEventId());
                    }
                }
                LOGGER.info("anomaly event dedup index seeded: {} keys", eventKeyIndex.size());
            } catch (RuntimeException ex) {
                LOGGER.warn("anomaly event dedup index seed failed: {}", ex.getMessage());
            }
            eventIndexSeeded = true;
        }
    }

    @Override
    public String createAnomalyEvent(AnomalyResultVO result) {
        String source = result != null && result.getSource() != null ? result.getSource() : "ANOMALY";
        List<String> seqIds = result != null && result.getSequenceIds() != null
                ? result.getSequenceIds()
                : (result != null && result.getSequenceId() != null
                    ? List.of(result.getSequenceId())
                    : List.of());
        String seq = seqIds.isEmpty() ? "UNKNOWN" : String.join("_", seqIds);
        String ts = java.time.LocalDateTime.now()
                .format(java.time.format.DateTimeFormatter.ofPattern("yyMMddHHmmssSSS"));
        String eventId = "EVT_" + source + "_" + seq + "_" + ts;
        TimeseriesEvent event = new TimeseriesEvent();
        event.setProjectId(result != null ? result.getProjectId() : null);
        event.setEventId(eventId);
        event.setEventName(source + " event on " + seq);
        event.setEventType(stripAnomalyPrefix(result == null ? null : result.getEventType(),
                "ANOMALY"));
        event.setEventSource(result != null && result.getSource() != null
                ? result.getSource() : "ANOMALY_DETECTION");
        event.setTaskId(result != null ? result.getTaskId() : null);
        event.setEventLevel(stripSeverityPrefix(result == null ? null : result.getAnomalyLevel()));
        event.setRelatedSequences(seqIds);
        if (result != null) {
            event.setTriggerBasis(result.getTriggerBasis());
            event.setWindowStartMs(result.getWindowStartMs());
            event.setWindowEndMs(result.getWindowEndMs());
            if (result.getForecastTimesMs() != null) {
                event.setForecastTimesMs(result.getForecastTimesMs());
                event.setForecastValues(result.getValues());
            }
        }
        event.setRelatedRules(result != null ? result.getConstraintIds() : null);
        event.setRuleSetId(result != null ? result.getRuleSetId() : null);
        event.setRuleInstanceId(result != null ? result.getRuleInstanceId() : null);
        event.setEventTime(result != null && result.getEventTime() != null
                ? result.getEventTime() : LocalDateTime.now());
        event.setEventDescription(result != null
                ? buildAnomalyDescription(result) : null);
        event.setConfirmStatus("PENDING");
        event.setHandleStatus("UNHANDLED");
        EntityEnumNormalizer.normalize(event);
        // audit fields
        LocalDateTime now = LocalDateTime.now();
        event.setCreateTime(now);
        event.setUpdateTime(now);

        // 跨轮去重：同一 task + 序列 + 事件时间只允许首次那一轮落库/投影
        seedEventIndex();
        String dedupKey = dedupKey(event.getProjectId(), event.getTaskId(),
                event.getRelatedSequences(), event.getEventTime());
        if (dedupKey != null) {
            String existingEventId = eventKeyIndex.putIfAbsent(dedupKey, eventId);
            if (existingEventId != null) {
                // 索引里还有旧记录，但事件已被清理 → 视为可重新创建
                if (memoryCache.getEvent(event.getProjectId(), existingEventId).isPresent()) {
                    LOGGER.info("duplicate anomaly event skipped by dedup: taskId={} seqs={} eventTime={} existing={}",
                            event.getTaskId(), event.getRelatedSequences(), event.getEventTime(), existingEventId);
                    return existingEventId;
                }
                eventKeyIndex.put(dedupKey, eventId);
            }
        }

        // idempotent: skip if event already exists
        memoryCache.computeEvent(event.getProjectId(), eventId, existing -> {
            if (existing != null) {
                LOGGER.info("anomaly event already exists, skip: eventId={}", eventId);
                return existing;
            }
            eventMapper.insert(event);
            return event;
        });
        return eventId;
    }

    private String stripSeverityPrefix(String raw) {
        if (raw == null) return null;
        return raw.startsWith("SEVERITY_") ? raw.substring("SEVERITY_".length()) : raw;
    }

    private String stripAnomalyPrefix(String raw, String fallback) {
        if (raw == null) return fallback;
        if (raw.startsWith("ANOMALY_EVENT_TYPE_")) return raw.substring("ANOMALY_EVENT_TYPE_".length());
        return raw;
    }

    private String buildAnomalyDescription(AnomalyResultVO result) {
        StringBuilder sb = new StringBuilder();
        sb.append("Anomaly detected");
        if (result.getSequenceIds() != null && !result.getSequenceIds().isEmpty()) {
            sb.append(" on sequences ").append(String.join(", ", result.getSequenceIds()));
        } else if (result.getSequenceId() != null) {
            sb.append(" on sequence ").append(result.getSequenceId());
        }
        if (result.getAnomalyLevel() != null) {
            sb.append(" with severity ").append(stripSeverityPrefix(result.getAnomalyLevel()));
        }
        if (result.getValues() != null && !result.getValues().isEmpty()) {
            var values = result.getValues();
            sb.append(", values: ").append(values.subList(0, Math.min(5, values.size())));
        }
        if (result.getConstraintIds() != null && !result.getConstraintIds().isEmpty()) {
            sb.append(", triggered constraints: ").append(String.join(", ", result.getConstraintIds()));
        }
        return sb.toString();
    }

    private void validateQuery(AnomalyResultQueryRequest request) {
        if (request == null) {
            throw new BusinessException("anomaly result query must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        if (request.getTaskId() == null || request.getTaskId().isBlank()
                || request.getSequenceId() == null || request.getSequenceId().isBlank()) {
            throw new BusinessException("anomaly result query requires taskId and sequenceId");
        }
        if (request.getStartTime() != null && request.getEndTime() != null
                && request.getStartTime().isAfter(request.getEndTime())) {
            throw new BusinessException("anomaly result query startTime must be before endTime");
        }
        if (request.getEventLevel() != null && !request.getEventLevel().isBlank()
                && !Set.of("LOW", "MEDIUM", "HIGH", "CRITICAL").contains(request.getEventLevel().toUpperCase())) {
            throw new BusinessException("unsupported eventLevel: " + request.getEventLevel());
        }
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        if (memoryCache.getAnomalyTask(request.getProjectId(), request.getTaskId()).isEmpty()
                || memoryCache.getInstanceBySequenceId(request.getProjectId(), request.getSequenceId()) == null) {
            throw new BusinessException(ApiResult.ANALYSIS_MISSING, "任务或测点不存在或不属于当前项目", "anomaly result query taskId or sequenceId does not belong to project");
        }
    }
}
