package com.sfkg.timeseries.service.impl;

import com.sfkg.timeseries.common.ApiResult;
import java.time.LocalDateTime;
import java.time.Instant;
import java.util.Comparator;
import java.util.Objects;
import com.sfkg.timeseries.common.ServiceTime;
import com.sfkg.timeseries.dto.HistoryDataQueryRequest;
import com.sfkg.timeseries.entity.TimeseriesDataPoint;
import com.sfkg.timeseries.service.TimeseriesDataService;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.springframework.beans.BeanUtils;
import org.springframework.stereotype.Service;

import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.EntityEnumNormalizer;
import com.sfkg.timeseries.common.EnumValues;
import com.sfkg.timeseries.auth.CurrentAuditUser;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.dto.EventQueryRequest;
import com.sfkg.timeseries.dto.EventSaveRequest;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.entity.TimeseriesRelation;
import com.sfkg.timeseries.mapper.TimeseriesEventMapper;
import com.sfkg.timeseries.service.TimeseriesEventService;
import com.sfkg.timeseries.vo.EventDetailVO;
import com.sfkg.timeseries.vo.EventListVO;

@Service
public class TimeseriesEventServiceImpl implements TimeseriesEventService {

    private static final Set<String> EVENT_TYPES = EnumValues.EVENT_TYPES;
    private static final Set<String> EVENT_LEVELS = EnumValues.EVENT_LEVELS;
    private static final Set<String> CONFIRM_STATUSES = EnumValues.CONFIRM_STATUSES;
    private static final Set<String> HANDLE_STATUSES = EnumValues.HANDLE_STATUSES;

    private final TimeseriesDataService dataService;
    private final TimeseriesEventMapper eventMapper;
    private final TimeseriesMemoryCache memoryCache;
    private final TimeseriesCacheManager cacheManager;

    public TimeseriesEventServiceImpl(
            TimeseriesEventMapper eventMapper,
            TimeseriesMemoryCache memoryCache,
            TimeseriesCacheManager cacheManager,
            TimeseriesDataService dataService) {
        this.dataService = dataService;
        this.eventMapper = eventMapper;
        this.memoryCache = memoryCache;
        this.cacheManager = cacheManager;
    }

    @Override
    public List<com.sfkg.timeseries.service.PointEvents.Result> eventsByPoints(
            com.sfkg.timeseries.dto.PointEventsRequest request) {
        cacheManager.ensureTableLoaded(CachedTable.EVENT);
        return com.sfkg.timeseries.service.PointEvents.match(request, memoryCache.listEvents(request.getProjectId()));
    }

    @Override
    public List<EventListVO> listEvents(EventQueryRequest request) {
        cacheManager.ensureTableLoaded(CachedTable.EVENT);
        List<TimeseriesEvent> source = request != null && request.getProjectId() != null
                && !request.getProjectId().isBlank()
                ? memoryCache.listEvents(request.getProjectId())
                : memoryCache.listEvents();
        return source.stream()
                .filter(entity -> matches(request, entity))
                .map(this::toListVO)
                .collect(Collectors.toList());
    }

    @Override
    public EventDetailVO getEventDetail(String eventId) {
        cacheManager.ensureTableLoaded(CachedTable.EVENT);
        return memoryCache.getEvent(eventId)
                .map(this::toDetailVO)
                .orElseThrow(() -> new BusinessException(ApiResult.ANALYSIS_MISSING, "事件不存在"));
    }

    @Override
    public EventDetailVO getEventDetail(String projectId, String eventId) {
        cacheManager.ensureTableLoaded(CachedTable.EVENT);
        return memoryCache.getEvent(projectId, eventId)
                .map(this::toDetailVO)
                .orElseThrow(() -> new BusinessException(ApiResult.ANALYSIS_MISSING, "事件不存在"));
    }

    @Override
    public String saveEvent(EventSaveRequest request) {
        if (request == null) {
            throw new BusinessException("event request must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setEventType(EnumValues.eventType(request.getEventType()));
        request.setEventSource(EnumValues.eventSource(request.getEventSource()));
        request.setEventLevel(EnumValues.eventLevel(request.getEventLevel()));
        request.setConfirmStatus(EnumValues.confirmStatus(request.getConfirmStatus()));
        request.setHandleStatus(EnumValues.handleStatus(request.getHandleStatus()));
        if (request.getEventName() == null || request.getEventName().isBlank()) {
            throw new BusinessException("eventName must not be empty");
        }
        if (request.getEventType() == null || request.getEventType().isBlank()) {
            throw new BusinessException("eventType must not be empty");
        }
        if (request.getEventLevel() == null || request.getEventLevel().isBlank()) {
            throw new BusinessException("eventLevel must not be empty");
        }
        validateEnum("eventType", request.getEventType(), EVENT_TYPES);
        validateEnum("eventLevel", request.getEventLevel(), EVENT_LEVELS);
        validateOptionalEnum("confirmStatus", request.getConfirmStatus(), CONFIRM_STATUSES);
        validateOptionalEnum("handleStatus", request.getHandleStatus(), HANDLE_STATUSES);
        validateEventRelations(request);
        cacheManager.ensureTableLoaded(CachedTable.EVENT);
        if (request.getEventId() == null || request.getEventId().isBlank()) {
            boolean duplicateName = memoryCache.listEvents(request.getProjectId()).stream()
                    .anyMatch(event -> request.getEventName().equalsIgnoreCase(event.getEventName()));
            if (duplicateName) {
                throw new BusinessException(ApiResult.ANALYSIS_CONFLICT, "事件名称已存在", "eventName already exists in project: " + request.getEventName());
            }
        }
        String eventId = request.getEventId() == null
                ? generateEventId(request.getEventType(), request.getEventName(), request.getEventTime())
                : request.getEventId();

        String user = CurrentAuditUser.username();
        TimeseriesEvent entity = memoryCache.computeEvent(
                request != null ? request.getProjectId() : null, eventId, existing -> {
            TimeseriesEvent e = existing != null ? existing : new TimeseriesEvent();
            if (request != null) {
                BeanUtils.copyProperties(request, e);
            }
            e.setEventId(eventId);
            e.setProjectId(request != null ? request.getProjectId() : (existing != null ? existing.getProjectId() : null));
            if (e.getEventTime() == null) {
                e.setEventTime(LocalDateTime.now());
            }
            // audit fields
            LocalDateTime now = LocalDateTime.now();
            if (existing == null) {
                e.setCreateTime(now);
                e.setCreateUser(user);
            } else {
                e.setCreateTime(e.getCreateTime() != null ? e.getCreateTime() : now);
                e.setCreateUser(e.getCreateUser());
            }
            e.setUpdateTime(now);
            e.setUpdateUser(user);
            return e;
        });

        eventMapper.insert(entity);
        return eventId;
    }

    @Override
    public String saveEventEntity(TimeseriesEvent entity) {
        if (entity == null) {
            return null;
        }
        EntityEnumNormalizer.normalize(entity);
        entity.setProjectId(ProjectIdValidator.require(entity.getProjectId()));
        cacheManager.ensureTableLoaded(CachedTable.EVENT);
        String eventId = entity.getEventId() != null
                ? entity.getEventId()
                : generateEventId(entity.getEventType(), entity.getEventName(), entity.getEventTime());

        TimeseriesEvent merged = memoryCache.computeEvent(entity.getProjectId(), eventId, existing -> {
            TimeseriesEvent e = existing != null ? existing : new TimeseriesEvent();
            BeanUtils.copyProperties(entity, e);
            e.setEventId(eventId);
            if (e.getEventTime() == null) {
                e.setEventTime(LocalDateTime.now());
            }
            LocalDateTime now = LocalDateTime.now();
            if (e.getCreateTime() == null) {
                e.setCreateTime(now);
            }
            e.setUpdateTime(now);
            // preserve createUser if existing, don't overwrite with null
            if (e.getCreateUser() == null && existing != null) {
                e.setCreateUser(existing.getCreateUser());
            }
            return e;
        });

        eventMapper.insert(merged);
        return eventId;
    }

    @Override
    public void validateEventRelations(EventSaveRequest request) {
        if (request == null) {
            throw new BusinessException("event request must not be null");
        }
        String projectId = ProjectIdValidator.require(request.getProjectId());
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        cacheManager.ensureTableLoaded(CachedTable.RELATION);
        if (request.getRelatedSequences() != null) {
            for (String sequenceId : request.getRelatedSequences()) {
                TimeseriesInstanceConfig instance = memoryCache.getInstanceBySequenceId(projectId, sequenceId);
                if (sequenceId == null || sequenceId.isBlank() || instance == null) {
                    throw new BusinessException(ApiResult.ANALYSIS_MISSING, "关联资源不存在或不属于当前项目", "event related sequence not found in project: " + sequenceId);
                }
            }
        }
        if (request.getRelatedRules() != null) {
            for (String ruleId : request.getRelatedRules()) {
                TimeseriesConstraint constraint = memoryCache.getConstraint(projectId, ruleId).orElse(null);
                TimeseriesRelation relation = memoryCache.getRelation(projectId, ruleId).orElse(null);
                if (ruleId == null || ruleId.isBlank() || (constraint == null && relation == null)) {
                    throw new BusinessException(ApiResult.ANALYSIS_MISSING, "关联资源不存在或不属于当前项目", "event related rule not found in project: " + ruleId);
                }
            }
        }
    }

    @Override
    public EventDetailVO enrichEventDetail(String eventId) {
        return getEventDetail(eventId);
    }

    @Override
    public void syncEventToGraph(String eventId) {
        // TODO: Restore graph synchronization here.
    }

    private String generateEventId(String eventType, String eventName, LocalDateTime eventTime) {
        // 可读前缀 + 事件发生时间的 yyMMddHHmmssSSS（前 6 位即 yymmdd），代替随机后缀
        String base = eventName != null && !eventName.isBlank() ? eventName : eventType;
        String cleaned = base == null ? ""
                : base.trim().toLowerCase()
                        .replaceAll("[^a-z0-9]+", "_")
                        .replaceAll("^_+|_+$", "");
        if (cleaned.isEmpty()) {
            cleaned = "event";
        }
        if (cleaned.length() > 24) {
            cleaned = cleaned.substring(0, 24);
        }
        LocalDateTime t = eventTime != null ? eventTime : LocalDateTime.now();
        String ts = t.format(DateTimeFormatter.ofPattern("yyMMddHHmmssSSS"));
        return cleaned + "_" + ts;
    }

    private EventListVO toListVO(TimeseriesEvent entity) {
        EventListVO vo = new EventListVO();
        BeanUtils.copyProperties(entity, vo);
        var window = evidenceWindow(entity);
        vo.setWindowStartMs(window == null ? null : window.startMs());
        vo.setWindowEndMs(window == null ? null : window.endMs());
        EntityEnumNormalizer.normalize(vo);
        return vo;
    }

    private EventDetailVO toDetailVO(TimeseriesEvent entity) {
        EntityEnumNormalizer.normalize(entity);
        EventDetailVO vo = new EventDetailVO();
        vo.setEventId(entity.getEventId());
        vo.setProjectId(entity.getProjectId());
        vo.setEventName(entity.getEventName());
        vo.setEventDescription(entity.getEventDescription());
        vo.setSemanticContext(buildSemanticContext(entity));
        return vo;
    }

    private Map<String, Object> buildSemanticContext(TimeseriesEvent entity) {
        Map<String, Object> context = new LinkedHashMap<>();
        context.put("eventType", entity.getEventType());
        context.put("eventSource", entity.getEventSource());
        context.put("eventLevel", entity.getEventLevel());
        context.put("eventTime", entity.getEventTime());
        context.put("relatedSequences", entity.getRelatedSequences());
        context.put("relatedRules", entity.getRelatedRules());
        context.put("confirmStatus", entity.getConfirmStatus());
        context.put("handleStatus", entity.getHandleStatus());
        context.put("diagnosisResult", entity.getDiagnosisResult());
        context.put("diagnosisBasis", entity.getDiagnosisBasis());
        context.put("disposalResult", entity.getDisposalResult());
        context.put("taskId", entity.getTaskId());
        context.put("recoveredAt", entity.getRecoveredAt());
        context.put("triggerBasis", entity.getTriggerBasis() != null ? entity.getTriggerBasis()
                : entity.getDiagnosisBasis() != null ? entity.getDiagnosisBasis()
                : entity.getEventDescription() != null ? entity.getEventDescription() : entity.getEventName());
        var window = evidenceWindow(entity);
        if (window != null) {
            context.put("windowStartMs", window.startMs());
            context.put("windowEndMs", window.endMs());
        }
        var ids = entity.getRelatedSequences();
        if (ids != null && !ids.isEmpty() && entity.getProjectId() != null && entity.getEventTime() != null) {
            var prior = memoryCache.listEvents(entity.getProjectId()).stream()
                    .filter(e -> !Objects.equals(e.getEventId(), entity.getEventId()))
                    .filter(e -> e.getEventTime() != null && e.getEventTime().isBefore(entity.getEventTime()))
                    .filter(e -> e.getRelatedSequences() != null && e.getRelatedSequences().stream().anyMatch(ids::contains))
                    .sorted(Comparator.comparing(TimeseriesEvent::getEventTime).reversed())
                    .map(this::toListVO).toList();
            context.put("relatedEvents", prior);
            if (window != null) addCurveEvidence(entity, window, context);
        }
        return context;
    }

    private record EvidenceWindow(long startMs, long endMs) {}

    private static EvidenceWindow evidenceWindow(TimeseriesEvent event) {
        Long start = event.getWindowStartMs();
        Long end = event.getWindowEndMs();
        if (start == null && event.getEventTime() != null
                && "CONSTRAINT_CHECK".equalsIgnoreCase(event.getEventSource())) {
            start = ServiceTime.toEpochMillis(event.getEventTime());
            // Until recovery only the trigger sample has a confirmed timestamp.
            end = event.getRecoveredAt() == null ? start : ServiceTime.toEpochMillis(event.getRecoveredAt());
        }
        if (start == null || end == null || end < start) return null;
        return new EvidenceWindow(start, end);
    }

    private void addCurveEvidence(TimeseriesEvent event, EvidenceWindow window, Map<String, Object> context) {
        if (event.getForecastTimesMs() != null) {
            context.put("curveEvidence", Map.of("source", "FORECAST", "timestampsMs",
                    event.getForecastTimesMs(), "values", event.getForecastValues()));
            return;
        }
        HistoryDataQueryRequest query = new HistoryDataQueryRequest();
        query.setProjectId(event.getProjectId());
        query.setSequenceIds(event.getRelatedSequences());
        query.setStartTime(LocalDateTime.ofInstant(Instant.ofEpochMilli(window.startMs()), ServiceTime.ZONE_ID));
        query.setEndTime(LocalDateTime.ofInstant(Instant.ofEpochMilli(window.endMs()), ServiceTime.ZONE_ID).plusNanos(1_000_000));
        try {
            List<TimeseriesDataPoint> points = dataService.queryHistoryData(query).getPoints();
            if (points != null) {
                points.forEach(EntityEnumNormalizer::normalize);
            }
            context.put("curveEvidence", Map.of("source", "HISTORY", "points", points == null ? List.of() : points));
        } catch (RuntimeException ex) {
            context.put("curveEvidence", Map.of("source", "HISTORY", "unavailable", true));
        }
    }

    private boolean matches(EventQueryRequest request, TimeseriesEvent entity) {
        if (request == null) {
            return true;
        }
        return equalsTextIfPresent(request.getEventId(), entity.getEventId())
                && equalsTextIfPresent(request.getEventType(), entity.getEventType())
                && equalsTextIfPresent(request.getProjectId(), entity.getProjectId())
                && equalsTextIfPresent(request.getEventSource(), entity.getEventSource())
                && equalsTextIfPresent(request.getEventLevel(), entity.getEventLevel())
                && equalsTextIfPresent(request.getConfirmStatus(), entity.getConfirmStatus())
                && equalsTextIfPresent(request.getHandleStatus(), entity.getHandleStatus())
                && hasRelatedSequence(request, entity)
                && afterOrEqual(request.getStartTime(), entity.getEventTime())
                && beforeOrEqual(request.getEndTime(), entity.getEventTime());
    }

    private boolean hasRelatedSequence(EventQueryRequest request, TimeseriesEvent entity) {
        if (request.getRelatedSequences() == null || request.getRelatedSequences().isEmpty()) {
            return true;
        }
        return entity.getRelatedSequences() != null
                && request.getRelatedSequences().stream().anyMatch(entity.getRelatedSequences()::contains);
    }

    private boolean equalsTextIfPresent(String expected, String actual) {
        return expected == null || (actual != null && expected.equalsIgnoreCase(actual));
    }

    private boolean afterOrEqual(LocalDateTime startTime, LocalDateTime actual) {
        return startTime == null || (actual != null && !actual.isBefore(startTime));
    }

    private boolean beforeOrEqual(LocalDateTime endTime, LocalDateTime actual) {
        return endTime == null || (actual != null && !actual.isAfter(endTime));
    }

    private void validateEnum(String field, String value, Set<String> supported) {
        if (value == null || !supported.contains(EnumValues.upper(value))) {
            throw new BusinessException("unsupported " + field + ": " + value + ", expected " + supported);
        }
    }

    private void validateOptionalEnum(String field, String value, Set<String> supported) {
        if (value != null && !value.isBlank()) {
            validateEnum(field, value, supported);
        }
    }
}
