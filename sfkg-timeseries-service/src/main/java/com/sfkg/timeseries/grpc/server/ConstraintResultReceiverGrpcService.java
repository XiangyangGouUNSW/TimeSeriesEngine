package com.sfkg.timeseries.grpc.server;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.nio.charset.StandardCharsets;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesConstraintResult;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.grpc.ConstraintResultMessage;
import com.sfkg.timeseries.grpc.ConstraintTransition;
import com.sfkg.timeseries.grpc.SyncResponse;
import com.sfkg.timeseries.grpc.TimeseriesConstraintResultReceiverServiceGrpc;
import com.sfkg.timeseries.mapper.TimeseriesConstraintResultMapper;
import com.sfkg.timeseries.mapper.TimeseriesEventMapper;

import io.grpc.stub.StreamObserver;
import io.grpc.Status;

@Component
public class ConstraintResultReceiverGrpcService
        extends TimeseriesConstraintResultReceiverServiceGrpc.TimeseriesConstraintResultReceiverServiceImplBase {

    private static final Logger LOG = LoggerFactory.getLogger(ConstraintResultReceiverGrpcService.class);

    private final TimeseriesConstraintResultMapper resultMapper;
    private final TimeseriesEventMapper eventMapper;
    private final TimeseriesMemoryCache memoryCache;
    private final TimeseriesCacheManager cacheManager;

    public ConstraintResultReceiverGrpcService(
            TimeseriesConstraintResultMapper resultMapper,
            TimeseriesEventMapper eventMapper,
            TimeseriesMemoryCache memoryCache,
            TimeseriesCacheManager cacheManager) {
        this.resultMapper = resultMapper;
        this.eventMapper = eventMapper;
        this.memoryCache = memoryCache;
        this.cacheManager = cacheManager;
    }

    @Override
    public synchronized void receiveConstraintResult(ConstraintResultMessage request,
                                        StreamObserver<SyncResponse> responseObserver) {
        try {
            LOG.info("gRPC receiveConstraintResult: violatedIds={}, seqs={}, time={}",
                    request.getViolatedConstraintIdsList(), request.getSequenceIdsList(),
                    request.getCheckTimeMs());

            validateConstraintResult(request);
            List<String> originalIds = mapToOriginalConstraintIds(
                    request.getProjectId(), request.getViolatedConstraintIdsList());
            TimeseriesConstraintResult entity = toEntity(request, originalIds);
            resultMapper.insert(entity);

            if (request.hasTransition()) {
                applyTransition(entity, request.getTransition());
            } else if (!originalIds.isEmpty()) {
                String cids = String.join("_", originalIds);
                cacheManager.ensureTableLoaded(CachedTable.EVENT);
                String ts = java.time.LocalDateTime.now()
                        .format(java.time.format.DateTimeFormatter.ofPattern("yyMMddHHmmssSSS"));
                String eventId = "EVT_CONSTRAINT_" + cids + "_" + ts;
                memoryCache.computeEvent(entity.getProjectId(), eventId, existing -> {
                    if (existing != null) {
                        LOG.info("constraint event already exists, skip: eventId={}", eventId);
                        return existing;
                    }
                    TimeseriesEvent event = new TimeseriesEvent();
                    event.setProjectId(entity.getProjectId());
                    event.setEventId(eventId);
                    event.setEventName("constraint violated: " + cids);
                    event.setEventType("ANOMALY");
                    event.setEventSource("CONSTRAINT_CHECK");
                    event.setEventLevel("MEDIUM");
                    event.setEventTime(entity.getCheckTime());
                    event.setRelatedSequences(entity.getSequenceIds());
                    event.setRelatedRules(originalIds);
                    event.setEventDescription(
                            "violated constraints " + originalIds
                            + " on sequences " + entity.getSequenceIds());
                    event.setConfirmStatus("PENDING");
                    event.setHandleStatus("UNHANDLED");
                    LocalDateTime now = LocalDateTime.now();
                    event.setCreateTime(now);
                    event.setUpdateTime(now);
                    eventMapper.insert(event);
                    return event;
                });
                LOG.info("constraint violation event created: eventId={}", eventId);
            }

            responseObserver.onNext(SyncResponse.newBuilder().setSuccess(true).build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException | BusinessException e) {
            LOG.warn("gRPC receiveConstraintResult rejected invalid input: {}", e.getMessage());
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            LOG.error("gRPC receiveConstraintResult failed", e);
            responseObserver.onError(e);
        }
    }

    private void applyTransition(TimeseriesConstraintResult result, ConstraintTransition transition) {
        String eventId = "EVT_CONSTRAINT_" + transition.getIncidentId();
        cacheManager.ensureTableLoaded(CachedTable.EVENT);
        memoryCache.computeEvent(result.getProjectId(), eventId, existing -> {
            if (transition.getStatus() == ConstraintTransition.Status.RECOVERED) {
                if (existing != null && existing.getRecoveredAt() == null) {
                    TimeseriesEvent updated = new TimeseriesEvent();
                    org.springframework.beans.BeanUtils.copyProperties(existing, updated);
                    updated.setRecoveredAt(result.getCheckTime());
                    updated.setUpdateTime(LocalDateTime.now());
                    eventMapper.updateLocal(updated);
                    return updated;
                }
                return existing;
            }
            if (existing != null) {
                return existing;
            }
            TimeseriesEvent event = new TimeseriesEvent();
            event.setProjectId(result.getProjectId());
            event.setEventId(eventId);
            event.setEventName("constraint violated: " + transition.getRuleSetId());
            event.setEventType("ANOMALY");
            event.setEventSource("CONSTRAINT_CHECK");
            event.setEventLevel(transition.getEventLevel().isBlank() ? "MEDIUM" : transition.getEventLevel());
            String description = "violated constraints " + result.getViolatedConstraintIds()
                    + " on sequences " + result.getSequenceIds();
            if (!transition.getCondition().isBlank()) description += "\n工况说明：" + transition.getCondition();
            event.setEventDescription(description);
            event.setEventTime(result.getCheckTime());
            event.setRelatedRules(result.getViolatedConstraintIds());
            event.setRelatedSequences(result.getSequenceIds());
            event.setRuleSetId(transition.getRuleSetId());
            event.setRuleInstanceId(transition.getRuleInstanceId());
            event.setConfirmStatus("PENDING");
            event.setHandleStatus("UNHANDLED");
            LocalDateTime now = LocalDateTime.now();
            event.setCreateTime(now);
            event.setUpdateTime(now);
            eventMapper.insert(event);
            return event;
        });
    }

    private TimeseriesConstraintResult toEntity(ConstraintResultMessage msg, List<String> originalIds) {
        TimeseriesConstraintResult entity = new TimeseriesConstraintResult();
        entity.setProjectId(emptyToNull(msg.getProjectId()));
        String key = emptyToNull(msg.getProjectId()) + "|" + msg.getCheckTimeMs() + "|"
                + canonicalIds(originalIds) + "|" + canonicalIds(msg.getSequenceIdsList());
        entity.setResultId("CR_" + UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)));
        if (msg.hasTransition()) {
            ConstraintTransition transition = msg.getTransition();
            entity.setTransitionId(transition.getTransitionId());
            entity.setIncidentId(transition.getIncidentId());
            entity.setRuleSetId(transition.getRuleSetId());
            entity.setRuleInstanceId(transition.getRuleInstanceId());
            entity.setTransitionStatus(transition.getStatus().name());
            entity.setResultId("CR_" + UUID.nameUUIDFromBytes(
                    (msg.getProjectId() + "|" + transition.getTransitionId()).getBytes(StandardCharsets.UTF_8)));
        }
        entity.setCheckTime(msg.getCheckTimeMs() > 0
                ? LocalDateTime.ofInstant(Instant.ofEpochMilli(msg.getCheckTimeMs()), com.sfkg.timeseries.common.ServiceTime.ZONE_ID)
                : LocalDateTime.now());
        entity.setViolatedConstraintIds(originalIds);
        entity.setSequenceIds(msg.getSequenceIdsCount() > 0
                ? List.copyOf(msg.getSequenceIdsList()) : null);
        entity.setReceivedTime(LocalDateTime.now());
        return entity;
    }

    private List<String> mapToOriginalConstraintIds(String projectId, List<String> expandedIds) {
        if (expandedIds == null || expandedIds.isEmpty()) {
            return List.of();
        }
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        List<String> originals = memoryCache.listConstraints().stream()
                .filter(c -> java.util.Objects.equals(projectId, c.getProjectId()))
                .map(TimeseriesConstraint::getConstraintId)
                .filter(id -> id != null && !id.isBlank())
                .distinct()
                .sorted(Comparator.comparingInt(String::length).reversed())
                .collect(Collectors.toList());
        List<String> result = new ArrayList<>(expandedIds.size());
        for (String expanded : expandedIds) {
            String mapped = expanded;
            for (String original : originals) {
                if (expanded.startsWith(original + "_")) {
                    mapped = original;
                    break;
                }
            }
            result.add(mapped);
        }
        return result;
    }

    private String emptyToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private String canonicalIds(List<String> values) {
        return values.stream()
                .sorted()
                .map(value -> value.length() + ":" + value)
                .collect(Collectors.joining("|"));
    }

    private void validateConstraintResult(ConstraintResultMessage request) {
        ProjectIdValidator.require(request.getProjectId());
        if (request.getCheckTimeMs() <= 0) {
            throw new IllegalArgumentException("constraint result checkTimeMs must be positive");
        }
        if (request.hasTransition()) {
            ConstraintTransition transition = request.getTransition();
            boolean violated = transition.getStatus() == ConstraintTransition.Status.VIOLATED;
            boolean recovered = transition.getStatus() == ConstraintTransition.Status.RECOVERED;
            if (transition.getIncidentId().isBlank() || transition.getTransitionId().isBlank()
                    || (!violated && !recovered)
                    || violated != (request.getViolatedConstraintIdsCount() > 0)) {
                throw new IllegalArgumentException("invalid constraint transition");
            }
        }
    }
}
