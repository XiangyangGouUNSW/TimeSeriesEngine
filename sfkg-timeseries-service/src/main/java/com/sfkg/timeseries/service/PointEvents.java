package com.sfkg.timeseries.service;

import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.dto.PointEventsRequest;
import com.sfkg.timeseries.dto.PointEventsRequest.Point;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import java.time.LocalDateTime;
import java.util.*;

public final class PointEvents {
    private PointEvents() {}

    public record Match(String eventId, String eventName, String eventSource, String eventLevel,
                        LocalDateTime eventTime, LocalDateTime recoveredAt, String matchType) {}
    public record Result(String sequenceId, LocalDateTime timestamp, List<Match> events) {}

    public static List<Result> match(PointEventsRequest request, Collection<TimeseriesEvent> events) {
        String project = ProjectIdValidator.require(request.getProjectId());
        List<Point> points = request.getPoints();
        if (points == null) points = List.of(new Point(request.getSequenceId(),request.getTimestamp()));
        else if (points.isEmpty() || request.getSequenceId()!=null || request.getTimestamp()!=null)
            throw new BusinessException("Specify either one sequenceId and timestamp or a non-empty points array");

        // Index only the requested samples, never generate points from an evidence window.
        var index = new LinkedHashMap<String,NavigableMap<LocalDateTime,List<Match>>>();
        for (Point p : points) {
            if (p == null || p.sequenceId()==null || p.sequenceId().isBlank() || p.timestamp()==null)
                throw new BusinessException("Each point requires sequenceId and timestamp");
            index.computeIfAbsent(p.sequenceId(), k -> new TreeMap<>())
                    .computeIfAbsent(p.timestamp(), k -> new ArrayList<>());
        }
        for (var event : events) {
            var start = event.getEventTime();
            if (!project.equals(event.getProjectId()) || !"ANOMALY".equals(event.getEventType())
                    || start == null || event.getRelatedSequences()==null) continue;
            boolean interval = "CONSTRAINT_CHECK".equals(event.getEventSource())
                    && event.getRuleInstanceId()!=null && !event.getRuleInstanceId().isBlank();
            var end = event.getRecoveredAt();
            var match = new Match(event.getEventId(),event.getEventName(),event.getEventSource(),
                    event.getEventLevel(),start,end,interval ? "VIOLATION_INTERVAL" : "EVENT_TIME");
            for (String id : new HashSet<>(event.getRelatedSequences())) {
                var times = index.get(id);
                if (times == null) continue;
                if (!interval) {
                    var hits = times.get(start);
                    if (hits != null) hits.add(match);
                } else if (end == null || end.isAfter(start)) {
                    var range = end == null ? times.tailMap(start,true) : times.subMap(start,true,end,false);
                    range.values().forEach(hits -> hits.add(match));
                }
            }
        }
        var result = new ArrayList<Result>();
        index.forEach((id,times) -> times.forEach((time,hits) -> {
            if (!hits.isEmpty()) result.add(new Result(id,time,hits));
        }));
        return result;
    }
}
