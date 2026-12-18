package com.sfkg.timeseries;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.ServiceTime;
import com.sfkg.timeseries.dto.AnomalyTaskSaveRequest;
import com.sfkg.timeseries.dto.ForecastTaskSaveRequest;
import com.sfkg.timeseries.dto.HistoryDataQueryRequest;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.grpc.AnomalyResultMessage;
import com.sfkg.timeseries.grpc.AnomalySource;
import com.sfkg.timeseries.grpc.TimeRange;
import com.sfkg.timeseries.grpc.server.AnomalyResultReceiverGrpcService;
import com.sfkg.timeseries.mapper.TimeseriesAnomalyResultMapper;
import com.sfkg.timeseries.mapper.TimeseriesEventMapper;
import com.sfkg.timeseries.service.TimeseriesDataService;
import com.sfkg.timeseries.service.impl.*;
import com.sfkg.timeseries.vo.HistoryDataVO;
import io.grpc.stub.StreamObserver;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class TaskWindowTests {
    final TimeseriesMemoryCache cache = new TimeseriesMemoryCache();
    final TimeseriesCacheManager manager = mock(TimeseriesCacheManager.class);
    final TimeseriesEventMapper mapper = mock(TimeseriesEventMapper.class);
    final TimeseriesDataService data = mock(TimeseriesDataService.class);
    final TimeseriesEventServiceImpl events = new TimeseriesEventServiceImpl(mapper, cache, manager, data);

    @Test
    void validateScheduleAndRange() {
        var instance = new TimeseriesInstanceConfig();
        instance.setProjectId("p");
        instance.setSequenceId("s");
        instance.setCategoryId("c");
        cache.putInstanceConfig(instance);
        var forecast = new TimeseriesForecastTaskServiceImpl(null, cache, manager, null);
        var f = new ForecastTaskSaveRequest();
        f.setProjectId("p");
        f.setForecastObjects(List.of("s"));
        f.setModelKey("DLinear");
        forecast.validateForecastObjects(f);
        f.setRunIntervalSeconds(0L);
        assertThrows(BusinessException.class, () -> forecast.validateForecastObjects(f));
        var anomaly = new TimeseriesAnomalyTaskServiceImpl(null, cache, manager, null);
        var a = new AnomalyTaskSaveRequest();
        a.setProjectId("p");
        a.setSequenceIds(List.of("s"));
        a.setRunIntervalSeconds(30L);
        a.setHistoryStartTime(LocalDateTime.of(2026, 1, 1, 0, 0));
        assertThrows(BusinessException.class, () -> anomaly.validateDetectObjects(a));
        a.setHistoryEndTime(a.getHistoryStartTime());
        assertThrows(BusinessException.class, () -> anomaly.validateDetectObjects(a));
        a.setHistoryEndTime(a.getHistoryStartTime().plusDays(1));
        anomaly.validateDetectObjects(a);
    }

    private Map<String, Object> receive(boolean forecast) {
        var result = new TimeseriesAnomalyResultServiceImpl(mapper, cache, null, manager);
        var receiver = new AnomalyResultReceiverGrpcService(mock(TimeseriesAnomalyResultMapper.class),
                null, mapper, cache, manager, result);
        var msg = AnomalyResultMessage.newBuilder().setProjectId("p").setTaskId("task")
                .addSequenceIds("s").setEventTimeMs(2000).setTriggerBasis("basis")
                .setDetectionWindow(TimeRange.newBuilder().setStartTimeMs(1000).setEndTimeMs(3000))
                .setSource(forecast ? AnomalySource.ANOMALY_SOURCE_FORECAST
                        : AnomalySource.ANOMALY_SOURCE_MODEL_ANOMALY_DETECTION);
        if (forecast) msg.addForecastTimesMs(1000).addForecastTimesMs(3000).addValues(1).addValues(3);
        receiver.receiveAnomalyResult(msg.build(), mock(StreamObserver.class));
        var captured = ArgumentCaptor.forClass(TimeseriesEvent.class);
        verify(mapper).insert(captured.capture());
        return events.getEventDetail("p", captured.getValue().getEventId()).getSemanticContext();
    }

    @Test
    void historyIsScopedAndIncludesLastPoint() {
        for (String id : List.of("prior", "later", "other", "unrelated")) {
            var e = new TimeseriesEvent();
            e.setProjectId(id.equals("other") ? "q" : "p");
            e.setEventId(id);
            e.setRelatedSequences(List.of(id.equals("unrelated") ? "x" : "s"));
            e.setEventTime(LocalDateTime.of(1970, 1, 1, 0, 0, id.equals("later") ? 3 : 1));
            cache.putEvent(e);
        }
        when(data.queryHistoryData(any())).thenReturn(new HistoryDataVO());
        var context = receive(false);
        assertEquals("basis", context.get("triggerBasis"));
        assertEquals(1, ((List<?>) context.get("relatedEvents")).size());
        var query = ArgumentCaptor.forClass(HistoryDataQueryRequest.class);
        verify(data).queryHistoryData(query.capture());
        assertEquals("p", query.getValue().getProjectId());
        assertEquals(1000L, ServiceTime.toEpochMillis(query.getValue().getStartTime()));
        assertEquals(3001L, ServiceTime.toEpochMillis(query.getValue().getEndTime()));
    }

    @Test
    void constraintEvidenceUsesOnlyKnownTimes() {
        var event = new TimeseriesEvent();
        event.setProjectId("p");
        event.setEventId("c");
        event.setEventSource("CONSTRAINT_CHECK");
        event.setEventName("constraint violated: rule-1");
        event.setEventTime(LocalDateTime.of(1970, 1, 1, 0, 0, 1));
        event.setRelatedSequences(List.of("s"));
        cache.putEvent(event);
        when(data.queryHistoryData(any())).thenThrow(new IllegalStateException("unavailable"));
        var ctx = events.getEventDetail("p", "c").getSemanticContext();
        assertEquals(event.getEventName(), ctx.get("triggerBasis"));
        assertEquals(1000L, ctx.get("windowEndMs"));
        assertEquals(true, ((Map<?, ?>) ctx.get("curveEvidence")).get("unavailable"));
        event.setRecoveredAt(event.getEventTime().plusSeconds(5));
        cache.putEvent(event);
        assertEquals(6000L, events.getEventDetail("p", "c").getSemanticContext().get("windowEndMs"));
    }

    @Test
    void forecastUsesOriginalPrediction() {
        var curve = (Map<?, ?>) receive(true).get("curveEvidence");
        assertEquals(List.of(1.0, 3.0), curve.get("values"));
        verifyNoInteractions(data);
    }
}
