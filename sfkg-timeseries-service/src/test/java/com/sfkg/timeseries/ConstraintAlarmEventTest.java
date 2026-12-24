package com.sfkg.timeseries;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.*;

import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.grpc.ConstraintResultMessage;
import com.sfkg.timeseries.grpc.ConstraintTransition;
import com.sfkg.timeseries.grpc.SyncResponse;
import com.sfkg.timeseries.grpc.server.ConstraintResultReceiverGrpcService;
import com.sfkg.timeseries.mapper.TimeseriesConstraintResultMapper;
import com.sfkg.timeseries.mapper.TimeseriesEventMapper;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class ConstraintAlarmEventTest {
    @Test
    void persistsAlarmLevelAndConditionAndKeepsThemOnRecovery() {
        var events = mock(TimeseriesEventMapper.class);
        var receiver = new ConstraintResultReceiverGrpcService(
                mock(TimeseriesConstraintResultMapper.class), events,
                new TimeseriesMemoryCache(), mock(TimeseriesCacheManager.class));
        var request = ConstraintResultMessage.newBuilder().setProjectId("pump")
                .setCheckTimeMs(40_000).addSequenceIds("temperature").addViolatedConstraintIds("A");
        var transition = ConstraintTransition.newBuilder().setIncidentId("alarm")
                .setTransitionId("alarm-violated").setRuleSetId("rule").setRuleInstanceId("device")
                .setStatus(ConstraintTransition.Status.VIOLATED)
                .setEventLevel("HIGH").setCondition("满负荷");
        var response = new StreamObserver<SyncResponse>() {
            public void onNext(SyncResponse result) {}
            public void onError(Throwable error) { throw new AssertionError(error); }
            public void onCompleted() {}
        };
        receiver.receiveConstraintResult(request.setTransition(transition).build(), response);
        receiver.receiveConstraintResult(request.clearViolatedConstraintIds().setCheckTimeMs(110_000)
                .setTransition(transition.setTransitionId("alarm-recovered")
                .setStatus(ConstraintTransition.Status.RECOVERED)
                .setEventLevel("LOW").clearCondition()).build(), response);
        var raised = ArgumentCaptor.forClass(TimeseriesEvent.class);
        var recovered = ArgumentCaptor.forClass(TimeseriesEvent.class);
        verify(events).insert(raised.capture());
        verify(events).updateLocal(recovered.capture());
        assertEquals("HIGH", raised.getValue().getEventLevel());
        assertEquals("violated constraints [A] on sequences [temperature]\n工况说明：满负荷",
                raised.getValue().getEventDescription());
        assertEquals("HIGH", recovered.getValue().getEventLevel());
        assertEquals(raised.getValue().getEventDescription(), recovered.getValue().getEventDescription());
        assertNotNull(recovered.getValue().getRecoveredAt());
    }
}
