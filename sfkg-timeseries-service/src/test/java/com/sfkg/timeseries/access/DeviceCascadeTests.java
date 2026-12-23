package com.sfkg.timeseries.access;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.sfkg.timeseries.cache.*;
import com.sfkg.timeseries.client.*;
import com.sfkg.timeseries.config.*;
import com.sfkg.timeseries.dto.SyncResult;
import com.sfkg.timeseries.entity.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class DeviceCascadeTests {
    @Test void retryPreservesOtherProjectsAndRemovesSharedTask() {
        var catalog = mock(AccessCatalog.class);
        when(catalog.get("p","device","d")).thenReturn(JsonNodeFactory.instance.objectNode());
        var cache = new TimeseriesMemoryCache();
        var one = new TimeseriesInstanceConfig();
        one.setProjectId("p"); one.setSequenceId("s"); one.setDeviceInstanceId("d");
        var two = new TimeseriesInstanceConfig();
        two.setProjectId("p"); two.setSequenceId("t"); two.setDeviceInstanceId("e");
        var other = new TimeseriesInstanceConfig();
        other.setProjectId("other"); other.setSequenceId("s"); other.setDeviceInstanceId("d");
        cache.replaceInstanceConfigs(List.of(one,two,other));
        var task = new TimeseriesAnomalyTask();
        task.setProjectId("p"); task.setTaskId("a"); task.setSequenceIds(List.of("s","t"));
        cache.replaceAnomalyTasks(List.of(task));
        var event = new TimeseriesEvent();
        event.setProjectId("p"); event.setEventId("e1"); event.setTaskId("a");
        cache.replaceEvents(List.of(event));
        var core = mock(TimeseriesCoreGrpcClient.class);
        var anomaly = mock(AnomalyGrpcClient.class);
        var props = mock(GrpcClientProperties.class);
        when(props.isCoreEnabled()).thenReturn(true);
        when(props.isAnalysisEnabled()).thenReturn(true);
        var service = new DeviceCascade(catalog,mock(TimeseriesCacheLoader.class),cache,core,
                mock(ForecastGrpcClient.class),anomaly,new DataIngestProperties(),props);
        assertEquals(Set.of("e"),service.preview("p","d").otherDeviceIds());
        when(anomaly.updateAnomalyTaskStatus("p","a","DELETED")).thenReturn(SyncResult.success());
        when(core.deleteSequences("p",Set.of("s"))).thenReturn(SyncResult.fail("busy"),SyncResult.success());
        assertThrows(AccessModels.Failure.class,() -> service.delete("p","d"));
        assertEquals(2,cache.listInstanceConfigs("p").size());
        verify(catalog,never()).delete(any(),any(),any());
        service.delete("p","d");
        assertEquals(List.of(two),cache.listInstanceConfigs("p"));
        assertEquals(List.of(other),cache.listInstanceConfigs("other"));
        assertTrue(cache.listAnomalyTasks("p").isEmpty());
        assertTrue(cache.listEvents("p").isEmpty());
        verify(catalog).delete("p","device","d");
    }
}
