package com.sfkg.timeseries.graph;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.dto.InstanceConfigSaveRequest;
import com.sfkg.timeseries.dto.SyncResult;
import com.sfkg.timeseries.entity.TimeseriesCategory;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.mapper.TimeseriesInstanceConfigMapper;
import com.sfkg.timeseries.service.impl.TimeseriesInstanceServiceImpl;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class GraphInstanceServiceTests {
    @Test
    void graphResolvedIdsArePersistedAndGraphFailureRestoresCache() {
        TimeseriesMemoryCache cache = new TimeseriesMemoryCache();
        TimeseriesCategory category = new TimeseriesCategory();
        category.setProjectId("p1"); category.setCategoryId("c1");
        category.setDataType("double"); category.setConfirmStatus("CONFIRMED");
        cache.putCategory(category);
        var mapper = mock(TimeseriesInstanceConfigMapper.class);
        var core = mock(TimeseriesCoreGrpcClient.class);
        var graph = mock(DeviceGraphSyncService.class);
        when(core.syncInstanceConfig(any())).thenReturn(SyncResult.of(true, "ok"));
        var service = new TimeseriesInstanceServiceImpl(mapper, cache, mock(TimeseriesCacheManager.class), core);
        service.setGraphSync(graph);
        doAnswer(invocation -> {
            TimeseriesInstanceConfig instance = invocation.getArgument(0);
            instance.setDeviceInstanceId("device-id"); instance.setTimeseriesNodeId("ts-id");
            return null;
        }).when(graph).bindInstance(any(), isNull());
        InstanceConfigSaveRequest request = request("s1");
        assertEquals("s1", service.createInstanceConfig(request));
        ArgumentCaptor<TimeseriesInstanceConfig> saved = ArgumentCaptor.forClass(TimeseriesInstanceConfig.class);
        verify(mapper).insert(saved.capture());
        assertEquals("ts-id", saved.getValue().getTimeseriesNodeId());
        assertEquals("g1", saved.getValue().getGraphId());
        assertEquals("pump", saved.getValue().getDeviceName());

        clearInvocations(mapper, core);
        doThrow(new BusinessException("graph lookup failed")).when(graph).bindInstance(any(), isNull());
        assertThrows(BusinessException.class, () -> service.createInstanceConfig(request("s2")));
        assertNull(cache.getInstanceBySequenceId("p1", "s2"));
        verifyNoInteractions(mapper, core);
    }

    private InstanceConfigSaveRequest request(String id) {
        var request = new InstanceConfigSaveRequest();
        request.setProjectId("p1"); request.setSequenceId(id); request.setInstanceName(id);
        request.setCategoryId("c1"); request.setDataType("double");
        request.setDeviceName("pump"); request.setAttributeName("temperature"); request.setGraphId("g1");
        return request;
    }
}
