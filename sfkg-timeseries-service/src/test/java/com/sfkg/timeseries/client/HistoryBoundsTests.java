package com.sfkg.timeseries.client;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.sfkg.timeseries.config.GrpcClientProperties;
import com.sfkg.timeseries.dto.HistoryDataQueryRequest;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HistoryBoundsTests {
    @Test void emptyRangesUseUnfilteredBoundsAndKeepProject() {
        var properties = new GrpcClientProperties();
        properties.setCoreEnabled(true);
        properties.setCoreAddress("localhost:50051");
        var client = spy(new TimeseriesCoreGrpcClient(properties, null, null, null, null, null, null, null));
        doReturn(Map.of("firstTime", 1000L, "lastTime", 2000L)).when(client).queryHistoryOverview(any());
        var query = new HistoryDataQueryRequest();
        query.setProjectId("p");
        query.setSequenceIds(List.of("s"));
        query.setStartTime(LocalDateTime.parse("1970-01-01T00:00:03"));
        var result = client.queryHistoryData(query);
        assertEquals("p", result.getProjectId());
        assertEquals(List.of(), result.getPoints());
        var capture = org.mockito.ArgumentCaptor.forClass(HistoryDataQueryRequest.class);
        verify(client).queryHistoryOverview(capture.capture());
        assertNull(capture.getValue().getStartTime());
        assertNull(capture.getValue().getEndTime());
        assertEquals(List.of("s"),capture.getValue().getSequenceIds());
        query.setStartTime(null);
        query.setEndTime(LocalDateTime.parse("1970-01-01T00:00:01"));
        assertEquals(List.of(), client.queryHistoryData(query).getPoints());
    }
}
