package com.sfkg.timeseries.access;

import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

import com.sfkg.timeseries.cache.*;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.graph.DeviceGraphSyncService;
import com.sfkg.timeseries.config.GraphApiProperties;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.graph.GraphApiClient;
import com.sfkg.timeseries.mapper.DerivedSequenceCatalog;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

class DerivedGraphSyncTests {
    @TempDir Path dir;
    final GraphApiClient client = mock(GraphApiClient.class);
    final TimeseriesMemoryCache cache = mock(TimeseriesMemoryCache.class);
    final TimeseriesCoreGrpcClient core = mock(TimeseriesCoreGrpcClient.class);
    final DeviceGraphSyncService graphSync = mock(DeviceGraphSyncService.class);
    DerivedGraphSync sync;
    DerivedSequenceCatalog catalog;

    @BeforeEach void setup() {
        var props = new GraphApiProperties();
        props.setEnabled(true);
        when(cache.isLoaded(CachedTable.INSTANCE_CONFIG)).thenReturn(true);
        catalog = new DerivedSequenceCatalog(dir.toString());
        sync = new DerivedGraphSync(props,client,cache,catalog,mock(DerivedTemplates.class),core,graphSync);
        when(client.createEntity(anyString(),anyString(),anyString(),anyMap())).thenAnswer(i ->
                new GraphApiClient.Entity("node",i.getArgument(1),"timeseries","",i.getArgument(3)));
        source("a","g","pump");
    }

    void source(String id,String graph,String device) {
        var point = new TimeseriesInstanceConfig();
        point.setGraphDeviceName(device);
        point.setGraphId(graph);
        point.setGraphDeviceId(device);
        point.setTimeseriesNodeId("node-"+id);
        when(cache.getInstanceBySequenceId("p",id)).thenReturn(point);
    }

    void save(String formula) throws Exception {
        catalog.save(AccessModels.JSON.readValue("""
            {"projectId":"p","items":[{"enabled":true,"derivedSequenceId":"d",%s}]}
            """.formatted(formula),DerivedSeriesConfigSaveRequest.class));
        sync.sync();
    }

    @Test void waitsForAllSourcesThenLinksOnceAndRemovesStaleRelation() throws Exception {
        save("""
            "linearCombination":{"terms":[{"sequenceId":"a","coefficient":1},{"sequenceId":"b","coefficient":-1}]}
            """);
        verifyNoInteractions(client);
        source("b","g","pump");
        sync.sync();
        sync.sync();
        verify(client).link("g",List.of(GraphApiClient.relation("pump","node","has_timeseries")));
        source("b","g","other");
        sync.sync();
        verify(client).unlink("g","pump","node","has_timeseries");
        assertTrue(catalog.bindings().isEmpty());
    }

    @Test void writesLatestOnceAndRetriesFailedDeviceWrite() throws Exception {
        var point = new TimeseriesCoreGrpcClient.DerivedPoint(100L,34.2);
        when(core.latestDerivedPoints(eq("p"),eq(List.of("d")),any())).thenReturn(Map.of("d",point));
        doThrow(new IllegalStateException("offline")).doNothing().when(graphSync)
                .writeDerived(anyString(),anyString(),anyString(),anyList());
        save("""
            "movingAverage":{"sequenceId":"a","windowMs":60000}
            """);
        sync.sync();
        sync.sync();
        verify(graphSync,times(2)).writeDerived("g","pump","pump",List.of(
                new DeviceGraphSyncService.DerivedAttribute("derived_d",null,34.2,100L)));
    }

    @Test void skipsCrossDeviceAndCrossGraphExpression() throws Exception {
        source("b","g","other");
        save("""
            "expression":{"binary":{"operator":"ADD","left":{"sequenceId":"a"},"right":{"sequenceId":"b"}}}
            """);
        source("b","another","pump");
        sync.sync();
        verifyNoInteractions(client);
        assertTrue(catalog.contains("p","d"));
    }

    @Test void retriesWindowWithoutRecreatingNode() throws Exception {
        doThrow(new IllegalStateException("offline")).doNothing().when(client).link(anyString(),anyList());
        save("""
            "windowAggregation":{"sequenceId":"a","aggregation":"MAXIMUM","windowMs":5000}
            """);
        sync.sync();
        verify(client,times(2)).link(eq("g"),anyList());
        verify(client).createEntity(eq("g"),anyString(),eq("timeseries"),
                eq(Map.of("sequenceId","d","projectId","p","kind","DERIVED","dataType","DOUBLE")));
    }
}
