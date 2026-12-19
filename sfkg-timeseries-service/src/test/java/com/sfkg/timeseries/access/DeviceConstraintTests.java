package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.sfkg.timeseries.cache.*;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.dto.*;
import com.sfkg.timeseries.entity.*;
import com.sfkg.timeseries.mapper.*;
import com.sfkg.timeseries.service.*;
import com.sfkg.timeseries.service.impl.*;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.test.util.ReflectionTestUtils;

class DeviceConstraintTests {
    @Test void templateWaitsForEachDeviceAndSurvivesNewRegistrations(@TempDir Path dir) throws Exception {
        var catalog = new AccessCatalog(dir.resolve("test.db").toString(),"","demo","localhost:9092");
        var table = JSON.readValue("""
                {"name":"Pump","attributes":{
                  "x":{"dataType":"double","seriesKind":"CONTINUOUS","unit":"kPa","samplingIntervalMs":1000},
                  "y":{"dataType":"double","seriesKind":"CONTINUOUS","unit":"kPa","samplingIntervalMs":1000}}}
                """,Table.class);
        catalog.save("demo",TABLE,"pump",table,true,false);
        catalog.save("demo",TASK,"inlet",JSON.readValue(AccessMigrationTests.TASK_BODY,Task.class),true,false);
        var cache = new TimeseriesMemoryCache();
        var products = new DeviceConstraintBindings(catalog);
        var resolver = new TimeseriesConstraintExpansionResolver(cache);
        ReflectionTestUtils.setField(resolver,"products",products);
        var manager = mock(TimeseriesCacheManager.class);
        var core = mock(TimeseriesCoreGrpcClient.class);
        var semantic = new TimeseriesSemanticServiceImpl(null,mock(TimeseriesConstraintMapper.class),
                null,cache,manager,core,null,null,resolver,null);
        ReflectionTestUtils.setField(semantic,"products",products);
        var batch = JSON.readValue("""
                {"projectId":"demo","productKey":"pump","ruleSetId":"limits","constraints":[
                  {"constraintId":"delta","constraintName":"delta","constraintExpression":"a-b <= 5",
                   "variableMapping":{"a":"x","b":"y"},"upperBound":5,"effectiveStatus":"ENABLE",
                   "terms":[{"variable":"a","coefficient":1},{"variable":"b","coefficient":-1}]}]}
                """,ConstraintBatchSaveRequest.class);
        semantic.createConstraintBatch(batch);
        var template = cache.getConstraint("demo","delta").orElseThrow();
        assertTrue(resolver.expandConstraint(template).isEmpty());
        var instances = new TimeseriesInstanceServiceImpl(mock(TimeseriesInstanceConfigMapper.class),cache,manager,core);
        ReflectionTestUtils.setField(instances,"products",products);
        var provider = mock(ObjectProvider.class);
        when(provider.getObject()).thenReturn(semantic);
        ReflectionTestUtils.setField(instances,"semantic",provider);
        when(core.syncInstanceConfig(any())).thenReturn(SyncResult.success());
        when(core.syncConstraintConfigs(any())).thenReturn(SyncResult.success());
        var data = mock(TimeseriesDataService.class);
        when(data.saveTimeseriesData(any(),eq(true))).thenReturn("1");
        var ingest = new KafkaIngestService(catalog,instances,data,cache,manager);
        var runtime = catalog.resolve("demo","inlet");
        int[] expected = {0,0,1,2};
        int i=0;
        for (String pair : List.of("1x","2y","1y","2x")) {
            var msg = (com.fasterxml.jackson.databind.node.ObjectNode)JSON.readTree(AccessMigrationTests.MESSAGE.replace("pressure",pair.substring(1)));
            msg.put("deviceKey",pair.substring(0,1));
            ingest.ingest(runtime,msg);
            var rules = resolver.expandConstraint(template);
            assertEquals(expected[i++],rules.size());
            for (var rule : rules) for (String seq : rule.variableMapping().values())
                assertEquals(rule.deviceId(),cache.getInstanceConfig("demo",seq).orElseThrow().getDeviceInstanceId());
        }
        assertEquals(2,resolver.expandConstraint(template).stream().map(r -> r.constraintId()).distinct().count());
        verify(core,times(5)).syncConstraintConfigs(any());
    }
}
