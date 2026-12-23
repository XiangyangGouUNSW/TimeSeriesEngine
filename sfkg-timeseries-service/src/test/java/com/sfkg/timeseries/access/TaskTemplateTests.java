package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.cache.*;
import com.sfkg.timeseries.client.*;
import com.sfkg.timeseries.common.*;
import com.sfkg.timeseries.config.GrpcClientProperties;
import com.sfkg.timeseries.dto.*;
import com.sfkg.timeseries.entity.*;
import com.sfkg.timeseries.mapper.*;
import com.sfkg.timeseries.service.impl.*;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class TaskTemplateTests {
    @TempDir Path dir;
    final TimeseriesMemoryCache cache = new TimeseriesMemoryCache();
    final ForecastGrpcClient fc = mock(ForecastGrpcClient.class);
    final AnomalyGrpcClient ac = mock(AnomalyGrpcClient.class);
    final TimeseriesCacheManager manager = mock(TimeseriesCacheManager.class);
    final TimeseriesForecastTaskServiceImpl forecasts = new TimeseriesForecastTaskServiceImpl(
            mock(TimeseriesForecastTaskMapper.class),cache,manager,fc);
    final TimeseriesAnomalyTaskServiceImpl anomalies = new TimeseriesAnomalyTaskServiceImpl(
            mock(TimeseriesAnomalyTaskMapper.class),cache,manager,ac);
    AccessCatalog catalog;
    TemplateReconciler jobs;
    TaskTemplates templates;
    MockMvc mvc;
    String device;
    static final String URL = "/api/timeseries/forecast-task-templates";
    static final String CONFIG = """
            {"productKey":"pump","templateName":"pressure","forecastAttributeKeys":["p"],
             "featureAttributeKeys":["f"],"modelKey":"AUTO","forecastHorizon":"12"}
            """;

    @BeforeEach void setup() throws Exception {
        catalog = new AccessCatalog(dir.resolve("test.db").toString(),"","demo","localhost:9092");
        catalog.saveTable("demo","pump",new HashMap<>(Map.of("attributes",Map.of(
                "p",Map.of("dataType","DOUBLE","seriesKind","CONTINUOUS"),
                "f",Map.of("dataType","DOUBLE","seriesKind","CONTINUOUS")))),true,false);
        device = register("one");
        jobs = new TemplateReconciler(catalog,cache,forecasts,anomalies,new GrpcClientProperties(),mock(DeviceCascade.class));
        templates = new TaskTemplates(catalog,forecasts,anomalies,jobs);
        mvc = MockMvcBuilders.standaloneSetup(new TaskTemplateController(catalog,templates))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
        when(fc.syncForecastTask(any())).thenReturn(SyncResult.success());
        when(fc.updateForecastTaskStatus(any(),any(),any())).thenReturn(SyncResult.success());
        when(ac.syncAnomalyTask(any())).thenReturn(SyncResult.success());
        when(ac.updateAnomalyTaskStatus(any(),any(),any())).thenReturn(SyncResult.success());
    }

    String register(String key) {
        return catalog.createDevice("demo",new HashMap<>(Map.of("deviceKey",key,"productKey","pump")))
                .get("id").asText();
    }
    TimeseriesInstanceConfig point(String id,String key) {
        var s = new TimeseriesInstanceConfig();
        s.setProjectId("demo"); s.setDeviceInstanceId(id); s.setAttributeName(key); s.setSequenceId(id+key);
        return s;
    }
    @Test void deferredExpansionAndLifecycle() throws Exception {
        var response = mvc.perform(post(URL).contentType("application/json").content(CONFIG))
                .andExpect(jsonPath("$.code").value(0)).andReturn().getResponse().getContentAsString();
        String id = JSON.readTree(response).path("data").path("templateId").asText();
        assertFalse(id.isBlank());
        assertThrows(Failure.class,() -> catalog.delete("demo",TABLE,"pump"));
        mvc.perform(get(URL+"?projectId=other")).andExpect(jsonPath("$.data").isEmpty());
        cache.replaceInstanceConfigs(List.of(point(device,"p")));
        jobs.reconcile();
        mvc.perform(get(URL)).andExpect(jsonPath("$.data[0].pendingCount").value(1));
        String other = register("two");
        cache.replaceInstanceConfigs(List.of(point(device,"p"),point(device,"f"),point(other,"p"),point(other,"f")));
        jobs.reconcile();
        jobs.reconcile();
        verify(fc,times(2)).syncForecastTask(any());
        assertEquals(2,cache.listForecastTasks("demo").size());
        var first = cache.listForecastTasks("demo").get(0);
        assertEquals(List.of(first.getDeviceInstanceId()+"p"),first.getForecastObjects());
        assertEquals(List.of(first.getDeviceInstanceId()+"f"),first.getFeatureSequenceIds());
        var status = new TaskStatusUpdateRequest();
        status.setProjectId("demo"); status.setTaskId(first.getTaskId()); status.setStatus("DISABLED");
        assertThrows(BusinessException.class,() -> forecasts.updateForecastTaskStatus(status));
        mvc.perform(put(URL+"/"+id).contentType("application/json").content(CONFIG.replace("12","24")))
                .andExpect(jsonPath("$.data.version").value(2));
        jobs.reconcile();
        assertEquals("24",cache.getForecastTask("demo",first.getTaskId()).orElseThrow().getForecastHorizon());
        mvc.perform(patch(URL+"/"+id+"/status").contentType("application/json").content("{\"status\":\"DISABLED\"}"))
                .andExpect(jsonPath("$.code").value(0));
        jobs.reconcile();
        assertEquals("DISABLED",cache.getForecastTask("demo",first.getTaskId()).orElseThrow().getStatus());
        var manual = new ForecastTaskSaveRequest();
        manual.setTaskName("manual"); manual.setTaskId("m"); manual.setProjectId("demo");
        manual.setModelKey("AUTO"); manual.setForecastObjects(List.of(device+"p")); manual.setForecastHorizon("3");
        forecasts.createForecastTask(manual);
        mvc.perform(delete(URL+"/"+id)).andExpect(jsonPath("$.code").value(0));
        jobs.reconcile();
        jobs.reconcile();
        assertEquals(1,cache.listForecastTasks("demo").size());
        assertEquals("MANUAL",cache.getForecastTask("demo","m").orElseThrow().getTaskSource());
        mvc.perform(get(URL)).andExpect(jsonPath("$.data").isEmpty());
    }
    @Test void batchesWithoutStarvingNewDevices() throws Exception {
        var points = new ArrayList<TimeseriesInstanceConfig>();
        for (int i=0;i<34;i++) {
            String id = register("batch"+i);
            points.add(point(id,"p"));
            points.add(point(id,"f"));
        }
        cache.replaceInstanceConfigs(points);
        templates.save("demo","forecast",null,(ObjectNode)JSON.readTree(CONFIG));
        jobs.reconcile();
        assertEquals(32,cache.listForecastTasks("demo").size());
        jobs.reconcile();
        assertEquals(34,cache.listForecastTasks("demo").size());
        verify(fc,times(34)).syncForecastTask(any());
    }

    @Test void invalidAttributeAndHorizon() throws Exception {
        for (String bad : List.of(CONFIG.replace("\"p\"","\"unknown\""),CONFIG.replace("12","1h")))
            mvc.perform(post(URL).contentType("application/json").content(bad))
                    .andExpect(jsonPath("$.code").value(3004002));
    }
    @Test void retryAndRecoverTemplateFromDisk() throws Exception {
        cache.replaceInstanceConfigs(List.of(point(device,"p")));
        when(ac.syncAnomalyTask(any())).thenReturn(SyncResult.fail("offline"),SyncResult.success());
        templates.save("demo","anomaly",null,(ObjectNode)JSON.readTree("""
                {"productKey":"pump","templateName":"check","methods":["DISCRETE_OUTLIER"],"attributeKeys":["p"]}
                """));
        jobs.reconcile();
        assertEquals(1,templates.list("demo","anomaly",null).get(0).get("failedCount").asInt());
        jobs.reconcile();
        assertEquals(1,cache.listAnomalyTasks("demo").size());
        assertEquals("TEMPLATE",cache.listAnomalyTasks("demo").get(0).getTaskSource());
        assertEquals(1,new AccessCatalog(dir.resolve("test.db").toString(),"","demo","localhost:9092")
                .rows("demo",AccessCatalog.TEMPLATE).size());
    }
}
