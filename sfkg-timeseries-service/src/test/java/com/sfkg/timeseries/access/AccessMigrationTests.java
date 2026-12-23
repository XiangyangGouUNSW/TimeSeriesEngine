package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.sfkg.timeseries.cache.*;
import com.sfkg.timeseries.dto.*;
import com.sfkg.timeseries.service.*;
import java.nio.file.Path;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AccessMigrationTests {
    @TempDir Path dir;
    private AccessCatalog catalog;
    private TimeseriesDataService data;
    private TimeseriesInstanceService instances;
    private KafkaIngestService ingest;
    private MockMvc mvc;

    static final String TABLE_BODY = """
            {"name":"Pump","ontologyVersionId":"v1","ontologyObjectId":"o1","attributes":{
              "pressure":{"categoryId":"c","dataType":"double","seriesKind":"CONTINUOUS","unit":"kPa","samplingIntervalMs":1000}}}
            """;
    static final String TASK_BODY = """
            {"dataSourceId":"source","brokers":["localhost:9092"],"groupId":"group","topic":"t",
             "securityProtocol":"SASL_SSL","saslMechanism":"SCRAM-SHA-256","sourceTimeZone":"Asia/Shanghai","productKeys":["pump"]}
            """;
    static final String MESSAGE = """
            {"productKey":"pump","deviceKey":"p01","deviceName":"Pump 01",
             "properties":[{"device.prop.key":"pressure","device.prop.ts":"2026-12-01 08:00:01.000","device.prop.value":"420.5"}]}
            """;
    static final String BASE = "/api/timeseries";
    static final String DEVICE_ID = "kafka-device-37b359d369feb95ee9c80abcdd4ee4a8def5add5780b875b17a4c0f4025f1647";

    AccessCatalog open() {
        return new AccessCatalog(dir.resolve("catalog.db").toString(),"","demo","localhost:9092");
    }
    @BeforeEach void setup() {
        catalog = open();
        instances = mock(TimeseriesInstanceService.class);
        data = mock(TimeseriesDataService.class);
        ingest = new KafkaIngestService(catalog,instances,data,mock(TimeseriesMemoryCache.class),mock(TimeseriesCacheManager.class));
        var queries = new DeviceQueries(catalog,instances,mock(TimeseriesForecastTaskService.class),
                mock(TimeseriesAnomalyTaskService.class),mock(TimeseriesEventService.class),mock(TimeseriesSemanticService.class),
                mock(com.sfkg.timeseries.client.ForecastGrpcClient.class),mock(com.sfkg.timeseries.client.AnomalyGrpcClient.class));
        mvc = MockMvcBuilders.standaloneSetup(new AccessController(catalog,ingest,queries,
                new DeviceCascade(catalog,null,mock(TimeseriesMemoryCache.class),null,null,null,null,null))).build();
    }
    void create() throws Exception {
        mvc.perform(post(BASE+"/super-tables/pump").contentType("application/json").content(TABLE_BODY))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(0)).andExpect(jsonPath("$.data.timestampColumn").value("time"));
        mvc.perform(post(BASE+"/kafka/tasks/inlet").contentType("application/json").content(TASK_BODY))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(0)).andExpect(jsonPath("$.data.enabled").value(true));
    }
    @Test void linkedNamesAndProjectScopedOverview() throws Exception {
        create();
        mvc.perform(get(BASE+"/overview")).andExpect(jsonPath("$.data.superTables[0].displayName").value("Pump"));
        mvc.perform(get(BASE+"/overview?projectId=other")).andExpect(jsonPath("$.data.superTables").isEmpty());
        var table = (com.fasterxml.jackson.databind.node.ObjectNode) JSON.readTree(TABLE_BODY);
        table.put("ontologyObjectName","Hydraulic");
        mvc.perform(put(BASE+"/super-tables/pump").contentType("application/json").content(table.toString()))
                .andExpect(status().isOk());
        mvc.perform(post(BASE+"/devices").contentType("application/json").content("""
                {"taskId":"inlet","deviceKey":"p01","productKey":"pump","name":"Local",
                 "ontologyInstanceId":"i1","ontologyInstanceName":"Station"}
                """)).andExpect(status().isOk()).andExpect(jsonPath("$.code").value(0));
        mvc.perform(get(BASE+"/table-tree?keyword=Hydraulic"))
                .andExpect(jsonPath("$.data[0].name").value("Pump"))
                .andExpect(jsonPath("$.data[0].displayName").value("Hydraulic"))
                .andExpect(jsonPath("$.data[0].children[0].displayName").value("Station"));
        mvc.perform(get(BASE+"/super-tables?keyword=Hydraulic")).andExpect(jsonPath("$.data[0].id").value("pump"));
    }

    @Test void projectsAreIndependent() throws Exception {
        create();
        mvc.perform(get(BASE+"/super-tables?projectId=other")).andExpect(jsonPath("$.data").isEmpty());
        var table = (com.fasterxml.jackson.databind.node.ObjectNode) JSON.readTree(TABLE_BODY);
        table.put("projectId","other").put("name","Other pump");
        mvc.perform(post(BASE+"/super-tables/pump?projectId=demo").contentType("application/json").content(table.toString()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(3001002)).andExpect(jsonPath("$.data").value(org.hamcrest.Matchers.nullValue()));
        mvc.perform(post(BASE+"/super-tables/pump").contentType("application/json").content(table.toString()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(0));
        mvc.perform(post(BASE+"/kafka/tasks/inlet?projectId=other").contentType("application/json")
                .content(TASK_BODY.replace("\"group\"","\"other-group\"")))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(0));
        assertEquals(2,catalog.enabledTasks().size());
        assertEquals("Pump",catalog.resolve("demo","inlet").products().get("pump").name());
        assertEquals("Other pump",catalog.resolve("other","inlet").products().get("pump").name());
        when(data.saveTimeseriesData(any(),eq(true))).thenReturn("1");
        mvc.perform(post(BASE+"/kafka/ingest?taskId=inlet&projectId=other").contentType("application/json").content(MESSAGE))
                .andExpect(status().isOk());
        verify(data).saveTimeseriesData(argThat(b -> "other".equals(b.getProjectId())),eq(true));
        assertTrue(catalog.rows("demo",DEVICE).isEmpty());
        assertEquals(1,catalog.rows("other",DEVICE).size());
        mvc.perform(delete(BASE+"/kafka/tasks/inlet?projectId=demo")).andExpect(status().isOk());
        assertEquals(1,catalog.enabledTasks().size());
        mvc.perform(get(BASE+"/overview?projectId=bad!")).andExpect(status().isOk()).andExpect(jsonPath("$.code").value(3001002)).andExpect(jsonPath("$.data").value(org.hamcrest.Matchers.nullValue()));
    }
    @Test void preregistrationSurvivesIngestAndLocksBindings() throws Exception {
        create();
        String body = """
                {"deviceKey":"p01","productKey":"pump","ontologyInstanceId":"node","ontologyInstanceName":"One"}
                """;
        mvc.perform(post(BASE+"/devices").contentType("application/json").content(body))
                .andExpect(jsonPath("$.data.name").value("p01"));
        String id = catalog.rows("demo",DEVICE).get(0).get("id").asText();
        mvc.perform(post(BASE+"/devices").contentType("application/json").content(body))
                .andExpect(jsonPath("$.code").value(3002003));
        mvc.perform(get(BASE+"/overview")).andExpect(jsonPath("$.data.devices[0].deviceStatus").value("NO_DATA"));
        when(data.saveTimeseriesData(any(),eq(true))).thenReturn("1");
        mvc.perform(post(BASE+"/kafka/ingest?taskId=inlet").contentType("application/json").content(MESSAGE))
                .andExpect(jsonPath("$.data.storedPoints").value(1));
        assertEquals("inlet",open().get("demo",DEVICE,id).path("taskId").asText());
        assertEquals(1,catalog.rows("demo",DEVICE).size());
        verify(instances).createInstanceConfig(argThat(c -> id.equals(c.getDeviceInstanceId())));
        mvc.perform(get(BASE+"/overview")).andExpect(jsonPath("$.data.devices[0].deviceStatus").value("NO_TASK"));
        mvc.perform(put(BASE+"/devices/"+id).contentType("application/json").content("""
                {"ontologyInstanceId":null,"ontologyInstanceName":null}
                """)).andExpect(jsonPath("$.code").value(3002003));
    }

    @Test void partialTagChangesAndEmptyDeletion() throws Exception {
        mvc.perform(post(BASE+"/super-tables/fan").contentType("application/json").content("""
                {"tags":{"location":"STRING","floor":"INT64","enabled":"BOOL"},
                 "attributes":{"speed":{"dataType":"double","seriesKind":"CONTINUOUS","description":"RPM"}}}
                """)).andExpect(jsonPath("$.data.name").value("fan"));
        mvc.perform(get(BASE+"/super-tables/fan")).andExpect(jsonPath("$.data.referenced").value(false))
                .andExpect(jsonPath("$.data.attributes.speed.displayName").value("speed"));
        mvc.perform(post(BASE+"/devices").contentType("application/json").content("""
                {"productKey":"fan","deviceKey":"D1","tags":{"location":"","floor":"9223372036854775807"}}
                """)).andExpect(jsonPath("$.code").value(0));
        String url = BASE+"/devices/"+catalog.rows("demo",DEVICE).get(0).get("id").asText();
        mvc.perform(put(url).contentType("application/json").content("""
                {"tags":{"floor":null,"enabled":false}}
                """)).andExpect(jsonPath("$.data.tags.location").value(""))
                .andExpect(jsonPath("$.data.tags.enabled").value(false))
                .andExpect(jsonPath("$.data.tags.floor").doesNotExist());
        mvc.perform(put(url).contentType("application/json").content("""
                {"tags":{"floor":"9223372036854775808"}}
                """)).andExpect(jsonPath("$.code").value(3002002));
        mvc.perform(delete(url)).andExpect(jsonPath("$.code").value(0));
        assertTrue(catalog.rows("demo",DEVICE).isEmpty());
    }

    @Test void roundTrip() throws Exception {
        create();
        mvc.perform(post(BASE+"/super-tables/pump/from-ontology").contentType("application/json").content(TABLE_BODY))
                .andExpect(status().isOk());
        when(data.saveTimeseriesData(any(),eq(true))).thenReturn("1");
        mvc.perform(post(BASE+"/kafka/ingest?taskId=inlet").contentType("application/json").content(MESSAGE))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.storedPoints").value(1));
        verify(instances).createInstanceConfig(argThat(c -> DEVICE_ID.equals(c.getDeviceInstanceId())));
        verify(data).saveTimeseriesData(argThat(r -> r.getPoints().get(0).getDoubleValue()==420.5
                && r.getPoints().get(0).getTime()==java.time.Instant.parse("2026-12-01T00:00:01Z").toEpochMilli()),eq(true));
        assertEquals("Pump 01",open().get("demo",DEVICE,DEVICE_ID).path("name").asText());
        mvc.perform(get(BASE+"/table-tree")).andExpect(jsonPath("$.data[0].children[0].deviceKey").value("p01"));
        mvc.perform(get(BASE+"/devices/"+DEVICE_ID+"/events")).andExpect(jsonPath("$.data.events").isEmpty());
        mvc.perform(delete(BASE+"/kafka/tasks/inlet")).andExpect(status().isOk()).andExpect(jsonPath("$.code").value(3002003)).andExpect(jsonPath("$.data").value(org.hamcrest.Matchers.nullValue()));
        mvc.perform(delete(BASE+"/super-tables/pump")).andExpect(status().isOk()).andExpect(jsonPath("$.code").value(3002003)).andExpect(jsonPath("$.data").value(org.hamcrest.Matchers.nullValue()));
    }
    @Test void badMessageDoesNotRegister() throws Exception {
        create();
        mvc.perform(post(BASE+"/kafka/ingest?taskId=inlet").contentType("application/json")
                .content(MESSAGE.replace("420.5","NaN"))).andExpect(status().isOk()).andExpect(jsonPath("$.code").value(3002002)).andExpect(jsonPath("$.data").value(org.hamcrest.Matchers.nullValue()));
        assertTrue(catalog.rows("demo",DEVICE).isEmpty());
        verifyNoInteractions(data,instances);
        mvc.perform(put(BASE+"/kafka/tasks/inlet").contentType("application/json")
                .content(TASK_BODY.replace("localhost","other"))).andExpect(status().isOk()).andExpect(jsonPath("$.code").value(3002002)).andExpect(jsonPath("$.data").value(org.hamcrest.Matchers.nullValue()));
    }
    @Test void commitOnlyAfterCompleteStorage() throws Exception {
        create();
        var runtime = catalog.resolve("demo","inlet");
        var workers = new KafkaWorkers(catalog,ingest);
        Consumer<byte[],byte[]> consumer = mock(Consumer.class);
        var record = new ConsumerRecord<byte[],byte[]>("t",1,5,null,MESSAGE.getBytes());
        when(data.saveTimeseriesData(any(),eq(true))).thenReturn("0","1");
        assertThrows(Failure.class,() -> workers.deliver(consumer,runtime,record));
        verifyNoInteractions(consumer);
        workers.deliver(consumer,runtime,record);
        verify(consumer).commitSync(Map.of(new TopicPartition("t",1),new OffsetAndMetadata(6)));
        workers.shutdown();
    }
    @Test void oldFileAndStringProperties() throws Exception {
        var file = dir.resolve("task.json");
        var task = (com.fasterxml.jackson.databind.node.ObjectNode) JSON.readTree(TASK_BODY);
        task.remove("productKeys");
        task.put("projectId","demo").putObject("products").putObject("pump")
                .set("attributes",JSON.readTree(TABLE_BODY).get("attributes"));
        JSON.writeValue(file.toFile(),task);
        var old = new AccessCatalog("unused",file.toString(),"","");
        var msg = (com.fasterxml.jackson.databind.node.ObjectNode) JSON.readTree(MESSAGE);
        msg.put("properties",msg.get("properties").toString());
        when(data.saveTimeseriesData(any(),eq(true))).thenReturn("1");
        assertEquals(1,ingest.ingest(old.resolve("demo",null),msg));
        assertTrue(catalog.rows("demo",DEVICE).isEmpty());
    }
}
