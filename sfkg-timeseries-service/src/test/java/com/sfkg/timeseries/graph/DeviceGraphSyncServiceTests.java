package com.sfkg.timeseries.graph;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.sfkg.timeseries.cache.CachedTable;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.config.GraphApiProperties;
import com.sfkg.timeseries.dto.TimeseriesDataSaveRequest.IngestPointDTO;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.mapper.GraphBindingOutbox;
import com.sfkg.timeseries.mapper.GraphEventOutbox;
import com.sfkg.timeseries.mapper.TimeseriesInstanceConfigMapper;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

class DeviceGraphSyncServiceTests {
    @TempDir Path directory;
    private final GraphApiProperties properties = new GraphApiProperties();
    private final TimeseriesMemoryCache cache = new TimeseriesMemoryCache();
    private final GraphApiClient client = mock(GraphApiClient.class);
    private GraphEventOutbox outbox;
    private DeviceGraphSyncService service;
    private GraphApiClient.Entity device;

    @BeforeEach
    void setUp() {
        properties.setEnabled(true);
        cache.markLoaded(CachedTable.INSTANCE_CONFIG);
        outbox = new GraphEventOutbox(directory.toString());
        service = new DeviceGraphSyncService(properties, client, cache, outbox, new ObjectMapper());
        device = new GraphApiClient.Entity("device-id", "pump", "Equipment", "", Map.of("ratedPower", "500kW"));
        when(client.findEntity("g1", "pump")).thenReturn(Optional.of(device));
    }

    @Test
    void bindsExistingDeviceAndCreatesTimeseriesNodeAndEdge() {
        TimeseriesInstanceConfig instance = instance("p1", "s1", "temperature");
        when(client.findEntity("g1", "pump_temperature_sequence")).thenReturn(Optional.empty());
        when(client.createEntity(eq("g1"), eq("pump_temperature_sequence"), eq("timeseries"), anyMap()))
                .thenReturn(new GraphApiClient.Entity("ts-id", "pump_temperature_sequence", "timeseries", "",
                        Map.of("projectId", "p1", "sequenceId", "s1")));
        service.bindInstance(instance, null);
        assertEquals("device-id", instance.getDeviceInstanceId());
        assertEquals("ts-id", instance.getTimeseriesNodeId());
        verify(client, never()).updateAttributes(eq("g1"), eq(device), anyMap());
        verify(client).link("g1", List.of(GraphApiClient.relation("device-id", "ts-id", "has_timeseries")));
    }

    @Test
    void nameFallbackRejectsConflictingDeviceCode() {
        TimeseriesInstanceConfig current = instance("p1", "s1", "temperature");
        current.setDeviceKey("key1");
        when(client.findEntity("g1", "pump")).thenReturn(Optional.of(new GraphApiClient.Entity(
                "device-id", "pump", "Equipment", "", Map.of("deviceCode", "other"))));
        assertThrows(BusinessException.class, () -> service.bindInstance(current, null));
        verify(client, never()).createEntity(anyString(), anyString(), anyString(), anyMap());
    }

    @Test
    void queuesBindingAndPersistsResolvedIdsAfterAsyncFlush() {
        TimeseriesInstanceConfig current = instance("p1", "s1", "temperature");
        current.setTimeseriesNodeId(null);
        current.setDeviceInstanceId("kafka-device-local");
        current.setDeviceKey("key1");
        current.setDeviceName("local-name");
        when(client.findEntityByDeviceKey("g1", "key1")).thenReturn(Optional.of(device));
        cache.putInstanceConfig(current);
        GraphBindingOutbox bindingOutbox = new GraphBindingOutbox(directory.toString());
        TimeseriesInstanceConfigMapper mapper = mock(TimeseriesInstanceConfigMapper.class);
        service.setBindingOutbox(bindingOutbox);
        service.setInstanceConfigMapper(mapper);
        when(client.findEntity("g1", "pump_temperature_sequence")).thenReturn(Optional.empty());
        when(client.createEntity(eq("g1"), eq("pump_temperature_sequence"), eq("timeseries"), anyMap()))
                .thenReturn(new GraphApiClient.Entity("ts-id", "pump_temperature_sequence", "timeseries", "",
                        Map.of("projectId", "p1", "sequenceId", "s1")));

        TimeseriesInstanceConfig queued = instance("p1", "s1", "temperature");
        queued.setTimeseriesNodeId(null);
        queued.setDeviceKey("key1");
        queued.setDeviceName("local-name");
        assertTrue(service.prepareInstanceBinding(queued, null));
        verify(client, never()).findEntityByDeviceKey(anyString(), anyString());
        service.enqueuePreparedBinding(queued);
        assertEquals(1, bindingOutbox.pending(10).size());

        service.flushBindings();

        assertTrue(bindingOutbox.pending(10).isEmpty());
        TimeseriesInstanceConfig updated = cache.getInstanceBySequenceId("p1", "s1");
        assertEquals("kafka-device-local", updated.getDeviceInstanceId());
        assertEquals("device-id", updated.getGraphDeviceId());
        assertEquals("pump", updated.getGraphDeviceName());
        assertEquals("local-name", updated.getDeviceName());
        assertEquals("ts-id", updated.getTimeseriesNodeId());
        verify(mapper).insert(updated);
    }

    @Test
    void retainsLatestPointUntilBindingResolvesTheGraphDeviceName() {
        TimeseriesInstanceConfig current = instance("p1", "s1", "temperature");
        current.setTimeseriesNodeId(null);
        current.setDeviceName("local-name");
        cache.putInstanceConfig(current);
        service.recordPoint(point("p1", "s1", 200L, 22));
        service.recordPoint(point("p1", "s1", 100L, 11));
        service.flushSamples();
        verifyNoInteractions(client);

        current.setGraphDeviceName("pump");
        current.setTimeseriesNodeId("ts-id");
        cache.putInstanceConfig(current);
        service.flushSamples();
        service.flushSamples();
        verify(client).updateAttributes("g1", device, Map.of("temperature", 22.0));
        verify(client, never()).findEntity("g1", "local-name");
    }

    @Test
    void failedAsyncBindingRemainsPendingForNextFlush() {
        cache.putInstanceConfig(instance("p1", "s1", "temperature"));
        GraphBindingOutbox bindingOutbox = new GraphBindingOutbox(directory.toString());
        service.setBindingOutbox(bindingOutbox);
        when(client.findEntity("g1", "pump")).thenThrow(new BusinessException("graph unavailable"));

        TimeseriesInstanceConfig queued = instance("p1", "s1", "temperature");
        queued.setTimeseriesNodeId(null);
        service.enqueuePreparedBinding(queued);
        service.flushBindings();

        assertEquals(1, bindingOutbox.pending(10).size());
    }

    @Test
    void missingDeviceAndConflictingBindingAreRejected() {
        when(client.findEntity("g1", "pump")).thenReturn(Optional.empty());
        assertThrows(BusinessException.class, () -> service.bindInstance(instance("p1", "s1", "temperature"), null));
        when(client.findEntity("g1", "pump")).thenReturn(Optional.of(device));
        when(client.findEntity("g1", "pump_temperature_sequence")).thenReturn(Optional.of(
                new GraphApiClient.Entity("ts", "pump_temperature_sequence", "timeseries", "", Map.of("projectId", "p2", "sequenceId", "s1"))));
        assertThrows(BusinessException.class, () -> service.bindInstance(instance("p1", "s1", "temperature"), null));
        verify(client, never()).link(anyString(), anyList());
    }

    @Test
    void preservesExistingDeviceValueAndRejectsPartialRebinding() {
        TimeseriesInstanceConfig old = instance("p1", "s1", "temperature");
        TimeseriesInstanceConfig incoming = instance("p1", "s1", "temperature");
        incoming.setDeviceName(null);
        assertThrows(BusinessException.class, () -> service.bindInstance(incoming, old));
        when(client.findEntity("g1", "pump")).thenReturn(Optional.of(
                new GraphApiClient.Entity("device-id", "pump", "Equipment", "", Map.of("temperature", "25"))));
        when(client.findEntity("g1", "pump_temperature_sequence")).thenReturn(Optional.of(
                new GraphApiClient.Entity("ts", "pump_temperature_sequence", "timeseries", "", Map.of("projectId", "p1", "sequenceId", "s1"))));
        service.bindInstance(old, null);
        verify(client, never()).updateAttributes(eq("g1"), argThat(e -> "device-id".equals(e.id())), anyMap());
    }

    @Test
    void coalescesLatestPointsAndMultipleAttributesIntoOneDeviceUpdate() {
        cache.putInstanceConfig(instance("p1", "s1", "temperature"));
        cache.putInstanceConfig(instance("p1", "s2", "pressure"));
        service.recordPoint(point("p1", "s1", 200L, 22));
        service.recordPoint(point("p1", "s1", 100L, 99));
        service.recordPoint(point("p1", "s2", 200L, 5));
        verify(client, never()).updateAttributes(anyString(), any(), anyMap());
        service.flushSamples();
        verify(client).updateAttributes("g1", device, Map.of("temperature", 22.0, "pressure", 5.0));
        clearInvocations(client);
        service.recordPoint(point("p1", "s1", 150L, 88));
        service.flushSamples();
        verify(client, never()).updateAttributes(anyString(), any(), anyMap());
    }

    @Test
    void failedSampleIsRetriedAndConcurrentNewSampleIsNotAcknowledgedByOldWrite() {
        cache.putInstanceConfig(instance("p1", "s1", "temperature"));
        service.recordPoint(point("p1", "s1", 100L, 10));
        doThrow(new BusinessException("temporary failure")).doAnswer(invocation -> {
            service.recordPoint(point("p1", "s1", 200L, 20));
            return null;
        }).doNothing().when(client).updateAttributes(anyString(), any(), anyMap());
        service.flushSamples();
        service.flushSamples();
        service.flushSamples();
        ArgumentCaptor<Map<String,Object>> updates = ArgumentCaptor.forClass(Map.class);
        verify(client, times(3)).updateAttributes(eq("g1"), eq(device), updates.capture());
        assertEquals(10.0, updates.getAllValues().get(0).get("temperature"));
        assertEquals(20.0, updates.getAllValues().get(2).get("temperature"));
    }

    @Test
    void rawInt64IsNotRoundedAndProjectKeysDoNotCollide() {
        cache.putInstanceConfig(instance("p1", "same", "temperature"));
        TimeseriesInstanceConfig other = instance("p2", "same", "pressure");
        other.setGraphId("g2");
        cache.putInstanceConfig(other);
        when(client.findEntity("g2", "pump")).thenReturn(Optional.of(device));
        IngestPointDTO value = point("p1", "same", 100L, 1);
        value.setDoubleValue(null);
        value.setInt64Value(Long.MAX_VALUE);
        service.recordPoint(value);
        service.recordPoint(point("p2", "same", 100L, 2));
        service.flushSamples();
        verify(client).updateAttributes("g1", device, Map.of("temperature", Long.MAX_VALUE));
        verify(client).updateAttributes("g2", device, Map.of("pressure", 2.0));
    }

    @Test
    void preservesBooleanAndNumericLookingString() {
        cache.putInstanceConfig(instance("p1", "s1", "running"));
        cache.putInstanceConfig(instance("p1", "s2", "mode"));
        IngestPointDTO flag = point("p1", "s1", 100L, 0);
        flag.setDoubleValue(null);
        flag.setBoolValue(false);
        IngestPointDTO mode = point("p1", "s2", 100L, 0);
        mode.setDoubleValue(null);
        mode.setStringValue("007");
        service.recordPoint(flag);
        service.recordPoint(mode);
        service.flushSamples();
        verify(client).updateAttributes("g1", device, Map.of("running", false, "mode", "007"));
    }

    @Test
    void waitsForAllEventBindingsWithoutBlockingOtherEvents() {
        properties.setEventBatchSize(1);
        TimeseriesInstanceConfig pending = instance("p1", "s1", "temperature");
        pending.setTimeseriesNodeId(null);
        cache.putInstanceConfig(pending);
        cache.putInstanceConfig(instance("p1", "s2", "pressure"));
        TimeseriesEvent first = event();
        first.setRelatedSequences(List.of("s1", "s2"));
        service.onEvent(first);
        TimeseriesEvent second = event();
        second.setEventId("e2");
        second.setRelatedSequences(List.of("s2"));
        service.onEvent(second);
        for (String id : List.of("e1", "e2")) {
            String name = "event_p1_" + id;
            when(client.findEntity("g1", name)).thenReturn(Optional.of(new GraphApiClient.Entity(
                    id, name, "event", "", Map.of("projectId", "p1", "eventId", id))));
        }
        service.flushEvents();
        verify(client, never()).findEntity("g1", "event_p1_e1");
        verify(client).link("g1", List.of(GraphApiClient.relation("e2", "ts-s2", "involves_sequence")));
        assertEquals("e1", outbox.pending(1).get(0).getEvent().getEventId());

        cache.putInstanceConfig(instance("p1", "s1", "temperature"));
        service.flushEvents();
        verify(client).link("g1", List.of(GraphApiClient.relation("e1", "ts-s1", "involves_sequence"),
                GraphApiClient.relation("e1", "ts-s2", "involves_sequence")));
        assertTrue(outbox.pending(1).isEmpty());
    }

    @Test
    void projectsViolationAndRecoveryThroughDurableOutbox() {
        cache.putInstanceConfig(instance("p1", "s1", "temperature"));
        TimeseriesEvent event = event();
        when(client.findEntity("g1", "event_p1_e1")).thenReturn(Optional.empty());
        when(client.createEntity(eq("g1"), eq("event_p1_e1"), eq("event"), anyMap())).thenReturn(
                new GraphApiClient.Entity("ev-id", "event_p1_e1", "event", "", Map.of("projectId", "p1", "eventId", "e1")));
        service.onEvent(event);
        assertEquals(1, new GraphEventOutbox(directory.toString()).pending(10).size());
        doThrow(new BusinessException("offline")).doNothing().when(client).link(anyString(), anyList());
        service.flushEvents();
        assertEquals(1, outbox.pending(10).size());
        service.flushEvents();
        assertTrue(outbox.pending(10).isEmpty());
        verify(client, times(2)).link("g1", List.of(GraphApiClient.relation("ev-id", "ts-s1", "involves_sequence")));
        event.setRecoveredAt(LocalDateTime.of(2026, 12, 10, 0, 1));
        service.onEvent(event);
        service.flushEvents();
        ArgumentCaptor<Map<String,Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(client, times(3)).updateAttributes(eq("g1"), any(), attrs.capture());
        assertEquals("RECOVERED", attrs.getValue().get("status"));
    }

    @Test
    void acknowledgementCannotDeleteNewerRecoveryJob() {
        outbox.enqueue(event());
        GraphEventOutbox.Job old = outbox.pending(1).get(0);
        TimeseriesEvent recovered = event();
        recovered.setRecoveredAt(LocalDateTime.now());
        outbox.enqueue(recovered);
        outbox.complete(old);
        assertEquals(1, outbox.pending(1).size());
        assertNotNull(outbox.pending(1).get(0).getEvent().getRecoveredAt());
    }

    @Test
    void projectsNonConstraintEventsWithFullAttributesAndSequenceLink() {
        cache.putInstanceConfig(instance("p1", "s1", "temperature"));
        TimeseriesEvent anomaly = new TimeseriesEvent();
        anomaly.setProjectId("p1");
        anomaly.setEventId("anomaly-1");
        anomaly.setEventName("model anomaly on s1");
        anomaly.setEventType("ANOMALY");
        anomaly.setEventSource("ANOMALY_SOURCE_MODEL_ANOMALY_DETECTION");
        anomaly.setEventLevel("HIGH");
        anomaly.setTaskId("task-1");
        anomaly.setConfirmStatus("PENDING");
        anomaly.setHandleStatus("UNHANDLED");
        anomaly.setRelatedSequences(List.of("s1"));
        anomaly.setEventTime(LocalDateTime.of(2026, 12, 10, 0, 0));
        when(client.findEntity("g1", "event_p1_anomaly-1")).thenReturn(Optional.empty());
        when(client.createEntity(eq("g1"), eq("event_p1_anomaly-1"), eq("event"), anyMap())).thenReturn(
                new GraphApiClient.Entity("ev-anomaly", "event_p1_anomaly-1", "event", "",
                        Map.of("projectId", "p1", "eventId", "anomaly-1")));

        service.onEvent(anomaly);
        assertEquals(1, outbox.pending(10).size());
        service.flushEvents();

        assertTrue(outbox.pending(10).isEmpty());
        ArgumentCaptor<Map<String, Object>> attrs = ArgumentCaptor.forClass(Map.class);
        verify(client).updateAttributes(eq("g1"), any(), attrs.capture());
        Map<String, Object> captured = attrs.getValue();
        assertEquals("ANOMALY", captured.get("eventType"));
        assertEquals("ANOMALY_SOURCE_MODEL_ANOMALY_DETECTION", captured.get("eventSource"));
        assertEquals("task-1", captured.get("taskId"));
        assertEquals("PENDING", captured.get("confirmStatus"));
        assertEquals("UNHANDLED", captured.get("handleStatus"));
        assertEquals("UNHANDLED", captured.get("status"));
        verify(client).link("g1", List.of(GraphApiClient.relation("ev-anomaly", "ts-s1", "involves_sequence")));
    }

    @Test
    void disabledIntegrationAndLegacyConfigDoNotSendRequests() {
        properties.setEnabled(false);
        service.bindInstance(new TimeseriesInstanceConfig(), null);
        service.onEvent(event());
        service.recordPoint(point("p1", "s1", 100L, 1));
        service.flushSamples();
        service.flushEvents();
        verifyNoInteractions(client);
        assertTrue(outbox.pending(1).isEmpty());
    }

    private TimeseriesInstanceConfig instance(String project, String sequence, String attribute) {
        TimeseriesInstanceConfig result = new TimeseriesInstanceConfig();
        result.setProjectId(project); result.setSequenceId(sequence); result.setDataType("double");
        result.setGraphId("g1"); result.setDeviceName("pump"); result.setAttributeName(attribute);
        result.setTimeseriesNodeId("ts-" + sequence);
        return result;
    }

    private IngestPointDTO point(String project, String sequence, long time, double value) {
        IngestPointDTO p = new IngestPointDTO();
        p.setProjectId(project); p.setSequenceId(sequence); p.setTime(time); p.setDoubleValue(value);
        return p;
    }

    private TimeseriesEvent event() {
        TimeseriesEvent e = new TimeseriesEvent();
        e.setProjectId("p1"); e.setEventId("e1"); e.setEventSource("CONSTRAINT_CHECK");
        e.setRelatedSequences(List.of("s1")); e.setRelatedRules(List.of("c1"));
        e.setEventTime(LocalDateTime.of(2026, 12, 10, 0, 0));
        return e;
    }
}
