package com.sfkg.timeseries.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.sfkg.timeseries.config.GraphApiProperties;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.mapper.GraphEventOutbox;
import com.sfkg.timeseries.mapper.TimeseriesEventMapper;
import java.time.LocalDateTime;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
        "timeseries.local-store-dir=target/graph-context-test",
        "timeseries.project-catalog-file=target/graph-context-test/projects.json",
        "timeseries.auth.user-file=target/graph-context-test/users.json",
        "timeseries.auth.bootstrap-username=graph-test-admin",
        "timeseries.auth.bootstrap-password=graph-test-only-password",
        "timeseries.data-ingest.enabled=false", "timeseries.data-ingest.read-from-gstore=false",
        "timeseries.grpc.sparql-enabled=false", "timeseries.grpc.core-enabled=false", "timeseries.grpc.analysis-enabled=false",
        "timeseries.graph-api.enabled=false", "timeseries.graph-api.event-flush-millis=1000000",
        "timeseries.graph-api.update-interval-millis=1000000"
})
class GraphEventContextTests {
    @Autowired GraphApiProperties properties;
    @Autowired TimeseriesEventMapper mapper;
    @Autowired GraphEventOutbox outbox;

    @Test
    void persistedViolationAndRecoveryPublishActualSpringEvents() {
        properties.setEnabled(true);
        try {
            TimeseriesEvent event = new TimeseriesEvent();
            event.setProjectId("context-project");
            event.setEventId("context-event");
            event.setEventSource("CONSTRAINT_CHECK");
            event.setRelatedSequences(List.of("context-sequence"));
            mapper.insert(event);
            assertEquals(1, outbox.pending(10).size());
            event.setRecoveredAt(LocalDateTime.now());
            mapper.updateLocal(event);
            assertEquals(1, outbox.pending(10).size());
            assertNotNull(outbox.pending(10).get(0).getEvent().getRecoveredAt());
            outbox.complete(outbox.pending(10).get(0));
        } finally {
            properties.setEnabled(false);
        }
    }
}
