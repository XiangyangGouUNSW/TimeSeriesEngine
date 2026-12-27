package com.sfkg.timeseries.access;

import com.sfkg.timeseries.dto.PointEventsRequest;
import com.sfkg.timeseries.dto.WindowConfigSaveRequest;
import com.sfkg.timeseries.entity.TimeseriesEvent;
import com.sfkg.timeseries.mapper.WindowConfigCatalog;
import com.sfkg.timeseries.service.PointEvents;
import java.util.List;
import java.nio.file.Path;
import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class QueryContractTests {
    @Test void intervalsIgnoreDuplicatesAndProjectBoundaries() {
        var meta = new MeasurementMetadata(null);
        for (long t : new long[]{5000,0,1000,2000,4000,1000}) meta.observe("p","s",t);
        assertEquals(1000L,meta.median("p","s"));
        assertNull(meta.median("other","s"));
        meta.observe("p","a",2);
        meta.observe("p","a",4);
        meta.observe("p","a",9);
        assertEquals(4L,meta.median("p","a"));
    }

    @Test void eventMatchingUsesOnlyRequestedPointsAndExcludesRecovery() {
        var t = LocalDateTime.of(2026,12,25,10,0);
        var q = new PointEventsRequest();
        q.setProjectId("p");
        q.setPoints(List.of(new PointEventsRequest.Point("a",t),new PointEventsRequest.Point("a",t.plusMinutes(1)),
                new PointEventsRequest.Point("a",t.plusMinutes(2)),new PointEventsRequest.Point("b",t)));
        var rule = event(t,"p");
        rule.setRuleInstanceId("rule");
        rule.setEventSource("CONSTRAINT_CHECK");
        rule.setRecoveredAt(t.plusMinutes(2));
        var warning = event(t,"p");
        warning.setEventType("WARNING");
        var hits = PointEvents.match(q,List.of(rule,event(t,"p"),warning,event(t,"other")));
        assertEquals(2,hits.size());
        assertEquals(2,hits.get(0).events().size());
        assertEquals(1,hits.get(1).events().size());
        assertEquals("VIOLATION_INTERVAL",hits.get(1).events().get(0).matchType());
    }

    private TimeseriesEvent event(LocalDateTime time,String project) {
        var e = new TimeseriesEvent();
        e.setProjectId(project);
        e.setEventType("ANOMALY");
        e.setRelatedSequences(List.of("a"));
        e.setEventTime(time);
        return e;
    }

    @Test void savedWindowSurvivesReload(@TempDir Path temp) {
        var w = new WindowConfigSaveRequest();
        w.setProjectId("p");
        w.setWindowSizeMs(600000);
        new WindowConfigCatalog(temp.toString()).save(w);
        var catalog = new WindowConfigCatalog(temp.toString());
        assertEquals(600000,catalog.find("p").getWindowSizeMs());
        assertNull(catalog.find("other"));
    }
}
