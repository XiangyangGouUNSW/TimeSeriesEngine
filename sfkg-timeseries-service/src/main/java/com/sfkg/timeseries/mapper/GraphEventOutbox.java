package com.sfkg.timeseries.mapper;

import com.sfkg.timeseries.entity.TimeseriesEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Predicate;
import lombok.Data;
import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;

@Repository
public class GraphEventOutbox {
    private final LocalJsonTableStore<Job> store;

    public GraphEventOutbox(@Value("${timeseries.local-store-dir:data}") String directory) {
        store = new LocalJsonTableStore<>(directory, "graph-event-outbox.json", Job.class);
    }

    @Data
    public static class Job {
        private String version;
        private TimeseriesEvent event;
    }

    public synchronized void enqueue(TimeseriesEvent event) {
        TimeseriesEvent snapshot = new TimeseriesEvent();
        BeanUtils.copyProperties(event, snapshot);
        if (event.getRelatedSequences() != null) snapshot.setRelatedSequences(List.copyOf(event.getRelatedSequences()));
        if (event.getRelatedRules() != null) snapshot.setRelatedRules(List.copyOf(event.getRelatedRules()));
        Job job = new Job();
        job.setVersion(UUID.randomUUID().toString());
        job.setEvent(snapshot);
        store.upsert(old -> Objects.equals(old.getEvent().getProjectId(), event.getProjectId())
                && Objects.equals(old.getEvent().getEventId(), event.getEventId()), job);
    }

    public List<Job> pending(int limit) {
        return pending(limit, event -> true);
    }

    public synchronized List<Job> pending(int limit, Predicate<TimeseriesEvent> ready) {
        return store.readAll().stream().filter(job -> ready.test(job.getEvent()))
                .limit(Math.max(1, limit)).toList();
    }

    public synchronized void complete(Job job) {
        List<Job> rows = new ArrayList<>(store.readAll());
        rows.removeIf(row -> Objects.equals(row.getVersion(), job.getVersion()));
        store.writeAll(rows);
    }
}
