package com.sfkg.timeseries.mapper;

import com.sfkg.timeseries.entity.TimeseriesConstraint;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class ConstraintSwitchJournal {
    public record Entry(String project, long revision, List<TimeseriesConstraint> previous,
                        List<TimeseriesConstraint> next) {}

    private final LocalJsonTableStore<Entry> store;

    public ConstraintSwitchJournal(@Value("${timeseries.local-store-dir:data}") String directory) {
        store = new LocalJsonTableStore<>(directory, "constraint-switch-journal.json", Entry.class);
    }

    public Entry pending() {
        return store.readAll().stream().findFirst().orElse(null);
    }

    public void prepare(Entry entry) {
        store.writeAll(List.of(entry));
    }

    public void clear() {
        store.writeAll(List.of());
    }
}
