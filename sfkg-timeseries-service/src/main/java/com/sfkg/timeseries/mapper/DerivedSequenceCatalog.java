package com.sfkg.timeseries.mapper;

import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest.DerivedSeriesConfigItem;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DerivedSequenceCatalog {
    private record Entry(String project, String id, DerivedSeriesConfigItem config) {}
    public record Binding(String project, String id, String graph, String device, String node, String relation) {}
    private final LocalJsonTableStore<Binding> bindings;
    private final LocalJsonTableStore<Entry> store;

    public DerivedSequenceCatalog(@Value("${timeseries.local-store-dir:data}") String directory) {
        bindings = new LocalJsonTableStore<>(directory, "derived-graph-bindings.json", Binding.class);
        store = new LocalJsonTableStore<>(directory, "derived-series.json", Entry.class);
    }

    public List<Binding> bindings() { return bindings.readAll(); }

    public void remember(Binding binding) {
        bindings.upsert(b -> b.project().equals(binding.project()) && b.id().equals(binding.id()), binding);
    }

    public void forget(Binding binding) {
        var rows = bindings.readAll();
        if (rows.remove(binding)) bindings.writeAll(rows);
    }

    public void forEachConfig(java.util.function.BiConsumer<String, DerivedSeriesConfigItem> consumer) {
        store.readAll().forEach(e -> consumer.accept(e.project(), e.config()));
    }

    public boolean contains(String project, String id) {
        return store.readAll().stream().anyMatch(e -> e.project().equals(project) && e.id().equals(id));
    }

    public synchronized List<DerivedSeriesConfigItem> list(String project) {
        return store.readAll().stream().filter(e -> e.project().equals(project))
                .map(Entry::config).toList();
    }

    public synchronized void save(DerivedSeriesConfigSaveRequest request) {
        var ids = new HashSet<String>();
        request.getItems().forEach(item -> ids.add(item.getDerivedSequenceId()));
        List<Entry> entries = new ArrayList<>(store.readAll());
        entries.removeIf(e -> e.project().equals(request.getProjectId()) && ids.contains(e.id()));
        request.getItems().forEach(item -> entries.add(
                new Entry(request.getProjectId(), item.getDerivedSequenceId(), item)));
        store.writeAll(entries);
    }
}
