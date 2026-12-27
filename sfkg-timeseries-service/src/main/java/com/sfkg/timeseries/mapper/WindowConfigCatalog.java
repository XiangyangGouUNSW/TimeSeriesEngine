package com.sfkg.timeseries.mapper;

import com.sfkg.timeseries.dto.WindowConfigSaveRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.util.ArrayList;

@Component
public class WindowConfigCatalog {
    private final LocalJsonTableStore<WindowConfigSaveRequest> store;

    public WindowConfigCatalog(@Value("${timeseries.local-store-dir:data}") String directory) {
        store = new LocalJsonTableStore<>(directory,"window-config.json",WindowConfigSaveRequest.class);
    }

    public synchronized WindowConfigSaveRequest find(String project) {
        return store.readAll().stream().filter(w -> project.equals(w.getProjectId())).findFirst().orElse(null);
    }

    public synchronized void save(WindowConfigSaveRequest request) {
        var rows = new ArrayList<>(store.readAll());
        rows.removeIf(w -> request.getProjectId().equals(w.getProjectId()));
        rows.add(request);
        store.writeAll(rows);
    }
}
