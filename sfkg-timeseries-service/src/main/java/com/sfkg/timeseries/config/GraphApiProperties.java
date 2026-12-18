package com.sfkg.timeseries.config;

import lombok.Data;
import lombok.ToString;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "timeseries.graph-api")
public class GraphApiProperties {
    private boolean enabled;
    private String endpoint = "http://127.0.0.1:8004/internal/v1";
    @ToString.Exclude
    private String bearerToken;
    private String sceneIds;
    private long timeoutMillis = 5000;
    private long updateIntervalMillis = 10000;
    private int eventBatchSize = 100;
    private int bindingBatchSize = 20;
    private String timeseriesType = "timeseries";
    private String eventType = "event";
    private String deviceRelation = "has_timeseries";
    private String eventRelation = "involves_sequence";
}
