package com.sfkg.timeseries.vo;

import java.time.LocalDateTime;

import lombok.Data;

@Data
public class EventListVO {

    private String projectId;
    private String eventId;
    private String eventName;
    private String eventType;
    private String eventSource;
    private String eventLevel;
    private String handleStatus;
    private LocalDateTime eventTime;
    private String taskId;
    private java.util.List<String> relatedSequences;
    private java.util.List<String> relatedRules;
    private Long windowStartMs;
    private Long windowEndMs;
    private String confirmStatus;
}
