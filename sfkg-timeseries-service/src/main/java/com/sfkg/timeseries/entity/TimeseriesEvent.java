package com.sfkg.timeseries.entity;

import java.time.LocalDateTime;
import java.util.List;
import lombok.Data;

@Data
public class TimeseriesEvent {

    private String projectId;
    private String eventId;
    private String eventName;
    private String eventType;
    private String eventSource;
    private String taskId;
    private List<String> relatedSequences;
    private List<String> relatedRules;
    private String eventDescription;
    private String eventLevel;
    private LocalDateTime eventTime;
    private Long windowStartMs;
    private Long windowEndMs;
    private List<Long> forecastTimesMs;
    private String triggerBasis;
    private List<Double> forecastValues;
    private String confirmStatus;
    private String handleStatus;
    private String ruleSetId;
    private String ruleInstanceId;
    private LocalDateTime recoveredAt;
    private String diagnosisResult;
    private String diagnosisBasis;
    private String disposalResult;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private String createUser;
    private String updateUser;
}
