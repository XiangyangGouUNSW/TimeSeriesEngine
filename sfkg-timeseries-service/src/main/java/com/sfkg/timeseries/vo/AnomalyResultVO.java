package com.sfkg.timeseries.vo;

import java.time.LocalDateTime;
import java.util.List;
import lombok.Data;

@Data
public class AnomalyResultVO {

    private String projectId;
    private java.time.LocalDateTime lastRunTime;
    private String resultId;
    private String taskId;
    private String sequenceId;
    private List<String> sequenceIds;
    private String anomalyLevel;
    private String eventType;
    private LocalDateTime eventTime;
    private Long windowStartMs;
    private Long windowEndMs;
    private List<Long> forecastTimesMs;
    private String triggerBasis;
    private String source;
    private List<String> constraintIds;
    private String ruleSetId;
    private String ruleInstanceId;
    private List<Double> values;
    private String status;
    private String message;
}
