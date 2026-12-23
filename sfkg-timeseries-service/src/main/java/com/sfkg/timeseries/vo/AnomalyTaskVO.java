package com.sfkg.timeseries.vo;

import java.time.LocalDateTime;
import java.util.List;
import lombok.Data;

@Data
public class AnomalyTaskVO {

    private String projectId;
    private String taskId;
    private String taskSource = "MANUAL";
    private String templateId;
    private String productKey;
    private String deviceInstanceId;
    private Long templateVersion;
    private String taskName;
    private Long runIntervalSeconds;
    private java.time.LocalDateTime historyStartTime;
    private java.time.LocalDateTime historyEndTime;
    private List<String> sequenceIds;
    private List<String> methods;
    private String warningRule;
    private Integer contextLength;
    private Long slideStepMs;
    private Integer minimumPoints;
    private List<String> constraintIds;
    private String status;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private String createUser;
    private String updateUser;
    private Integer eventCount;
    private String lastRunId;
    private String lastRunStatus;
    private java.time.LocalDateTime lastRunTime;
}
