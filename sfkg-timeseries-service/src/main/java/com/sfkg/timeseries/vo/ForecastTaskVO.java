package com.sfkg.timeseries.vo;

import java.time.LocalDateTime;
import java.util.List;

import com.sfkg.timeseries.entity.ConstraintRuleSetInstance;

import lombok.Data;

@Data
public class ForecastTaskVO {

    private String projectId;
    private String taskId;
    private String taskSource = "MANUAL";
    private String templateId;
    private String productKey;
    private String deviceInstanceId;
    private Long templateVersion;
    private String taskName;
    private Long runIntervalSeconds;
    private List<String> forecastObjects;
    private List<String> featureSequenceIds;
    private String forecastHorizon;
    private Long observationWindowMs;
    private Integer minimumPoints;
    private String modelKey;
    private List<String> constraintIds;
    private List<ConstraintRuleSetInstance> ruleSetInstances;
    private String warningRule;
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
