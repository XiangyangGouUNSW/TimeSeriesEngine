package com.sfkg.timeseries.dto;

import java.util.List;

import com.sfkg.timeseries.entity.ConstraintRuleSetInstance;

import lombok.Data;

@Data
public class ForecastTaskSaveRequest {
    private String projectId;

    private String taskId;
    private String taskName;
    private Long runIntervalSeconds;
    private List<String> forecastObjects;
    private List<String> featureSequenceIds;
    private String forecastHorizon;
    private Long observationWindowMs;
    private Integer minimumPoints;
    private String modelKey;
    private List<ConstraintRuleSetInstance> ruleSetInstances;
    private List<String> constraintIds;
    private String warningRule;
    private String status;
}
