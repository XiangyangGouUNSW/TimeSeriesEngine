package com.sfkg.timeseries.vo;

import com.sfkg.timeseries.entity.TimeseriesConstraint;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import lombok.Data;

@Data
public class ConstraintVO {

    private String projectId;
    private tools.jackson.databind.JsonNode conditionTree;
    private Long durationMs;
    private String eventLevel;
    private String alarmMode;
    private Long cooldownMs;
    private String condition;
    private String rangeMode;

    private String productKey;
    private String constraintId;
    private String constraintName;
    private Map<String, String> variableMapping;
    private String constraintDescription;
    private String constraintExpression;
    private Double lowerBound;
    private Double upperBound;
    private Boolean lowerInclusive;
    private Boolean upperInclusive;
    private String kind;
    private List<TimeseriesConstraint.ConstraintTermItem> terms;
    private String orGroupId;
    private String ruleSetId;
    private String ruleInstanceId;
    private String effectiveStatus;
    private String confirmStatus;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private String createUser;
    private String updateUser;
}
