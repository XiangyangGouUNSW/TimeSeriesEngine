package com.sfkg.timeseries.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;
import lombok.Data;


@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class ConstraintBatchSaveRequest {

    private String projectId;
    private tools.jackson.databind.JsonNode conditionTree;
    private Long durationMs;
    private String eventLevel;
    private String alarmMode;
    private Long cooldownMs;
    private String condition;
    private String ruleInstanceId;
    private String rangeMode;

    private String productKey;

    private String ruleSetId;

    /** 组成员约束列表（至少 1 条）。 */
    private List<ConstraintSaveRequest> constraints;
}
