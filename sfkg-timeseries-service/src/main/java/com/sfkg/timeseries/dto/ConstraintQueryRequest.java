package com.sfkg.timeseries.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class ConstraintQueryRequest {
    private String projectId;
    private String productKey;

    private String constraintId;
    private String constraintName;
    /** 约束组（具名规则）标识，按约束组查询时使用。 */
    private String ruleSetId;
    /** 规则实例标识（服务端按设备生成），与 ruleSetId 一起唯一标识一个约束组实例。 */
    private String ruleInstanceId;
    private String effectiveStatus;
    private String confirmStatus;
    private String keyword;
    private String kind;
}
