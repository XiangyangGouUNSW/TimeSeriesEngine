package com.sfkg.timeseries.dto;

import lombok.Data;

@Data
public class ConstraintStatusUpdateRequest {
    private String projectId;

    private String constraintId;
    /** 约束组（具名规则）标识；与 ruleInstanceId 一起定位一个约束组实例，按组批量启停时使用。 */
    private String ruleSetId;
    /** 规则实例标识（服务端按设备生成），与 ruleSetId 一起唯一定位一个约束组实例。 */
    private String ruleInstanceId;
    private String confirmStatus;
    private String effectiveStatus;
}
