package com.sfkg.timeseries.vo;

import java.util.List;
import lombok.Data;

/**
 * 约束组（具名规则实例）视图：以约束组为单位返回，成员放在 constraints 中。
 * 约束组实例由 ruleSetId + ruleInstanceId 唯一标识（ruleInstanceId 由服务端按设备生成）。
 */
@Data
public class ConstraintGroupVO {

    private String projectId;
    private tools.jackson.databind.JsonNode conditionTree;
    private Long durationMs;
    private String eventLevel;
    private String alarmMode;
    private Long cooldownMs;
    private String condition;

    private String productKey;
    private String ruleSetId;
    private String ruleInstanceId;
    private Integer memberCount;
    private Integer instanceCount;
    private String effectiveStatus;
    private String confirmStatus;
    private List<String> orGroupIds;
    private List<ConstraintVO> constraints;
}
