package com.sfkg.timeseries.entity;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;

/**
 * 规则实例引用：由前端在任务里显式指定，服务端只做透传，不再按规则组扫描约束展开实例。
 */
@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class ConstraintRuleSetInstance {
    private String ruleSetId;
    private String ruleInstanceId;
}
