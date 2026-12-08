package com.sfkg.timeseries.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;
import lombok.Data;

/**
 * 批量创建一个旧式 OR 组，或为一个具名组合提交多条子约束。
 */
@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class ConstraintBatchSaveRequest {

    private String projectId;

    /** 旧接口的公共 OR 组 ID。指定 ruleSetId 时由各成员填写 OR 组。 */
    private String orGroupId;

    private String ruleSetId;
    private String ruleInstanceId;

    /** 组成员约束列表（至少 1 条）。 */
    private List<ConstraintSaveRequest> constraints;
}
