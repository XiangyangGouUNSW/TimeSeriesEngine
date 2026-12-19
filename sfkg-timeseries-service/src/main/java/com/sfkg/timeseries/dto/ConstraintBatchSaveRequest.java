package com.sfkg.timeseries.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;
import lombok.Data;


@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class ConstraintBatchSaveRequest {

    private String projectId;
    private String productKey;

    private String ruleSetId;

    /** 组成员约束列表（至少 1 条）。 */
    private List<ConstraintSaveRequest> constraints;
}
