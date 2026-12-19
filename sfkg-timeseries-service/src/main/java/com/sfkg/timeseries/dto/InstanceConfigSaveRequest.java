package com.sfkg.timeseries.dto;

import lombok.Data;

@Data
public class InstanceConfigSaveRequest {
    private String projectId;

    private String sequenceId;
    private String instanceName;
    private String externalSequenceId;
    private String categoryId;
    private String deviceInstanceId;
    private String deviceName;
    private String deviceKey;
    private String attributeName;
    private String propertyIri;
    private String graphId;
    private String dataSourceId;
    private String dataType;
    private String seriesKind;
    private String accessStatus;
}
