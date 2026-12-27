package com.sfkg.timeseries.vo;

import java.time.LocalDateTime;
import lombok.Data;

@Data
public class InstanceConfigVO {

    private String projectId;
    private String sequenceId;
    private String instanceName;
    private String externalSequenceId;
    private String categoryId;
    private String categoryName;
    private String deviceInstanceId;
    private String graphDeviceId;
    private String graphDeviceName;
    private String deviceName;
    private String deviceKey;
    private String attributeName;
    private String propertyIri;
    private String graphId;
    private String timeseriesNodeId;
    private String dataSourceId;
    private String unit;
    private Long samplingIntervalMs;
    private String accessStatus;
    private String dataType;
    private String seriesKind;
    private LocalDateTime lastDataTime;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private String createUser;
    private String updateUser;
}
