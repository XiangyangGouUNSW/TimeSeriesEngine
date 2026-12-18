package com.sfkg.timeseries.entity;

import java.time.LocalDateTime;
import lombok.Data;

@Data
public class TimeseriesInstanceConfig {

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
    private String graphId;
    private String timeseriesNodeId;
    private String dataSourceId;
    private String accessStatus;
    private String dataType;
    private String seriesKind;
    private LocalDateTime lastDataTime;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private String createUser;
    private String updateUser;
}
