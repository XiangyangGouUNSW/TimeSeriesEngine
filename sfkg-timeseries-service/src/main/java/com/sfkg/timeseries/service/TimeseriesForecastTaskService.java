package com.sfkg.timeseries.service;

import com.sfkg.timeseries.dto.ForecastTaskSaveRequest;
import com.sfkg.timeseries.dto.TaskQueryRequest;
import com.sfkg.timeseries.dto.TaskStatusUpdateRequest;
import com.sfkg.timeseries.vo.ForecastTaskVO;
import java.util.List;

public interface TimeseriesForecastTaskService {

    String applyTemplate(ForecastTaskSaveRequest request, com.sfkg.timeseries.dto.TemplateOrigin origin);

    void deleteGenerated(String project, String taskId, String templateId);

    String saveForecastTask(ForecastTaskSaveRequest request);

    String createForecastTask(ForecastTaskSaveRequest request);

    List<ForecastTaskVO> listForecastTasks();

    List<ForecastTaskVO> listForecastTasks(TaskQueryRequest request);

    void updateForecastTaskStatus(TaskStatusUpdateRequest request);

    void validateForecastObjects(ForecastTaskSaveRequest request);

    void validateForecastHorizon(String forecastHorizon);

    void syncForecastTaskToForecastService(String taskId);
}
