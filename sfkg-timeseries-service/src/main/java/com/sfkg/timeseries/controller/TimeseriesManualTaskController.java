package com.sfkg.timeseries.controller;

import com.sfkg.timeseries.client.GrpcChannelRegistry;
import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.DownstreamUnavailableException;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.config.GrpcClientProperties;
import com.sfkg.timeseries.config.RetryPolicyProperties;
import com.sfkg.timeseries.grpc.AnalysisRunTaskOnceRequest;
import com.sfkg.timeseries.grpc.TaskAck;
import com.sfkg.timeseries.grpc.TimeseriesAnalysisServiceGrpc;
import io.grpc.StatusRuntimeException;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class TimeseriesManualTaskController {

    private final GrpcChannelRegistry channels;
    private final GrpcClientProperties properties;
    private final RetryPolicyProperties retryProperties;

    public TimeseriesManualTaskController(GrpcChannelRegistry channels, GrpcClientProperties properties,
                                          RetryPolicyProperties retryProperties) {
        this.channels = channels;
        this.properties = properties;
        this.retryProperties = retryProperties;
    }

    public record RunRequest(String projectId, String taskId) {}

    @PostMapping("/api/timeseries/forecast-tasks/run")
    public ApiResult<Map<String, Object>> runForecast(@RequestBody RunRequest request) {
        return run(request, "forecast", properties.getForecastAddress());
    }

    @PostMapping("/api/timeseries/anomaly-tasks/run")
    public ApiResult<Map<String, Object>> runAnomaly(@RequestBody RunRequest request) {
        return run(request, "anomaly", properties.getAnomalyAddress());
    }

    private ApiResult<Map<String, Object>> run(RunRequest request, String kind, String address) {
        String projectId = ProjectIdValidator.require(request.projectId());
        if (request.taskId() == null || request.taskId().isBlank()) {
            throw new BusinessException("taskId is required");
        }
        if (!properties.isAnalysisEnabled() || address == null || address.isBlank()) {
            throw new DownstreamUnavailableException("Analysis is not configured", null);
        }
        TaskAck ack;
        try {
            ack = TimeseriesAnalysisServiceGrpc.newBlockingStub(channels.getChannel(address))
                    .withDeadlineAfter(retryProperties.getResponseTimeoutMillis(), TimeUnit.MILLISECONDS)
                    .runTaskOnce(AnalysisRunTaskOnceRequest.newBuilder().setProjectId(projectId)
                            .setTaskId(request.taskId()).setTaskKind(kind).build());
        } catch (StatusRuntimeException error) {
            throw new DownstreamUnavailableException("Analysis did not acknowledge the manual task", error);
        }
        if (!ack.getAccepted()) {
            throw new BusinessException(ack.getMessage());
        }
        return ApiResult.success("analysis task queued", Map.of("taskId", ack.getTaskId(), "status", "queued"));
    }
}
