package com.sfkg.timeseries.controller;

import static com.sfkg.timeseries.common.JsonSuccessResponse.returnSuccess;

import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.DownstreamSyncValidator;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest;
import com.sfkg.timeseries.service.DerivedSeriesConfigValidator;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/timeseries/derived-series")
public class TimeseriesDerivedSeriesController {

    private final TimeseriesCoreGrpcClient coreGrpcClient;
    private final DerivedSeriesConfigValidator validator;

    @org.springframework.beans.factory.annotation.Autowired
    private com.sfkg.timeseries.mapper.DerivedSequenceCatalog derivedSequences;

    public TimeseriesDerivedSeriesController(TimeseriesCoreGrpcClient coreGrpcClient,
            DerivedSeriesConfigValidator validator) {
        this.coreGrpcClient = coreGrpcClient;
        this.validator = validator;
    }

    @org.springframework.web.bind.annotation.GetMapping
    public ApiResult<java.util.List<DerivedSeriesConfigSaveRequest.DerivedSeriesConfigItem>> list(
            @org.springframework.web.bind.annotation.RequestAttribute("businessProject") String project) {
        return returnSuccess("derived series query success", derivedSequences.list(project));
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> syncDerivedSeries(@RequestBody DerivedSeriesConfigSaveRequest request) {
        if (request == null) {
            throw new BusinessException("derived series request must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        validator.validate(request.getProjectId(), request.getItems());
        DownstreamSyncValidator.requireSuccess("Core", coreGrpcClient.syncDerivedSeriesConfigs(request));
        if (derivedSequences != null) derivedSequences.save(request);
        return returnSuccess("derived series config sync success");
    }
}
