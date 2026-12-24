package com.sfkg.timeseries.controller;

import static com.sfkg.timeseries.common.JsonSuccessResponse.returnSuccess;

import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.common.BusinessException;
import java.util.Map;
import java.util.UUID;
import com.sfkg.timeseries.dto.CategoryQueryRequest;
import com.sfkg.timeseries.dto.CategorySaveRequest;
import com.sfkg.timeseries.dto.CategoryStatusUpdateRequest;
import com.sfkg.timeseries.dto.ConstraintBatchSaveRequest;
import com.sfkg.timeseries.dto.ConstraintQueryRequest;
import com.sfkg.timeseries.dto.ConstraintSaveRequest;
import com.sfkg.timeseries.dto.ConstraintStatusUpdateRequest;
import com.sfkg.timeseries.dto.RelationQueryRequest;
import com.sfkg.timeseries.dto.RelationSaveRequest;
import com.sfkg.timeseries.dto.RelationStatusUpdateRequest;
import com.sfkg.timeseries.service.TimeseriesSemanticService;
import com.sfkg.timeseries.vo.CategoryVO;
import com.sfkg.timeseries.vo.ConstraintGroupVO;
import com.sfkg.timeseries.vo.ConstraintVO;
import com.sfkg.timeseries.vo.RelationVO;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/timeseries/semantic")
public class TimeseriesSemanticController {

    private final TimeseriesSemanticService semanticService;

    public TimeseriesSemanticController(TimeseriesSemanticService semanticService) {
        this.semanticService = semanticService;
    }

    @GetMapping(value = "/categories", produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<CategoryVO>> listCategories(@RequestAttribute("businessProject") String projectId) {
        var request = new CategoryQueryRequest();
        request.setProjectId(projectId);
        List<CategoryVO> data = semanticService.listCategories(request);
        return returnSuccess("semantic category query success", data);
    }

    @PostMapping(value = "/categories/query", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<CategoryVO>> listCategoriesByJson(@RequestBody CategoryQueryRequest request) {
        List<CategoryVO> data = semanticService.listCategories(request);
        return returnSuccess("semantic category query success", data);
    }

    @PostMapping(value = "/categories", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> saveCategory(@RequestBody CategorySaveRequest request) {
        semanticService.createCategory(request);
        return returnSuccess("semantic category save success");
    }

    @PutMapping(value = "/categories", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> updateCategory(@RequestBody CategorySaveRequest request) {
        semanticService.saveCategory(request);
        return returnSuccess("semantic category update success");
    }

    @PatchMapping(value = "/categories/status", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> updateCategoryStatus(@RequestBody CategoryStatusUpdateRequest request) {
        semanticService.updateCategoryStatus(request);
        return returnSuccess("semantic category status update success");
    }

    @GetMapping(value = "/constraints", produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<ConstraintVO>> listConstraints(@RequestAttribute("businessProject") String projectId) {
        var request = new ConstraintQueryRequest();
        request.setProjectId(projectId);
        List<ConstraintVO> data = semanticService.listConstraints(request);
        return returnSuccess("semantic constraint query success", data);
    }

    @PostMapping(value = "/constraints/query", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<ConstraintVO>> listConstraintsByJson(@RequestBody ConstraintQueryRequest request) {
        List<ConstraintVO> data = semanticService.listConstraints(request);
        return returnSuccess("semantic constraint query success", data);
    }

    @PostMapping(value = "/constraints/query-by-kind", consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<ConstraintVO>> listConstraintsByKind(@RequestBody ConstraintQueryRequest request) {
        if (request.getKind() == null || request.getKind().isBlank()) {
            throw new BusinessException("kind must not be blank");
        }
        return returnSuccess("semantic constraint query success", semanticService.listConstraints(request));
    }

    @PostMapping(value = "/constraints/groups/query", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<ConstraintGroupVO>> listConstraintGroupsByJson(@RequestBody ConstraintQueryRequest request) {
        List<ConstraintGroupVO> data = semanticService.listConstraintGroups(request);
        return returnSuccess("semantic constraint group query success", data);
    }

    @PostMapping(value = "/constraints", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Map<String, String>> saveConstraint(@RequestBody ConstraintSaveRequest request) {
        request.setRangeMode(writeRangeMode(request.getRangeMode()));
        String id = semanticService.createConstraint(request);
        return returnSuccess("semantic constraint save success", Map.of("constraintId", id));
    }

    @PostMapping(value = "/constraints/batch", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Map<String, Object>> saveConstraintBatch(@RequestBody ConstraintBatchSaveRequest request) {
        if (request.getRuleSetId() == null || request.getRuleSetId().isBlank()) {
            request.setRuleSetId(UUID.randomUUID().toString());
        } else {
            request.setRuleSetId(request.getRuleSetId().trim());
        }
        request.setRangeMode(writeRangeMode(request.getRangeMode()));
        List<String> ids = semanticService.createConstraintBatch(request);
        return returnSuccess("semantic constraint batch save success",
                Map.of("ruleSetId", request.getRuleSetId(), "constraintIds", ids));
    }

    @PutMapping(value = "/constraints", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> updateConstraint(@RequestBody ConstraintSaveRequest request) {
        semanticService.saveConstraint(request);
        return returnSuccess("semantic constraint update success");
    }

    private String writeRangeMode(String mode) {
        if (mode == null) return "ABNORMAL";
        if (!java.util.Set.of("ABNORMAL", "NORMAL").contains(mode)) throw new BusinessException("invalid rangeMode");
        return mode;
    }

    @PutMapping(value = "/constraints/groups", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> replaceConstraintGroup(@RequestBody ConstraintBatchSaveRequest request) {
        semanticService.replaceConstraintGroup(request);
        return returnSuccess("semantic constraint group update success");
    }

    @DeleteMapping("/constraints/groups/{ruleSetId}")
    public ApiResult<Void> deleteConstraintGroup(@RequestAttribute("businessProject") String project,
            @PathVariable String ruleSetId, @RequestParam String ruleInstanceId) {
        semanticService.deleteConstraintGroup(project, ruleSetId, ruleInstanceId);
        return returnSuccess("semantic constraint group delete success");
    }

    @DeleteMapping("/constraints/{constraintId}")
    public ApiResult<Void> deleteConstraint(@RequestAttribute("businessProject") String project,
            @PathVariable String constraintId) {
        semanticService.deleteConstraint(project, constraintId);
        return returnSuccess("semantic constraint delete success");
    }

    @PatchMapping(value = "/constraints/status", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> updateConstraintStatus(@RequestBody ConstraintStatusUpdateRequest request) {
        semanticService.updateConstraintStatus(request);
        return returnSuccess("semantic constraint status update success");
    }

    @GetMapping(value = "/relations", produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<RelationVO>> listRelations(@RequestAttribute("businessProject") String projectId) {
        var request = new RelationQueryRequest();
        request.setProjectId(projectId);
        List<RelationVO> data = semanticService.listRelations(request);
        return returnSuccess("semantic relation query success", data);
    }

    @PostMapping(value = "/relations/query", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<List<RelationVO>> listRelationsByJson(@RequestBody RelationQueryRequest request) {
        List<RelationVO> data = semanticService.listRelations(request);
        return returnSuccess("semantic relation query success", data);
    }

    @PostMapping(value = "/relations", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> saveRelation(@RequestBody RelationSaveRequest request) {
        semanticService.createRelation(request);
        return returnSuccess("semantic relation save success");
    }

    @PutMapping(value = "/relations", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> updateRelation(@RequestBody RelationSaveRequest request) {
        semanticService.saveRelation(request);
        return returnSuccess("semantic relation update success");
    }

    @PatchMapping(value = "/relations/status", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ApiResult<Void> updateRelationStatus(@RequestBody RelationStatusUpdateRequest request) {
        semanticService.updateRelationStatus(request);
        return returnSuccess("semantic relation status update success");
    }
}
