package com.sfkg.timeseries.access;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.common.BusinessException;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/timeseries/{kind:forecast|anomaly}-task-templates")
class TaskTemplateController {
    private final AccessCatalog catalog;
    private final TaskTemplates templates;

    private String project(String query, ObjectNode body) {
        if (body != null && body.has("projectId")) {
            var value = body.remove("projectId");
            if (!value.isTextual() || query != null && !query.equals(value.textValue()))
                throw new BusinessException(ApiResult.INVALID,"项目 ID 无效或不一致");
            query = value.textValue();
        }
        return catalog.project(query);
    }

    @GetMapping
    Object list(@PathVariable String kind, @RequestParam(required=false) String projectId,
                @RequestParam(required=false) String productKey) {
        return AccessController.ok(templates.list(project(projectId,null),kind,productKey));
    }

    @PostMapping
    Object create(@PathVariable String kind, @RequestParam(required=false) String projectId,
                  @RequestBody java.util.Map<String,Object> input) {
        ObjectNode body = AccessModels.JSON.valueToTree(input);
        return AccessController.ok(templates.save(project(projectId,body),kind,null,body));
    }

    @PutMapping("/{id}")
    Object update(@PathVariable String kind, @PathVariable String id, @RequestParam(required=false) String projectId,
                  @RequestBody java.util.Map<String,Object> input) {
        ObjectNode body = AccessModels.JSON.valueToTree(input);
        return AccessController.ok(templates.save(project(projectId,body),kind,id,body));
    }

    @PatchMapping("/{id}/status")
    Object status(@PathVariable String kind, @PathVariable String id, @RequestParam(required=false) String projectId,
                  @RequestBody java.util.Map<String,Object> input) {
        ObjectNode body = AccessModels.JSON.valueToTree(input);
        String project = project(projectId,body);
        if (body.size()!=1 || !body.path("status").isTextual())
            throw new BusinessException(ApiResult.ANALYSIS_INVALID,"请只提交模板状态");
        return AccessController.ok(templates.status(project,kind,id,body.get("status").asText()));
    }

    @DeleteMapping("/{id}")
    Object delete(@PathVariable String kind, @PathVariable String id, @RequestParam(required=false) String projectId) {
        templates.status(project(projectId,null),kind,id,null);
        return ApiResult.success();
    }

    @ExceptionHandler(AccessModels.Failure.class)
    org.springframework.http.ResponseEntity<ApiResult<Void>> failure(AccessModels.Failure ex) {
        if (ex.status>=500) return org.springframework.http.ResponseEntity.status(503)
                .body(ApiResult.fail(ApiResult.UNAVAILABLE,"模板目录不可用"));
        if (ex.status==404) return org.springframework.http.ResponseEntity.status(404)
                .body(ApiResult.fail(ApiResult.ANALYSIS_MISSING,"当前项目中未找到模板或超级表"));
        return org.springframework.http.ResponseEntity.ok(ApiResult.fail(ApiResult.INVALID,"请检查项目 ID"));
    }
}
