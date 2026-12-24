package com.sfkg.timeseries.access;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.common.BusinessException;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/timeseries/derived-series-templates")
class DerivedTemplateController {
    private final AccessCatalog catalog;
    private final DerivedTemplates templates;
    private final TemplateReconciler reconciler;

    private String project(String query,ObjectNode body) {
        if (body.has("projectId")) {
            var id = body.remove("projectId");
            if (!id.isTextual() || query!=null && !query.equals(id.textValue()))
                throw new BusinessException(ApiResult.INVALID,"项目 ID 无效或不一致");
            query = id.textValue();
        }
        return catalog.project(query);
    }

    @GetMapping
    Object list(@RequestParam(required=false) String projectId, @RequestParam(required=false) String productKey) {
        String project = catalog.project(projectId);
        return AccessController.ok(templates.plan(project,productKey,reconciler.index(project),null));
    }

    @PostMapping
    Object create(@RequestParam(required=false) String projectId,@RequestBody Map<String,Object> input) {
        ObjectNode body = AccessModels.JSON.valueToTree(input);
        return AccessController.ok(templates.save(project(projectId,body),null,body));
    }

    @PutMapping("/{id}")
    Object update(@RequestParam(required=false) String projectId,@PathVariable String id,
                  @RequestBody Map<String,Object> input) {
        ObjectNode body = AccessModels.JSON.valueToTree(input);
        return AccessController.ok(templates.save(project(projectId,body),id,body));
    }

    @PatchMapping("/{id}/status")
    Object status(@RequestParam(required=false) String projectId,@PathVariable String id,
                  @RequestBody Map<String,Object> input) {
        ObjectNode body = AccessModels.JSON.valueToTree(input);
        String project = project(projectId,body);
        DerivedFormula.require(body.size()==1,"请只提交模板状态");
        return AccessController.ok(templates.status(project,id,DerivedFormula.field(body,"status")));
    }

    @DeleteMapping("/{id}")
    Object delete(@RequestParam(required=false) String projectId,@PathVariable String id) {
        templates.status(catalog.project(projectId),id,null);
        return ApiResult.success();
    }

    @ExceptionHandler(AccessModels.Failure.class)
    ResponseEntity<ApiResult<Void>> failure(AccessModels.Failure ex) {
        return switch (ex.status) {
            case 404 -> ResponseEntity.status(404).body(ApiResult.fail(ApiResult.DATA_MISSING,"未找到派生模板或超级表"));
            case 409 -> ResponseEntity.ok(ApiResult.fail(ApiResult.DATA_CONFLICT,ex.getMessage()));
            case 422 -> ResponseEntity.ok(ApiResult.fail(ApiResult.INVALID,"请检查项目 ID"));
            default -> ResponseEntity.status(503).body(ApiResult.fail(ApiResult.UNAVAILABLE,"派生模板目录不可用"));
        };
    }
}
