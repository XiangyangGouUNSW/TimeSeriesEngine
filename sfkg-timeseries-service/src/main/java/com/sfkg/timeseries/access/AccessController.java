package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import java.util.*;
import com.sfkg.timeseries.common.ApiResult;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/timeseries")
class AccessController {
    private final AccessCatalog catalog;
    private final KafkaIngestService ingest;
    private final DeviceQueries queries;

    private final DeviceCascade cascade;

    AccessController(AccessCatalog catalog, KafkaIngestService ingest, DeviceQueries queries, DeviceCascade cascade) {
        this.cascade = cascade;
        this.catalog = catalog;
        this.ingest = ingest;
        this.queries = queries;
    }
    static ApiResult<Object> ok(Object data) {
        if (data instanceof com.fasterxml.jackson.databind.JsonNode
                || data instanceof List<?> l && !l.isEmpty() && l.get(0) instanceof com.fasterxml.jackson.databind.JsonNode)
            data = JSON.convertValue(data,Object.class);
        return ApiResult.success(data);
    }

    private String requestProject(String query,Map<String,Object> body) {
        Object field = body.remove("projectId");
        check(field == null || field instanceof String,"projectId must be a string");
        check(query == null || field == null || query.equals(field),"Conflicting projectId values");
        return catalog.project(query == null ? (String)field : query);
    }

    @GetMapping("/kafka/task")
    Object legacy(@RequestParam(required=false) String projectId) {
        String project = catalog.project(projectId);
        var n = catalog.legacy(project);
        n.retain("projectId","dataSourceId","brokers","topic","groupId","offset",
                "securityProtocol","saslMechanism","sourceTimeZone");
        if (!n.has("offset")) n.put("offset","EARLIEST");
        return ok(n);
    }
    @PutMapping("/kafka/task")
    Object updateLegacy(@RequestParam(required=false) String projectId, @RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        catalog.updateLegacy(project,parse(body,ConnectionSpec.class));
        return ok(Map.of("workerRestartRequired",true));
    }
    @PostMapping("/kafka/task/validate")
    Object validate(@RequestParam(required=false) String projectId, @RequestBody Map<String,Object> body) {
        if (projectId != null || body.containsKey("projectId")) requestProject(projectId,body);
        parse(body,ConnectionSpec.class);
        return ok(Map.of("valid",true));
    }
    @PostMapping("/kafka/ingest")
    Object ingest(@RequestParam(required=false) String projectId, @RequestParam(required=false) String taskId,@RequestBody Map<String,Object> message) {
        String project = requestProject(projectId,message);
        int count = ingest.ingest(catalog.resolve(project,taskId),JSON.valueToTree(message));
        return ok(Map.of("storedPoints",count));
    }
    @GetMapping("/kafka/tasks")
    Object tasks(@RequestParam(required=false) String projectId) {
        String project = catalog.project(projectId); return ok(catalog.rows(project,TASK)); }

    @GetMapping("/super-tables")
    Object tables(@RequestParam(required=false) String projectId, @RequestParam(defaultValue="") String keyword,@RequestParam(defaultValue="false") boolean unbound) {
        String project = catalog.project(projectId);
        return ok(catalog.rows(project,TABLE).stream().filter(t -> (!unbound || t.path("ontologyObjectId").asText("").isEmpty())
                && DeviceQueries.match(keyword,t.path("name").asText(),t.path("id").asText(),t.path("ontologyObjectName").asText(null)))
                .map(row -> queries.tableView(project,row)).toList());
    }

    @GetMapping("/super-tables/{key}")
    Object getTable(@RequestParam(required=false) String projectId, @PathVariable String key) {
        String project = catalog.project(projectId); return ok(queries.tableView(project,catalog.get(project,TABLE,key))); }

    @PostMapping("/super-tables/{key}")
    Object createTable(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.saveTable(project,key,body,true,false));
    }
    @PutMapping("/super-tables/{key}")
    Object updateTable(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.saveTable(project,key,body,false,false));
    }
    @DeleteMapping("/super-tables/{key}")
    Object deleteTable(@RequestParam(required=false) String projectId, @PathVariable String key) {
        String project = catalog.project(projectId);
        catalog.delete(project,TABLE,key);
        return ApiResult.success();
    }

    @GetMapping("/kafka/tasks/{key}")
    Object getTask(@RequestParam(required=false) String projectId, @PathVariable String key) {
        String project = catalog.project(projectId); return ok(catalog.get(project,TASK,key)); }

    @PostMapping("/kafka/tasks/{key}")
    Object createTask(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.save(project,TASK,key,parse(body,Task.class),true,false));
    }
    @PutMapping("/kafka/tasks/{key}")
    Object updateTask(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.save(project,TASK,key,parse(body,Task.class),false,false));
    }
    @DeleteMapping("/kafka/tasks/{key}")
    Object deleteTask(@RequestParam(required=false) String projectId, @PathVariable String key) {
        String project = catalog.project(projectId);
        catalog.delete(project,TASK,key);
        return ApiResult.success();
    }

    @PostMapping("/super-tables/{key}/from-ontology")
    Object publish(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.saveTable(project,key,body,true,true));
    }
    @PostMapping("/devices")
    Object createDevice(@RequestParam(required=false) String projectId, @RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.createDevice(project,body));
    }
    @PutMapping("/devices/{key}")
    Object updateDevice(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.updateDevice(project,key,body));
    }
    @GetMapping("/devices/{key}/delete-impact")
    Object impact(@RequestParam(required=false) String projectId,@PathVariable String key) {
        return ok(cascade.preview(catalog.project(projectId),key));
    }

    @DeleteMapping("/devices/{key}")
    Object deleteDevice(@RequestParam(required=false) String projectId,@PathVariable String key) {
        String project = catalog.project(projectId);
        cascade.delete(project,key);
        return ok(null);
    }
    @GetMapping("/devices")
    Object devices(@RequestParam(required=false) String projectId, @RequestParam(defaultValue="") String keyword,@RequestParam(defaultValue="false") boolean unbound) {
        String project = catalog.project(projectId);
        return ok(queries.cards(project,keyword,unbound));
    }
    @GetMapping("/table-tree")
    Object tree(@RequestParam(required=false) String projectId, @RequestParam(defaultValue="") String keyword,@RequestParam(defaultValue="false") boolean unboundTables,
                @RequestParam(defaultValue="false") boolean unboundDevices) {
        String project = catalog.project(projectId);
        return ok(queries.tree(project,keyword,unboundTables,unboundDevices));
    }
    @GetMapping({"/devices/{id}","/devices/{id}/{section:tasks|events}"})
    Object device(@RequestParam(required=false) String projectId, @PathVariable String id,@PathVariable(required=false) String section) {
        String project = catalog.project(projectId);
        return ok(queries.detail(project,id,section));
    }
    @GetMapping("/overview")
    Object overview(@RequestParam(required=false) String projectId) {
        String project = catalog.project(projectId); return ok(queries.overview(project)); }

    @ExceptionHandler(Failure.class)
    ResponseEntity<ApiResult<Void>> failure(Failure f) {
        String reason = f.getMessage();
        if (f.status >= 500) {
            return ResponseEntity.status(f.status)
                    .body(ApiResult.fail(ApiResult.UNAVAILABLE, "接入服务或时序存储不可用"));
        }
        if (f.status == 404) {
            String msg = switch (reason) {
                case "super table not found" -> "超级表不存在";
                case "task not found" -> "接入任务不存在";
                case "Device not found", "device not found" -> "设备不存在";
                default -> "请求的资源不存在";
            };
            return ResponseEntity.status(404).body(ApiResult.fail(ApiResult.ACCESS_MISSING, msg));
        }
        if (f.status == 409) {
            String msg = switch (reason) {
                case "Super table is referenced" -> "超级表被接入任务引用，无法删除";
                case "Task has devices" -> "接入任务已有设备，无法删除";
                case "super table already exists" -> "超级表已存在";
                case "task already exists" -> "接入任务已存在";
                case "Kafka task is disabled" -> "接入任务已停用";
                case "Duplicate group and topic" -> "消费组与主题组合已存在";
                case "Device already bound to another task" -> "设备已绑定其他接入任务";
                case "Duplicate deviceKey in product" -> "该超级表下设备编码已存在";
                case "Graph deletion unavailable" -> "图谱持久化未提供级联删除，已拒绝删除设备";
                case "Missing sequence mapping" -> "设备缺少历史测点映射，不能安全删除";
                default -> reason.startsWith("Cannot change ") ? "已接入数据，不允许解除或更换已有绑定" : "配置冲突，请检查重复标识或已有引用";
            };
            return ResponseEntity.ok(ApiResult.fail(ApiResult.CONFLICT, msg));
        }
        if (reason.contains("projectId") || reason.startsWith("Invalid project"))
            return ResponseEntity.ok(ApiResult.fail(ApiResult.INVALID, "项目标识格式错误或不一致"));
        String msg = switch (reason) {
            case "Broker is outside the deployment allowlist" -> "Kafka 地址不在服务白名单中";
            case "Unconfigured productKey" -> "设备类别未在接入任务中配置";
            case "Invalid properties JSON" -> "设备属性不是有效的 JSON";
            case "Invalid device.prop.ts" -> "设备采样时间格式错误";
            case "Undeclared or invalid tag" -> "标签未在超级表定义或值类型不匹配";
            default -> reason.startsWith("Unknown tag ") ? "未定义标签：" + reason.substring(12)
                    : reason.startsWith("Unconfigured property ") ? "未配置测点属性：" + reason.substring(22)
                    : "接入参数不合法，请检查超级表、任务配置和采样值类型";
        };
        return ResponseEntity.ok(ApiResult.fail(ApiResult.ACCESS_INVALID, msg));
    }
}
