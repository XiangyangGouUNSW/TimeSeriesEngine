package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/timeseries")
class AccessController {
    private final AccessCatalog catalog;
    private final KafkaIngestService ingest;
    private final DeviceQueries queries;

    AccessController(AccessCatalog catalog, KafkaIngestService ingest, DeviceQueries queries) {
        this.catalog = catalog;
        this.ingest = ingest;
        this.queries = queries;
    }
    static Map<String,Object> ok(Object data) {
        if (data instanceof com.fasterxml.jackson.databind.JsonNode
                || data instanceof List<?> l && !l.isEmpty() && l.get(0) instanceof com.fasterxml.jackson.databind.JsonNode)
            data = JSON.convertValue(data,Object.class);
        return Map.of("success",true,"data",data);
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
        if (!n.has("offset")) n.put("offset","earliest");
        return JSON.convertValue(n,Object.class);
    }
    @PutMapping("/kafka/task")
    Object updateLegacy(@RequestParam(required=false) String projectId, @RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        catalog.updateLegacy(project,parse(body,ConnectionSpec.class));
        return Map.of("success",true,"workerRestartRequired",true);
    }
    @PostMapping("/kafka/task/validate")
    Object validate(@RequestParam(required=false) String projectId, @RequestBody Map<String,Object> body) {
        if (projectId != null || body.containsKey("projectId")) requestProject(projectId,body);
        parse(body,ConnectionSpec.class);
        return Map.of("valid",true);
    }
    @PostMapping("/kafka/ingest")
    Object ingest(@RequestParam(required=false) String projectId, @RequestParam(required=false) String taskId,@RequestBody Map<String,Object> message) {
        String project = requestProject(projectId,message);
        int count = ingest.ingest(catalog.resolve(project,taskId),JSON.valueToTree(message));
        return Map.of("success",true,"storedPoints",count);
    }
    @GetMapping("/kafka/tasks")
    Object tasks(@RequestParam(required=false) String projectId) {
        String project = catalog.project(projectId); return ok(catalog.rows(project,TASK)); }

    @GetMapping("/super-tables")
    Object tables(@RequestParam(required=false) String projectId, @RequestParam(defaultValue="") String keyword,@RequestParam(defaultValue="false") boolean unbound) {
        String project = catalog.project(projectId);
        return ok(catalog.rows(project,TABLE).stream().filter(t -> (!unbound || t.path("ontologyObjectId").asText("").isEmpty())
                && DeviceQueries.match(keyword,t.path("name").asText(),t.path("id").asText(),t.path("ontologyObjectName").asText(null)))
                .map(DeviceQueries::tableView).toList());
    }

    @GetMapping("/super-tables/{key}")
    Object getTable(@RequestParam(required=false) String projectId, @PathVariable String key) {
        String project = catalog.project(projectId); return ok(DeviceQueries.tableView(catalog.get(project,TABLE,key))); }

    @PostMapping("/super-tables/{key}")
    @ResponseStatus(HttpStatus.CREATED)
    Object createTable(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.save(project,TABLE,key,parse(body,Table.class),true,false));
    }
    @PutMapping("/super-tables/{key}")
    Object updateTable(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.save(project,TABLE,key,parse(body,Table.class),false,false));
    }
    @DeleteMapping("/super-tables/{key}")
    Object deleteTable(@RequestParam(required=false) String projectId, @PathVariable String key) {
        String project = catalog.project(projectId);
        catalog.delete(project,TABLE,key);
        return Map.of("success",true);
    }

    @GetMapping("/kafka/tasks/{key}")
    Object getTask(@RequestParam(required=false) String projectId, @PathVariable String key) {
        String project = catalog.project(projectId); return ok(catalog.get(project,TASK,key)); }

    @PostMapping("/kafka/tasks/{key}")
    @ResponseStatus(HttpStatus.CREATED)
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
        return Map.of("success",true);
    }

    @PostMapping("/super-tables/{key}/from-ontology")
    Object publish(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        var table = parse(body,Table.class);
        text(table.ontologyVersionId(),"ontologyVersionId");
        text(table.ontologyObjectId(),"ontologyObjectId");
        return ok(catalog.save(project,TABLE,key,table,true,true));
    }
    @PostMapping("/devices")
    @ResponseStatus(HttpStatus.CREATED)
    Object createDevice(@RequestParam(required=false) String projectId, @RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        var d = parse(body,Device.class);
        String source = catalog.get(project,TASK,d.taskId()).path("dataSourceId").asText();
        String id = "kafka-device-" + stableId(project,source,d.productKey(),d.deviceKey());
        return ok(catalog.save(project,DEVICE,id,d,true,false));
    }
    @PutMapping("/devices/{key}")
    Object updateDevice(@RequestParam(required=false) String projectId, @PathVariable String key,@RequestBody Map<String,Object> body) {
        String project = requestProject(projectId,body);
        return ok(catalog.save(project,DEVICE,key,parse(body,Device.class),false,false));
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
    org.springframework.http.ResponseEntity<?> failure(Failure f) {
        return org.springframework.http.ResponseEntity.status(f.status).body(Map.of("detail",f.getMessage()));
    }
    @ExceptionHandler(com.sfkg.timeseries.common.BusinessException.class)
    org.springframework.http.ResponseEntity<?> rejected(Exception e) {
        return org.springframework.http.ResponseEntity.status(502).body(Map.of("detail","Service rejected request"));
    }
}
