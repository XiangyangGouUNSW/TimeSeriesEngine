package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessCatalog.TEMPLATE;
import static com.sfkg.timeseries.access.AccessModels.*;
import static com.sfkg.timeseries.access.DerivedFormula.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.common.DownstreamSyncValidator;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest.DerivedSeriesConfigItem;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
class DerivedTemplates {
    static final String BINDING = "derived-binding";
    private final AccessCatalog catalog;
    private final TimeseriesCoreGrpcClient core;
    // A persisted intent is not a Core acknowledgement. Replay on each Service start.
    private final Map<String,DerivedSeriesConfigItem> applied = new ConcurrentHashMap<>();
    private final Set<String> failed = ConcurrentHashMap.newKeySet();

    static boolean derived(ObjectNode t) {
        return "DERIVED".equals(t.path("taskType").asText());
    }

    static List<ObjectNode> definitions(AccessCatalog catalog, String project, String product) {
        return catalog.rows(project,TEMPLATE).stream().filter(DerivedTemplates::derived)
                .filter(t -> product.equals(t.path("productKey").asText())).toList();
    }

    ObjectNode save(String project, String id, ObjectNode body) {
        synchronized (catalog) {
            var old = id==null ? null : get(project,id);
            var allowed = Set.of("productKey","key","name","unit","propertyIri","description","kind",
                    "seriesKind","dataType","status","expression","linearCombination","movingAverage","windowAggregation");
            body.fieldNames().forEachRemaining(k -> require(allowed.contains(k),"不支持的字段：" + k));
            String product = field(body,"productKey"), key = field(body,"key");
            require(key.matches("[A-Za-z_][A-Za-z0-9_]{0,127}"),"派生属性键格式错误");
            var table = catalog.get(project,TABLE,product);
            var other = new ArrayList<>(definitions(catalog,project,product));
            if (old!=null) {
                conflict(product.equals(field(old,"productKey")) && key.equals(field(old,"key"))
                        && !"DELETING".equals(field(old,"status")), "不能更换产品、属性键或修改删除中的模板");
                other.removeIf(t -> id.equals(field(t,"templateId")));
            }
            conflict(!table.path("attributes").has(key) && other.stream().noneMatch(t -> key.equals(field(t,"key"))),
                    "超级表内属性键重复");
            for (var k : List.of("name","unit","propertyIri","description"))
                require(!body.has(k) || body.path(k).isTextual(), k+" 必须为字符串");
            if (!body.has("name") || body.path("name").asText().isBlank()) body.put("name",key);
            Map.of("kind","DERIVED","dataType","DOUBLE","seriesKind","CONTINUOUS").forEach((k,v) -> {
                require(!body.has(k) || v.equalsIgnoreCase(field(body,k)),k+" 必须为 "+v);
                body.put(k,v);
            });
            if (!body.has("status")) body.put("status",old==null ? "ENABLED" : field(old,"status"));
            require(Set.of("ENABLED","DISABLED").contains(field(body,"status")),"模板状态无效");
            other.add(body);
            resolve(table.path("attributes"),other);
            String templateId = id==null ? UUID.randomUUID().toString() : id;
            body.put("templateId",templateId).put("projectId",project).put("taskType","DERIVED")
                    .put("version",old==null ? 1 : old.path("version").asInt());
            if (body.equals(old)) return old;
            if (old!=null) body.put("version",old.path("version").asInt()+1);
            catalog.storeTemplate(project,templateId,body);
            return body;
        }
    }

    private ObjectNode get(String project, String id) {
        var t = catalog.get(project,TEMPLATE,id);
        if (!derived(t)) throw new Failure(404,"未找到派生模板");
        t.remove("id");
        return t;
    }

    ObjectNode status(String project,String id,String next) {
        synchronized (catalog) {
            var t = get(project,id);
            if (next==null) {
                for (var other : definitions(catalog,project,field(t,"productKey")))
                    for (var term : other.path("linearCombination").path("terms"))
                        conflict(!field(t,"key").equals(field(term,"key")), "派生属性仍被其他模板引用");
                next = "DELETING";
            } else require(Set.of("ENABLED","DISABLED").contains(next),"模板状态无效");
            if (next.equals(field(t,"status"))) return t;
            conflict(!"DELETING".equals(field(t,"status")),"模板正在删除");
            t.put("status",next).put("version",t.path("version").asInt()+1);
            catalog.storeTemplate(project,id,t);
            return t;
        }
    }

    // List and reconciliation share the exact same per-device dependency resolution.
    List<ObjectNode> plan(String project, String product, TemplateReconciler.Index index, List<Runnable> work) {
        var result = new ArrayList<ObjectNode>();
        var bindings = new HashMap<String,ObjectNode>();
        for (var row : catalog.rows(project,BINDING)) bindings.put(field(row,"id"),row);
        var byProduct = new LinkedHashMap<String,List<ObjectNode>>();
        for (var t : catalog.rows(project,TEMPLATE)) {
            if (derived(t) && (product==null || product.equals(field(t,"productKey"))))
                byProduct.computeIfAbsent(field(t,"productKey"),k -> new ArrayList<>()).add(t);
        }
        byProduct.forEach((key,templates) -> {
            var formulas = resolve(catalog.get(project,TABLE,key).path("attributes"),templates);
            var devices = index.devices().getOrDefault(key,List.of());
            for (var t : templates) {
                t.remove("id");
                var formula = formulas.get(field(t,"key"));
                var instances = t.putArray("instances");
                String tid = field(t,"templateId");
                int version = t.path("version").asInt();
                boolean delete = "DELETING".equals(field(t,"status"));
                int created=0, errors=0;
                for (var d : devices) {
                    String id = "derived_tpl_"+stableId(project,tid,d.id());
                    var prior = bindings.get(id);
                    boolean ready = !delete && d.points().keySet().containsAll(formula.sourceKeys());
                    var item = ready ? formula.item(id,d.points()) : null;
                    var child = instances.addObject().put("deviceInstanceId",d.id()).put("deviceKey",d.key());
                    if (ready || prior!=null) child.put("derivedSequenceId",id);
                    if (ready && prior!=null && item.equals(applied.get(id))) {
                        child.put("status",item.isEnabled() ? "ENABLED" : "DISABLED");
                        created++;
                        continue;
                    }
                    if (failed.contains(id)) { errors++; child.put("status","FAILED"); }
                    else child.put("status","PENDING");
                    if (work!=null && (ready || prior!=null)) {
                        work.add(() -> {
                            if (get(project,tid).path("version").asInt()!=version) return;
                            apply(project,tid,d.id(),id,item,prior);
                        });
                    }
                }
                if (delete && work!=null && bindings.values().stream().noneMatch(b -> tid.equals(field(b,"templateId"))))
                    work.add(() -> catalog.storeTemplate(project,tid,null));
                result.add(t.put("deviceCount",devices.size()).put("createdCount",created)
                        .put("pendingCount",devices.size()-created-errors).put("failedCount",errors)
                        .put("effectiveStatus",formula.enabled() ? "ENABLED" : "DISABLED"));
            }
        });
        return result;
    }

    private void apply(String project,String tid,String device,String id,DerivedSeriesConfigItem item,ObjectNode prior) {
        catalog.get(project,DEVICE,device);
        boolean remove = item==null;
        if (remove) {
            item = formulaItem(prior);
            item.setEnabled(false);
        } else {
            var intent = JSON.createObjectNode().put("templateId",tid).put("deviceInstanceId",device);
            intent.set("item",JSON.valueToTree(item));
            catalog.storeBinding(project,id,intent);
        }
        applied.remove(id);
        try {
            send(core,project,List.of(item));
            if (remove) {
                catalog.storeBinding(project,id,null);
            } else applied.put(id,item);
            failed.remove(id);
        } catch (RuntimeException ex) {
            failed.add(id);
            throw ex;
        }
    }

    static void detachDevice(AccessCatalog catalog,TimeseriesCoreGrpcClient core,String project,String device) {
        var items = catalog.rows(project,BINDING).stream()
                .filter(b -> device.equals(field(b,"deviceInstanceId")))
                .map(DerivedTemplates::formulaItem).toList();
        if (items.isEmpty()) return;
        items.forEach(item -> item.setEnabled(false));
        send(core,project,items);
        for (var item : items) catalog.storeBinding(project,item.getDerivedSequenceId(),null);
    }

    record GraphFormula(DerivedSeriesConfigItem item, String key, String iri) {}

    void forEachBinding(java.util.function.BiConsumer<String, GraphFormula> consumer, java.util.function.BiConsumer<String, String> pending) {
        for (String project : catalog.templateProjects()) {
            Map<String,ObjectNode> definitions = new HashMap<>();
            for (var t : catalog.rows(project,TEMPLATE))
                if (derived(t)) definitions.put(field(t,"templateId"),t);
            for (var row : catalog.rows(project, BINDING)) {
                var item = formulaItem(row);
                var template = definitions.get(field(row,"templateId"));
                if (template != null && item.equals(applied.get(item.getDerivedSequenceId())))
                    consumer.accept(project, new GraphFormula(item,field(template,"key"),template.path("propertyIri").asText(null)));
                else pending.accept(project, item.getDerivedSequenceId());
            }
        }
    }

    private static DerivedSeriesConfigItem formulaItem(ObjectNode row) {
        return JSON.convertValue(row.get("item"),DerivedSeriesConfigItem.class);
    }

    private static void send(TimeseriesCoreGrpcClient core,String project,List<DerivedSeriesConfigItem> items) {
        var request = new DerivedSeriesConfigSaveRequest();
        request.setProjectId(project);
        request.setItems(items);
        DownstreamSyncValidator.requireSuccess("Core",core.syncDerivedSeriesConfigs(request));
    }
}
