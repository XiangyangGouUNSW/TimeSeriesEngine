package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessCatalog.TEMPLATE;
import static com.sfkg.timeseries.access.AccessModels.*;
import static com.sfkg.timeseries.common.ApiResult.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.service.TimeseriesAnomalyTaskService;
import com.sfkg.timeseries.service.TimeseriesForecastTaskService;
import java.time.LocalDateTime;
import java.util.*;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
class TaskTemplates {
    private final AccessCatalog catalog;
    private final TimeseriesForecastTaskService forecasts;
    private final TimeseriesAnomalyTaskService anomalies;
    private final TemplateReconciler reconciler;

    private static void require(boolean condition,String message) {
        if (!condition) throw new BusinessException(ANALYSIS_INVALID,message);
    }

    private static String field(ObjectNode body,String name) {
        var value = body.path(name);
        require(value.isTextual() && !value.asText().isBlank(),name+" 必须为非空字符串");
        return value.textValue();
    }

    static List<String> keys(ObjectNode body,String name) {
        var values = body.path(name);
        require(values.isArray(),name+" 必须为数组");
        var unique = new LinkedHashSet<String>();
        for (var value : values) require(value.isTextual() && !value.asText().isBlank()
                && unique.add(value.textValue()),name+" 不能包含重复或空值");
        return List.copyOf(unique);
    }

    private void validate(ObjectNode body,boolean forecast,ObjectNode table) {
        var allowed = new HashSet<>(List.of("productKey","templateName","status","runIntervalSeconds",
                "minimumPoints","warningRule"));
        allowed.addAll(forecast ? List.of("forecastAttributeKeys","featureAttributeKeys","forecastHorizon",
                "observationWindowMs","modelKey") : List.of("attributeKeys","methods","contextLength",
                "slideStepMs","historyStartTime","historyEndTime"));
        body.fieldNames().forEachRemaining(k -> require(allowed.contains(k),"不支持的模板字段："+k));
        field(body,"templateName");
        if (!body.has("status")) body.put("status","ENABLED");
        require(Set.of("ENABLED","DISABLED").contains(field(body,"status")),"模板状态无效");
        for (String k : List.of("runIntervalSeconds","minimumPoints","contextLength","slideStepMs","observationWindowMs")) {
            JsonNode n = body.path(k);
            if (!n.isMissingNode()) require(n.isIntegralNumber() && n.canConvertToLong() && n.longValue()>0
                    && (!(k.equals("contextLength") || k.equals("minimumPoints")) || n.canConvertToInt()),k+" 必须为正整数");
        }
        if (body.has("warningRule")) require(body.get("warningRule").isTextual(),"warningRule 应为字符串");
        var inputs = new LinkedHashSet<>(keys(body,forecast ? "forecastAttributeKeys" : "attributeKeys"));
        require(!inputs.isEmpty(),"至少选择一个测点属性");
        if (forecast) {
            if (!body.has("featureAttributeKeys")) body.putArray("featureAttributeKeys");
            for (String k : keys(body,"featureAttributeKeys")) require(inputs.add(k),"协变量不能与预测目标重复");
            forecasts.validateForecastHorizon(field(body,"forecastHorizon"));
            require(Set.of("AUTO","DLINEAR","PATCHTST").contains(field(body,"modelKey").toUpperCase(Locale.ROOT)),
                    "模型须为 AUTO、DLinear 或 PatchTST");
        } else {
            var methods = keys(body,"methods");
            require(!methods.isEmpty(),"至少选择一种异常检测方法");
            for (String m : methods) {
                require(!m.contains(",") && m.equals(m.trim().toUpperCase(Locale.ROOT)),"检测方法请逐项传入大写代码");
                anomalies.validateDetectMethod(m);
            }
            if (body.has("historyStartTime") || body.has("historyEndTime")) {
                try {
                    require(LocalDateTime.parse(field(body,"historyStartTime"))
                            .isBefore(LocalDateTime.parse(field(body,"historyEndTime"))),"训练区间起点须早于终点");
                } catch (java.time.format.DateTimeParseException e) {
                    throw new BusinessException(ANALYSIS_INVALID,"训练时间请使用无偏移 UTC 日期时间");
                }
            }
        }
        for (String key : inputs) require(table.path("attributes").has(key),"超级表未定义属性："+key);
    }

    private ObjectNode get(String project,String kind,String id) {
        ObjectNode existing = catalog.get(project,TEMPLATE,id);
        if (!existing.path("taskType").asText().equalsIgnoreCase(kind))
            throw new BusinessException(ANALYSIS_MISSING,"模板类型不匹配");
        existing.remove("id");
        return existing;
    }

    ObjectNode save(String project,String kind,String id,ObjectNode body) {
        synchronized (catalog) {
            var prior = id == null ? null : get(project,kind,id);
            var product = field(body,"productKey");
            if (prior != null && !body.has("status")) body.set("status",prior.get("status"));
            validate(body,"forecast".equals(kind),catalog.get(project,TABLE,product));
            if (prior != null && (!product.equals(prior.get("productKey").asText())
                    || prior.path("status").asText().equals("DELETING")))
                throw new BusinessException(ANALYSIS_CONFLICT,"不能更换模板所属超级表或修改删除中的模板");
            for (var other : catalog.rows(project,TEMPLATE)) {
                if (!other.path("id").asText().equals(id) && other.path("taskType").asText().equalsIgnoreCase(kind)
                        && other.path("productKey").asText().equals(product)
                        && other.path("templateName").asText().equalsIgnoreCase(body.get("templateName").asText()))
                    throw new BusinessException(ANALYSIS_CONFLICT,"同类模板名称已存在");
            }
            if (id==null) id = UUID.randomUUID().toString();
            body.put("projectId",project).put("templateId",id).put("taskType",kind.toUpperCase(Locale.ROOT))
                    .put("version",prior==null ? 1 : prior.get("version").asInt());
            if (prior!=null && body.equals(prior)) return prior;
            if (prior!=null) body.put("version",body.get("version").asLong()+1);
            catalog.storeTemplate(project,id,body);
            return body;
        }
    }

    ObjectNode status(String project,String kind,String id,String status) {
        synchronized (catalog) {
            var current = get(project,kind,id);
            if (status!=null) require(Set.of("ENABLED","DISABLED").contains(status),"模板状态无效");
            String next = status==null ? "DELETING" : status;
            if (next.equals(current.get("status").asText())) return current;
            if ("DELETING".equals(current.get("status").asText()))
                throw new BusinessException(ANALYSIS_CONFLICT,"模板正在删除");
            current.put("status",next).put("version",current.get("version").asLong()+1);
            catalog.storeTemplate(project,id,current);
            return current;
        }
    }

    List<ObjectNode> list(String project,String kind,String product) {
        var index = reconciler.index(project);
        return catalog.rows(project,TEMPLATE).stream()
                .filter(t -> kind.equalsIgnoreCase(t.get("taskType").asText()))
                .filter(t -> product==null || product.equals(t.get("productKey").asText()))
                .map(t -> reconciler.summary(t,index)).toList();
    }
}
