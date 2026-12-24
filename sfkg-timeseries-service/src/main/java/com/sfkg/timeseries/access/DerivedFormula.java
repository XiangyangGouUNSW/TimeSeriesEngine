package com.sfkg.timeseries.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest.*;
import java.util.*;

/** Resolve a product's formula graph once, before substituting device-specific sequence IDs. */
record DerivedFormula(Map<String, Double> coefficients, double bias, boolean enabled) {
    static void require(boolean valid, String message) {
        if (!valid) throw new BusinessException(ApiResult.DATA_INVALID, message);
    }

    static String field(JsonNode node, String name) {
        var v = node.path(name);
        require(v.isTextual() && !v.asText().isBlank(), name + " 必须为非空字符串");
        return v.asText();
    }

    private static double number(JsonNode n) {
        require(n.isNumber() && Double.isFinite(n.doubleValue()), "系数和偏置必须是有限数值");
        return n.doubleValue();
    }

    static Map<String,DerivedFormula> resolve(JsonNode attributes, List<ObjectNode> templates) {
        Map<String,ObjectNode> definitions = new LinkedHashMap<>();
        for (var t : templates) {
            String key = field(t,"key");
            require(!attributes.has(key) && definitions.putIfAbsent(key,t)==null, "属性键重复：" + key);
        }
        var resolved = new HashMap<String,DerivedFormula>();
        for (String key : definitions.keySet())
            expand(key, attributes, definitions, resolved, new LinkedHashSet<>());
        return resolved;
    }

    private static DerivedFormula expand(String key, JsonNode raw, Map<String,ObjectNode> definitions,
                                         Map<String,DerivedFormula> resolved, Set<String> path) {
        if (resolved.containsKey(key)) return resolved.get(key);
        if (raw.has(key)) {
            var attr = raw.get(key);
            require(Set.of("DOUBLE","INT64").contains(attr.path("dataType").asText())
                    && "CONTINUOUS".equals(attr.path("seriesKind").asText()), "来源须为连续数值属性：" + key);
            return new DerivedFormula(Map.of(key,1d),0,true);
        }
        require(path.size()<64 && path.add(key), "派生公式循环引用或层数过多：" + key);
        var t = definitions.get(key);
        require(t!=null, "未定义来源属性：" + key);
        require(!"DELETING".equals(t.path("status").asText()) || path.size()==1, "来源模板正在删除：" + key);
        var formula = t.path("linearCombination");
        var terms = formula.path("terms");
        require(terms.isArray() && !terms.isEmpty() && formula.size()==(formula.has("bias") ? 2 : 1),
                "linearCombination 需要非空 terms 和可选 bias");
        double bias = formula.has("bias") ? number(formula.get("bias")) : 0;
        boolean enabled = "ENABLED".equals(t.path("status").asText());
        var coefficients = new LinkedHashMap<String,Double>();
        var seen = new HashSet<String>();
        for (var term : terms) {
            String source = field(term,"key");
            require(term.size()==2 && seen.add(source), "来源项重复或字段错误：" + source);
            double scale = number(term.path("coefficient"));
            var input = expand(source,raw,definitions,resolved,path);
            enabled &= input.enabled();
            bias += scale * input.bias();
            input.coefficients().forEach((k,v) -> coefficients.merge(k,scale*v,Double::sum));
        }
        require(Double.isFinite(bias) && coefficients.values().stream().allMatch(Double::isFinite),
                "派生公式展开后数值溢出");
        path.remove(key);
        var result = new DerivedFormula(coefficients,bias,enabled);
        resolved.put(key,result);
        return result;
    }

    DerivedSeriesConfigItem item(String id, Map<String,String> points) {
        var combo = new LinearCombinationDTO();
        combo.setBias(bias);
        combo.setTerms(coefficients.entrySet().stream().map(e -> {
            var term = new LinearTermDTO();
            term.setSequenceId(points.get(e.getKey()));
            term.setCoefficient(e.getValue());
            return term;
        }).toList());
        var item = new DerivedSeriesConfigItem();
        item.setDerivedSequenceId(id);
        item.setEnabled(enabled);
        item.setLinearCombination(combo);
        return item;
    }
}
