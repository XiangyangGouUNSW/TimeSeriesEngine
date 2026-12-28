package com.sfkg.timeseries.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest.*;
import java.util.*;

/** Resolve a product's formula graph once, before substituting device-specific sequence IDs. */
record DerivedFormula(Map<String, Double> coefficients, double bias, boolean enabled, Average average) {
    record Average(String key, long windowMs, int minSamples) {}

    Set<String> sourceKeys() {
        return average == null ? coefficients.keySet() : Set.of(average.key());
    }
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
            return new DerivedFormula(Map.of(key,1d),0,true,null);
        }
        require(path.size()<64 && path.add(key), "派生公式循环引用或层数过多：" + key);
        var t = definitions.get(key);
        require(t!=null, "未定义来源属性：" + key);
        require(!"DELETING".equals(t.path("status").asText()) || path.size()==1, "来源模板正在删除：" + key);
        require(t.has("linearCombination") != t.has("movingAverage"),
                "linearCombination 与 movingAverage 必须二选一");
        boolean enabled = "ENABLED".equals(t.path("status").asText());
        if (t.has("movingAverage")) {
            var config = t.path("movingAverage");
            String source = field(config, "key");
            var window = config.path("windowMs");
            var minimum = config.path("minSamples");
            require(config.size() == (config.has("minSamples") ? 3 : 2)
                    && window.isIntegralNumber() && window.canConvertToLong() && window.longValue() > 0
                    && (!config.has("minSamples") || minimum.isIntegralNumber()
                        && minimum.canConvertToInt() && minimum.intValue() > 0),
                    "movingAverage 需要正整数 windowMs 和可选正整数 minSamples");
            require(raw.has(source), "滑动均值来源须为超级表的原始属性：" + source);
            expand(source,raw,definitions,resolved,path);
            var result = new DerivedFormula(Map.of(),0,enabled,
                    new Average(source,window.longValue(),minimum.asInt(1)));
            path.remove(key);
            resolved.put(key,result);
            return result;
        }
        var formula = t.path("linearCombination");
        var terms = formula.path("terms");
        require(terms.isArray() && !terms.isEmpty() && formula.size()==(formula.has("bias") ? 2 : 1),
                "linearCombination 需要非空 terms 和可选 bias");
        double bias = formula.has("bias") ? number(formula.get("bias")) : 0;
        var coefficients = new LinkedHashMap<String,Double>();
        var seen = new HashSet<String>();
        for (var term : terms) {
            String source = field(term,"key");
            require(term.size()==2 && seen.add(source), "来源项重复或字段错误：" + source);
            double scale = number(term.path("coefficient"));
            var input = expand(source,raw,definitions,resolved,path);
            require(input.average()==null, "加权公式不能引用滑动均值模板：" + source);
            enabled &= input.enabled();
            bias += scale * input.bias();
            input.coefficients().forEach((k,v) -> coefficients.merge(k,scale*v,Double::sum));
        }
        require(Double.isFinite(bias) && coefficients.values().stream().allMatch(Double::isFinite),
                "派生公式展开后数值溢出");
        path.remove(key);
        var result = new DerivedFormula(coefficients,bias,enabled,null);
        resolved.put(key,result);
        return result;
    }

    DerivedSeriesConfigItem item(String id, Map<String,String> points) {
        var item = new DerivedSeriesConfigItem();
        item.setDerivedSequenceId(id);
        item.setEnabled(enabled);
        if (average != null) {
            var config = new MovingAverageDTO();
            config.setSequenceId(points.get(average.key()));
            config.setWindowMs(average.windowMs());
            config.setMinSamples(average.minSamples());
            item.setMovingAverage(config);
            return item;
        }
        var combo = new LinearCombinationDTO();
        combo.setBias(bias);
        combo.setTerms(coefficients.entrySet().stream().map(e -> {
            var term = new LinearTermDTO();
            term.setSequenceId(points.get(e.getKey()));
            term.setCoefficient(e.getValue());
            return term;
        }).toList());
        item.setLinearCombination(combo);
        return item;
    }
}
