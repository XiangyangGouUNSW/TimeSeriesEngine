package com.sfkg.timeseries.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sfkg.timeseries.common.ApiResult;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.dto.DerivedSeriesConfigSaveRequest.*;
import java.util.*;

/** Resolve a product's formula graph once, before substituting device-specific sequence IDs. */
record DerivedFormula(Map<String, Double> coefficients, double bias, boolean enabled, Window window,
                      Expression expression) {
    private DerivedFormula(Map<String, Double> coefficients, double bias, boolean enabled, Window window) {
        this(coefficients, bias, enabled, window, null);
    }

    private record Expression(Set<String> sources, JsonNode tree) {}
    record Window(String key, long windowMs, int minSamples, WindowFunction function) {}

    Set<String> sourceKeys() {
        if (expression != null) return expression.sources();
        return window == null ? coefficients.keySet() : Set.of(window.key());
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
        require(n.isNumber() && Double.isFinite(n.doubleValue()), "常数、系数和偏置必须是有限数值");
        return n.doubleValue();
    }

    private static void validateExpression(JsonNode node, JsonNode raw, Set<String> sources, int depth) {
        require(depth <= 8, "表达式最多嵌套 8 层运算");
        require(node.isObject() && node.size() == 1, "表达式节点只能填写 key、constant、binary 之一");
        if (node.has("key")) {
            String source = field(node, "key");
            require(raw.has(source), "表达式只能引用本表原始测点：" + source);
            requireNumeric(raw.get(source), source);
            sources.add(source);
        } else if (node.has("constant")) {
            number(node.get("constant"));
        } else {
            var binary = node.path("binary");
            require(binary.isObject() && binary.size() == 3 && binary.has("left") && binary.has("right"),
                    "binary 需要 operator、left 和 right");
            String op = field(binary, "operator");
            require(Set.of("ADD","SUBTRACT","MULTIPLY","DIVIDE").contains(op), "无效的表达式运算符");
            validateExpression(binary.get("left"), raw, sources, depth + 1);
            validateExpression(binary.get("right"), raw, sources, depth + 1);
            var divisor = binary.get("right").get("constant");
            require(!"DIVIDE".equals(op) || divisor == null || divisor.doubleValue() != 0,
                    "不能除以常数 0");
        }
    }

    private static DerivedExpressionDTO bind(JsonNode node, Map<String,String> points) {
        var result = new DerivedExpressionDTO();
        if (node.has("key")) result.setSequenceId(points.get(node.get("key").asText()));
        else if (node.has("constant")) result.setConstant(node.get("constant").doubleValue());
        else {
            var input = node.get("binary");
            var binary = new DerivedBinaryExpressionDTO();
            binary.setOperator(input.get("operator").asText());
            binary.setLeft(bind(input.get("left"), points));
            binary.setRight(bind(input.get("right"), points));
            result.setBinary(binary);
        }
        return result;
    }

    private static void requireNumeric(JsonNode attr, String key) {
        require(Set.of("DOUBLE","INT64").contains(attr.path("dataType").asText())
                && "CONTINUOUS".equals(attr.path("seriesKind").asText()), "来源须为连续数值属性：" + key);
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
            requireNumeric(raw.get(key), key);
            return new DerivedFormula(Map.of(key,1d),0,true,null);
        }
        require(path.size()<64 && path.add(key), "派生公式循环引用或层数过多：" + key);
        var t = definitions.get(key);
        require(t!=null, "未定义来源属性：" + key);
        require(!"DELETING".equals(t.path("status").asText()) || path.size()==1, "来源模板正在删除：" + key);
        int formulas = (t.has("linearCombination") ? 1 : 0)
                + (t.has("movingAverage") ? 1 : 0) + (t.has("windowAggregation") ? 1 : 0)
                + (t.has("expression") ? 1 : 0);
        require(formulas == 1, "linearCombination、movingAverage、windowAggregation 和 expression 必须四选一");
        boolean enabled = "ENABLED".equals(t.path("status").asText());
        if (t.has("expression")) {
            var sources = new LinkedHashSet<String>();
            validateExpression(t.get("expression"), raw, sources, 0);
            require(!sources.isEmpty(), "表达式至少引用一个原始测点");
            var result = new DerivedFormula(Map.of(), 0, enabled, null,
                    new Expression(Set.copyOf(sources), t.get("expression")));
            path.remove(key);
            resolved.put(key, result);
            return result;
        }
        boolean legacy = t.has("movingAverage");
        if (legacy || t.has("windowAggregation")) {
            var config = t.path(legacy ? "movingAverage" : "windowAggregation");
            String source = field(config, "key");
            var duration = config.path("windowMs");
            var minimum = config.path("minSamples");
            require(config.size() == (legacy ? 2 : 3) + (config.has("minSamples") ? 1 : 0)
                    && duration.isIntegralNumber() && duration.canConvertToLong() && duration.longValue() > 0
                    && (!config.has("minSamples") || minimum.isIntegralNumber()
                        && minimum.canConvertToInt() && minimum.intValue() > 0),
                    "窗口公式需要正整数 windowMs 和可选正整数 minSamples");
            WindowFunction function = null;
            if (!legacy) {
                try {
                    function = WindowFunction.valueOf(field(config, "aggregation"));
                } catch (IllegalArgumentException e) {
                    throw new BusinessException(ApiResult.DATA_INVALID, "不支持的窗口聚合方式");
                }
            }
            require(raw.has(source), "窗口聚合来源须为超级表的原始属性：" + source);
            expand(source,raw,definitions,resolved,path);
            var result = new DerivedFormula(Map.of(),0,enabled,
                    new Window(source,duration.longValue(),minimum.asInt(1),function));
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
            require(input.window()==null && input.expression()==null, "加权公式只能引用原始测点或线性组合：" + source);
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
        if (expression != null) {
            item.setExpression(bind(expression.tree(), points));
            return item;
        }
        if (window != null) {
            if (window.function() == null) {
                var config = new MovingAverageDTO();
                config.setSequenceId(points.get(window.key()));
                config.setWindowMs(window.windowMs());
                config.setMinSamples(window.minSamples());
                item.setMovingAverage(config);
            } else {
                var config = new WindowAggregationDTO();
                config.setSequenceId(points.get(window.key()));
                config.setWindowMs(window.windowMs());
                config.setMinSamples(window.minSamples());
                config.setAggregation(window.function());
                item.setWindowAggregation(config);
            }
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
