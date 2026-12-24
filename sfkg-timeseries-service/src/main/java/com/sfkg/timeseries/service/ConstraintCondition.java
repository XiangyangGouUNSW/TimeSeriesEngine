package com.sfkg.timeseries.service;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import java.util.*;

public final class ConstraintCondition {
    private ConstraintCondition() {}

    public static JsonNode flat(List<TimeseriesConstraint> members) {
        Map<String, List<JsonNode>> alternatives = new LinkedHashMap<>();
        List<JsonNode> clauses = new ArrayList<>();
        for (var member : members) {
            var leaf = JsonNodeFactory.instance.textNode(member.getConstraintId());
            String group = member.getOrGroupId();
            if (group == null || group.isBlank()) clauses.add(leaf);
            else alternatives.computeIfAbsent(group, key -> new ArrayList<>()).add(leaf);
        }
        alternatives.values().forEach(items -> clauses.add(combine("Or", items)));
        return combine("And", clauses);
    }

    private static JsonNode combine(String operation, List<JsonNode> children) {
        if (children.size() == 1) return children.get(0);
        var node = JsonNodeFactory.instance.objectNode();
        node.put("func", operation).putArray("args").addAll(children);
        return node;
    }

    public static List<String> compile(JsonNode tree) {
        List<String> tokens = new ArrayList<>();
        compile(tree, tokens, 0);
        return tokens;
    }

    private static void compile(JsonNode tree, List<String> tokens, int depth) {
        if (depth > 128 || tokens.size() > 16384 || tree == null) {
            throw new BusinessException("invalid or oversized conditionTree");
        }
        if (tree.isTextual() && !tree.asText().isBlank()) {
            tokens.add("id:" + tree.asText());
            return;
        }
        String function = tree.path("func").asText();
        JsonNode args = tree.path("args");
        if (!tree.isObject() || tree.size() != 2 || !args.isArray()
                || !Set.of("And", "Or", "Not").contains(function)
                || ("Not".equals(function) ? args.size() != 1 : args.size() < 2)) {
            throw new BusinessException("invalid conditionTree node: " + function);
        }
        for (int i = 0; i < args.size(); i++) {
            compile(args.get(i), tokens, depth + 1);
            if (i > 0 || "Not".equals(function)) tokens.add(function);
        }
    }

    public static void configure(List<TimeseriesConstraint> members, JsonNode tree, Long duration,
            String level, String mode, Long cooldown, String condition) {
        if (tree != null && members.stream().anyMatch(m -> m.getOrGroupId() != null && !m.getOrGroupId().isBlank())) {
            throw new BusinessException("conditionTree and orGroupId cannot be combined");
        }
        JsonNode original = tree == null ? flat(members) : tree;
        var ids = new HashSet<String>();
        compile(original).stream().filter(t -> t.startsWith("id:")).forEach(t -> ids.add(t.substring(3)));
        var expected = new HashSet<String>();
        members.forEach(m -> expected.add(m.getConstraintId()));
        if (!ids.equals(expected)) throw new BusinessException("conditionTree members do not match: " + ids);
        if (duration != null && duration < 0) throw new BusinessException("durationMs must be nonnegative");
        if (level != null && !Set.of("LOW", "MEDIUM", "HIGH", "CRITICAL").contains(level)) {
            throw new BusinessException("invalid eventLevel");
        }
        String alarm = mode == null ? "ON_ENTER" : mode;
        if (!Set.of("ON_ENTER", "COOLDOWN").contains(alarm)
                || (alarm.equals("COOLDOWN") && (cooldown == null || cooldown <= 0))) {
            throw new BusinessException("invalid alarmMode or cooldownMs");
        }
        for (var member : members) {
            member.setRangeMode("ABNORMAL");
            if (member.getEffectiveStatus() == null) member.setEffectiveStatus("ENABLE");
            if (member.getConfirmStatus() == null) member.setConfirmStatus("CONFIRMED");
            member.setConditionTree(original.deepCopy());
            member.setDurationMs(duration == null ? 0L : duration);
            member.setEventLevel(level == null ? "MEDIUM" : level);
            member.setAlarmMode(alarm);
            member.setCooldownMs(alarm.equals("COOLDOWN") ? cooldown : null);
            member.setCondition(condition);
        }
    }
}
