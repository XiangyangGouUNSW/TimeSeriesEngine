package com.sfkg.timeseries.service;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;

/**
 * 规则实例标识匹配工具。
 *
 * <p>约束上的 {@code ruleInstanceId} 由服务端按设备自动生成（优先设备名，缺省回落到图谱实体令牌），
 * 而调用方（前端/脚本）可能写设备名也可能写实例上的 {@code deviceInstanceId}（图谱实体令牌的
 * base64）。这里把两种写法互认为同一实例，避免因为标识形态不同而找不到规则。</p>
 */
public final class RuleInstanceMatcher {

    private RuleInstanceMatcher() {}

    public static String normalize(String value) {
        return value == null ? "" : value.trim();
    }

    /**
     * 约束可能对应的规则实例标识：已存储的值 + 其映射序列所属设备的 deviceName / deviceInstanceId。
     */
    public static Set<String> tokens(TimeseriesMemoryCache cache, TimeseriesConstraint constraint) {
        Set<String> tokens = new LinkedHashSet<>();
        if (constraint == null) {
            return tokens;
        }
        addToken(tokens, constraint.getRuleInstanceId());
        if (constraint.getProductKey() != null) return tokens;
        Map<String, String> mapping = constraint.getVariableMapping();
        if (cache == null || mapping == null || mapping.isEmpty()) {
            return tokens;
        }
        for (String sequenceId : mapping.values()) {
            if (sequenceId == null || sequenceId.isBlank()) {
                continue;
            }
            TimeseriesInstanceConfig instance = cache.getInstanceBySequenceId(constraint.getProjectId(), sequenceId);
            if (instance == null) {
                // 映射值是类别时按类别解析不到唯一设备，直接跳过
                instance = cache.getInstanceBySequenceId(sequenceId);
            }
            if (instance == null) {
                continue;
            }
            addToken(tokens, instance.getDeviceName());
            addToken(tokens, instance.getDeviceInstanceId());
        }
        return tokens;
    }

    /**
     * 约束是否命中给定的规则实例引用（ruleSetId + ruleInstanceId）。
     */
    public static boolean matches(TimeseriesMemoryCache cache, TimeseriesConstraint constraint,
            String ruleSetId, String ruleInstanceId) {
        if (constraint == null) {
            return false;
        }
        if (!Objects.equals(ruleSetId, constraint.getRuleSetId())) {
            return false;
        }
        String expected = normalize(ruleInstanceId);
        String actual = normalize(constraint.getRuleInstanceId());
        if (expected.isEmpty() || actual.isEmpty()) {
            return expected.equals(actual);
        }
        if (expected.equals(actual)) {
            return true;
        }
        return tokens(cache, constraint).contains(expected);
    }

    private static void addToken(Set<String> tokens, String value) {
        String normalized = normalize(value);
        if (!normalized.isEmpty()) {
            tokens.add(normalized);
        }
    }
}
