package com.sfkg.timeseries.service;

import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

@Component
public class TimeseriesConstraintExpansionResolver {

    @org.springframework.beans.factory.annotation.Autowired
    private com.sfkg.timeseries.access.DeviceConstraintBindings products;

    private final TimeseriesMemoryCache memoryCache;

    @org.springframework.beans.factory.annotation.Autowired
    private com.sfkg.timeseries.mapper.DerivedSequenceCatalog derivedSequences;

    public TimeseriesConstraintExpansionResolver(TimeseriesMemoryCache memoryCache) {
        this.memoryCache = memoryCache;
    }

    public List<ExpandedConstraintRule> expandConstraint(TimeseriesConstraint constraint) {
        return expandConstraint(constraint, null);
    }

    public List<ExpandedConstraintRule> expandConstraint(TimeseriesConstraint constraint,
            java.util.Collection<TimeseriesConstraint> siblings) {
        if (constraint == null) {
            return List.of();
        }
        if (constraint.getProductKey() != null) {
            var rules = new ArrayList<ExpandedConstraintRule>();
            var expanded = siblings == null ? products.expand(constraint,memoryCache)
                    : products.expand(constraint, memoryCache, siblings);
            expanded.forEach((device,mapping) ->
                    rules.add(new ExpandedConstraintRule(
                            buildExpandedConstraintId(constraint.getConstraintId(),mapping),mapping,
                            buildExpandedOrGroupId(constraint.getOrGroupId(),mapping),device)));
            return rules;
        }
        Map<String, String> rawMapping = constraint.getVariableMapping() != null
                ? constraint.getVariableMapping()
                : Map.of();
        return expandConstraintRules(
                constraint.getProjectId(),
                constraint.getConstraintId(),
                constraint.getOrGroupId(),
                rawMapping);
    }

    public List<String> expandConstraintIdsForContext(
            TimeseriesConstraint constraint,
            Collection<String> targetSequenceIds,
            Collection<String> contextSequenceIds,
            boolean explicit) {

        Set<String> targets = targetSequenceIds != null
                ? targetSequenceIds.stream().filter(id -> id != null && !id.isBlank()).collect(Collectors.toSet())
                : Set.of();
        Set<String> context = contextSequenceIds != null
                ? contextSequenceIds.stream().filter(id -> id != null && !id.isBlank()).collect(Collectors.toSet())
                : Set.of();

        return expandConstraint(constraint).stream()
                .filter(rule -> isRuleApplicable(rule, targets, context, explicit))
                .map(ExpandedConstraintRule::constraintId)
                .distinct()
                .toList();
    }

    private boolean isRuleApplicable(
            ExpandedConstraintRule rule,
            Set<String> targetSequenceIds,
            Set<String> contextSequenceIds,
            boolean explicit) {

        Collection<String> mappedSequenceIds = rule.variableMapping().values().stream()
                .filter(value -> value != null && !value.isBlank())
                .toList();
        if (mappedSequenceIds.isEmpty()) {
            return explicit;
        }
        if (!contextSequenceIds.isEmpty() && !contextSequenceIds.containsAll(mappedSequenceIds)) {
            return false;
        }
        if (explicit) {
            return true;
        }
        return mappedSequenceIds.stream().anyMatch(targetSequenceIds::contains);
    }

    private List<ExpandedConstraintRule> expandConstraintRules(
            String projectId, String constraintId, String orGroupId, Map<String, String> rawMapping) {

        Map<String, List<String>> expandedByVar = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : rawMapping.entrySet()) {
            List<String> seqIds = resolveToSequences(projectId,
                    entry.getValue() != null ? List.of(entry.getValue()) : List.of());
            expandedByVar.put(entry.getKey(), seqIds);
        }

        String firstVar = expandedByVar.keySet().stream().findFirst().orElse(null);
        Map<String, DeviceRule> deviceRules = new LinkedHashMap<>();

        if (derivedSequences != null && rawMapping.values().stream().anyMatch(id -> derivedSequences.contains(projectId, id))
                && expandedByVar.values().stream().allMatch(items -> items.size() == 1)) {
            var devices = rawMapping.values().stream().map(id -> memoryCache.getInstanceBySequenceId(projectId, id))
                    .filter(java.util.Objects::nonNull).map(TimeseriesInstanceConfig::getDeviceInstanceId)
                    .filter(java.util.Objects::nonNull).distinct().toList();
            if (devices.size() > 1) return List.of();
            String device = devices.isEmpty() ? "_default" : devices.get(0);
            deviceRules.put(device, new DeviceRule(device, new LinkedHashMap<>(rawMapping)));
        } else if (firstVar != null && !expandedByVar.get(firstVar).isEmpty()) {
            for (String seqId : expandedByVar.get(firstVar)) {
                TimeseriesInstanceConfig inst = memoryCache.getInstanceBySequenceId(projectId, seqId);
                String deviceId = inst != null && inst.getDeviceInstanceId() != null
                        ? inst.getDeviceInstanceId()
                        : "_default";
                String ruleKey = deviceId + "::" + seqId;
                Map<String, String> varMap = new LinkedHashMap<>();
                varMap.put(firstVar, seqId);

                boolean allMatched = true;
                for (Map.Entry<String, List<String>> varEntry : expandedByVar.entrySet()) {
                    if (varEntry.getKey().equals(firstVar)) {
                        continue;
                    }
                    String match = varEntry.getValue().stream()
                            .filter(candidate -> {
                                TimeseriesInstanceConfig candidateInst = memoryCache.getInstanceBySequenceId(projectId, candidate);
                                return candidateInst != null && deviceId.equals(candidateInst.getDeviceInstanceId());
                            })
                            .findFirst()
                            .orElse(null);
                    if (match == null) {
                        allMatched = false;
                        break;
                    }
                    varMap.put(varEntry.getKey(), match);
                }

                if (allMatched) {
                    deviceRules.computeIfAbsent(ruleKey, key -> new DeviceRule(deviceId, new LinkedHashMap<>()))
                            .variableMapping().putAll(varMap);
                }
            }
        } else {
            deviceRules.put("_default", new DeviceRule("_default", new LinkedHashMap<>(rawMapping)));
        }

        List<ExpandedConstraintRule> result = new ArrayList<>();
        for (DeviceRule deviceRule : deviceRules.values()) {
            result.add(new ExpandedConstraintRule(
                    buildExpandedConstraintId(constraintId, deviceRule.variableMapping()),
                    new LinkedHashMap<>(deviceRule.variableMapping()),
                    buildExpandedOrGroupId(orGroupId, deviceRule.variableMapping()),
                    deviceRule.deviceId()));
        }
        return result;
    }

    private record DeviceRule(String deviceId, Map<String, String> variableMapping) {
    }

    private List<String> resolveToSequences(String projectId, Collection<String> ids) {
        if (ids == null || ids.isEmpty()) {
            return List.of();
        }
        List<String> result = new ArrayList<>();
        for (String id : ids) {
            if (id == null || id.isBlank()) {
                continue;
            }
            if (memoryCache.getCategory(projectId, id).isPresent()) {
                for (TimeseriesInstanceConfig inst : memoryCache.listInstanceConfigs()) {
                    if (java.util.Objects.equals(projectId, inst.getProjectId())
                            && id.equals(inst.getCategoryId()) && inst.getSequenceId() != null) {
                        result.add(inst.getSequenceId());
                    }
                }
            } else {
                result.add(id);
            }
        }
        return result;
    }

    /**
     * 规则内所有映射序列的排序去重后缀，用于展开后 ID 的生成。
     */
    private String ruleSuffix(Map<String, String> varMap) {
        return varMap.values().stream()
                .filter(value -> value != null && !value.isBlank())
                .distinct()
                .sorted()
                .collect(Collectors.joining("_"));
    }

    private String buildExpandedConstraintId(String constraintId, Map<String, String> varMap) {
        String suffix = ruleSuffix(varMap);
        if (suffix.isEmpty()) {
            return nullToEmpty(constraintId);
        }
        String base = nullToEmpty(constraintId);
        // 物化后的约束 ID 已带序列后缀，同步时不再重复追加。
        return base.endsWith("_" + suffix) ? base : base + "_" + suffix;
    }

    /**
     * OR 组 ID 展开：同样追加规则序列后缀，使「映射到同一组序列」的规则共享
     * 同一组 ID（组内 OR），而不同设备/序列集的规则拿到不同组 ID（组间独立）。
     * 类别级展开成多条规则时不再丢弃组 ID，也不会发生跨设备 OR。
     */
    private String buildExpandedOrGroupId(String orGroupId, Map<String, String> varMap) {
        if (orGroupId == null || orGroupId.isBlank()) {
            return "";
        }
        String suffix = ruleSuffix(varMap);
        if (suffix.isEmpty()) {
            return orGroupId;
        }
        return orGroupId.endsWith("_" + suffix) ? orGroupId : orGroupId + "_" + suffix;
    }

    private String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    public record ExpandedConstraintRule(
            String constraintId,
            Map<String, String> variableMapping,
            String orGroupId,
            String deviceId) {
    }
}
