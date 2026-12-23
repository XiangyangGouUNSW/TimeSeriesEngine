package com.sfkg.timeseries.service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.entity.ConstraintRuleSetInstance;
import com.sfkg.timeseries.entity.TimeseriesAnomalyTask;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesForecastTask;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.entity.TimeseriesRelation;
import com.sfkg.timeseries.grpc.SemanticContext;
import com.sfkg.timeseries.grpc.ForecastRuleSetInstanceRef;
import com.sfkg.timeseries.grpc.SequenceMetadata;
import com.sfkg.timeseries.grpc.SequenceRelation;

@Component
public class TimeseriesTaskContextResolver {

    private final TimeseriesMemoryCache memoryCache;
    private final TimeseriesConstraintExpansionResolver constraintExpansionResolver;
    private final TimeseriesRelationExpansionResolver relationExpansionResolver;

    public TimeseriesTaskContextResolver(
            TimeseriesMemoryCache memoryCache,
            TimeseriesConstraintExpansionResolver constraintExpansionResolver,
            TimeseriesRelationExpansionResolver relationExpansionResolver) {
        this.memoryCache = memoryCache;
        this.constraintExpansionResolver = constraintExpansionResolver;
        this.relationExpansionResolver = relationExpansionResolver;
    }

    public Set<String> resolveForecastFeatureIds(TimeseriesForecastTask task) {
        if (task == null) return Set.of();
        List<String> targetIds = task.getForecastObjects() != null
                ? new ArrayList<>(task.getForecastObjects()) : List.of();
        Set<String> features = new HashSet<>();
        if (task.getFeatureSequenceIds() != null) {
            features.addAll(task.getFeatureSequenceIds());
        }
        features.addAll(collectFeatureSequenceIds(task.getProjectId(), targetIds));
        if (task.getTemplateId() != null)
            features.removeIf(id -> !onDevice(task.getProjectId(),task.getDeviceInstanceId(),id));
        return features;
    }

    /**
     * 判断约束是否被 Anomaly 任务引用：任务显式 constraintIds 引用，或按
     * 「sequenceId→categoryId→constraint」自动发现（复用 collectConstraintIds 的匹配逻辑）。
     * previousConstraint 用于覆盖约束被修改、新旧 variableMapping 不同的场景。
     */
    public boolean isConstraintReferencedByAnomalyTask(
            TimeseriesAnomalyTask task, String constraintId, TimeseriesConstraint previousConstraint) {
        if (task == null || constraintId == null) {
            return false;
        }
        if (task.getConstraintIds() != null && task.getConstraintIds().contains(constraintId)) {
            return true;
        }
        List<String> seqIds = task.getSequenceIds() != null
                ? new ArrayList<>(task.getSequenceIds()) : List.of();
        Set<String> contextSeqIds = new HashSet<>(seqIds);
        expandFeatureSequences(task.getProjectId(), seqIds).stream()
                .map(TimeseriesInstanceConfig::getSequenceId)
                .filter(id -> id != null && !id.isBlank())
                .forEach(contextSeqIds::add);
        TimeseriesConstraint current = memoryCache.getConstraint(task.getProjectId(), constraintId).orElse(null);
        return appliesToTaskContext(current, seqIds, contextSeqIds)
                || appliesToTaskContext(previousConstraint, seqIds, contextSeqIds);
    }

    /**
     * 判断约束是否被 Forecast 任务引用，逻辑同 Anomaly。
     */
    public boolean isConstraintReferencedByForecastTask(
            TimeseriesForecastTask task, String constraintId, TimeseriesConstraint previousConstraint) {
        if (task == null || constraintId == null) {
            return false;
        }
        if (task.getConstraintIds() != null && task.getConstraintIds().contains(constraintId)) {
            return true;
        }
        List<String> targetIds = task.getForecastObjects() != null
                ? new ArrayList<>(task.getForecastObjects()) : List.of();
        Set<String> contextSeqIds = new HashSet<>(targetIds);
        contextSeqIds.addAll(resolveForecastFeatureIds(task));
        TimeseriesConstraint current = memoryCache.getConstraint(task.getProjectId(), constraintId).orElse(null);
        if (referencesRuleSetInstance(task, current) || referencesRuleSetInstance(task, previousConstraint)) {
            return true;
        }
        return appliesToTaskContext(current, targetIds, contextSeqIds)
                || appliesToTaskContext(previousConstraint, targetIds, contextSeqIds);
    }

    private boolean referencesRuleSetInstance(TimeseriesForecastTask task, TimeseriesConstraint constraint) {
        if (task == null || constraint == null || task.getRuleSetInstances() == null
                || task.getRuleSetInstances().isEmpty()) {
            return false;
        }
        return task.getRuleSetInstances().stream()
                .anyMatch(ref -> ref != null && sameRuleSetInstance(constraint, ref));
    }

    private boolean sameRuleSetInstance(TimeseriesConstraint constraint, ConstraintRuleSetInstance ref) {
        if (constraint == null || ref == null) {
            return false;
        }
        // 设备名与图谱实体令牌互认：调用方写 ETT_transformer_1 或写实体令牌均能命中
        return RuleInstanceMatcher.matches(memoryCache, constraint, ref.getRuleSetId(), ref.getRuleInstanceId());
    }

    /**
     * 约束规则是否适用于任务序列（自动发现路径，不做激活状态过滤，
     * 以便约束被禁用时也能把已失效的任务重新推给 P端 清除旧快照）。
     */
    private boolean appliesToTaskContext(TimeseriesConstraint constraint,
            Collection<String> targetSeqIds, Collection<String> contextSeqIds) {
        if (constraint == null) {
            return false;
        }
        return !constraintExpansionResolver.expandConstraintIdsForContext(
                constraint, targetSeqIds, contextSeqIds, false).isEmpty();
    }

    // ── resolve methods ──────────────────────────────────────────────

    public SemanticContext resolveAnomalyContext(TimeseriesAnomalyTask task) {
        SemanticContext.Builder ctx = SemanticContext.newBuilder();
        if (task == null) {
            return ctx.build();
        }
        ctx.setProjectId(nullToEmpty(task.getProjectId()));

        List<String> seqIds = task.getSequenceIds() != null
                ? new ArrayList<>(task.getSequenceIds()) : List.of();

        // sequences metadata
        for (String seqId : seqIds) {
            TimeseriesInstanceConfig inst = memoryCache.getInstanceBySequenceId(task.getProjectId(), seqId);
            if (inst != null) {
                ctx.addSequences(toSequenceMetadata(inst, "TARGET"));
            }
        }

        // relations — discovered by sequenceId AND categoryId, expanded to concrete pairs
        ctx.addAllRelations(forDevice(collectExpandedRelations(task.getProjectId(), new HashSet<>(seqIds)),
                task.getProjectId(),task.getTemplateId(),task.getDeviceInstanceId()));

        // feature sequences from relations (category-level also expanded)
        List<TimeseriesInstanceConfig> featureInstances = expandFeatureSequences(task.getProjectId(), seqIds);
        Set<String> contextSeqIds = new HashSet<>(seqIds);
        featureInstances.stream()
                .filter(i -> task.getTemplateId()==null || java.util.Objects.equals(task.getDeviceInstanceId(),i.getDeviceInstanceId()))
                .map(TimeseriesInstanceConfig::getSequenceId)
                .filter(id -> id != null && !id.isBlank())
                .forEach(contextSeqIds::add);

        // constraint ids — expanded to the exact Core-side constraint_id values
        Set<String> constraintIds = collectConstraintIds(task.getProjectId(), seqIds, contextSeqIds, task.getConstraintIds());
        ctx.addAllConstraintIds(constraintIds);

        for (TimeseriesInstanceConfig srcInst : featureInstances) {
            ctx.addSequences(toSequenceMetadata(srcInst, "FEATURE"));
        }

        ctx.setKnowledgeVersion(String.valueOf(System.currentTimeMillis()));
        return ctx.build();
    }

    public SemanticContext resolveForecastContext(TimeseriesForecastTask task) {
        SemanticContext.Builder ctx = SemanticContext.newBuilder();
        if (task == null) {
            return ctx.build();
        }
        ctx.setProjectId(nullToEmpty(task.getProjectId()));

        List<String> targetIds = task.getForecastObjects() != null
                ? new ArrayList<>(task.getForecastObjects()) : List.of();
        List<String> featureIds = task.getFeatureSequenceIds() != null
                ? new ArrayList<>(task.getFeatureSequenceIds()) : new ArrayList<>();

        Set<String> autoFeatures = new HashSet<>(featureIds);
        autoFeatures.addAll(resolveForecastFeatureIds(task));

        // target sequences
        for (String seqId : targetIds) {
            TimeseriesInstanceConfig inst = memoryCache.getInstanceBySequenceId(task.getProjectId(), seqId);
            if (inst != null) {
                ctx.addSequences(toSequenceMetadata(inst, "TARGET"));
            }
        }
        // feature sequences
        for (String seqId : autoFeatures) {
            TimeseriesInstanceConfig inst = memoryCache.getInstanceBySequenceId(task.getProjectId(), seqId);
            if (inst != null) {
                ctx.addSequences(toSequenceMetadata(inst, "FEATURE"));
            }
        }

        // relations — discovered by sequenceId AND categoryId, expanded to concrete pairs
        Set<String> candidateIds = new HashSet<>(targetIds);
        candidateIds.addAll(autoFeatures);
        ctx.addAllRelations(forDevice(collectExpandedRelations(task.getProjectId(), candidateIds),
                task.getProjectId(),task.getTemplateId(),task.getDeviceInstanceId()));

        Set<String> contextSeqIds = new HashSet<>(targetIds);
        contextSeqIds.addAll(autoFeatures);

        // 规则实例由前端显式指定（ruleSetId + ruleInstanceId），服务端只透传，不做实例展开
        List<ConstraintRuleSetInstance> selectedInstances = task.getRuleSetInstances() == null ? List.of()
                : task.getRuleSetInstances().stream()
                        .filter(ref -> ref != null && ref.getRuleSetId() != null && !ref.getRuleSetId().isBlank())
                        .toList();

        // constraint ids — expanded to the exact Core-side constraint_id values
        Set<String> constraintIds = collectConstraintIds(task.getProjectId(), targetIds, contextSeqIds, task.getConstraintIds());
        if (!selectedInstances.isEmpty()) {
            // 旧通道对齐：只取「所选实例」下的约束，展开后并入 constraint_ids
            List<ForecastRuleSetInstanceRef> canonicalRefs = new ArrayList<>();
            for (ConstraintRuleSetInstance ref : selectedInstances) {
                List<TimeseriesConstraint> matched = memoryCache.listConstraints().stream()
                        .filter(c -> java.util.Objects.equals(task.getProjectId(), c.getProjectId()))
                        .filter(c -> sameRuleSetInstance(c, ref))
                        .toList();
                matched.stream()
                        .flatMap(c -> constraintExpansionResolver.expandConstraintIdsForContext(
                                c, targetIds, contextSeqIds, true).stream())
                        .forEach(constraintIds::add);
                // 实例标识统一成约束上实际使用的 ruleInstanceId，保证与 Core 侧 clause key 一致
                java.util.Set<String> tokens = matched.stream()
                        .flatMap(c -> runtimeTokens(c,constraintIds))
                        .filter(token -> !token.isEmpty())
                        .collect(java.util.stream.Collectors.toCollection(java.util.LinkedHashSet::new));
                if (tokens.isEmpty()) {
                    tokens.add(RuleInstanceMatcher.normalize(ref.getRuleInstanceId()));
                }
                tokens.forEach(token -> canonicalRefs.add(ForecastRuleSetInstanceRef.newBuilder()
                        .setRuleSetId(ref.getRuleSetId())
                        .setRuleInstanceId(token)
                        .build()));
            }
            canonicalRefs.stream().distinct().forEach(ctx::addRuleSetInstances);
        } else {
            // 兼容旧任务：未指定实例时，从 constraintIds 反查规则实例
            ctx.addAllConstraintIds(constraintIds);
            memoryCache.listConstraints().stream()
                    .filter(c -> java.util.Objects.equals(task.getProjectId(), c.getProjectId()))
                    .filter(c -> c.getRuleSetId() != null && !c.getRuleSetId().isBlank())
                    .filter(c -> constraintExpansionResolver.expandConstraintIdsForContext(
                            c, targetIds, contextSeqIds,
                            task.getConstraintIds() != null && task.getConstraintIds().contains(c.getConstraintId()))
                            .stream().anyMatch(constraintIds::contains))
                    .flatMap(c -> runtimeTokens(c,constraintIds).map(token -> ForecastRuleSetInstanceRef.newBuilder()
                            .setRuleSetId(c.getRuleSetId()).setRuleInstanceId(token).build()))
                    .distinct()
                    .forEach(ctx::addRuleSetInstances);
        }
        if (!selectedInstances.isEmpty()) {
            ctx.addAllConstraintIds(constraintIds);
        }

        ctx.setKnowledgeVersion(String.valueOf(System.currentTimeMillis()));
        return ctx.build();
    }

    private SequenceMetadata toSequenceMetadata(TimeseriesInstanceConfig inst, String role) {
        String unit = "";
        if (inst.getCategoryId() != null) {
            unit = memoryCache.getCategory(inst.getProjectId(), inst.getCategoryId())
                    .map(c -> c.getDefaultUnit() != null ? c.getDefaultUnit() : "")
                    .orElse("");
        }
        return SequenceMetadata.newBuilder()
                .setSequenceId(inst.getSequenceId() != null ? inst.getSequenceId() : "")
                .setSequenceName(inst.getInstanceName() != null ? inst.getInstanceName() : "")
                .setUnit(unit)
                .setDataType(inst.getDataType() != null ? inst.getDataType() : "")
                .setRole(role)
                .build();
    }

    /**
     * Discover and expand relations for the given sequence IDs.
     * Looks up by both sequenceId AND categoryId.
     * Category-level sources/targets are expanded to concrete sequence pairs,
     * with relationId matching the Core-end format: {relationId}_{source}_{target}.
     */
    private boolean onDevice(String project,String device,String sequence) {
        var instance = memoryCache.getInstanceBySequenceId(project,sequence);
        return instance != null && device != null && device.equals(instance.getDeviceInstanceId());
    }

    private List<SequenceRelation> forDevice(List<SequenceRelation> relations,String project,String template,String device) {
        if (template==null) return relations;
        return relations.stream().filter(r -> onDevice(project,device,r.getSourceSequenceId())
                && onDevice(project,device,r.getTargetSequenceId())).toList();
    }

    private List<SequenceRelation> collectExpandedRelations(String projectId, Set<String> seqIds) {
        if (seqIds.isEmpty()) return List.of();

        // Lookup keys: sequenceIds + their categoryIds
        Set<String> lookupKeys = new HashSet<>(seqIds);
        for (String seqId : seqIds) {
            TimeseriesInstanceConfig inst = memoryCache.getInstanceBySequenceId(projectId, seqId);
            if (inst != null && inst.getCategoryId() != null) {
                lookupKeys.add(inst.getCategoryId());
            }
        }

        List<SequenceRelation> result = new ArrayList<>();
        Set<String> addedExpandedIds = new HashSet<>();

        for (String key : lookupKeys) {
            for (TimeseriesRelation rel : memoryCache.listRelationsByTargetSequenceId(projectId, key)) {
                expandRelation(projectId, rel, seqIds, addedExpandedIds, result);
            }
            for (TimeseriesRelation rel : memoryCache.listRelationsBySourceSequenceId(projectId, key)) {
                expandRelation(projectId, rel, seqIds, addedExpandedIds, result);
            }
        }
        return result;
    }

    private void expandRelation(String projectId, TimeseriesRelation rel, Set<String> taskSeqIds,
            Set<String> addedExpandedIds, List<SequenceRelation> result) {
        if (!isRelationEnabled(rel)) return;

        String relType = rel.getRelationType() != null ? rel.getRelationType() : "";
        double confidence = rel.getConfidence() != null ? rel.getConfidence().doubleValue() : 0.0;
        int lagSteps = parseLag(rel.getLagRange());

        // 展开与配对复用 C 端下发的同一份实现（TimeseriesRelationExpansionResolver），
        // 保证 P 端拿到的 relation_id 与 C 端注册的逐条一致（含同设备配对规则）。
        for (TimeseriesRelationExpansionResolver.ExpandedRelationPair pair
                : relationExpansionResolver.expand(rel, taskSeqIds)) {
            if (!addedExpandedIds.add(pair.relationId())) continue;
            result.add(SequenceRelation.newBuilder()
                    .setRelationId(pair.relationId())
                    .setSourceSequenceId(pair.sourceSequenceId())
                    .setTargetSequenceId(pair.targetSequenceId())
                    .setRelationType(relType)
                    .setLagSteps(lagSteps)
                    .setConfidence(confidence)
                    .build());
        }
    }

    /**
     * Expand category IDs to sequence IDs. If an ID is a category, enumerate
     * all sequences under that category. Otherwise treat as a sequence ID directly.
     */
    private List<String> expandIds(String projectId, Collection<String> ids) {
        return relationExpansionResolver.resolveToSequences(projectId, ids);
    }

    /**
     * Collect feature sequence IDs from relations targeting the given sequence IDs.
     * Category-level relations are expanded.
     */
    private Set<String> collectFeatureSequenceIds(String projectId, List<String> targetIds) {
        Set<String> features = new HashSet<>();
        Set<String> lookupKeys = new HashSet<>(targetIds);
        for (String seqId : targetIds) {
            TimeseriesInstanceConfig inst = memoryCache.getInstanceBySequenceId(projectId, seqId);
            if (inst != null && inst.getCategoryId() != null) {
                lookupKeys.add(inst.getCategoryId());
            }
        }
        for (String key : lookupKeys) {
            for (TimeseriesRelation rel : memoryCache.listRelationsByTargetSequenceId(projectId, key)) {
                if (!isRelationEnabled(rel)) continue;
                if (rel.getSourceSequences() != null) {
                    features.addAll(expandIds(projectId, rel.getSourceSequences()));
                }
            }
        }
        return features;
    }

    /**
     * Expand feature sequences and return their InstanceConfig for metadata.
     */
    private List<TimeseriesInstanceConfig> expandFeatureSequences(String projectId, List<String> targetIds) {
        Set<String> featureIds = collectFeatureSequenceIds(projectId, targetIds);
        List<TimeseriesInstanceConfig> result = new ArrayList<>();
        for (String seqId : featureIds) {
            TimeseriesInstanceConfig inst = memoryCache.getInstanceBySequenceId(projectId, seqId);
            if (inst != null) {
                result.add(inst);
            }
        }
        return result;
    }

    private int parseLag(String lagRange) {
        if (lagRange == null || lagRange.isBlank()) return 0;
        try {
            return Integer.parseInt(lagRange.trim());
        } catch (NumberFormatException ignored) {
            return 0;
        }
    }

    /**
     * Collect constraint IDs matching the task's sequences.
     * The returned IDs are the expanded Core-side constraint_id values, so P can
     * call Core constraint checking with exact IDs.
     */
    private Set<String> collectConstraintIds(
            String projectId, List<String> targetSeqIds,
            Collection<String> contextSeqIds,
            Collection<String> explicitIds) {

        Set<String> result = new HashSet<>();
        Set<String> explicitOriginalIds = explicitIds != null ? new HashSet<>(explicitIds) : Set.of();

        if (explicitIds != null) {
            for (String constraintId : explicitIds) {
                TimeseriesConstraint constraint = memoryCache.getConstraint(projectId, constraintId).orElse(null);
                if (isConstraintActive(constraint)) {
                    result.addAll(constraintExpansionResolver.expandConstraintIdsForContext(
                            constraint, targetSeqIds, contextSeqIds, true));
                }
            }
        }

        for (TimeseriesConstraint c : memoryCache.listConstraints().stream()
                .filter(c -> java.util.Objects.equals(projectId, c.getProjectId())).toList()) {
            if (!isConstraintActive(c) || explicitOriginalIds.contains(c.getConstraintId())) {
                continue;
            }
            result.addAll(constraintExpansionResolver.expandConstraintIdsForContext(
                    c, targetSeqIds, contextSeqIds, false));
        }
        return result;
    }

    private boolean isConstraintActive(TimeseriesConstraint constraint) {
        if (constraint == null || constraint.getConstraintId() == null) {
            return false;
        }
        return ("ENABLE".equalsIgnoreCase(constraint.getEffectiveStatus())
                || "ENABLED".equalsIgnoreCase(constraint.getEffectiveStatus()))
                && "CONFIRMED".equalsIgnoreCase(constraint.getConfirmStatus());
    }

    private boolean isRelationEnabled(TimeseriesRelation rel) {
        // 与约束侧 isConstraintActive 对齐：ENABLE|ENABLED + CONFIRMED 才参与任务上下文。
        // 复用关系展开 resolver，保证 C 端下发与 P 端上下文用的是同一判定。
        return relationExpansionResolver.isRelationEnabled(rel);
    }

    private String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
    private java.util.stream.Stream<String> runtimeTokens(TimeseriesConstraint c,Set<String> ids) {
        if (c.getProductKey() == null)
            return java.util.stream.Stream.of(RuleInstanceMatcher.normalize(c.getRuleInstanceId()));
        return constraintExpansionResolver.expandConstraint(c).stream()
                .filter(rule -> ids.contains(rule.constraintId()))
                .map(rule -> rule.deviceId());
    }
}
