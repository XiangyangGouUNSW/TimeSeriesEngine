package com.sfkg.timeseries.service.impl;

import com.sfkg.timeseries.common.ApiResult;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import org.springframework.beans.BeanUtils;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.client.AnomalyGrpcClient;
import com.sfkg.timeseries.client.ForecastGrpcClient;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.EntityEnumNormalizer;
import com.sfkg.timeseries.common.EnumValues;
import com.sfkg.timeseries.auth.CurrentAuditUser;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.common.SemanticId;
import com.sfkg.timeseries.dto.CategoryQueryRequest;
import com.sfkg.timeseries.dto.CategorySaveRequest;
import com.sfkg.timeseries.dto.CategoryStatusUpdateRequest;
import com.sfkg.timeseries.dto.ConstraintBatchSaveRequest;
import com.sfkg.timeseries.dto.ConstraintQueryRequest;
import com.sfkg.timeseries.dto.ConstraintSaveRequest;
import com.sfkg.timeseries.dto.ConstraintStatusUpdateRequest;
import com.sfkg.timeseries.dto.RelationQueryRequest;
import com.sfkg.timeseries.dto.RelationSaveRequest;
import com.sfkg.timeseries.dto.RelationStatusUpdateRequest;
import com.sfkg.timeseries.dto.SyncResult;
import com.sfkg.timeseries.entity.TimeseriesAnomalyTask;
import com.sfkg.timeseries.entity.TimeseriesCategory;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesForecastTask;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.entity.TimeseriesRelation;
import com.sfkg.timeseries.mapper.TimeseriesCategoryMapper;
import com.sfkg.timeseries.mapper.TimeseriesConstraintMapper;
import com.sfkg.timeseries.mapper.TimeseriesRelationMapper;
import com.sfkg.timeseries.service.TimeseriesConstraintExpansionResolver;
import com.sfkg.timeseries.service.TimeseriesConstraintExpansionResolver.ExpandedConstraintRule;
import com.sfkg.timeseries.service.TimeseriesSemanticService;
import com.sfkg.timeseries.service.TimeseriesTaskContextResolver;
import com.sfkg.timeseries.vo.CategoryVO;
import com.sfkg.timeseries.vo.ConstraintGroupVO;
import com.sfkg.timeseries.vo.ConstraintVO;
import com.sfkg.timeseries.vo.RelationVO;

@Service
public class TimeseriesSemanticServiceImpl implements TimeseriesSemanticService {

    private static final Logger LOG = LoggerFactory.getLogger(TimeseriesSemanticServiceImpl.class);

    @org.springframework.beans.factory.annotation.Autowired
    private com.sfkg.timeseries.access.DeviceConstraintBindings products;

    private final TimeseriesCategoryMapper categoryMapper;
    private final TimeseriesConstraintMapper constraintMapper;
    private final TimeseriesRelationMapper relationMapper;
    private final TimeseriesMemoryCache memoryCache;
    private final TimeseriesCacheManager cacheManager;
    private final TimeseriesCoreGrpcClient coreGrpcClient;
    private final AnomalyGrpcClient anomalyGrpcClient;
    private final ForecastGrpcClient forecastGrpcClient;
    private final TimeseriesConstraintExpansionResolver constraintExpansionResolver;
    private final TimeseriesTaskContextResolver contextResolver;

    public TimeseriesSemanticServiceImpl(
            TimeseriesCategoryMapper categoryMapper,
            TimeseriesConstraintMapper constraintMapper,
            TimeseriesRelationMapper relationMapper,
            TimeseriesMemoryCache memoryCache,
            TimeseriesCacheManager cacheManager,
            TimeseriesCoreGrpcClient coreGrpcClient,
            AnomalyGrpcClient anomalyGrpcClient,
            ForecastGrpcClient forecastGrpcClient,
            TimeseriesConstraintExpansionResolver constraintExpansionResolver,
            TimeseriesTaskContextResolver contextResolver) {
        this.categoryMapper = categoryMapper;
        this.constraintMapper = constraintMapper;
        this.relationMapper = relationMapper;
        this.memoryCache = memoryCache;
        this.cacheManager = cacheManager;
        this.coreGrpcClient = coreGrpcClient;
        this.anomalyGrpcClient = anomalyGrpcClient;
        this.forecastGrpcClient = forecastGrpcClient;
        this.constraintExpansionResolver = constraintExpansionResolver;
        this.contextResolver = contextResolver;
    }

    @Override
    public List<CategoryVO> listCategories(CategoryQueryRequest request) {
        cacheManager.ensureTableLoaded(CachedTable.CATEGORY);
        List<TimeseriesCategory> source = request != null && request.getProjectId() != null
                && !request.getProjectId().isBlank()
                ? memoryCache.listCategories(request.getProjectId())
                : memoryCache.listCategories();
        return source.stream()
                .filter(entity -> matches(request, entity))
                .map(this::toCategoryVO)
                .collect(Collectors.toList());
    }

    @Override
    public String saveCategory(CategorySaveRequest request) {
        return doSaveCategory(request);
    }

    public String createCategory(CategorySaveRequest request) {
        String categoryId = request != null ? request.getCategoryId() : null;
        if (categoryId != null) {
            cacheManager.ensureTableLoaded(CachedTable.CATEGORY);
            if (memoryCache.getCategory(request.getProjectId(), categoryId).isPresent()) {
                throw new BusinessException(ApiResult.DATA_CONFLICT, "测点类别已存在", "category already exists: " + categoryId);
            }
        }
        return doSaveCategory(request);
    }

    private String doSaveCategory(CategorySaveRequest request) {
        if (request == null) {
            throw new BusinessException("category request must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setDataType(EnumValues.dataType(request.getDataType()));
        request.setConfirmStatus(EnumValues.confirmStatus(request.getConfirmStatus()));
        if (request.getCategoryName() == null || request.getCategoryName().isBlank()) {
            throw new BusinessException("categoryName must not be empty");
        }
        if (request.getDataType() == null || request.getDataType().isBlank()) {
            throw new BusinessException("dataType must not be empty");
        }
        if (!VALID_DATA_TYPES.contains(request.getDataType())) {
            throw new BusinessException("unsupported dataType: " + request.getDataType()
                    + " (expected DOUBLE/INT64/BOOL/STRING)");
        }
        if (request.getConfirmStatus() != null && !request.getConfirmStatus().isBlank()
                && !EnumValues.CONFIRM_STATUSES.contains(request.getConfirmStatus())) {
            throw new BusinessException("unsupported confirmStatus: " + request.getConfirmStatus()
                    + ", expected " + EnumValues.CONFIRM_STATUSES);
        }
        cacheManager.ensureTableLoaded(CachedTable.CATEGORY);
        String categoryId = request.getCategoryId() == null
                ? SemanticId.generate(request.getCategoryName())
                : request.getCategoryId();

        String user = CurrentAuditUser.username();
        TimeseriesCategory entity = memoryCache.computeCategory(
                request != null ? request.getProjectId() : null, categoryId, existing -> {
            TimeseriesCategory e = existing != null ? existing : new TimeseriesCategory();
            if (request != null) {
                BeanUtils.copyProperties(request, e);
            }
            e.setCategoryId(categoryId);
            e.setProjectId(request != null ? request.getProjectId() : (existing != null ? existing.getProjectId() : null));
            // audit fields
            LocalDateTime now = LocalDateTime.now();
            if (existing == null) {
                e.setCreateTime(now);
                e.setCreateUser(user);
            } else {
                e.setCreateTime(existing.getCreateTime());
                e.setCreateUser(existing.getCreateUser());
            }
            e.setUpdateTime(now);
            e.setUpdateUser(user);
            return e;
        });

        categoryMapper.insert(entity);
        return categoryId;
    }

    @Override
    public void updateCategoryStatus(CategoryStatusUpdateRequest request) {
        if (request == null || request.getCategoryId() == null) {
            throw new BusinessException(ApiResult.DATA_INVALID, "请提供待更新配置的 ID");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setConfirmStatus(EnumValues.confirmStatus(request.getConfirmStatus()));
        if (request.getConfirmStatus() != null && !request.getConfirmStatus().isBlank()
                && !EnumValues.CONFIRM_STATUSES.contains(request.getConfirmStatus())) {
            throw new BusinessException("unsupported confirmStatus: " + request.getConfirmStatus()
                    + ", expected " + EnumValues.CONFIRM_STATUSES);
        }
        cacheManager.ensureTableLoaded(CachedTable.CATEGORY);
        String user = CurrentAuditUser.username();
        TimeseriesCategory entity = memoryCache.computeCategory(
                request.getProjectId(), request.getCategoryId(), existing -> {
            if (existing == null) throw new BusinessException(ApiResult.DATA_MISSING, "待更新的配置不存在");
            TimeseriesCategory e = existing;
            e.setCategoryId(request.getCategoryId());
            e.setProjectId(request.getProjectId());
            if (request.getConfirmStatus() != null) {
                e.setConfirmStatus(request.getConfirmStatus());
            }
            // audit fields
            LocalDateTime now = LocalDateTime.now();
            if (existing == null) {
                e.setCreateTime(now);
                e.setCreateUser(user);
            } else {
                e.setCreateTime(existing.getCreateTime());
                e.setCreateUser(existing.getCreateUser());
            }
            e.setUpdateTime(now);
            e.setUpdateUser(user);
            return e;
        });
        categoryMapper.updateById(entity);
    }

    @Override
    public List<ConstraintVO> listConstraints(ConstraintQueryRequest request) {
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        List<TimeseriesConstraint> source = request != null && request.getProjectId() != null
                && !request.getProjectId().isBlank()
                ? memoryCache.listConstraints(request.getProjectId())
                : memoryCache.listConstraints();
        return source.stream()
                .filter(entity -> matches(request, entity))
                .map(this::toConstraintVO)
                .collect(Collectors.toList());
    }

    @Override
    public List<ConstraintGroupVO> listConstraintGroups(ConstraintQueryRequest request) {
        List<ConstraintVO> members = listConstraints(request);
        Map<String, List<ConstraintVO>> grouped = new LinkedHashMap<>();
        for (ConstraintVO vo : members) {
            String key = (vo.getRuleSetId() == null ? "" : vo.getRuleSetId())
                    + "|" + (vo.getRuleInstanceId() == null ? "" : vo.getRuleInstanceId());
            grouped.computeIfAbsent(key, k -> new ArrayList<>()).add(vo);
        }
        List<ConstraintGroupVO> groups = new ArrayList<>();
        for (List<ConstraintVO> items : grouped.values()) {
            ConstraintVO first = items.get(0);
            ConstraintGroupVO group = new ConstraintGroupVO();
            group.setProjectId(first.getProjectId());
            group.setProductKey(first.getProductKey());
            group.setRuleSetId(first.getRuleSetId());
            group.setRuleInstanceId(first.getRuleInstanceId());
            group.setMemberCount(items.size());
            group.setInstanceCount((int) items.stream()
                    .map(ConstraintVO::getRuleInstanceId)
                    .filter(id -> id != null && !id.isBlank())
                    .distinct().count());
            if (first.getProductKey() != null) {
                var template = memoryCache.getConstraint(first.getProjectId(),first.getConstraintId()).orElseThrow();
                group.setInstanceCount(constraintExpansionResolver.expandConstraint(template).size());
            }
            group.setEffectiveStatus(aggregateStatus(items, ConstraintVO::getEffectiveStatus));
            group.setConfirmStatus(aggregateStatus(items, ConstraintVO::getConfirmStatus));
            group.setOrGroupIds(items.stream()
                    .map(ConstraintVO::getOrGroupId)
                    .filter(id -> id != null && !id.isBlank())
                    .distinct()
                    .collect(Collectors.toList()));
            group.setConstraints(items);
            groups.add(group);
        }
        return groups;
    }

    /** 组内状态汇总：全部一致时返回该值，否则返回 MIXED。 */
    private String aggregateStatus(List<ConstraintVO> items, java.util.function.Function<ConstraintVO, String> getter) {
        Set<String> values = items.stream()
                .map(getter)
                .filter(v -> v != null && !v.isBlank())
                .collect(Collectors.toCollection(java.util.LinkedHashSet::new));
        if (values.isEmpty()) {
            return null;
        }
        return values.size() == 1 ? values.iterator().next() : "MIXED";
    }

    @Override
    public String saveConstraint(ConstraintSaveRequest request) {
        return doSaveConstraint(request);
    }

    public String createConstraint(ConstraintSaveRequest request) {
        String constraintId = request != null ? request.getConstraintId() : null;
        if (constraintId != null) {
            cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
            if (memoryCache.getConstraint(request.getProjectId(), constraintId).isPresent()) {
                throw new BusinessException(ApiResult.DATA_CONFLICT, "约束已存在", "constraint already exists: " + constraintId);
            }
        }
        return doSaveConstraint(request);
    }

    @Override
    public List<String> createConstraintBatch(ConstraintBatchSaveRequest request) {
        if (request == null || request.getConstraints() == null || request.getConstraints().isEmpty()) {
            throw new BusinessException("constraint batch must not be empty");
        }
        String projectId = ProjectIdValidator.require(request.getProjectId());
        String ruleSetId = request.getRuleSetId() == null ? "" : request.getRuleSetId().trim();
        validateRuleSetId(ruleSetId);
        if (ruleSetId.isEmpty()) {
            throw new BusinessException("ruleSetId must not be empty for constraint batch");
        }
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        String user = CurrentAuditUser.username();

        List<TimeseriesConstraint> entities = new ArrayList<>();
        List<String> createdIds = new ArrayList<>();
        Set<String> seenIds = new HashSet<>();
        for (ConstraintSaveRequest member : request.getConstraints()) {
            if (member == null) {
                throw new BusinessException("constraint batch contains null member");
            }
            if (member.getProjectId() != null && !projectId.equals(member.getProjectId()))
                throw new BusinessException("constraint member projectId mismatch");
            if (member.getProductKey() != null && !member.getProductKey().equals(request.getProductKey()))
                throw new BusinessException("set productKey on the rule set, not on individual members");
            member.setProductKey(request.getProductKey());
            member.setProjectId(projectId);
            member.setRuleSetId(ruleSetId);
            member.setEffectiveStatus(EnumValues.effectiveStatus(member.getEffectiveStatus()));
            member.setConfirmStatus(EnumValues.confirmStatus(member.getConfirmStatus()));
            validateConstraintStatus(member.getEffectiveStatus(), member.getConfirmStatus());
            validateOrGroupId(member.getOrGroupId());
            validateConstraintExpression(member.getConstraintExpression());
            validateBinding(member);
            if (member.getTerms() == null || member.getTerms().isEmpty()) {
                throw new BusinessException("constraint terms must not be empty: " + member.getConstraintName());
            }
            validateConstraintTerms(member.getTerms());

            String baseId = member.getConstraintId() == null
                    ? SemanticId.generate(
                            member.getConstraintName(),
                            member.getVariableMapping() != null && !member.getVariableMapping().isEmpty()
                                    ? member.getVariableMapping().values().iterator().next() : null)
                    : member.getConstraintId();

            // 类别映射在此处物化：一个成员可能展开成多台设备各自的实例级约束。
            TimeseriesConstraint probe = toConstraintEntity(member, baseId, projectId, user);
            if (member.getProductKey() != null) {
                if (!seenIds.add(baseId) || memoryCache.getConstraint(projectId,baseId).isPresent())
                    throw new BusinessException(ApiResult.DATA_CONFLICT, "约束已存在",
                            "duplicate constraint: " + baseId);
                probe.setRuleInstanceId("product:" + member.getProductKey());
                entities.add(probe);
                createdIds.add(baseId);
                continue;
            }
            List<ExpandedConstraintRule> rules = constraintExpansionResolver.expandConstraint(probe);
            if (rules.isEmpty()) {
                throw new BusinessException("constraint mapping must resolve to at least one sequence: " + baseId);
            }
            boolean materialize = rules.size() > 1;
            for (ExpandedConstraintRule rule : rules) {
                String constraintId = materialize ? rule.constraintId() : baseId;
                if (!seenIds.add(constraintId)) {
                    throw new BusinessException(ApiResult.DATA_CONFLICT, "约束已存在",
                            "duplicate constraint in batch: " + constraintId);
                }
                if (memoryCache.getConstraint(projectId, constraintId).isPresent()) {
                    throw new BusinessException(ApiResult.DATA_CONFLICT, "约束已存在", "constraint already exists: " + constraintId);
                }
                TimeseriesConstraint entity = materialize
                        ? toConstraintEntity(member, constraintId, projectId, user)
                        : probe;
                // ruleInstanceId 由服务端按设备自动生成，保证每个设备一个独立规则实例。
                entity.setRuleSetId(ruleSetId);
                entity.setRuleInstanceId(deviceToken(projectId, rule));
                if (materialize) {
                    entity.setVariableMapping(new LinkedHashMap<>(rule.variableMapping()));
                    if (member.getConstraintName() != null && !member.getConstraintName().isBlank()) {
                        entity.setConstraintName(member.getConstraintName() + " [" + deviceToken(projectId, rule) + "]");
                    }
                    entity.setOrGroupId(member.getOrGroupId());
                }
                entities.add(entity);
                createdIds.add(constraintId);
            }
        }

        // 先整体落盘 + 更新内存缓存，再一次性同步 Core，保证规则组原子送达
        for (TimeseriesConstraint entity : entities) {
            constraintMapper.insert(entity);
            memoryCache.putConstraint(entity);
        }
        coreGrpcClient.syncConstraintConfigs(entities);
        if (request.getProductKey() != null)
            createdIds.forEach(id -> reSyncTasksForConstraint(projectId,id));
        return createdIds;
    }

    private TimeseriesConstraint toConstraintEntity(ConstraintSaveRequest member, String constraintId,
            String projectId, String user) {
        TimeseriesConstraint entity = new TimeseriesConstraint();
        BeanUtils.copyProperties(member, entity);
        entity.setTerms(member.getTerms().stream()
                .map(dto -> {
                    TimeseriesConstraint.ConstraintTermItem item = new TimeseriesConstraint.ConstraintTermItem();
                    item.setVariable(dto.getVariable());
                    item.setCoefficient(dto.getCoefficient());
                    item.setSampleOffset(dto.getSampleOffset());
                    item.setAggregation(dto.getAggregation());
                    item.setWindowMs(dto.getWindowMs());
                    return item;
                })
                .collect(Collectors.toList()));
        entity.setConstraintId(constraintId);
        entity.setProjectId(projectId);
        LocalDateTime now = LocalDateTime.now();
        entity.setCreateTime(now);
        entity.setUpdateTime(now);
        entity.setCreateUser(user);
        entity.setUpdateUser(user);
        return entity;
    }

    /**
     * 物化后每个设备一份规则：优先用可读的设备名作为 Core 规则实例标识，缺省回落到设备实体令牌/序列拼接，
     * 避免跨设备 OR 合并。
     */
    private String deviceToken(String projectId, ExpandedConstraintRule rule) {
        if (rule == null) {
            return null;
        }
        String deviceId = rule.deviceId();
        if (deviceId != null && !deviceId.isBlank() && !"_default".equals(deviceId)) {
            String readable = readableDeviceName(projectId, rule.variableMapping());
            return readable != null ? readable : deviceId;
        }
        String joined = rule.variableMapping().values().stream()
                .filter(value -> value != null && !value.isBlank())
                .distinct()
                .sorted()
                .collect(Collectors.joining("_"));
        return joined.isEmpty() ? null : joined;
    }

    private String readableDeviceName(String projectId, Map<String, String> variableMapping) {
        if (variableMapping == null || variableMapping.isEmpty()) {
            return null;
        }
        for (String sequenceId : variableMapping.values()) {
            if (sequenceId == null || sequenceId.isBlank()) {
                continue;
            }
            TimeseriesInstanceConfig instance = memoryCache.getInstanceBySequenceId(projectId, sequenceId);
            if (instance != null && instance.getDeviceName() != null && !instance.getDeviceName().isBlank()) {
                return instance.getDeviceName().trim();
            }
        }
        return null;
    }

    private void validateBinding(ConstraintSaveRequest request) {
        if (request.getProductKey() == null) {
            validateVariableMapping(request.getProjectId(),request.getVariableMapping());
            return;
        }
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        products.validate(request);
        if (request.getTerms() != null && request.getTerms().stream().anyMatch(t ->
                t == null || !request.getVariableMapping().containsKey(t.getVariable())))
            throw new BusinessException("Every term must reference a mapped attribute");
    }

    public void refreshProductTasks(String projectId,List<TimeseriesConstraint> templates) {
        templates.forEach(c -> reSyncTasksForConstraint(projectId,c.getConstraintId()));
    }

    private String doSaveConstraint(ConstraintSaveRequest request) {
        if (request == null) {
            throw new BusinessException("constraint request must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setEffectiveStatus(EnumValues.effectiveStatus(request.getEffectiveStatus()));
        request.setConfirmStatus(EnumValues.confirmStatus(request.getConfirmStatus()));
        validateConstraintStatus(request.getEffectiveStatus(), request.getConfirmStatus());
        if (request.getTerms() != null) {
            request.getTerms().forEach(term -> {
                if (term != null) {
                    term.setAggregation(EnumValues.aggregation(term.getAggregation()));
                }
            });
        }
        validateConstraintExpression(request.getConstraintExpression());
        validateBinding(request);
        if (request.getTerms() == null || request.getTerms().isEmpty()) {
            throw new BusinessException("constraint terms must not be empty");
        }
        validateConstraintTerms(request.getTerms());
        validateOrGroupId(request.getOrGroupId());
        validateRuleSetId(request.getRuleSetId());
        TimeseriesConstraint ruleProbe = new TimeseriesConstraint();
        ruleProbe.setProjectId(request.getProjectId());
        ruleProbe.setConstraintId(request.getConstraintId());
        ruleProbe.setRuleSetId(request.getRuleSetId());
        ruleProbe.setVariableMapping(request.getVariableMapping());
        // ruleInstanceId 由服务端按设备自动生成；具名成员仍要求只展开一条序列。
        String instanceToken = request.getProductKey() == null ? namedCombinationDeviceToken(ruleProbe) : "product:" + request.getProductKey();
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        String constraintId = request.getConstraintId() == null
                ? SemanticId.generate(
                        request.getConstraintName(),
                        request.getVariableMapping() != null
                                && !request.getVariableMapping().isEmpty()
                                ? request.getVariableMapping().values().iterator().next() : null)
                : request.getConstraintId();

        TimeseriesConstraint previous = snapshotConstraint(
                memoryCache.getConstraint(
                        request != null ? request.getProjectId() : null, constraintId).orElse(null));

        if (previous != null && (previous.getProductKey() != null || request.getProductKey() != null)
                && (!Objects.equals(previous.getProductKey(),request.getProductKey())
                || !Objects.equals(previous.getVariableMapping(),request.getVariableMapping())
                || !Objects.equals(previous.getRuleSetId(),request.getRuleSetId())))
            throw new BusinessException("Disable the previous rule and create a new ID to change device bindings");
        String user = CurrentAuditUser.username();
        TimeseriesConstraint entity = memoryCache.computeConstraint(
                request != null ? request.getProjectId() : null, constraintId, existing -> {
            TimeseriesConstraint e = existing != null ? existing : new TimeseriesConstraint();
            if (request != null) {
                BeanUtils.copyProperties(request, e);
                if (request.getTerms() != null) {
                    e.setTerms(request.getTerms().stream()
                            .map(dto -> {
                                TimeseriesConstraint.ConstraintTermItem item = new TimeseriesConstraint.ConstraintTermItem();
                                item.setVariable(dto.getVariable());
                                item.setCoefficient(dto.getCoefficient());
                                item.setSampleOffset(dto.getSampleOffset());
                                item.setAggregation(dto.getAggregation());
                                item.setWindowMs(dto.getWindowMs());
                                return item;
                            })
                            .collect(Collectors.toList()));
                }
            }
            e.setConstraintId(constraintId);
            e.setProjectId(request != null ? request.getProjectId() : (existing != null ? existing.getProjectId() : null));
            e.setRuleInstanceId(instanceToken);
            // audit fields
            LocalDateTime now = LocalDateTime.now();
            if (existing == null) {
                e.setCreateTime(now);
                e.setCreateUser(user);
            } else {
                e.setCreateTime(existing.getCreateTime());
                e.setCreateUser(existing.getCreateUser());
            }
            e.setUpdateTime(now);
            e.setUpdateUser(user);
            return e;
        });

        constraintMapper.insert(entity);
        syncSemanticToCore(entity.getProjectId(), constraintId);
        reSyncTasksForConstraint(entity.getProjectId(), constraintId, previous);
        return constraintId;
    }

    @Override
    public void updateConstraintStatus(ConstraintStatusUpdateRequest request) {
        if (request == null) {
            return;
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setConfirmStatus(EnumValues.confirmStatus(request.getConfirmStatus()));
        request.setEffectiveStatus(EnumValues.effectiveStatus(request.getEffectiveStatus()));
        validateConstraintStatus(request.getEffectiveStatus(), request.getConfirmStatus());
        if (request.getRuleSetId() != null && !request.getRuleSetId().isBlank()) {
            updateRuleSetStatus(request);
            return;
        }
        if (request.getConstraintId() == null) {
            throw new BusinessException(ApiResult.DATA_INVALID, "请提供待更新配置的 ID");
        }
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        String user = CurrentAuditUser.username();
        TimeseriesConstraint entity = memoryCache.computeConstraint(
                request.getProjectId(), request.getConstraintId(), existing -> {
            if (existing == null) throw new BusinessException(ApiResult.DATA_MISSING, "待更新的配置不存在");
            TimeseriesConstraint e = existing;
            e.setConstraintId(request.getConstraintId());
            e.setProjectId(request.getProjectId());
            if (request.getConfirmStatus() != null) {
                e.setConfirmStatus(request.getConfirmStatus());
            }
            if (request.getEffectiveStatus() != null) {
                e.setEffectiveStatus(request.getEffectiveStatus());
            }
            // audit fields
            LocalDateTime now = LocalDateTime.now();
            if (existing == null) {
                e.setCreateTime(now);
                e.setCreateUser(user);
            } else {
                e.setCreateTime(existing.getCreateTime());
                e.setCreateUser(existing.getCreateUser());
            }
            e.setUpdateTime(now);
            e.setUpdateUser(user);
            return e;
        });
        constraintMapper.updateById(entity);
        syncSemanticToCore(entity.getProjectId(), entity.getConstraintId());
        reSyncTasksForConstraint(entity.getProjectId(), entity.getConstraintId());
    }

    /** 按 ruleSetId + ruleInstanceId 定位约束组实例，批量更新组内全部成员的状态。 */
    private void updateRuleSetStatus(ConstraintStatusUpdateRequest request) {
        if (request.getRuleInstanceId() == null || request.getRuleInstanceId().isBlank()) {
            throw new BusinessException("ruleInstanceId is required when updating by ruleSetId");
        }
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        List<TimeseriesConstraint> targets = memoryCache.listConstraints(request.getProjectId()).stream()
                .filter(c -> request.getRuleSetId().equals(c.getRuleSetId())
                        && request.getRuleInstanceId().equals(c.getRuleInstanceId()))
                .collect(Collectors.toList());
        if (targets.isEmpty()) {
            throw new BusinessException(ApiResult.DATA_MISSING, "规则组实例不存在或不属于当前项目", "rule set instance not found: "
                    + request.getRuleSetId() + "/" + request.getRuleInstanceId());
        }
        String user = CurrentAuditUser.username();
        List<TimeseriesConstraint> updated = new ArrayList<>();
        for (TimeseriesConstraint target : targets) {
            TimeseriesConstraint entity = memoryCache.computeConstraint(
                    request.getProjectId(), target.getConstraintId(), existing -> {
                TimeseriesConstraint e = existing != null ? existing : new TimeseriesConstraint();
                if (request.getConfirmStatus() != null) {
                    e.setConfirmStatus(request.getConfirmStatus());
                }
                if (request.getEffectiveStatus() != null) {
                    e.setEffectiveStatus(request.getEffectiveStatus());
                }
                LocalDateTime now = LocalDateTime.now();
                if (existing == null) {
                    e.setCreateTime(now);
                    e.setCreateUser(user);
                } else {
                    e.setCreateTime(existing.getCreateTime());
                    e.setCreateUser(existing.getCreateUser());
                }
                e.setUpdateTime(now);
                e.setUpdateUser(user);
                return e;
            });
            constraintMapper.updateById(entity);
            updated.add(entity);
        }
        // 整组一次同步 Core，避免逐个成员同步造成中间态
        coreGrpcClient.syncConstraintConfigs(updated);
        for (TimeseriesConstraint entity : updated) {
            reSyncTasksForConstraint(entity.getProjectId(), entity.getConstraintId());
        }
    }

    @Override
    public void updateConstraintStatus(String constraintId, String status) {
        if (constraintId == null) {
            return;
        }
        ConstraintStatusUpdateRequest request = new ConstraintStatusUpdateRequest();
        request.setConstraintId(constraintId);
        request.setEffectiveStatus(status);
        updateConstraintStatus(request);
    }

    @Override
    public List<RelationVO> listRelations(RelationQueryRequest request) {
        cacheManager.ensureTableLoaded(CachedTable.RELATION);
        List<TimeseriesRelation> source = request != null && request.getProjectId() != null
                && !request.getProjectId().isBlank()
                ? memoryCache.listRelations(request.getProjectId())
                : memoryCache.listRelations();
        return source.stream()
                .filter(entity -> matches(request, entity))
                .map(this::toRelationVO)
                .collect(Collectors.toList());
    }

    @Override
    public String saveRelation(RelationSaveRequest request) {
        return doSaveRelation(request);
    }

    public String createRelation(RelationSaveRequest request) {
        String relationId = request != null ? request.getRelationId() : null;
        if (relationId != null) {
            cacheManager.ensureTableLoaded(CachedTable.RELATION);
            if (memoryCache.getRelation(request.getProjectId(), relationId).isPresent()) {
                throw new BusinessException(ApiResult.DATA_CONFLICT, "关联已存在", "relation already exists: " + relationId);
            }
        }
        return doSaveRelation(request);
    }

    private String doSaveRelation(RelationSaveRequest request) {
        validateRelationConfig(request);
        cacheManager.ensureTableLoaded(CachedTable.RELATION);
        String relationId = request == null || request.getRelationId() == null
                ? SemanticId.generate(
                        request != null ? request.getRelationName() : null,
                        request != null && request.getSourceSequences() != null
                                && !request.getSourceSequences().isEmpty()
                                ? request.getSourceSequences().get(0) : null,
                        request != null ? request.getTargetSequenceId() : null,
                        request != null ? request.getRelationType() : null)
                : request.getRelationId();

        String user = CurrentAuditUser.username();
        TimeseriesRelation entity = memoryCache.computeRelation(
                request != null ? request.getProjectId() : null, relationId, existing -> {
            TimeseriesRelation e = existing != null ? existing : new TimeseriesRelation();
            if (request != null) {
                BeanUtils.copyProperties(request, e);
            }
            e.setRelationId(relationId);
            e.setProjectId(request != null ? request.getProjectId() : (existing != null ? existing.getProjectId() : null));
            e.setTargetCategoryName(resolveCategoryName(e.getProjectId(), e.getTargetSequenceId()));
            // audit fields
            LocalDateTime now = LocalDateTime.now();
            if (existing == null) {
                e.setCreateTime(now);
                e.setCreateUser(user);
            } else {
                e.setCreateTime(existing.getCreateTime());
                e.setCreateUser(existing.getCreateUser());
            }
            e.setUpdateTime(now);
            e.setUpdateUser(user);
            return e;
        });

        relationMapper.insert(entity);
        syncSemanticToCore(entity.getProjectId(), relationId);
        reSyncTasksForRelation(entity.getProjectId(), relationId);
        return relationId;
    }

    @Override
    public void updateRelationStatus(RelationStatusUpdateRequest request) {
        if (request == null || request.getRelationId() == null) {
            throw new BusinessException(ApiResult.DATA_INVALID, "请提供待更新配置的 ID");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setConfirmStatus(EnumValues.confirmStatus(request.getConfirmStatus()));
        request.setEffectiveStatus(EnumValues.effectiveStatus(request.getEffectiveStatus()));
        validateConstraintStatus(request.getEffectiveStatus(), request.getConfirmStatus());
        cacheManager.ensureTableLoaded(CachedTable.RELATION);
        String user = CurrentAuditUser.username();
        TimeseriesRelation entity = memoryCache.computeRelation(
                request.getProjectId(), request.getRelationId(), existing -> {
            if (existing == null) throw new BusinessException(ApiResult.DATA_MISSING, "待更新的配置不存在");
            TimeseriesRelation e = existing;
            e.setRelationId(request.getRelationId());
            e.setProjectId(request.getProjectId());
            if (request.getConfirmStatus() != null) {
                e.setConfirmStatus(request.getConfirmStatus());
            }
            if (request.getEffectiveStatus() != null) {
                e.setEffectiveStatus(request.getEffectiveStatus());
            }
            // audit fields
            LocalDateTime now = LocalDateTime.now();
            if (existing == null) {
                e.setCreateTime(now);
                e.setCreateUser(user);
            } else {
                e.setCreateTime(existing.getCreateTime());
                e.setCreateUser(existing.getCreateUser());
            }
            e.setUpdateTime(now);
            e.setUpdateUser(user);
            return e;
        });
        relationMapper.updateById(entity);
        syncSemanticToCore(entity.getProjectId(), entity.getRelationId());
        reSyncTasksForRelation(entity.getProjectId(), entity.getRelationId());
    }

    @Override
    public void updateRelationStatus(String relationId, String status) {
        if (relationId == null) {
            return;
        }
        RelationStatusUpdateRequest request = new RelationStatusUpdateRequest();
        request.setRelationId(relationId);
        request.setEffectiveStatus(status);
        updateRelationStatus(request);
    }

    private static final Set<String> VALID_RELATION_TYPES = EnumValues.RELATION_TYPES;

    private static final Set<String> VALID_DATA_TYPES = EnumValues.DATA_TYPES;

    private static final Set<String> VALID_CONSTRAINT_AGGREGATIONS = EnumValues.AGGREGATIONS;

    /** 校验每个 term 的聚合方式；空值允许（同步时回退到 SAMPLE）。 */
    private void validateConstraintTerms(List<ConstraintSaveRequest.ConstraintTermDTO> terms) {
        for (ConstraintSaveRequest.ConstraintTermDTO term : terms) {
            if (term == null) {
                throw new BusinessException("constraint term must not be null");
            }
            if (term.getAggregation() != null && !term.getAggregation().isBlank()) {
                term.setAggregation(EnumValues.aggregation(term.getAggregation()));
            }
            if (term.getVariable() == null || term.getVariable().isBlank()) {
                throw new BusinessException("constraint term variable must not be empty");
            }
            boolean sample = term.getAggregation() == null || term.getAggregation().isBlank()
                    || "SAMPLE".equalsIgnoreCase(term.getAggregation().trim());
            if (term.getWindowMs() != null && (term.getWindowMs() < 0 || (sample && term.getWindowMs() != 0))) {
                throw new BusinessException("windowMs requires a window aggregation and cannot be negative");
            }
            if (term.getSampleOffset() != null && (term.getSampleOffset() < 0 || (!sample && term.getSampleOffset() != 0))) {
                throw new BusinessException("sampleOffset must be nonnegative and zero for aggregates");
            }
            if (term.getAggregation() != null && !term.getAggregation().isBlank()
                    && !VALID_CONSTRAINT_AGGREGATIONS.contains(term.getAggregation().trim().toUpperCase())) {
                throw new BusinessException("unsupported constraint aggregation: " + term.getAggregation()
                        + ". Supported: " + VALID_CONSTRAINT_AGGREGATIONS);
            }
        }
    }

    /** OR 组 id 只允许字母数字和 _ - . 字符，避免污染 Core 端 clause key。 */
    private void validateOrGroupId(String orGroupId) {
        validateIdentifierToken("orGroupId", orGroupId);
    }

    /** 规则组 ID 字符集与 orGroupId 一致；规则实例 ID 不再由调用方提供。 */
    private void validateRuleSetId(String ruleSetId) {
        validateIdentifierToken("ruleSetId", ruleSetId);
    }

    /** 具名组合成员必须只展开出一条序列规则，返回该设备标识作为 ruleInstanceId。 */
    private String namedCombinationDeviceToken(TimeseriesConstraint constraint) {
        if (constraint == null || constraint.getRuleSetId() == null || constraint.getRuleSetId().isBlank()) {
            return null;
        }
        List<ExpandedConstraintRule> rules = constraintExpansionResolver.expandConstraint(constraint);
        if (rules.size() != 1) {
            throw new BusinessException("named combination member must resolve to exactly one sequence mapping but got "
                    + rules.size() + ": " + constraint.getConstraintId());
        }
        return deviceToken(constraint.getProjectId(), rules.get(0));
    }

    private void validateConstraintStatus(String effectiveStatus, String confirmStatus) {
        if (effectiveStatus != null && !effectiveStatus.isBlank()
                && !EnumValues.EFFECTIVE_STATUSES.contains(effectiveStatus)) {
            throw new BusinessException("unsupported effectiveStatus: " + effectiveStatus
                    + ", expected " + EnumValues.EFFECTIVE_STATUSES);
        }
        if (confirmStatus != null && !confirmStatus.isBlank()
                && !EnumValues.CONFIRM_STATUSES.contains(confirmStatus)) {
            throw new BusinessException("unsupported confirmStatus: " + confirmStatus
                    + ", expected " + EnumValues.CONFIRM_STATUSES);
        }
    }

    private void validateIdentifierToken(String field, String value) {
        if (value == null || value.isBlank()) {
            return;
        }
        String trimmed = value.trim();
        for (int i = 0; i < trimmed.length(); i++) {
            char ch = trimmed.charAt(i);
            if (!Character.isLetterOrDigit(ch) && ch != '_' && ch != '-' && ch != '.') {
                throw new BusinessException(field + " contains invalid character '" + ch
                        + "' at position " + i);
            }
        }
    }

    @Override
    public void validateConstraintExpression(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new BusinessException("constraint expression must not be empty");
        }
        String trimmed = expression.trim();
        for (int i = 0; i < trimmed.length(); i++) {
            char ch = trimmed.charAt(i);
            if (!Character.isLetterOrDigit(ch)
                    && ch != ' '
                    && ch != '_'
                    && ch != '(' && ch != ')'
                    && ch != '+' && ch != '-' && ch != '*' && ch != '/'
                    && ch != '<' && ch != '>'
                    && ch != '=' && ch != '!'
                    && ch != '&' && ch != '|'
                    && ch != '.') {
                throw new BusinessException("constraint expression contains invalid character '"
                        + ch + "' at position " + i);
            }
        }
    }

    @Override
    public void validateVariableMapping(Map<String, String> variableMapping) {
        validateVariableMapping(null, variableMapping);
    }

    private void validateVariableMapping(String projectId, Map<String, String> variableMapping) {
        if (variableMapping == null || variableMapping.isEmpty()) {
            throw new BusinessException("variable mapping must not be empty");
        }
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        cacheManager.ensureTableLoaded(CachedTable.CATEGORY);
        for (Map.Entry<String, String> entry : variableMapping.entrySet()) {
            if (entry.getKey() == null || entry.getKey().isBlank()) {
                throw new BusinessException("variable name must not be empty in mapping");
            }
            if (entry.getValue() == null || entry.getValue().isBlank()) {
                throw new BusinessException("sequenceId must not be empty for variable: " + entry.getKey());
            }
            if (!isValidSequenceOrCategory(projectId, entry.getValue())) {
                throw new BusinessException(ApiResult.DATA_MISSING, "关联资源不存在或不属于当前项目", "mapped sequence or category not found: " + entry.getValue()
                        + " for variable: " + entry.getKey());
            }
        }
    }

    @Override
    public void validateRelationConfig(RelationSaveRequest request) {
        if (request == null) {
            throw new BusinessException("relation config must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setRelationType(EnumValues.relationType(request.getRelationType()));
        request.setEffectiveStatus(EnumValues.effectiveStatus(request.getEffectiveStatus()));
        request.setConfirmStatus(EnumValues.confirmStatus(request.getConfirmStatus()));
        validateConstraintStatus(request.getEffectiveStatus(), request.getConfirmStatus());
        if (request.getSourceSequences() == null || request.getSourceSequences().isEmpty()) {
            throw new BusinessException("sourceSequences must not be empty");
        }
        if (request.getTargetSequenceId() == null || request.getTargetSequenceId().isBlank()) {
            throw new BusinessException("targetSequenceId must not be empty");
        }
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        cacheManager.ensureTableLoaded(CachedTable.CATEGORY);
        Set<String> sourceSet = new HashSet<>();
        for (String src : request.getSourceSequences()) {
            if (src == null || src.isBlank()) continue;
            if (src.equals(request.getTargetSequenceId())) {
                throw new BusinessException("source sequence cannot equal target: " + src);
            }
            sourceSet.add(src);
            if (!isValidSequenceOrCategory(request.getProjectId(), src)) {
                throw new BusinessException(ApiResult.DATA_MISSING, "关联资源不存在或不属于当前项目", "source sequence or category not found: " + src);
            }
        }
        if (sourceSet.isEmpty()) {
            throw new BusinessException("sourceSequences must contain valid sequence or category IDs");
        }
        if (!isValidSequenceOrCategory(request.getProjectId(), request.getTargetSequenceId())) {
            throw new BusinessException(ApiResult.DATA_MISSING, "关联资源不存在或不属于当前项目", "target sequence or category not found: " + request.getTargetSequenceId());
        }
        if (request.getRelationType() != null && !request.getRelationType().isBlank()
                && !VALID_RELATION_TYPES.contains(request.getRelationType().toUpperCase())) {
            throw new BusinessException("unsupported relationType: " + request.getRelationType()
                    + ". Supported: " + VALID_RELATION_TYPES);
        }
        if (request.getConfidence() != null) {
            BigDecimal conf = request.getConfidence();
            if (conf.compareTo(BigDecimal.ZERO) < 0 || conf.compareTo(BigDecimal.ONE) > 0) {
                throw new BusinessException("confidence must be between 0 and 1: " + conf);
            }
        }
        if (request.getLagRange() != null && !request.getLagRange().isBlank()) {
            String lag = request.getLagRange().trim();
            if (!lag.matches("^\\d+[mhd]?-\\d+[mhd]?$") && !lag.matches("^\\d+$")) {
                throw new BusinessException("invalid lagRange format: " + lag + ". Expected e.g. 0m-10m or 5");
            }
        }
    }

    @Override
    public void syncSemanticToGraph(String semanticId) {
        // TODO: Restore graph synchronization here.
    }

    @Override
    public void syncSemanticToCore(String semanticId) {
        if (semanticId == null) return;
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        cacheManager.ensureTableLoaded(CachedTable.RELATION);
        memoryCache.getConstraint(semanticId).ifPresent(this::syncConstraintToCore);
        memoryCache.getRelation(semanticId).ifPresent(this::syncRelationToCore);
    }

    public void syncSemanticToCore(String projectId, String semanticId) {
        if (semanticId == null) return;
        cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
        cacheManager.ensureTableLoaded(CachedTable.RELATION);
        memoryCache.getConstraint(projectId, semanticId).ifPresent(this::syncConstraintToCore);
        memoryCache.getRelation(projectId, semanticId).ifPresent(this::syncRelationToCore);
    }

    private void syncConstraintToCore(TimeseriesConstraint constraint) {
        SyncResult result = coreGrpcClient.syncConstraintConfig(constraint);
        if (!result.isSuccess()) {
            LOG.warn("constraint {} sync to Core FAILED: {}",
                    constraint.getConstraintId(), result.getMessage());
        }
    }

    private void syncRelationToCore(TimeseriesRelation relation) {
        SyncResult result = coreGrpcClient.syncRelationConfig(relation);
        if (!result.isSuccess()) {
            LOG.warn("relation {} sync to Core FAILED: {}",
                    relation.getRelationId(), result.getMessage());
        }
    }

    /**
     * 约束快照：computeConstraint 会原地修改缓存中的已有对象，
     * 因此捕获「变更前」状态时必须拷贝，避免与新值同引用。
     */
    private TimeseriesConstraint snapshotConstraint(TimeseriesConstraint source) {
        if (source == null) {
            return null;
        }
        TimeseriesConstraint snapshot = new TimeseriesConstraint();
        snapshot.setProjectId(source.getProjectId());
        snapshot.setConstraintId(source.getConstraintId());
        snapshot.setProductKey(source.getProductKey());
        snapshot.setConstraintName(source.getConstraintName());
        snapshot.setConstraintDescription(source.getConstraintDescription());
        snapshot.setConstraintExpression(source.getConstraintExpression());
        snapshot.setLowerBound(source.getLowerBound());
        snapshot.setUpperBound(source.getUpperBound());
        snapshot.setEffectiveStatus(source.getEffectiveStatus());
        snapshot.setConfirmStatus(source.getConfirmStatus());
        snapshot.setOrGroupId(source.getOrGroupId());
        snapshot.setVariableMapping(source.getVariableMapping() != null
                ? new java.util.LinkedHashMap<>(source.getVariableMapping()) : null);
        snapshot.setTerms(source.getTerms() != null
                ? new java.util.ArrayList<>(source.getTerms()) : null);
        return snapshot;
    }

    private CategoryVO toCategoryVO(TimeseriesCategory entity) {
        CategoryVO vo = new CategoryVO();
        BeanUtils.copyProperties(entity, vo);
        EntityEnumNormalizer.normalize(vo);
        return vo;
    }

    private ConstraintVO toConstraintVO(TimeseriesConstraint entity) {
        ConstraintVO vo = new ConstraintVO();
        BeanUtils.copyProperties(entity, vo);
        EntityEnumNormalizer.normalize(vo);
        return vo;
    }

    private RelationVO toRelationVO(TimeseriesRelation entity) {
        RelationVO vo = new RelationVO();
        BeanUtils.copyProperties(entity, vo);
        EntityEnumNormalizer.normalize(vo);
        return vo;
    }

    private String resolveCategoryName(String projectId, String categoryId) {
        if (categoryId == null) {
            return null;
        }
        cacheManager.ensureTableLoaded(CachedTable.CATEGORY);
        return memoryCache.getCategory(projectId, categoryId)
                .map(TimeseriesCategory::getCategoryName)
                .orElse(null);
    }

    private boolean matches(CategoryQueryRequest request, TimeseriesCategory entity) {
        if (request == null) {
            return true;
        }
        return equalsIfPresent(request.getProjectId(), entity.getProjectId())
                && equalsIfPresent(request.getCategoryId(), entity.getCategoryId())
                && containsIfPresent(request.getCategoryName(), entity.getCategoryName())
                && equalsTextIfPresent(request.getDataType(), entity.getDataType())
                && equalsTextIfPresent(request.getApplicableObjectType(), entity.getApplicableObjectType())
                && equalsTextIfPresent(request.getConfirmStatus(), entity.getConfirmStatus());
    }

    private boolean matches(ConstraintQueryRequest request, TimeseriesConstraint entity) {
        if (request == null) {
            return true;
        }
        return equalsIfPresent(request.getProjectId(), entity.getProjectId())
                && equalsIfPresent(request.getProductKey(),entity.getProductKey())
                && equalsIfPresent(request.getConstraintId(), entity.getConstraintId())
                && equalsIfPresent(request.getRuleSetId(), entity.getRuleSetId())
                && equalsIfPresent(request.getRuleInstanceId(), entity.getRuleInstanceId())
                && containsIfPresent(request.getConstraintName(), entity.getConstraintName())
                && equalsTextIfPresent(request.getEffectiveStatus(), entity.getEffectiveStatus())
                && equalsTextIfPresent(request.getConfirmStatus(), entity.getConfirmStatus())
                && matchesConstraintKeyword(request.getKeyword(), entity);
    }

    private boolean matches(RelationQueryRequest request, TimeseriesRelation entity) {
        if (request == null) {
            return true;
        }
        return equalsIfPresent(request.getProjectId(), entity.getProjectId())
                && equalsIfPresent(request.getRelationId(), entity.getRelationId())
                && containsIfPresent(request.getRelationName(), entity.getRelationName())
                && sourceContains(request.getSourceSequenceId(), entity)
                && equalsIfPresent(request.getTargetSequenceId(), entity.getTargetSequenceId())
                && equalsTextIfPresent(request.getRelationType(), entity.getRelationType())
                && equalsTextIfPresent(request.getEffectiveStatus(), entity.getEffectiveStatus())
                && equalsTextIfPresent(request.getConfirmStatus(), entity.getConfirmStatus())
                && matchesRelationKeyword(request.getKeyword(), entity);
    }

    private boolean sourceContains(String sourceSequenceId, TimeseriesRelation entity) {
        return sourceSequenceId == null
                || (entity.getSourceSequences() != null && entity.getSourceSequences().contains(sourceSequenceId));
    }

    private boolean equalsIfPresent(String expected, String actual) {
        return expected == null || Objects.equals(expected, actual);
    }

    private boolean equalsTextIfPresent(String expected, String actual) {
        return expected == null || (actual != null && expected.equalsIgnoreCase(actual));
    }

    private boolean containsIfPresent(String keyword, String actual) {
        return keyword == null
                || (actual != null && actual.toLowerCase().contains(keyword.toLowerCase()));
    }

    private boolean matchesConstraintKeyword(String keyword, TimeseriesConstraint entity) {
        if (keyword == null) {
            return true;
        }
        return containsIfPresent(keyword, entity.getConstraintName())
                || containsIfPresent(keyword, entity.getConstraintDescription())
                || containsIfPresent(keyword, entity.getConstraintExpression());
    }

    private boolean matchesRelationKeyword(String keyword, TimeseriesRelation entity) {
        if (keyword == null) {
            return true;
        }
        return containsIfPresent(keyword, entity.getRelationName())
                || containsIfPresent(keyword, entity.getTargetCategoryName())
                || containsIfPresent(keyword, entity.getRelationType())
                || containsIfPresent(keyword, entity.getLagRange());
    }

    private boolean isValidSequenceOrCategory(String projectId, String id) {
        if (id == null || id.isBlank()) return false;
        return memoryCache.getInstanceBySequenceId(projectId, id) != null
                || memoryCache.getCategory(projectId, id).isPresent();
    }

    private void reSyncTasksForConstraint(String projectId, String constraintId) {
        reSyncTasksForConstraint(projectId, constraintId, null);
    }

    private void reSyncTasksForConstraint(String projectId, String constraintId,
            TimeseriesConstraint previousConstraint) {
        if (constraintId == null) return;
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        cacheManager.ensureTableLoaded(CachedTable.FORECAST_TASK);
        for (TimeseriesAnomalyTask task : memoryCache.listAnomalyTasks(projectId)) {
            if (Objects.equals(projectId, task.getProjectId())
                    && contextResolver.isConstraintReferencedByAnomalyTask(task, constraintId, previousConstraint)) {
                anomalyGrpcClient.syncAnomalyTask(task);
            }
        }
        for (TimeseriesForecastTask task : memoryCache.listForecastTasks(projectId)) {
            if (Objects.equals(projectId, task.getProjectId())
                    && contextResolver.isConstraintReferencedByForecastTask(task, constraintId, previousConstraint)) {
                forecastGrpcClient.syncForecastTask(task);
            }
        }
    }

    private void reSyncTasksForRelation(String projectId, String relationId) {
        if (relationId == null) return;
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        cacheManager.ensureTableLoaded(CachedTable.FORECAST_TASK);
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        TimeseriesRelation rel = memoryCache.getRelation(projectId, relationId).orElse(null);
        if (rel == null) return;
        Set<String> affectedSeqIds = resolveAffectedSequenceIds(projectId, rel);
        for (TimeseriesAnomalyTask task : memoryCache.listAnomalyTasks(projectId)) {
            if (Objects.equals(projectId, task.getProjectId())
                    && task.getSequenceIds() != null
                    && !java.util.Collections.disjoint(task.getSequenceIds(), affectedSeqIds)) {
                anomalyGrpcClient.syncAnomalyTask(task);
            }
        }
        for (TimeseriesForecastTask task : memoryCache.listForecastTasks(projectId)) {
            if (Objects.equals(projectId, task.getProjectId())
                    && task.getForecastObjects() != null
                    && !java.util.Collections.disjoint(task.getForecastObjects(), affectedSeqIds)) {
                forecastGrpcClient.syncForecastTask(task);
            }
        }
    }

    /**
     * Resolve all sequence IDs affected by a relation (sources + targets, categories expanded).
     */
    private Set<String> resolveAffectedSequenceIds(String projectId, TimeseriesRelation rel) {
        Set<String> ids = new HashSet<>();
        if (rel.getSourceSequences() != null) {
            for (String src : rel.getSourceSequences()) {
                if (memoryCache.getCategory(projectId, src).isPresent()) {
                    for (TimeseriesInstanceConfig inst : memoryCache.listInstanceConfigs(projectId)) {
                        if (Objects.equals(projectId, inst.getProjectId())
                                && src.equals(inst.getCategoryId()) && inst.getSequenceId() != null) {
                            ids.add(inst.getSequenceId());
                        }
                    }
                } else {
                    ids.add(src);
                }
            }
        }
        String tgt = rel.getTargetSequenceId();
        if (tgt != null) {
            if (memoryCache.getCategory(projectId, tgt).isPresent()) {
                for (TimeseriesInstanceConfig inst : memoryCache.listInstanceConfigs(projectId)) {
                    if (Objects.equals(projectId, inst.getProjectId())
                            && tgt.equals(inst.getCategoryId()) && inst.getSequenceId() != null) {
                        ids.add(inst.getSequenceId());
                    }
                }
            } else {
                ids.add(tgt);
            }
        }
        return ids;
    }
}
