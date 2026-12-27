package com.sfkg.timeseries.service.impl;

import com.sfkg.timeseries.common.ApiResult;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeanUtils;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;
import com.sfkg.timeseries.graph.DeviceGraphSyncService;

import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.DownstreamSyncValidator;
import com.sfkg.timeseries.common.EntityEnumNormalizer;
import com.sfkg.timeseries.common.EnumValues;
import com.sfkg.timeseries.auth.CurrentAuditUser;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.common.SemanticId;
import com.sfkg.timeseries.dto.InstanceConfigQueryRequest;
import com.sfkg.timeseries.dto.InstanceConfigSaveRequest;
import com.sfkg.timeseries.entity.TimeseriesCategory;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.entity.TimeseriesRelation;
import com.sfkg.timeseries.mapper.TimeseriesInstanceConfigMapper;
import com.sfkg.timeseries.service.TimeseriesInstanceService;
import com.sfkg.timeseries.vo.InstanceConfigVO;

@Service
public class TimeseriesInstanceServiceImpl implements TimeseriesInstanceService {
    @org.springframework.beans.factory.annotation.Autowired
    private com.sfkg.timeseries.access.DeviceConstraintBindings products;
    @org.springframework.beans.factory.annotation.Autowired
    private org.springframework.beans.factory.ObjectProvider<TimeseriesSemanticServiceImpl> semantic;

    private static final Logger LOG = LoggerFactory.getLogger(TimeseriesInstanceServiceImpl.class);
    private static final Set<String> VALID_DATA_TYPES = EnumValues.DATA_TYPES;
    private static final Set<String> VALID_SERIES_KINDS = EnumValues.SERIES_KINDS;
    private static final Set<String> VALID_ACCESS_STATUSES = EnumValues.ACCESS_STATUSES;

    private final TimeseriesInstanceConfigMapper instanceConfigMapper;
    private final TimeseriesMemoryCache memoryCache;
    @org.springframework.beans.factory.annotation.Autowired
    private com.sfkg.timeseries.access.MeasurementMetadata metadata;
    private final TimeseriesCacheManager cacheManager;
    private final TimeseriesCoreGrpcClient coreGrpcClient;
    private DeviceGraphSyncService graphSync;

    @Autowired
    public void setGraphSync(DeviceGraphSyncService graphSync) {
        this.graphSync = graphSync;
    }

    public TimeseriesInstanceServiceImpl(
            TimeseriesInstanceConfigMapper instanceConfigMapper,
            TimeseriesMemoryCache memoryCache,
            TimeseriesCacheManager cacheManager,
            TimeseriesCoreGrpcClient coreGrpcClient) {
        this.instanceConfigMapper = instanceConfigMapper;
        this.memoryCache = memoryCache;
        this.cacheManager = cacheManager;
        this.coreGrpcClient = coreGrpcClient;
    }

    @Override
    public synchronized String saveInstanceConfig(InstanceConfigSaveRequest request) {
        requireExistingInstance(request);
        return doSaveInstanceConfig(request);
    }

    public synchronized String createInstanceConfig(InstanceConfigSaveRequest request) {
        if (request == null) {
            throw new BusinessException("instance config request must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        // check duplicate by instanceName if provided
        if (request != null && request.getInstanceName() != null && !request.getInstanceName().isBlank()) {
            boolean dup = memoryCache.listInstanceConfigs().stream()
                    .anyMatch(e -> Objects.equals(request.getProjectId(), e.getProjectId())
                            && request.getInstanceName().equals(e.getInstanceName()));
            if (dup) {
                throw new BusinessException(ApiResult.DATA_CONFLICT, "时序实例已存在", "instance already exists: " + request.getInstanceName());
            }
        }
        if (request.getSequenceId() != null && !request.getSequenceId().isBlank()
                && memoryCache.getInstanceBySequenceId(request.getProjectId(), request.getSequenceId()) != null) {
            throw new BusinessException(ApiResult.DATA_CONFLICT, "测点已存在", "sequenceId already exists: " + request.getSequenceId());
        }
        // sequenceId optional — auto-generate if not provided
        return doSaveInstanceConfig(request);
    }

    private String doSaveInstanceConfig(InstanceConfigSaveRequest request) {
        if (request == null) {
            throw new BusinessException("instance config request must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setDataType(EnumValues.dataType(request.getDataType()));
        request.setSeriesKind(EnumValues.seriesKind(request.getSeriesKind()));
        request.setAccessStatus(EnumValues.accessStatus(request.getAccessStatus()));
        if (request.getSequenceId() != null && request.getSequenceId().trim().startsWith("derived_tpl_")) {
            throw new BusinessException(ApiResult.DATA_CONFLICT, "测点 ID 使用了派生模板保留前缀");
        }
        if (request.getSequenceId() != null && request.getSequenceId().isBlank()) {
            throw new BusinessException("sequenceId must not be blank");
        }
        if (request.getInstanceName() == null || request.getInstanceName().isBlank()) {
            throw new BusinessException("instanceName must not be empty");
        }
        if (request.getCategoryId() != null && request.getCategoryId().isBlank()) request.setCategoryId(null);
        if (request.getDataType() == null || request.getDataType().isBlank()) {
            throw new BusinessException("dataType must not be empty");
        }
        if (!VALID_DATA_TYPES.contains(request.getDataType())) {
            throw new BusinessException("unsupported dataType: " + request.getDataType()
                    + " (expected DOUBLE/INT64/BOOL/STRING)");
        }
        if (request.getCategoryId() != null) {
            validateCategory(request.getProjectId(), request.getCategoryId());
            TimeseriesCategory category = memoryCache.getCategory(request.getProjectId(), request.getCategoryId())
                    .orElseThrow(() -> new BusinessException(ApiResult.DATA_MISSING, "测点类别不存在或不属于当前项目", "category not found: " + request.getCategoryId()));
            if (!"CONFIRMED".equalsIgnoreCase(category.getConfirmStatus())) {
                throw new BusinessException("instance category must be CONFIRMED: " + request.getCategoryId());
            }
            if (!request.getDataType().equals(EnumValues.dataType(category.getDataType()))) {
                throw new BusinessException("instance dataType must match category dataType: " + request.getCategoryId());
            }
        }
        validateOptionalEnum("seriesKind", request.getSeriesKind(), VALID_SERIES_KINDS);
        validateOptionalEnum("accessStatus", request.getAccessStatus(), VALID_ACCESS_STATUSES);
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        String sequenceId = request.getSequenceId() == null
                ? generateSequenceId(request)
                : request.getSequenceId();
        TimeseriesInstanceConfig previous = snapshotInstance(memoryCache
                .getInstanceConfig(request.getProjectId(), sequenceId).orElse(null));

        String user = CurrentAuditUser.username();
        TimeseriesInstanceConfig entity = memoryCache.computeInstanceConfig(
                request != null ? request.getProjectId() : null, sequenceId, existing -> {
            TimeseriesInstanceConfig e = existing != null ? existing : new TimeseriesInstanceConfig();
            if (request != null) {
                BeanUtils.copyProperties(request, e);
            }
            e.setSequenceId(sequenceId);
            e.setProjectId(request != null ? request.getProjectId() : (existing != null ? existing.getProjectId() : null));
            e.setCategoryName(resolveCategoryName(e.getProjectId(), e.getCategoryId()));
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

        java.util.List<TimeseriesConstraint> inherited = java.util.List.of();
        boolean graphBindingPending = false;
        try {
            // 图谱远端调用改为异步：这里只做本地校验和字段规范化，不访问 GraphAPI。
            if (graphSync != null) graphBindingPending = graphSync.prepareInstanceBinding(entity, previous);
            DownstreamSyncValidator.requireSuccess("Core", coreGrpcClient.syncInstanceConfig(entity));

            // Re-sync relations that reference this instance's category (for category-level expansion)
            if (entity.getCategoryId() != null) {
                cacheManager.ensureTableLoaded(CachedTable.RELATION);
                for (TimeseriesRelation rel : memoryCache.listRelations().stream()
                        .filter(rel -> Objects.equals(entity.getProjectId(), rel.getProjectId())).toList()) {
                    boolean matches = entity.getCategoryId().equals(rel.getTargetSequenceId());
                    if (!matches && rel.getSourceSequences() != null) {
                        matches = rel.getSourceSequences().contains(entity.getCategoryId());
                    }
                    if (matches) {
                        DownstreamSyncValidator.requireSuccess("Core", coreGrpcClient.syncRelationConfig(rel));
                    }
                }
                // Re-sync constraints whose variableMapping references this categoryId
                cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
                for (TimeseriesConstraint c : memoryCache.listConstraints().stream()
                        .filter(c -> Objects.equals(entity.getProjectId(), c.getProjectId())).toList()) {
                    if (c.getProductKey() == null && c.getVariableMapping() != null && c.getVariableMapping().containsValue(entity.getCategoryId())) {
                        DownstreamSyncValidator.requireSuccess("Core", coreGrpcClient.syncConstraintConfig(c));
                    }
                }
            }
            if (products != null && entity.getDeviceInstanceId() != null) {
                cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
                var templates = memoryCache.listConstraints(entity.getProjectId()).stream()
                        .filter(c -> c.getProductKey() != null).toList();
                if (!templates.isEmpty()) {
                    String product = products.product(entity.getProjectId(),entity.getDeviceInstanceId());
                    inherited = templates.stream().filter(c -> c.getProductKey().equals(product)).toList();
                    if (!inherited.isEmpty())
                        DownstreamSyncValidator.requireSuccess("Core",coreGrpcClient.syncConstraintConfigs(inherited));
                }
            }
        } catch (RuntimeException exception) {
            restoreInstanceCache(entity.getProjectId(), sequenceId, previous);
            throw exception;
        }
        try {
            instanceConfigMapper.insert(entity);
        } catch (RuntimeException exception) {
            restoreInstanceCache(entity.getProjectId(), sequenceId, previous);
            throw exception;
        }

        // 实例已保存成功后再入队，失败时由后台调度重试，不阻塞前端请求。
        if (!inherited.isEmpty()) semantic.getObject().refreshProductTasks(entity.getProjectId(),inherited);
        if (graphBindingPending && graphSync != null) {
            try {
                graphSync.enqueuePreparedBinding(entity);
            } catch (RuntimeException exception) {
                LOG.warn("Graph binding enqueue failed after instance save: project={} sequence={} reason={}",
                        entity.getProjectId(), sequenceId, exception.getMessage());
            }
        }

        return sequenceId;
    }

    @Override
    public synchronized List<InstanceConfigVO> queryInstanceConfigs(InstanceConfigQueryRequest request) {
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        List<TimeseriesInstanceConfig> source = request != null && request.getProjectId() != null
                && !request.getProjectId().isBlank()
                ? memoryCache.listInstanceConfigs(request.getProjectId())
                : memoryCache.listInstanceConfigs();
        var result = source.stream().filter(entity -> matches(request, entity))
                .map(this::toVO).collect(Collectors.toList());
        if (metadata != null && !result.isEmpty()) {
            var grouped = result.stream().collect(Collectors.groupingBy(InstanceConfigVO::getProjectId));
            grouped.forEach((project, rows) -> {
                var info = metadata.describe(project, memoryCache.listInstanceConfigs(project));
                for (var row : rows) {
                    var m = info.get(row.getSequenceId());
                    if (m != null) {
                        row.setUnit(m.unit());
                        row.setSamplingIntervalMs(m.interval());
                    }
                }
            });
        }
        return result;
    }

    @Override
    public void validateCategory(String categoryId) {
        validateCategory(null, categoryId);
    }

    private void validateCategory(String projectId, String categoryId) {
        if (categoryId == null) {
            return;
        }
        cacheManager.ensureTableLoaded(CachedTable.CATEGORY);
        if (memoryCache.getCategory(projectId, categoryId).isEmpty()) {
            throw new BusinessException(ApiResult.DATA_MISSING, "测点类别不存在或不属于当前项目", "category not found: " + categoryId);
        }
    }

    @Override
    public void validateDeviceInstance(String deviceInstanceId) {
        // TODO: Restore device instance validation against device service when the integration is available.
    }

    @Override
    public String generateSequenceId() {
        return SemanticId.generate("sequence");
    }

    private String generateSequenceId(InstanceConfigSaveRequest request) {
        return SemanticId.generate(
                request == null ? null : request.getCategoryId(),
                request == null ? null : request.getDeviceInstanceId(),
                request == null ? null : request.getExternalSequenceId());
    }

    @Override
    public void syncInstanceToGraph(String sequenceId) {
        // TODO: Restore graph synchronization here.
    }

    @Override
    public void syncInstanceToCore(String sequenceId) {
        if (sequenceId == null) return;
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        memoryCache.getInstanceConfig(sequenceId).ifPresent(coreGrpcClient::syncInstanceConfig);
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

    private void requireExistingInstance(InstanceConfigSaveRequest request) {
        if (request == null || request.getSequenceId() == null || request.getSequenceId().isBlank()) {
            throw new BusinessException("sequenceId must be provided when updating an instance");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        if (memoryCache.getInstanceConfig(request.getProjectId(), request.getSequenceId()).isEmpty()) {
            throw new BusinessException(ApiResult.DATA_MISSING, "时序实例不存在或不属于当前项目", "instance not found: " + request.getSequenceId());
        }
    }

    private TimeseriesInstanceConfig snapshotInstance(TimeseriesInstanceConfig source) {
        if (source == null) {
            return null;
        }
        TimeseriesInstanceConfig snapshot = new TimeseriesInstanceConfig();
        BeanUtils.copyProperties(source, snapshot);
        return snapshot;
    }

    private void restoreInstanceCache(String projectId, String sequenceId, TimeseriesInstanceConfig previous) {
        List<TimeseriesInstanceConfig> restored = new java.util.ArrayList<>(memoryCache.listInstanceConfigs());
        restored.removeIf(item -> Objects.equals(projectId, item.getProjectId())
                && Objects.equals(sequenceId, item.getSequenceId()));
        if (previous != null) {
            restored.add(previous);
        }
        memoryCache.replaceInstanceConfigs(restored);
    }

    private InstanceConfigVO toVO(TimeseriesInstanceConfig entity) {
        InstanceConfigVO vo = new InstanceConfigVO();
        BeanUtils.copyProperties(entity, vo);
        EntityEnumNormalizer.normalize(vo);
        return vo;
    }

    private boolean matches(InstanceConfigQueryRequest request, TimeseriesInstanceConfig entity) {
        if (request == null) {
            return true;
        }
        return equalsIfPresent(request.getProjectId(), entity.getProjectId())
                && equalsIfPresent(request.getSequenceId(), entity.getSequenceId())
                && equalsIfPresent(request.getCategoryId(), entity.getCategoryId())
                && equalsIfPresent(request.getDeviceInstanceId(), entity.getDeviceInstanceId())
                && equalsIfPresent(request.getDeviceName(), entity.getDeviceName())
                && equalsIfPresent(request.getAttributeName(), entity.getAttributeName())
                && equalsIfPresent(request.getGraphId(), entity.getGraphId())
                && equalsTextIfPresent(request.getAccessStatus(), entity.getAccessStatus());
    }

    private boolean equalsIfPresent(String expected, String actual) {
        return expected == null || Objects.equals(expected, actual);
    }

    private boolean equalsTextIfPresent(String expected, String actual) {
        return expected == null || (actual != null && expected.equalsIgnoreCase(actual));
    }

    private void validateOptionalEnum(String field, String value, Set<String> supported) {
        String normalized = EnumValues.upper(value);
        if (normalized != null && !normalized.isBlank() && !supported.contains(normalized)) {
            throw new BusinessException("unsupported " + field + ": " + value + ", expected " + supported);
        }
    }
}
