package com.sfkg.timeseries.service.impl;

import com.sfkg.timeseries.common.ApiResult;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import org.springframework.beans.BeanUtils;
import org.springframework.stereotype.Service;

import com.sfkg.timeseries.auth.CurrentAuditUser;
import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.client.AnomalyGrpcClient;
import com.sfkg.timeseries.common.BusinessException;
import com.sfkg.timeseries.common.DownstreamSyncValidator;
import com.sfkg.timeseries.common.EntityEnumNormalizer;
import com.sfkg.timeseries.common.EnumValues;
import com.sfkg.timeseries.common.ProjectIdValidator;
import com.sfkg.timeseries.common.SemanticId;
import com.sfkg.timeseries.dto.TemplateOrigin;
import com.sfkg.timeseries.dto.AnomalyTaskSaveRequest;
import com.sfkg.timeseries.dto.TaskQueryRequest;
import com.sfkg.timeseries.dto.TaskStatusUpdateRequest;
import com.sfkg.timeseries.entity.TimeseriesAnomalyTask;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.mapper.TimeseriesAnomalyTaskMapper;
import com.sfkg.timeseries.service.TimeseriesAnomalyTaskService;
import com.sfkg.timeseries.vo.AnomalyTaskVO;

@Service
public class TimeseriesAnomalyTaskServiceImpl implements TimeseriesAnomalyTaskService {

    private final TimeseriesAnomalyTaskMapper anomalyTaskMapper;
    private final TimeseriesMemoryCache memoryCache;
    private final TimeseriesCacheManager cacheManager;
    private final AnomalyGrpcClient anomalyGrpcClient;

    public TimeseriesAnomalyTaskServiceImpl(
            TimeseriesAnomalyTaskMapper anomalyTaskMapper,
            TimeseriesMemoryCache memoryCache,
            TimeseriesCacheManager cacheManager,
            AnomalyGrpcClient anomalyGrpcClient) {
        this.anomalyTaskMapper = anomalyTaskMapper;
        this.memoryCache = memoryCache;
        this.cacheManager = cacheManager;
        this.anomalyGrpcClient = anomalyGrpcClient;
    }

    @Override
    public String createAnomalyTask(AnomalyTaskSaveRequest request) {
        if (request == null) {
            throw new BusinessException("anomaly task request must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        if (request.getTaskName() != null && memoryCache.listAnomalyTasks(request.getProjectId()).stream()
                .anyMatch(item -> request.getTaskName().equalsIgnoreCase(item.getTaskName()))) {
            throw new BusinessException(ApiResult.ANALYSIS_CONFLICT, "异常检测任务已存在", "anomaly taskName already exists: " + request.getTaskName());
        }
        String taskId = request != null ? request.getTaskId() : null;
        if (taskId != null) {
            cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
            if (memoryCache.getAnomalyTask(request.getProjectId(), taskId).isPresent()) {
                throw new BusinessException(ApiResult.ANALYSIS_CONFLICT, "异常检测任务已存在", "anomaly task already exists: " + taskId);
            }
        }
        return doSaveAnomalyTask(request, null);
    }

    @Override
    public String saveAnomalyTask(AnomalyTaskSaveRequest request) {
        requireExistingTask(request);
        return doSaveAnomalyTask(request, null);
    }

    @Override
    public String applyTemplate(AnomalyTaskSaveRequest request, TemplateOrigin origin) {
        return doSaveAnomalyTask(request, Objects.requireNonNull(origin));
    }

    @Override
    public synchronized void deleteGenerated(String project, String id, String templateId) {
        var existing = memoryCache.getAnomalyTask(project, id).orElse(null);
        if (existing == null) return;
        if (templateId == null || !templateId.equals(existing.getTemplateId()))
            throw new BusinessException(ApiResult.ANALYSIS_CONFLICT, "任务不属于该模板");
        DownstreamSyncValidator.requireSuccess("Analysis",
                anomalyGrpcClient.updateAnomalyTaskStatus(project, id, "DELETED"));
        var remaining = memoryCache.listAnomalyTasks().stream()
                .filter(t -> !project.equals(t.getProjectId()) || !id.equals(t.getTaskId())).toList();
        anomalyTaskMapper.replaceLocal(remaining);
        memoryCache.replaceAnomalyTasks(remaining);
    }

    private synchronized String doSaveAnomalyTask(AnomalyTaskSaveRequest request, TemplateOrigin origin) {
        if (request == null) {
            throw new BusinessException("anomaly task request must not be null");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        requireTaskName(request.getTaskName());
        request.setStatus(normalizeTaskStatus(request.getStatus()));
        if (request.getMethods() != null) {
            request.setMethods(request.getMethods().stream()
                    .map(EnumValues::detectMethod)
                    .collect(Collectors.toList()));
        }
        validateDetectObjects(request);
        if (request.getMethods() == null || request.getMethods().isEmpty()) {
            throw new BusinessException("methods must not be empty");
        }
        requireUniqueIdentifiers(request.getMethods(), "methods");
        for (String method : request.getMethods()) {
            validateDetectMethod(method);
        }
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        String taskId = request == null || request.getTaskId() == null
                ? generateTaskId(request)
                : request.getTaskId();
        ensureUniqueTaskName(request.getProjectId(), request.getTaskName(), taskId);
        TimeseriesAnomalyTask previous = snapshotTask(memoryCache
                .getAnomalyTask(request.getProjectId(), taskId).orElse(null));

        if (previous != null && !Objects.equals(previous.getTemplateId(), origin == null ? null : origin.templateId()))
            throw new BusinessException(ApiResult.ANALYSIS_CONFLICT, "模板任务请在所属模板中修改");
        if (origin == null && taskId.startsWith("tpl_"))
            throw new BusinessException(ApiResult.ANALYSIS_CONFLICT, "tpl_ 为模板任务保留前缀");
        String user = CurrentAuditUser.username();
        TimeseriesAnomalyTask entity = memoryCache.computeAnomalyTask(
                request != null ? request.getProjectId() : null, taskId, existing -> {
            TimeseriesAnomalyTask e = existing != null ? existing : new TimeseriesAnomalyTask();
            if (request != null) {
                BeanUtils.copyProperties(request, e);
            }
            if (origin != null) {
                e.setTaskSource("TEMPLATE");
                e.setTemplateId(origin.templateId());
                e.setProductKey(origin.productKey());
                e.setDeviceInstanceId(origin.deviceInstanceId());
                e.setTemplateVersion(origin.version());
            }
            e.setTaskId(taskId);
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

        try {
            syncAnomalyTaskToAnomalyService(entity.getProjectId(), taskId);
            if (origin != null) DownstreamSyncValidator.requireSuccess("Analysis",
                    anomalyGrpcClient.updateAnomalyTaskStatus(entity.getProjectId(), taskId, entity.getStatus()));
            anomalyTaskMapper.insert(entity);
        } catch (RuntimeException exception) {
            restoreTaskCache(entity.getProjectId(), taskId, previous);
            throw exception;
        }
        return taskId;
    }

    @Override
    public List<AnomalyTaskVO> listAnomalyTasks() {
        return listAnomalyTasks(null);
    }

    @Override
    public List<AnomalyTaskVO> listAnomalyTasks(TaskQueryRequest request) {
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        List<TimeseriesAnomalyTask> source = request != null && request.getProjectId() != null
                && !request.getProjectId().isBlank()
                ? memoryCache.listAnomalyTasks(request.getProjectId())
                : memoryCache.listAnomalyTasks();
        return source.stream()
                .filter(entity -> matches(request, entity))
                .map(this::toVO)
                .collect(Collectors.toList());
    }

    @Override
    public synchronized void updateAnomalyTaskStatus(TaskStatusUpdateRequest request) {
        if (request == null || request.getTaskId() == null || request.getTaskId().isBlank()) {
            throw new BusinessException("taskId must not be empty");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        request.setStatus(requireTaskStatus(request.getStatus()));
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        TimeseriesAnomalyTask previous = snapshotTask(memoryCache
                .getAnomalyTask(request.getProjectId(), request.getTaskId()).orElse(null));
        if (previous != null && previous.getTemplateId() != null)
            throw new BusinessException(ApiResult.ANALYSIS_CONFLICT, "模板任务请通过模板启停");
        if (previous == null) {
            throw new BusinessException(ApiResult.ANALYSIS_MISSING, "异常检测任务不存在或不属于当前项目", "anomaly task not found: " + request.getTaskId());
        }
        String user = CurrentAuditUser.username();
        TimeseriesAnomalyTask entity = memoryCache.computeAnomalyTask(
                request.getProjectId(), request.getTaskId(), existing -> {
            TimeseriesAnomalyTask e = existing != null ? existing : new TimeseriesAnomalyTask();
            e.setTaskId(request.getTaskId());
            e.setProjectId(request.getProjectId());
            e.setStatus(request.getStatus());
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

        try {
            DownstreamSyncValidator.requireSuccess("Analysis",
                    anomalyGrpcClient.updateAnomalyTaskStatus(entity.getProjectId(), request.getTaskId(), request.getStatus()));
        } catch (RuntimeException exception) {
            restoreTaskCache(entity.getProjectId(), request.getTaskId(), previous);
            throw exception;
        }
        anomalyTaskMapper.updateById(entity);
    }

    /**
     * 合法检测方法 = P 端真正认识并能执行的方法集合。
     * 对照 sfkg-timeseries-analysis/src/anomaly_models.py 的 KNOWN_METHODS，
     * 外加 S 侧语义标记 CONSTRAINT_CHECK（实时约束检查由 C 端执行，P 端不参与）。
     *
     * 两边必须严格一致：
     *  - P 端不认的方法会被静默过滤掉（空跑、不报错），所以不再接受
     *    MODEL_ANOMALY_DETECTION / HYBRID 这类"分类标签"——它们不产生任何检测；
     *  - P 端支持但此前漏配的 TREND_SHIFT / MUTUAL_COUPLING 在此补齐，
     *    避免"合法方法被 S 端 400 拒绝"。
     */
    private static final Set<String> VALID_DETECT_METHODS = Set.of(
            "CONSTRAINT_CHECK",
            "DISCRETE_OUTLIER",
            "TREND_SHIFT",
            "CAUSAL_PATTERN",
            "MUTUAL_COUPLING",
            "HISTORICAL_MATCH");

    @Override
    public void validateDetectObjects(AnomalyTaskSaveRequest request) {
        if (request == null || request.getSequenceIds() == null || request.getSequenceIds().isEmpty()) {
            throw new BusinessException("sequenceIds must not be empty");
        }
        requireUniqueIdentifiers(request.getSequenceIds(), "sequenceIds");
        cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
        for (String sequenceId : request.getSequenceIds()) {
            TimeseriesInstanceConfig instance = memoryCache.getInstanceBySequenceId(request.getProjectId(), sequenceId);
            if (instance == null) {
                throw new BusinessException(ApiResult.ANALYSIS_MISSING, "测点不存在或不属于当前项目", "sequence not found: " + sequenceId);
            }
        }
        if (request.getConstraintIds() != null && !request.getConstraintIds().isEmpty()) {
            requireUniqueIdentifiers(request.getConstraintIds(), "constraintIds");
            cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
            for (String constraintId : request.getConstraintIds()) {
                TimeseriesConstraint constraint = memoryCache.getConstraint(request.getProjectId(), constraintId).orElse(null);
                if (constraint == null) {
                    throw new BusinessException(ApiResult.ANALYSIS_MISSING, "约束不存在或不属于当前项目", "constraint not found: " + constraintId);
                }
                if (!isConstraintActive(constraint)) {
                    throw new BusinessException("constraint not active: " + constraintId
                            + " effective=" + constraint.getEffectiveStatus()
                            + " confirmed=" + constraint.getConfirmStatus());
                }
            }
        }
        if (request.getContextLength() != null && request.getContextLength() <= 0) {
            throw new BusinessException("contextLength must be positive");
        }
        if (request.getRunIntervalSeconds() != null && request.getRunIntervalSeconds() <= 0) {
            throw new BusinessException("runIntervalSeconds must be positive");
        }
        var start = request.getHistoryStartTime();
        var end = request.getHistoryEndTime();
        if ((start == null) != (end == null) || (start != null &&
                com.sfkg.timeseries.common.ServiceTime.toEpochMillis(start) >=
                com.sfkg.timeseries.common.ServiceTime.toEpochMillis(end))) {
            throw new BusinessException("historyStartTime and historyEndTime must form an increasing UTC range");
        }
        if (request.getSlideStepMs() != null && request.getSlideStepMs() <= 0) {
            throw new BusinessException("slideStepMs must be positive");
        }
        if (request.getMinimumPoints() != null && request.getMinimumPoints() <= 0) {
            throw new BusinessException("minimumPoints must be positive");
        }
    }

    @Override
    public void validateDetectMethod(String detectMethod) {
        if (detectMethod == null || detectMethod.isBlank()) {
            throw new BusinessException("detectMethod must not be empty");
        }
        List<String> methods = Arrays.stream(detectMethod.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .distinct()
                .toList();
        if (methods.isEmpty()) {
            throw new BusinessException("detectMethod must not be empty");
        }
        for (String method : methods) {
            if (!VALID_DETECT_METHODS.contains(EnumValues.upper(method))) {
                throw new BusinessException("unsupported detectMethod: " + method
                        + ". Supported: " + VALID_DETECT_METHODS);
            }
        }
    }

    private boolean isConstraintActive(TimeseriesConstraint constraint) {
        if (constraint == null) {
            return false;
        }
        return ("ENABLE".equalsIgnoreCase(constraint.getEffectiveStatus())
                || "ENABLED".equalsIgnoreCase(constraint.getEffectiveStatus()))
                && "CONFIRMED".equalsIgnoreCase(constraint.getConfirmStatus());
    }

    private void requireTaskName(String taskName) {
        if (taskName == null || taskName.isBlank()) {
            throw new BusinessException("taskName must not be empty");
        }
    }

    private String requireTaskStatus(String status) {
        String normalized = normalizeTaskStatus(status);
        if (normalized == null) {
            throw new BusinessException("task status must not be empty");
        }
        return normalized;
    }

    private String normalizeTaskStatus(String status) {
        if (status == null || status.isBlank()) {
            return null;
        }
        return switch (status.trim().toUpperCase()) {
            case "ENABLE", "ENABLED" -> "ENABLED";
            case "DISABLE", "DISABLED" -> "DISABLED";
            case "ERROR" -> "ERROR";
            default -> throw new BusinessException("unsupported task status: " + status
                    + " (expected ENABLED/DISABLED/ERROR)");
        };
    }

    private void requireUniqueIdentifiers(List<String> values, String fieldName) {
        Set<String> identifiers = new java.util.HashSet<>();
        for (String value : values) {
            if (value == null || value.isBlank()) {
                throw new BusinessException(fieldName + " must not contain empty values");
            }
            if (!identifiers.add(value)) {
                throw new BusinessException(fieldName + " contains duplicate value: " + value);
            }
        }
    }

    private void ensureUniqueTaskName(String projectId, String taskName, String taskId) {
        boolean duplicated = memoryCache.listAnomalyTasks(projectId).stream()
                .anyMatch(item -> !Objects.equals(taskId, item.getTaskId())
                        && taskName.equalsIgnoreCase(item.getTaskName()));
        if (duplicated) {
            throw new BusinessException(ApiResult.ANALYSIS_CONFLICT, "异常检测任务已存在", "anomaly taskName already exists: " + taskName);
        }
    }

    private void requireExistingTask(AnomalyTaskSaveRequest request) {
        if (request == null || request.getTaskId() == null || request.getTaskId().isBlank()) {
            throw new BusinessException("taskId must be provided when updating an anomaly task");
        }
        request.setProjectId(ProjectIdValidator.require(request.getProjectId()));
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        if (memoryCache.getAnomalyTask(request.getProjectId(), request.getTaskId()).isEmpty()) {
            throw new BusinessException(ApiResult.ANALYSIS_MISSING, "异常检测任务不存在或不属于当前项目", "anomaly task not found: " + request.getTaskId());
        }
    }

    private TimeseriesAnomalyTask snapshotTask(TimeseriesAnomalyTask source) {
        if (source == null) {
            return null;
        }
        TimeseriesAnomalyTask snapshot = new TimeseriesAnomalyTask();
        BeanUtils.copyProperties(source, snapshot);
        snapshot.setSequenceIds(source.getSequenceIds() == null ? null : List.copyOf(source.getSequenceIds()));
        snapshot.setMethods(source.getMethods() == null ? null : List.copyOf(source.getMethods()));
        snapshot.setConstraintIds(source.getConstraintIds() == null ? null : List.copyOf(source.getConstraintIds()));
        return snapshot;
    }

    private void restoreTaskCache(String projectId, String taskId, TimeseriesAnomalyTask previous) {
        List<TimeseriesAnomalyTask> restored = new java.util.ArrayList<>(memoryCache.listAnomalyTasks());
        restored.removeIf(item -> Objects.equals(projectId, item.getProjectId())
                && Objects.equals(taskId, item.getTaskId()));
        if (previous != null) {
            restored.add(previous);
        }
        memoryCache.replaceAnomalyTasks(restored);
    }

    @Override
    public void syncAnomalyTaskToAnomalyService(String taskId) {
        if (taskId == null) return;
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        memoryCache.getAnomalyTask(taskId).ifPresent(task ->
                DownstreamSyncValidator.requireSuccess("Analysis", anomalyGrpcClient.syncAnomalyTask(task)));
    }

    private void syncAnomalyTaskToAnomalyService(String projectId, String taskId) {
        cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        memoryCache.getAnomalyTask(projectId, taskId).ifPresent(task ->
                DownstreamSyncValidator.requireSuccess("Analysis", anomalyGrpcClient.syncAnomalyTask(task)));
    }

    private String generateTaskId(AnomalyTaskSaveRequest request) {
        return SemanticId.generate(
                request == null ? null : request.getTaskName(),
                request != null && request.getSequenceIds() != null && !request.getSequenceIds().isEmpty()
                        ? request.getSequenceIds().get(0) : null);
    }

    private AnomalyTaskVO toVO(TimeseriesAnomalyTask entity) {
        AnomalyTaskVO vo = new AnomalyTaskVO();
        BeanUtils.copyProperties(entity, vo);
        EntityEnumNormalizer.normalize(vo);
        return vo;
    }

    private boolean matches(TaskQueryRequest request, TimeseriesAnomalyTask entity) {
        if (request == null) {
            return true;
        }
        return equalsIfPresent(request.getProjectId(), entity.getProjectId())
                && equalsIfPresent(request.getTaskId(), entity.getTaskId())
                && taskTypeMatches(request.getTaskType())
                && containsIfPresent(request.getTaskName(), entity.getTaskName())
                && equalsTextIfPresent(request.getStatus(), entity.getStatus())
                && matchesKeyword(request.getKeyword(), entity);
    }

    private boolean taskTypeMatches(String taskType) {
        return taskType == null || "ANOMALY".equalsIgnoreCase(taskType);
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

    private boolean matchesKeyword(String keyword, TimeseriesAnomalyTask entity) {
        if (keyword == null) {
            return true;
        }
        return containsIfPresent(keyword, entity.getTaskName())
                || containsIfPresent(keyword, entity.getWarningRule());
    }
}
