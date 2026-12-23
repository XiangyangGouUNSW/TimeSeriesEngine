package com.sfkg.timeseries.service;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import com.sfkg.timeseries.cache.CachedTable;
import com.sfkg.timeseries.cache.TimeseriesCacheManager;
import com.sfkg.timeseries.cache.TimeseriesMemoryCache;
import com.sfkg.timeseries.client.AnomalyGrpcClient;
import com.sfkg.timeseries.client.ForecastGrpcClient;
import com.sfkg.timeseries.client.TimeseriesCoreGrpcClient;
import com.sfkg.timeseries.config.GrpcClientProperties;
import com.sfkg.timeseries.dto.SyncResult;
import com.sfkg.timeseries.entity.TimeseriesAnomalyTask;
import com.sfkg.timeseries.entity.TimeseriesConstraint;
import com.sfkg.timeseries.entity.TimeseriesForecastTask;
import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import com.sfkg.timeseries.entity.TimeseriesRelation;

/**
 * 启动时把本地持久化的运行时配置重新推给 Core 和 P 端。
 *
 * <p>Core 的运行时配置（实例/关系/约束）和 P 端的任务注册表都只存在内存里，任意一端单独重启后
 * 这些配置全部丢失，而 S 端只在“用户改配置”时才增量同步。缺少这一步会出现典型现象：
 * Core 重启后 P 端报 {@code sequence is not registered} 或
 * {@code no enabled constraints for rule set instance}，P 端重启后任务不再调度——
 * 看起来像“预测任务同步有问题”，其实是下游侧没收到配置。</p>
 */
@Component
public class CoreConfigResyncer {

    private static final Logger LOG = LoggerFactory.getLogger(CoreConfigResyncer.class);

    private final TimeseriesCoreGrpcClient coreGrpcClient;
    private final ForecastGrpcClient forecastGrpcClient;
    private final AnomalyGrpcClient anomalyGrpcClient;
    private final TimeseriesMemoryCache memoryCache;
    private final TimeseriesCacheManager cacheManager;
    private final GrpcClientProperties grpcClientProperties;

    public CoreConfigResyncer(TimeseriesCoreGrpcClient coreGrpcClient,
            ForecastGrpcClient forecastGrpcClient,
            AnomalyGrpcClient anomalyGrpcClient,
            TimeseriesMemoryCache memoryCache,
            TimeseriesCacheManager cacheManager,
            GrpcClientProperties grpcClientProperties) {
        this.coreGrpcClient = coreGrpcClient;
        this.forecastGrpcClient = forecastGrpcClient;
        this.anomalyGrpcClient = anomalyGrpcClient;
        this.memoryCache = memoryCache;
        this.cacheManager = cacheManager;
        this.grpcClientProperties = grpcClientProperties;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void resyncCoreRuntimeConfig() {
        if (!grpcClientProperties.isCoreEnabled()) {
            return;
        }
        try {
            cacheManager.ensureTableLoaded(CachedTable.INSTANCE_CONFIG);
            cacheManager.ensureTableLoaded(CachedTable.RELATION);
            cacheManager.ensureTableLoaded(CachedTable.CONSTRAINT);
            cacheManager.ensureTableLoaded(CachedTable.FORECAST_TASK);
            cacheManager.ensureTableLoaded(CachedTable.ANOMALY_TASK);
        } catch (RuntimeException exception) {
            LOG.warn("core resync skipped, cache warm-up failed: {}", exception.getMessage());
            return;
        }

        Set<String> projectIds = new LinkedHashSet<>();
        memoryCache.listInstanceConfigs().stream()
                .map(TimeseriesInstanceConfig::getProjectId)
                .filter(Objects::nonNull)
                .forEach(projectIds::add);
        memoryCache.listRelations().stream()
                .map(TimeseriesRelation::getProjectId)
                .filter(Objects::nonNull)
                .forEach(projectIds::add);
        memoryCache.listConstraints().stream()
                .map(TimeseriesConstraint::getProjectId)
                .filter(Objects::nonNull)
                .forEach(projectIds::add);
        memoryCache.listForecastTasks().stream()
                .map(TimeseriesForecastTask::getProjectId)
                .filter(Objects::nonNull)
                .forEach(projectIds::add);
        memoryCache.listAnomalyTasks().stream()
                .map(TimeseriesAnomalyTask::getProjectId)
                .filter(Objects::nonNull)
                .forEach(projectIds::add);
        if (projectIds.isEmpty()) {
            return;
        }

        for (String projectId : projectIds) {
            List<TimeseriesInstanceConfig> instances = memoryCache.listInstanceConfigs(projectId);
            if (!instances.isEmpty()) {
                SyncResult instanceResult = coreGrpcClient.syncInstanceConfigs(instances);
                LOG.info("[core-resync] project={} instances={} ok={} msg={}",
                        projectId, instances.size(), instanceResult.isSuccess(), instanceResult.getMessage());
            }

            List<TimeseriesRelation> relations = memoryCache.listRelations(projectId);
            int relationFailed = 0;
            for (TimeseriesRelation relation : relations) {
                if (!coreGrpcClient.syncRelationConfig(relation).isSuccess()) {
                    relationFailed++;
                }
            }
            if (!relations.isEmpty()) {
                LOG.info("[core-resync] project={} relations={} failed={}",
                        projectId, relations.size(), relationFailed);
            }

            List<TimeseriesConstraint> constraints = memoryCache.listConstraints(projectId);
            if (!constraints.isEmpty()) {
                SyncResult constraintResult = coreGrpcClient.syncConstraintConfigs(constraints);
                LOG.info("[core-resync] project={} constraints={} ok={} msg={}",
                        projectId, constraints.size(), constraintResult.isSuccess(), constraintResult.getMessage());
            }

            // P 端注册表也在内存里：重启后任务同样丢失，这里把存量任务重新下发
            List<TimeseriesForecastTask> forecastTasks = memoryCache.listForecastTasks(projectId);
            int forecastFailed = 0;
            for (TimeseriesForecastTask task : forecastTasks) {
                if (!forecastGrpcClient.syncForecastTask(task).isSuccess()
                        || (task.getTemplateId() != null && !forecastGrpcClient.updateForecastTaskStatus(
                                projectId, task.getTaskId(), task.getStatus()).isSuccess())) {
                    forecastFailed++;
                }
            }
            List<TimeseriesAnomalyTask> anomalyTasks = memoryCache.listAnomalyTasks(projectId);
            int anomalyFailed = 0;
            for (TimeseriesAnomalyTask task : anomalyTasks) {
                if (!anomalyGrpcClient.syncAnomalyTask(task).isSuccess()
                        || (task.getTemplateId() != null && !anomalyGrpcClient.updateAnomalyTaskStatus(
                                projectId, task.getTaskId(), task.getStatus()).isSuccess())) {
                    anomalyFailed++;
                }
            }
            LOG.info("[core-resync] project={} forecastTasks={} failed={} anomalyTasks={} failed={}",
                    projectId, forecastTasks.size(), forecastFailed, anomalyTasks.size(), anomalyFailed);
        }
    }
}
