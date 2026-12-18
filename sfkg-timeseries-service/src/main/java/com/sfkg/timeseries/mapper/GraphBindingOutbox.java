package com.sfkg.timeseries.mapper;

import com.sfkg.timeseries.entity.TimeseriesInstanceConfig;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import lombok.Data;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;

/**
 * 实例图谱绑定的持久化待处理队列。
 *
 * <p>实例保存接口只做本地校验并写入 outbox，真正的 GraphAPI 调用由后台
 * {@code DeviceGraphSyncService.flushBindings()} 异步执行，失败时下个调度周期重试。
 * 这样 GraphAPI 慢或不可用不会阻塞实例创建/更新请求。</p>
 */
@Repository
public class GraphBindingOutbox {
    private final LocalJsonTableStore<Job> store;

    public GraphBindingOutbox(@Value("${timeseries.local-store-dir:data}") String directory) {
        store = new LocalJsonTableStore<>(directory, "graph-binding-outbox.json", Job.class);
    }

    @Data
    public static class Job {
        private String version;
        private String projectId;
        private String sequenceId;
        private String graphId;
        private String deviceName;
        private String deviceKey;
        private String attributeName;
        private String dataType;
    }

    public synchronized void enqueue(TimeseriesInstanceConfig instance) {
        if (instance == null || instance.getProjectId() == null
                || instance.getSequenceId() == null) {
            return;
        }
        Job job = new Job();
        job.setVersion(UUID.randomUUID().toString());
        job.setProjectId(instance.getProjectId());
        job.setSequenceId(instance.getSequenceId());
        job.setGraphId(instance.getGraphId());
        job.setDeviceName(instance.getDeviceName());
        job.setDeviceKey(instance.getDeviceKey());
        job.setAttributeName(instance.getAttributeName());
        job.setDataType(instance.getDataType());
        store.upsert(old -> Objects.equals(old.getProjectId(), job.getProjectId())
                && Objects.equals(old.getSequenceId(), job.getSequenceId()), job);
    }

    public synchronized List<Job> pending(int limit) {
        return store.readAll().stream().limit(Math.max(1, limit)).toList();
    }

    public synchronized void complete(Job job) {
        List<Job> rows = new ArrayList<>(store.readAll());
        rows.removeIf(row -> Objects.equals(row.getVersion(), job.getVersion()));
        store.writeAll(rows);
    }
}
