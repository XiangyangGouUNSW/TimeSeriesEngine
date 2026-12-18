# 时序数据接入服务

从本目录安装依赖并分别启动 API 和消费者。

```bash
python3 -m pip install -r requirements.txt
python3 -m uvicorn main:app --host 0.0.0.0 --port 8090
python3 worker.py
```

两个进程需要 `TIMESERIES_KAFKA_TASK`（配置文件路径）、`TIMESERIES_SERVICE_URL`、`TIMESERIES_SERVICE_USERNAME` 和 `TIMESERIES_SERVICE_PASSWORD`。Service 账号需要配置和历史数据权限。API 还需要 `TIMESERIES_FASTAPI_TOKEN`，调用时用 Bearer token。部署需同时更新 Spring Boot 和 Core。

从 `kafka-task.example.json` 建立实际配置。Topic、组、SASL 配置及源时区以联调值为准。每个属性的 `categoryId` 指向 Service 已确认的时序类别，示例中的类别 ID、类型、单位和采样周期为演示配置。可选的 `graphId` 绑定已发布图谱。属性对应的图谱字段可用 `graphAttributeName` 指定。

消费者优先读取 `TIMESERIES_KAFKA_SECRET_KEY`。若提供的是平台原始 `groupSecret`，设置 `TIMESERIES_KAFKA_GROUP_SECRET`。代码按 PDF 截图所示用 HMAC-SHA256 派生密码。Broker 的认证参数和密码需用实际环境验证。

消费者收到完整写入确认才提交消费进度。处理失败时进程退出，日志保留分区和偏移，修正原因后重启可从已提交进度恢复。写入成功后若偏移提交失败，消息仍可能重放。

## 多 Kafka 任务

通过 `TIMESERIES_CATALOG_DB` 为 FastAPI 和消费者配置同一个 SQLite 文件路径，部署时使用可持久化目录。仍需提供 `TIMESERIES_KAFKA_TASK` 指定原配置文件，项目和默认 Broker 允许范围从该文件读取。用 FastAPI 登记超级表和任务后，每个启用的任务单独启动 `python3 worker.py --task-id <taskId>`，并注入该任务的凭据。

[时序数据接入接口](时序数据接入接口.md)包含本体发布入口、设备登记、多任务管理和 Kafka 联调状态。
