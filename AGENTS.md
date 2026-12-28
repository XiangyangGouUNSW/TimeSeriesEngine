# 时序项目测试

- 修改代码后，优先使用项目根目录的 `./scripts/test-timeseries.sh`。用 `--help` 查看可用测试组。
- 选与改动对应的最小测试组。Core 约束用 `constraints`，Core 派生序列用 `derived`，Service 约束用 `service-constraints`。无参数运行 Core 基础冒烟。
- 涉及共享逻辑时扩大回归范围。需要验证 Analysis 与 Core 的跨进程取数、相关性、预测约束或明确要求真实联调时，运行 `./scripts/test-timeseries.sh real`。这组使用独立 TDengine 和本地告警接收器，不覆盖 Java Service、Kafka 或图谱。普通单元改动不用跑这组。
- 优先复用现有测试。需要新增时，覆盖本次缺失的行为或回归风险。先看测试摘要，失败后按需展开日志。
