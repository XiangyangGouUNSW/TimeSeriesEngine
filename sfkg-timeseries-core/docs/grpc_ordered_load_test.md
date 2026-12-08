# 有序多序列 gRPC 吞吐测试

`grpc_ordered_load_test` 是一个独立的 Core gRPC 负载客户端。它不会启动 Core，也不直接连接 TDengine；先启动 Core 主进程，再运行该客户端即可。

## 构建

需要打开 gRPC 和 benchmark：

```bash
cmake -S . -B build-taos \
  -DSFKG_WITH_TAOS=ON \
  -DSFKG_BUILD_GRPC=ON \
  -DSFKG_BUILD_BENCHMARKS=ON \
  -DSFKG_TAOS_ROOT=/home/yumiduo/sfkg/tdengine
cmake --build build-taos -j2 --target grpc_ordered_load_test
```

## 运行

Core 主进程仍然监听自己的 gRPC 地址，例如：

```bash
SFKG_TIMESERIES_CORE_ADDRESS=0.0.0.0:50051 \
SFKG_CONSTRAINT_RESULT_RECEIVER_ADDRESS=222.29.156.142:9105 \
./build-taos/sfkg-timeseries-core-server
```

测试客户端连接的是 Core 的 `50051`，不是约束结果接收端的 `9105`：

```bash
./scripts/run_grpc_ordered_load_test.sh \
  --address 127.0.0.1:50051 \
  --project-id throughput-project-a \
  --sequences 1000 \
  --rows 1000 \
  --batch-rows 5 \
  --workers 4 \
  --window-ms 36000000 \
  --sample-ms 1000 \
  --derived 4 \
  --constraints 20
```

如果 Core 在另一台机器上，将 `--address` 改成 Core 的可访问地址。测试数据的序列 ID 会自动带一个本次运行唯一的前缀；也可以显式指定：

```bash
./build-taos/grpc_ordered_load_test \
  --address 192.168.1.20:50051 \
  --project-id throughput-project-a \
  --prefix throughput-test-a \
  --sequences 64 \
  --rows 100000 \
  --batch-rows 1000 \
  --workers 4
```

## 时序保证

每个逻辑批次覆盖同一段时间，并包含所有原始序列。`--workers N` 只把当前批次的序列分片给 N 个 gRPC 客户端线程；批次屏障会阻止任何线程提前发送下一个时间批次。因此：

- 同一序列严格按时间递增；
- 不同序列的逻辑时间戳完全对齐，跨序列时间偏差为 0；
- 不会出现某个序列已经推进很多批、其他序列仍停留在旧时间的情况；
- `rows × sequences` 是本次测试精确提交的原始点数。

约束使用宽安全范围，默认不会产生通知回调，但每次写入仍会执行约束检查；派生配置和约束数量可以通过命令行调整。

组合规则开销可以用 `--constraints 0 --derived 0 --rule-sets N` 对比，
例如取 `N=0、2、20`。每条组合是 `(A OR B) AND C`，A、B 检查逐点上界，
C 检查窗口均值上界。各组合使用相同的 OR 组名，以覆盖组合之间的隔离。
同一轮测试可设置 `--sequences 64 --rows 4096 --batch-rows 256 --workers 4
--window-ms 100000 --sample-ms 1000`，每轮提交 262144 点。使用不同项目 ID
隔离各轮数据。如果出现 `ingest queue is full`，记录失败点数并单独报告，
不能把该轮接收速率当作无拒绝吞吐。

同时测 Service 时，将客户端请求发到 Service HTTP 端口（默认 8080）的
`POST /api/timeseries/data/ingest`。Service 的
`TIMESERIES_CORE_GRPC_ADDRESS` 指向 Core，Core 的
`SFKG_CONSTRAINT_RESULT_RECEIVER_ADDRESS` 指向 Service 的 9105。
同一容器网络内可以用服务名和容器端口。只在本机测试时，端口可以映射到
回环地址，例如 Core `127.0.0.1:15051:50051`，Service
`127.0.0.1:18080:8080`，9105 留在容器网络内。
Service 的 HTTP 成功表示点进入发送队列。用 `logs/throughput.log` 的
`sent` 和 `err` 检查向 Core 发送的进度，再用 Core
`queryHistoryOverview` 的点数确认 TDengine 最终写入。
隔离 KG 开销时，在 Service 设置 `TIMESERIES_DATA_INGEST_ENABLED=false`
和 `TIMESERIES_READ_FROM_GSTORE=false`。

`--project-id` 是本次测试使用的租户范围。测试客户端会把它同时写入配置同步请求、窗口配置
请求和每个写入请求；不同项目可以复用相同的序列 ID，Core 仍会分别维护配置、热窗口和
TDengine 原始数据。未指定时客户端使用 `grpc-ordered-load-test`，而不是与其他测试共享
默认项目。

## 输出

客户端会输出：

```text
submitted_points
accepted_points
failed_points
points_per_sec
rows_per_sec
rpc_avg_ms
rpc_p50_ms
rpc_p95_ms
```

只有提交点数等于预期点数、所有点被 Core 接受且没有 RPC/业务错误时才返回退出码 `0`；失败时返回非零退出码。

`accepted_points` 表示 Core 已接受并完成热窗口/派生处理的点数。Core 的 `storage_queued=true` 只表示冷写进入后台队列，因此该工具的吞吐量是 gRPC 到 Core 的处理吞吐量，不是 TDengine 最终落盘确认吞吐量。
