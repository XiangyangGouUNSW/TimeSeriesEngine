# sfkg-timeseries-analysis 时序分析（P 端）

本模块是 Python gRPC 服务。Service（S 端）负责登记和管理任务，Analysis（P 端）负责训练模型、调度预测与异常检测、返回运行结果。Core（C 端）提供时序数据、实时窗口对齐、基础统计和约束检查。

## 启动与部署

以下命令在 `sfkg-timeseries-analysis/` 目录执行。推荐 Python 3.11。首次部署或同步 `proto/` 后，需要在运行服务的 Python 环境中重新生成 gRPC 代码。

```bash
conda create -n sfkg python=3.11 -y -c conda-forge --override-channels
conda activate sfkg
python -m pip install -r requirements.txt
bash tools/gen_proto.sh
python app/analysis_server.py
```

服务从模块根目录读取 `config.yaml`。入口始终创建 `GrpcCoreDataClient`，保留的 `core.provider` 和 `data` 配置不会切换线上数据源。可用 `--core-address` 和 `--core-port` 覆盖 Core 地址，用 `--debug` 查看调度日志。

| 连接方向 | 默认地址 | 用途 |
| --- | --- | --- |
| Service → Analysis | `0.0.0.0:50053`（Analysis 监听） | 同步任务、启停、执行和查询 |
| Analysis → Core | `localhost:50051` | 读取数据、获取统计量、检查预测约束 |
| Analysis → Service | `localhost:9106` | 通过 `ReceiveAnomalyResult` 上报异常和预测预警 |

分机或容器部署时，将 `core.address` 和 `s.address` 配置为从 Analysis 可访问的地址。Service 的预测和异常客户端均应指向 Analysis 的实际地址。构建镜像时先安装依赖并运行 `bash tools/gen_proto.sh`，`generated/` 不随代码提交。

- 默认从进程工作目录下的 `models/` 读写模型。需要跨重启复用模型时，可挂载持久卷，并保证运行用户可写。
- 任务注册表、近期结果、检测进度和待发事件保存在进程内。重启 Analysis 后需要 Service 重新同步任务并核对启停状态，磁盘模型无法恢复这些状态。
- 可用 `SFKG_MAX_THREADS` 控制模型使用的 CPU 线程数，默认值为 4。部署时应结合 CPU 配额和并发任务数调整。

### 本地联调

在独立测试环境中，按顺序分别在三个终端运行以下命令。模拟 Core 使用 `data/ETT-small/ETTh1.csv`，独立监听 `50551`。联调客户端会注册测试任务，启动前请检查 `s.address` 和 `s.port`，避免将测试事件发送到业务环境。

```bash
# 终端 1
python tools/fake_core_server.py

# 终端 2
python app/analysis_server.py --core-address localhost --core-port 50551

# 终端 3
python tests/test_analysis_client.py
```

联调脚本调用 7 个 RPC，不含 `RunTaskOnce`。它在同步后立即查询，首次查询时训练可能尚未完成。模拟 Core 返回的约束检查结果仅用于验证调用流程。要单独验证手动执行和任务生命周期，可在生成 gRPC 代码后运行本地测试。

```bash
PYTHONPATH="$PWD/src:$PWD/generated" python -m unittest discover -s tests -p 'test_execution_lifecycle.py'
```

## 接口与任务生命周期

`proto/timeseries_analysis.proto` 中的 `TimeseriesAnalysisService` 定义 8 个 RPC。

| RPC | 行为 |
| --- | --- |
| `SyncForecastTask`、`SyncAnomalyTask` | 注册或更新任务，返回同步确认。调度器异步执行任务。 |
| `RunTaskOnce` | 请求立即执行一次已启用任务。成功表示已入队，结果另行查询。 |
| `UpdateTaskStatus` | 启用、停用或删除任务。删除时清理对应结果和模型缓存。 |
| `QueryForecastResults`、`QueryAnomalyResults` | 按项目和任务查询最近一次或近期运行结果。 |
| `GenerateDiagnosis`、`GenerateSuggestion` | 保留的归因和建议接口，当前返回 `ANALYSIS_STATUS_NOT_IMPLEMENTED`。 |

- **任务标识**　空项目标识归入 `default`。注册表和结果仓库按项目与任务 ID 索引。手工指定 ID 时，同一项目内的预测任务与异常任务应使用不同 ID，避免后同步的任务覆盖已有任务。
- **任务调度**　默认每秒扫描一次启用任务。训练和推理分别使用有界队列，默认有 1 个训练线程、2 个推理线程。同一任务已有排队或执行中的作业时不重复入队。任务停用、替换或超时后，失效作业不能发布新的模型或运行结果，已经发出的远程调用仍可能完成。
- **执行间隔**　`run_interval_seconds` 为正时使用固定周期。为 0 时，成功预测后的间隔按预测步数、采样间隔和 `forecast_model.interval_percent` 计算。检测间隔根据窗口长度、采样间隔、可新增评分点数及近期是否检出异常调整。手动运行不改写自动调度的到期时间。
- **待训练方法**　动态异常任务因数据不足无法训练时，重试等待时间依次为 2、4、8、16、30 秒，之后维持 30 秒。已有方法完成检测、其他方法仍待训练时，按检测到期时间安排补训。待补发事件可提前触发处理，手动执行也不受上述等待时间限制。
- **结果查询**　每个任务默认保留最近 50 条运行结果。`latest_only=true` 取最新结果，否则可用 `limit` 限制最近记录数。动态异常任务因窗口未推进而自动跳过时，保留已有结果。历史事件需从 Service 的事件记录查询。
- **就绪状态**　已启用任务首次训练时可能返回 `ANALYSIS_STATUS_MODEL_NOT_READY` 占位结果。停用任务无历史结果时返回空列表。`ANALYSIS_STATUS_DATA_NOT_READY` 表示数据未满足执行条件，不能据此判断测点正常。
- **模型复用**　优先用 `task_timestamp_ms` 作为任务版本，缺失时回退到 `config_version`。模型键还包含项目、任务、模型类型、训练配置摘要及知识版本。版本或训练输入变化可能触发重训。更新任务时按版本号保留当前及以前最近的两个版本，可持久化模型在缓存命中时可直接加载。
- **异常上报**　每个任务每轮最多尝试上报 50 条异常事件，含待补发事件。确认成功的事件从原队列移除，发送失败可在后续轮次重试。每个任务最多暂存 1,000 条待补发事件，队列溢出时记录丢弃数量。删除或重新配置分析任务可能清空原队列。

## 预测与异常检测

Analysis 通过 `queryHistoryOverview` 查询数据规模，按需通过 `queryHistoryData` 获取历史数据，通过 `alignWindowData` 获取对齐后的实时窗口。模型按任务所需的序列顺序和时间轴检查输入。预测可调用 `checkConstraints` 核查风险。

GCAD 训练时，Analysis 对每对测点使用 Service 下发的唯一 `CORRELATION` 关系 ID，先按关系对齐，再把 `aligned_data` 和同一 `relation_id` 交给 Core 的 `computeBasicStatistics`。Core 当前只支持固定滞后，同步采样可显式配置为 0。关系缺失、不唯一或无法对齐时，该测点不使用相关性先验，其他测点仍可参与计算。

当实时窗口已有数据但长度不足时，预测或首次异常评分可向前补取缺少的历史上下文。补入的数据须与实时窗口的时间网格连续、列顺序一致且各列有效。补取历史仅用于建立模型输入，不回放早于实时窗口的异常。动态检测还会依据实时窗口能容纳的点数限制复查间隔。固定周期和滑动步长由任务指定，设置时需确保相邻两轮间的新增点不会超出实时窗口容量。

### 时序预测

当前返回首个预测目标的曲线。训练时根据历史原始值选择模型，整数和布尔值按离散量处理，浮点值按连续量处理。目标或特征出现字符串标签时返回 `ANALYSIS_STATUS_NOT_IMPLEMENTED`。

| 目标类型 | 方法 |
| --- | --- |
| 连续量 | 默认使用 DLinear，也可通过任务配置选择 PatchTST。 |
| 无特征的离散量 | 将窗口末值延续至未来各步。 |
| 有特征的离散量 | 仅用真实目标标签训练 CatBoost，结合连续特征的 PatchTST 预测值和离散特征的保持值，估计目标的条件期望。 |

| 参数 | 含义 |
| --- | --- |
| `forecast_model.context_length` | 模型输入长度，默认 336 点。 |
| `observation_window_ms` | 对应对外参数 `observationWindowMs`，单位为毫秒。设置正值后，以末次观测为终点，取左开右闭区间内的数据。补取历史也不能越界。区间内点数不足时返回数据未就绪。 |
| `forecast_model.prediction_length` | 每个训练窗口的预测输出长度，默认 72 点。 |
| `forecast_horizon_steps` | 任务要求返回的预测步数。未设置时采用 `inference.horizon_steps`，默认 72 步。 |

预测曲线生成后，若配置了规则，Analysis 将预测值交给 Core 检查。未配置规则或检查失败时仍可返回曲线，并在结果说明中标明核查情况。

**评测口径**　服务默认值与指定测试用例应分开记录。复验 36 步预测用例时应显式指定 36 步，并核对训练输出长度、数据范围和测试窗口。MASE 中的 `m=36` 是计算训练序列基准误差时采用的滞后点数，由评测程序设置。修改任务预测步数不会自动修改 `m`。

### 异常检测

任务可指定一种或多种方法。`methods` 为空时默认使用 `CAUSAL_PATTERN`、`DISCRETE_OUTLIER` 和 `TREND_SHIFT`。未达到数据门槛的方法会推迟执行，其他就绪方法仍可运行。

| 方法 | 检测依据 |
| --- | --- |
| `CAUSAL_PATTERN` | 通过 GCAD 学习正常关联模式，根据平滑后的关联偏离分数判断异常。 |
| `DISCRETE_OUTLIER` | 通过 DBSCAN 识别历史常见工况，重复工况按出现次数加权。不同工况超过 4096 种时分批判定核心点和边界点，避免保存全部邻居关系。新观测距最近簇内样本超过设定半径时判为离群。 |
| `TREND_SHIFT` | 按目标测点独立建立基线，检查水平偏移、斜率异常和相邻点突变。测点采样周期不一致时，按历史概览估计的周期对目标分组取数，联合检测方法仍使用公共时间轴。 |
| `MUTUAL_COUPLING` | 对互耦测点对分别计算两个方向的关联偏离。 |
| `HISTORICAL_MATCH` | 基于已确认事件涉及的序列和窗口偏差进行匹配。默认至少需要 1 条确认事件。 |

历史匹配可读取 `semantic_context.confirmed_historical_event_ids`，也可由引擎调用方注入 `historical_event_provider`。标准服务入口未注入事件提供方。若上游未下发确认事件，单纯增加测点数据量无法满足该方法的启用条件。仅提供事件 ID 时，匹配使用任务序列集合，无法还原历史事件曲线。

GCAD 默认使用长度为 70 的滞后窗口和 3 点平滑，依据验证段平滑分数的第 98 百分位数确定报警阈值。该分位数是阈值配置，不能直接换算为查准率或召回率。报告检测效果时还应注明评测对象、可评分范围及所用阈值策略。

## 目录结构

| 目录 | 内容 |
| --- | --- |
| `app/`、`src/` | 服务入口、调度、数据客户端、分析引擎和模型实现 |
| `proto/`、`generated/` | 共享协议和本地生成的 Python gRPC 代码 |
| `tools/`、`tests/` | 模拟服务、联调脚本和回归测试 |
| `data/` | 本地联调用的 ETT 示例数据 |
| `models/` | 运行期模型缓存，按需创建 |
