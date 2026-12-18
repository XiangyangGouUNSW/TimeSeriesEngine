# sfkg-sparql 规则模块（v0）

SPARQL 规则的**第一入口**：平台前端不接受 SPARQL 输入，规则注册、属性更新触发、
原 SPARQL 执行、动作执行与检查记录全部由本模块承担。

- 图谱平台只作为**数据源**（属性值 + 只读 SPARQL 查询）与**动作配置仓库**（复用
  `/internal/v1/projects/{projectId}/actions` 的 webhook 动作定义）；
- v0 不解析时序约束（条件抽取/静态属性折叠/下发 C 端为后续补丁），检查 =
  属性更新 → 执行原 SPARQL（VALUES 限定设备）→ 命中 → 填参发动作 → 记账。

## 总体流程

```
注册：SPARQL 原文 + 设备变量 + 触发属性 + 动作绑定 → 建属性反向索引
触发：写图谱侧写完属性 → NotifyAttributeUpdated（订阅式：写图谱侧只通知被监督属性）
检查：原 SPARQL + VALUES ?<deviceVar> { <entityIri> } → 平台 queries/execute
判定：ASK true / SELECT ≥1 行 = HIT；零行 = MISS；缺失按策略 = INSUFFICIENT；执行失败 = FAILED
动作：HIT 时按 paramBindings 填空（动作body字段 ← SELECT变量）→ 发 webhook → 回执
记录：CheckRecord + ActionReceipt 落 SQLite，QueryChecks/GetCheck 查询
```

## 目录

```
sfkg-sparql/
├── proto/sparql_rule.proto    # 跨模块 gRPC 契约（S 端需持拷贝同步生成）
├── tools/gen_proto.sh         # 生成 gRPC stub（generated/ 已 gitignore）
├── app/rule_server.py         # 入口：gRPC server（默认 0.0.0.0:50054）
├── src/                       # 核心实现（见 docs/内部设计草案）
├── tools/                     # 假平台、测试客户端、端到端演示
├── tests/                     # 单元 + 集成测试
├── config.yaml                # 配置（平台地址/订阅/队列参数）
└── data/                      # 运行时 SQLite（gitignore）
```

## 环境与生成 stub

需要 Python 3.10+，依赖见 `requirements.txt`（grpcio/grpcio-tools/requests/
PyYAML/rdflib）。推荐 conda 环境：

```bash
pip install -r requirements.txt
tools/gen_proto.sh                     # 生成 generated/ stub
```

## 运行（开发联调三终端）

```bash
# T1 假平台（rdflib 内存图谱 + 动作定义，端口 8004）
PYTHONPATH=. python tools/fake_platform_server.py --port 8004

# T2 规则模块（平台默认指向 8004；platform.enabled=false 表示联调模式）
PYTHONPATH=. python app/rule_server.py

# T3 端到端演示：灌数据 → 注册规则 → 通知 → 检查 → 动作 webhook
PYTHONPATH=. python tools/demo_e2e.py
```

命令行手工操作（`python tools/rule_client.py --help` 看全部）：

```bash
PYTHONPATH=. python tools/rule_client.py register
PYTHONPATH=. python tools/rule_client.py list
PYTHONPATH=. python tools/rule_client.py notify \
  --entity-iri http://gbuilder.org/knowledge/graph/g_3001/entity/press-04 \
  --property-iri http://gbuilder.org/ontology/ov_2001/temperature --value 98.5
PYTHONPATH=. python tools/rule_client.py checks
```

## 接真平台

1. `config.yaml`：`platform.enabled: true`、`platform.base_url` 指向真平台
   `/internal/v1`；
2. 环境变量注入鉴权：`SPARQL_PLATFORM_TOKEN`（scope `proxy:gb`）、
   `SPARQL_PLATFORM_SCENE_IDS`；
3. 平台 SPARQL 响应的两种形态（`{rows}` 与标准 SPARQL JSON）均已兼容，
   真实响应若还有别的包裹层，改 `src/platform_client.py::_parse_sparql_result`。

## 接写图谱侧（S 端）订阅

S 端实现 `AttributeWatchService`（`WatchAttributes`/`UnwatchAttributes`）后：

1. `config.yaml`：`watch.enabled: true`、`watch.address` 指向 S 端 gRPC；
2. 模块在规则增删改时增量推送订阅、周期全量对账；S 端重启后调
   `GetWatchedAttributes` 恢复监督集合；
3. S 端写完图谱属性后，对被监督属性调 `NotifyAttributeUpdated`
   （`source=TIMESERIES_SYNC`）。

S 端未实现前模块可独立运行（`watch.enabled: false`）。

## 设计文档

- 通讯设计（proto 契约）：`proto/sparql_rule.proto`（本目录，跨模块契约）
- 内部设计：`docs/内部设计草案.md`
- v0 语义（四态判定/幂等/升级路径）：`docs/v0接口文档草案.md`

## 测试

```bash
PYTHONPATH=. python -m pytest tests/ -v
```
