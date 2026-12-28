# sfkg-sparql 规则模块（v0）

SPARQL 规则的**第一入口**：平台前端不接受 SPARQL 输入，规则注册、属性更新触发、
原 SPARQL 执行、动作执行与检查记录全部由本模块承担。

- 图谱平台只作为**数据源**（属性值 + 只读 SPARQL 查询）与**动作配置仓库**（复用
  `/internal/v1/projects/{projectId}/actions` 的 webhook 动作定义）；
- v0 不解析时序约束（条件抽取/静态属性折叠/下发 C 端为后续补丁），检查 =
  属性更新 → 执行原 SPARQL（VALUES 限定设备）→ 命中 → 填参发动作 → 记账；
- **直接平台执行**：原 SPARQL + VALUES 设备限定直接发给平台 `queries/execute`，
  判定命中与否——图谱侧改为独立三元组存储属性后，数值 FILTER 由平台端直接求值
  （老师拍板方案，不做本地子图镜像）。

## 总体流程

```
注册：SPARQL 原文 + 设备变量 + 触发属性 + 动作绑定 → 建属性反向索引（IRI+本地名双键）
触发：写图谱侧写完属性 → NotifyAttributeUpdated（订阅式：写图谱侧只通知被监督属性）
定时：规则配置 scheduleIntervalMs > 0（MONITOR/BOTH 模式）→ 按间隔自动执行全图检查
检查：原 SPARQL + VALUES ?<deviceVar> { <entityIri> } → 平台 queries/execute 直接执行
判定：ASK true / SELECT ≥1 行 = HIT；零行 = MISS；缺失按策略 = INSUFFICIENT；执行失败 = FAILED
动作：HIT 时按 paramBindings 填空（动作body字段 ← SELECT变量）→ 发 webhook → 回执
记录：CheckRecord + ActionReceipt 落 SQLite，QueryChecks/GetCheck 查询
```

**定时触发**（新增）：`RuleConfig.scheduleIntervalMs` 为毫秒间隔，0=不定时。
仅 `MONITOR`/`BOTH` 模式且 `enabled` 的规则参与；到期后不限定设备、按 SPARQL
原文全图枚举执行（与手动调用同路径），检查记录 `trigger.type =
TRIGGER_TYPE_SCHEDULED`。规则增删改自动重置节奏；入队失败按 5 秒退避重试。
典型用途：每日业务一致性校验（如报工单数量核对）、定时收件人匹配等。

**KG 变更触发**（新增）：规则可声明 `triggerEntities`（关注的实体类型，has_type 值）
和 `triggerRelations`（关注的关系谓词完整 IRI）。KG 端（本体平台）在实体/关系变更后
单边推通知到 REST 端点 `POST /kg/entities/updated`、`POST /kg/relations/updated`
（属性手动编辑走已有 `POST /attributes/updated`，source=MANUAL_EDIT），模块按
「实体类型/关系谓词 → 规则」索引找规则执行，检查记录
`trigger.type = TRIGGER_TYPE_ENTITY_UPDATE / TRIGGER_TYPE_RELATION_UPDATE`。
通知格式见 sparql 目录《KG单向通知接口约定》。

算术 FILTER 已验证（2026-12-28 实测充电桩图谱）：加减乘除
（`FILTER(?v + 5 > 200)`、`FILTER(?a - ?b >= ?c)` 等）及 SELECT 投影算术
（`SELECT (?v + 10 AS ?x)`）平台端均正常求值。

## 规则 SPARQL 写法约定（2026-12-26 联调定稿）

1. **设备类型用 `has_type` 字符串**：当前图谱没有 `rdf:type`，设备类型是
   `?press gb:has_type "Equipment"`（`gb:` = `http://gbuilder.org/knowledge/`）；
2. **新写入的属性使用 `prop_<属性名>`**。例如电压条件写作
   `?press <http://gbuilder.org/knowledge/prop_volt> ?v . FILTER(?v > 200)`。
   以这个完整 IRI 注册触发属性后，订阅也能接收 `volt` 和旧 IRI
   `http://gbuilder.org/knowledge/property/volt`。订阅兼容不会改写查询原文。
   存量规则若要查询新数据，需要把查询中的旧谓词改成新谓词。
3. **字符串字面量一律用双引号**：平台 gStore 不支持单引号字面量
   （`?p <...has_type> "抽水泵"` 用双引号才匹配，单引号一律 0 行）；
4. **数值比较平台端原生成立**：数值以类型化字面量存储，
   `FILTER(?v > 200)` 可直接求值（12-25 后新写入路径已修复）；
5. **deviceVar 需显式声明**：自动提取依赖 `rdf:type`，当前图谱无此谓词，注册时
   必须提供 `deviceVar`（如 `press`）；
6. 规则查询发给平台执行，**必须 SELECT 开头**，ASK 不被支持；
7. **`gb:` 前缀简写已支持**（2026-12-28 新增）：`PREFIX gb: <http://gbuilder.org/knowledge/>`
   可省略（模块默认映射），`gb:prop_温度` 在发送前自动展开为全 IRI
   （平台执行接口暂不接受 PREFIX，由模块侧转换）；全 IRI 写法同样支持。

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

## 联调一条命令（推荐）

```bash
python tools/lianlian.py
```

自动完成：清旧进程 → 起 webhook 接收器 → 起模块服务 → 保证联调规则已注册
（幂等，含动作绑定）→ 手动自检（命中/回执/接收器）→ **实时滚动模块日志**。
刘逸彬灌数据后，同一终端直接看到 `attribute update received` / `check done`。
`Ctrl+C` 退出并自动停掉模块服务。

**灌数据 + 全链路验证**（另开终端，需刘逸彬已建好新项目实例+图谱绑定）：

```bash
python tools/feed_data.py --value 231.5
```

自动：登录 S 端 → 按「充电桩001/volt」找实例序列 → 灌数据 → 等 10s flush
→ 查检查记录 → 打印触发链路结果和 webhook 收到的包。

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
