"""规则引擎单元测试。

桩平台 = 内存 rdflib 图（execute_sparql 真执行），支持两种存储形态：
  - 扁平谓词（旧假平台风格）
  - properties_json 打包（真实平台风格，本地镜像求值路径）
"""
from rdflib import Graph, Literal, URIRef
from rdflib.namespace import RDF

from src.rule_engine import Engine, build_bound_query

NS = "http://gbuilder.org/ontology/ov_2001/"
DEVICE = "http://gbuilder.org/knowledge/graph/g_3001/entity/press-04"
TEMP_IRI = NS + "temperature"


def test_voltage_query_prefers_current_value_over_stale_legacy_alarm():
    """新/旧谓词共存时优先取新谓词 prop_volt，旧值仅在新谓词缺失时兜底。

    查询为自包含（不依赖 tools/lianlian.py 的可变联调常量）。
    """
    legacy_iri = "http://gbuilder.org/knowledge/property/volt"
    trigger_iri = "http://gbuilder.org/knowledge/prop_volt"
    rule_sparql = """SELECT ?v WHERE {
      ?press <http://gbuilder.org/knowledge/has_type> "新能源充电桩" .
      { ?press <http://gbuilder.org/knowledge/prop_volt> ?v . }
      UNION {
        ?press <http://gbuilder.org/knowledge/property/volt> ?v .
        OPTIONAL { ?press <http://gbuilder.org/knowledge/prop_volt> ?current . }
        FILTER(!BOUND(?current))
      }
      FILTER(?v > 200)
    }"""

    graph = Graph()
    device = URIRef(DEVICE)
    graph.add((device, URIRef("http://gbuilder.org/knowledge/has_type"), Literal("新能源充电桩")))
    query = build_bound_query(rule_sparql, "press", DEVICE)
    graph.add((device, URIRef(legacy_iri), Literal(230)))
    assert [int(row.v) for row in graph.query(query)] == [230]
    graph.add((device, URIRef(trigger_iri), Literal(180)))
    assert not list(graph.query(query))
    graph.set((device, URIRef(trigger_iri), Literal(220)))
    assert [int(row.v) for row in graph.query(query)] == [220]


RULE = {
    "rule_id": "rule_1",
    "project_id": "p_1001",
    "graph_id": "g_3001",
    "sparql_text": (
        f"PREFIX f: <{NS}>\n"
        "SELECT ?temperature WHERE {\n"
        "  ?press a f:StampingPress ;\n"
        "         f:temperature ?temperature .\n"
        "  FILTER(?temperature > 95)\n"
        "}"),
    "device_var": "press",
    "data_missing_policy": "MISS",
    "actions": [{"action_id": "action_1",
                 "param_bindings": {"temperature": "temperature"}}],
}


class GraphStubPlatform:
    """execute_sparql 在内存 rdflib 图上真执行；get_action 返回预设定义。"""

    def __init__(self, graph=None):
        self.graph = graph if graph is not None else Graph()
        self.action_defs = {}
        self.received_queries = []
        self.invoked_bodies = []

    def execute_sparql(self, graph_id, query):
        self.received_queries.append(query)
        result = self.graph.query(query)
        if getattr(result, "type", None) == "ASK":
            return {"ask": bool(result), "rows": [], "truncated": False}
        rows = []
        for row in result:
            rows.append({str(v): (val.toPython() if hasattr(val, "toPython")
                                  else str(val)) for v, val in row.asdict().items()})
        return {"ask": None, "rows": rows, "truncated": False}

    def get_action(self, project_id, action_id):
        if action_id in self.action_defs:
            return dict(self.action_defs[action_id])
        raise RuntimeError(f"action {action_id} not found")

    def invoke_action(self, project_id, action_id, body=None, entities=None):
        self.invoked_bodies.append(body or {})
        return {
            "action_id": action_id,
            "action_code": (self.action_defs.get(action_id) or {}).get("code", "alert"),
            "success": True,
            "http_status": 200,
            "request_body_json": str(body),
            "response_body": "ok",
            "error": "",
            "attempts": 1,
            "started_at_ms": 1000,
            "ended_at_ms": 1100,
        }


def _flat_graph(temperature):
    g = Graph()
    g.add((URIRef(DEVICE), RDF.type, URIRef(NS + "StampingPress")))
    g.add((URIRef(DEVICE), URIRef(TEMP_IRI), Literal(float(temperature))))
    return g


def test_values_injection():
    query = build_bound_query(
        RULE["sparql_text"], "press", "http://x/press-04")
    # 联调平台忽略 VALUES，需注入 FILTER 精确匹配（两重保险并存）
    assert "FILTER(?press = <http://x/press-04>)" in query
    assert "VALUES ?press { <http://x/press-04> }" in query
    # PREFIX 声明被模块侧展开为全 IRI（f: → NS）
    assert "PREFIX" not in query
    assert "?press a <" + NS + "StampingPress>" in query


def test_bindings_clause():
    query = build_bound_query(
        RULE["sparql_text"], "", "", {"mode": "http://x/Production"})
    assert "VALUES (?mode)" in query
    assert "<http://x/Production>" in query


def test_hit_with_action_binding_flat():
    platform = GraphStubPlatform(_flat_graph(98.5))
    platform.action_defs = {
        "action_1": {
            "name": "告警", "code": "alert", "method": "POST",
            "url": "http://127.0.0.1:1/hook",
            "queryParams": {}, "headers": {"Content-Type": "application/json"},
            "body": {"channel": "sms", "temperature": ""},
        }
    }

    check = Engine(platform).execute_check(RULE, {
        "device_iri": DEVICE, "device_name": "4号冲压机",
        "trigger": {"type": "MANUAL"}})

    assert check["status"] == "HIT"
    assert check["select_rows"][0]["bindings"]["temperature"] == 98.5
    # 平台 invoke 只收到绑定的字段（模板其余字段由平台合并）
    assert platform.invoked_bodies == [{"temperature": 98.5}]
    assert check["action_receipts"][0]["success"] is True


def test_miss_no_device_triples():
    platform = GraphStubPlatform(Graph())
    check = Engine(platform).execute_check(RULE, {
        "device_iri": DEVICE, "trigger": {"type": "MANUAL"}})
    assert check["status"] == "MISS"


def test_ask_query_local():
    rule = dict(RULE)
    rule["sparql_text"] = "ASK WHERE { ?press a <" + NS + "StampingPress> . }"
    platform = GraphStubPlatform(_flat_graph(98.5))
    check = Engine(platform).execute_check(rule, {
        "device_iri": DEVICE, "trigger": {"type": "MANUAL"}})
    assert check["status"] == "HIT"


def test_failed_when_platform_unreachable():
    class BrokenPlatform:
        def execute_sparql(self, graph_id, query):
            from src.platform_client import PlatformError
            raise PlatformError("unreachable")

    check = Engine(BrokenPlatform()).execute_check(RULE, {
        "device_iri": DEVICE, "trigger": {"type": "MANUAL"}})
    assert check["status"] == "FAILED"
    assert "unreachable" in check["message"]


def test_remote_path_without_device():
    """无设备绑定的手动调用 → 直接把查询交给平台（远程路径）。"""
    platform = GraphStubPlatform(_flat_graph(98.5))
    rule = dict(RULE)
    rule["sparql_text"] = (
        f"SELECT ?s WHERE {{ ?s a <{NS}StampingPress> . }}")
    check = Engine(platform).execute_check(rule, {"trigger": {"type": "MANUAL"}})
    assert check["status"] == "HIT"
    # 远程路径：查询原样发给平台（无 VALUES 注入）
    assert any("?s a <" in q and "VALUES" not in q
               for q in platform.received_queries)


def test_missing_binding_policy():
    # 监控触发但事件缺设备绑定：MISS 策略 → MISS；INSUFFICIENT 策略 → INSUFFICIENT
    platform = GraphStubPlatform(Graph())
    engine = Engine(platform)
    check = engine.execute_check(RULE, {"trigger": {"type": "ATTRIBUTE_UPDATE"}})
    assert check["status"] == "MISS"

    rule = dict(RULE)
    rule["data_missing_policy"] = "INSUFFICIENT"
    check = engine.execute_check(rule, {"trigger": {"type": "ATTRIBUTE_UPDATE"}})
    assert check["status"] == "INSUFFICIENT"


def test_expand_prefixes_declared_and_default():
    from src.rule_engine import expand_prefixes
    q = ('PREFIX gb: <http://gbuilder.org/knowledge/>\n'
         'SELECT ?v WHERE { ?p gb:prop_volt ?v . FILTER(?v > 200) }')
    out = expand_prefixes(q)
    assert "PREFIX" not in out
    assert "<http://gbuilder.org/knowledge/prop_volt>" in out
    assert "gb:" not in out


def test_expand_prefixes_custom_prefix_and_chinese_name():
    from src.rule_engine import expand_prefixes
    q = ('PREFIX ex: <https://example.org/pump#>\n'
         'SELECT ?v WHERE { ?p ex:prop_温度 ?v . }')
    out = expand_prefixes(q)
    assert "PREFIX" not in out and "ex:" not in out
    assert "<https://example.org/pump#prop_温度>" in out


def test_expand_prefixes_default_gb_without_declaration():
    from src.rule_engine import expand_prefixes
    q = "SELECT ?v WHERE { ?p gb:prop_volt ?v . }"
    out = expand_prefixes(q)
    assert "<http://gbuilder.org/knowledge/prop_volt>" in out


def test_expand_prefixes_leaves_strings_and_full_iri_untouched():
    from src.rule_engine import expand_prefixes
    q = ('SELECT ?p WHERE { ?p <http://gbuilder.org/knowledge/has_type> '
         '"gb:prop_volt 是字符串" . }')
    assert expand_prefixes(q) == q  # 无简写用法：原样返回


def test_build_bound_query_expands_prefix_before_injection():
    q = ('PREFIX gb: <http://gbuilder.org/knowledge/>\n'
         'SELECT ?v WHERE { ?p gb:prop_volt ?v . }')
    out = build_bound_query(q, "p", "http://gbuilder.org/entity/dev-1")
    assert "PREFIX" not in out
    assert "<http://gbuilder.org/knowledge/prop_volt>" in out
    assert 'FILTER(?p = <http://gbuilder.org/entity/dev-1>)' in out
