"""规则引擎单元测试：用桩平台验证 VALUES 注入、四态判定与动作绑定。"""
from src.rule_engine import Engine, build_bound_query


class StubPlatform:
    """可编程桩平台：按查询内容返回结果；记录动作定义读取。"""

    def __init__(self):
        self.sparql_results = []   # 收到的查询列表
        self.responder = None
        self.action_defs = {}

    def execute_sparql(self, graph_id, query):
        self.sparql_results.append(query)
        if self.responder is None:
            return {"ask": None, "rows": [], "truncated": False}
        return self.responder(graph_id, query)

    def get_action(self, project_id, action_id):
        if action_id in self.action_defs:
            return dict(self.action_defs[action_id])
        raise RuntimeError(f"action {action_id} not found")


RULE = {
    "rule_id": "rule_1",
    "project_id": "p_1001",
    "graph_id": "g_3001",
    "sparql_text": "SELECT ?temperature WHERE {\n  ?press a f:S ; f:temperature ?temperature .\n}",
    "device_var": "press",
    "data_missing_policy": "MISS",
    "actions": [{"action_id": "action_1",
                 "param_bindings": {"temperature": "temperature"}}],
}


def test_values_injection():
    query = build_bound_query(
        RULE["sparql_text"], "press", "http://x/press-04")
    assert "VALUES ?press { <http://x/press-04> }" in query
    assert "?press a f:S" in query  # 原语句保持不变


def test_bindings_clause():
    query = build_bound_query(
        RULE["sparql_text"], "", "", {"mode": "http://x/Production"})
    assert "VALUES (?mode)" in query
    assert "<http://x/Production>" in query


def test_hit_with_action_binding(monkeypatch):
    platform = StubPlatform()
    platform.action_defs = {
        "action_1": {
            "name": "告警", "code": "alert", "method": "POST",
            "url": "http://127.0.0.1:1/hook",  # 不会真的发出去：send_action 被替换
            "queryParams": {}, "headers": {"Content-Type": "application/json"},
            "body": {"channel": "sms", "temperature": ""},
        }
    }
    platform.responder = lambda gid, q: {
        "ask": None, "rows": [{"temperature": 98.5}], "truncated": False}

    # 替换真实 webhook 发送，捕获填充后的 body
    captured = {}
    import src.action_executor as ae
    monkeypatch.setattr(ae, "send_action",
                        lambda action_def, body, max_attempts=1, timeout=5.0:
                        captured.update(body=body) or {
                            "success": True, "http_status": 200,
                            "response_body": "ok", "error": "",
                            "attempts": 1})

    engine = Engine(platform, max_attempts=1)
    check = engine.execute_check(RULE, {
        "device_iri": "http://x/press-04",
        "device_name": "4号冲压机",
        "trigger": {"type": "MANUAL"},
    })

    assert check["status"] == "HIT"
    assert check["select_rows"] == [{"bindings": {"temperature": 98.5}}]
    assert captured["body"] == {"channel": "sms", "temperature": 98.5}
    assert check["action_receipts"][0]["success"] is True
    # 注入过 VALUES 的查询确实发给了平台
    assert any("VALUES ?press" in q for q in platform.sparql_results)


def test_miss():
    platform = StubPlatform()
    platform.responder = lambda gid, q: {"ask": None, "rows": [], "truncated": False}
    check = Engine(platform).execute_check(RULE, {
        "device_iri": "http://x/press-04", "trigger": {"type": "MANUAL"}})
    assert check["status"] == "MISS"
    assert check["action_receipts"] == []


def test_ask_query():
    rule = dict(RULE)
    rule["sparql_text"] = "ASK WHERE { ?press a f:S . }"
    platform = StubPlatform()
    platform.responder = lambda gid, q: {"ask": True, "rows": [], "truncated": False}
    check = Engine(platform).execute_check(rule, {
        "device_iri": "http://x/press-04", "trigger": {"type": "MANUAL"}})
    assert check["status"] == "HIT"


def test_failed_when_platform_unreachable():
    class BrokenPlatform:
        def execute_sparql(self, graph_id, query):
            from src.platform_client import PlatformError
            raise PlatformError("unreachable")

    check = Engine(BrokenPlatform()).execute_check(RULE, {
        "device_iri": "http://x/press-04", "trigger": {"type": "MANUAL"}})
    assert check["status"] == "FAILED"
    assert "unreachable" in check["message"]


def test_missing_binding_policy():
    # 监控触发但事件缺设备绑定：MISS 策略 → MISS；INSUFFICIENT 策略 → INSUFFICIENT
    platform = StubPlatform()
    engine = Engine(platform)
    check = engine.execute_check(RULE, {"trigger": {"type": "ATTRIBUTE_UPDATE"}})
    assert check["status"] == "MISS"

    rule = dict(RULE)
    rule["data_missing_policy"] = "INSUFFICIENT"
    check = engine.execute_check(rule, {"trigger": {"type": "ATTRIBUTE_UPDATE"}})
    assert check["status"] == "INSUFFICIENT"
