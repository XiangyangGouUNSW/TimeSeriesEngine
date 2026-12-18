#!/usr/bin/env python3
"""端到端演示：假平台 + 规则模块（需要两者已启动）。

1. 向假平台灌设备实体（4号冲压机，温度 80，生产模式）
2. 向规则模块注册"温度>95"SPARQL 规则（动作绑定到本地 webhook 记录器）
3. 模拟属性更新：温度 80 → 通知 → 未命中
4. 温度 98.5 → 通知 → 命中 → 动作发出（本脚本起的 webhook 记录器收到）
5. 打印检查记录

用法（模块根目录，三个终端）：
  T1: PYTHONPATH=. python tools/fake_platform_server.py --port 8004
  T2: PYTHONPATH=. python app/rule_server.py
  T3: PYTHONPATH=. python tools/demo_e2e.py
"""
import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
for _p in (str(_ROOT), str(_ROOT / "generated")):
    sys.path.insert(0, _p)

import grpc  # noqa: E402
import requests  # noqa: E402

import sparql_rule_pb2 as pb  # noqa: E402
import sparql_rule_pb2_grpc as pb_grpc  # noqa: E402

NS = "http://gbuilder.org/ontology/ov_2001/"
GRAPH_ID = "g_3001"
PROJECT_ID = "p_1001"
ENTITY_IRI = "http://gbuilder.org/knowledge/graph/g_3001/entity/press-04"
TEMP_IRI = NS + "temperature"

SPARQL = (
    "PREFIX f: <" + NS + ">\n"
    "SELECT ?temperature WHERE {\n"
    "  ?press a f:StampingPress ;\n"
    "         f:temperature ?temperature ;\n"
    "         f:operatingMode f:Production .\n"
    "  FILTER(?temperature > 95)\n"
    "}"
)

RECEIVED = []


class WebhookHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        RECEIVED.append(json.loads(body.decode("utf-8")))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"ok":true}')

    def log_message(self, fmt, *args):
        pass


def seed_platform(admin_base, temperature):
    requests.post(f"{admin_base}/_admin/entities", json={
        "graphId": GRAPH_ID,
        "entities": [{
            "iri": ENTITY_IRI,
            "type": NS + "StampingPress",
            "attributes": {
                TEMP_IRI: temperature,
                NS + "operatingMode": NS + "Production",
            },
        }],
    }, timeout=5).raise_for_status()
    requests.post(f"{admin_base}/_admin/actions", json={
        "projectId": PROJECT_ID,
        "actions": {
            "action_1": {
                "id": "action_1",
                "name": "通知值班员",
                "code": "notify_operator",
                "method": "POST",
                "url": "http://127.0.0.1:8999/hooks/alert",
                "queryParams": {},
                "headers": {"Content-Type": "application/json"},
                "body": {"channel": "sms", "template": "temperature_alert",
                         "temperature": ""},
            },
        },
    }, timeout=5).raise_for_status()


def notify(stub, value):
    event = pb.AttributeUpdateEvent(
        graph_id=GRAPH_ID, entity_iri=ENTITY_IRI, entity_name="4号冲压机",
        property_iri=TEMP_IRI, time_ms=int(time.time() * 1000),
        source=pb.ATTRIBUTE_UPDATE_SOURCE_TIMESERIES_SYNC)
    event.value.double_value = float(value)
    return stub.NotifyAttributeUpdated(event)


def wait_for_check(stub, rule_id, expect, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = stub.QueryChecks(pb.QueryChecksRequest(rule_id=rule_id, limit=5))
        for check in resp.checks:
            if check.status == expect:
                return check
        time.sleep(0.2)
    return None


def _print_latest_checks(stub, rule_id):
    """超时时打印最近检查记录，帮助定位失败原因。"""
    resp = stub.QueryChecks(pb.QueryChecksRequest(rule_id=rule_id, limit=5))
    for check in resp.checks:
        print(f"[demo] recent: {check.check_id} "
              f"{pb.CheckStatus.Name(check.status)} message={check.message or '-'}")


def main():
    stub = pb_grpc.SparqlRuleServiceStub(grpc.insecure_channel("127.0.0.1:50054"))
    admin_base = "http://127.0.0.1:8004"

    # webhook 记录器
    hook_server = ThreadingHTTPServer(("127.0.0.1", 8999), WebhookHandler)
    threading.Thread(target=hook_server.serve_forever, daemon=True).start()

    # 清掉历史演示留下的同名规则，保证每次演示可重复
    for old in stub.ListRules(pb.ListRulesRequest(project_id=PROJECT_ID)).rules:
        if old.name == "冲压机温度超限告警":
            stub.DeleteRule(pb.DeleteRuleRequest(rule_id=old.rule_id))

    # 注册规则
    config = pb.RuleConfig(
        project_id=PROJECT_ID, graph_id=GRAPH_ID, ontology_version_id="ov_2001",
        name="冲压机温度超限告警", description="生产模式下温度超过 95 告警",
        sparql_text=SPARQL, device_var="press",
        trigger_attributes=[pb.TriggerAttribute(property_iri=TEMP_IRI)],
        actions=[pb.ActionBinding(
            action_id="action_1", param_bindings={"temperature": "temperature"})],
        mode=pb.RULE_MODE_BOTH, enabled=True)
    reg = stub.RegisterRule(pb.RegisterRuleRequest(config=config))
    assert reg.success, reg.message
    rule_id = reg.rule_id
    print(f"[demo] registered rule {rule_id}")

    # 场景 1：温度 80（未超限）→ 通知 → MISS
    seed_platform(admin_base, 80)
    ack = notify(stub, 80)
    print(f"[demo] notify(80) queued={ack.queued_check_count}")
    check = wait_for_check(stub, rule_id, pb.CHECK_STATUS_MISS)
    print(f"[demo] check(80): {'MISS ✓' if check else 'TIMEOUT ✗'}")
    if check is None:
        _print_latest_checks(stub, rule_id)

    # 场景 2：温度 98.5（超限）→ 通知 → HIT + 动作发出
    seed_platform(admin_base, 98.5)
    ack = notify(stub, 98.5)
    print(f"[demo] notify(98.5) queued={ack.queued_check_count}")
    check = wait_for_check(stub, rule_id, pb.CHECK_STATUS_HIT)
    print(f"[demo] check(98.5): {'HIT ✓' if check else 'TIMEOUT ✗'}")
    if check is None:
        _print_latest_checks(stub, rule_id)
    if check:
        print(f"[demo] select rows: {check.select_rows}")

    # 等动作发出
    for _ in range(20):
        if RECEIVED:
            break
        time.sleep(0.2)
    print(f"[demo] webhook received: {RECEIVED}")

    # 手动调用场景
    seed_platform(admin_base, 98.5)
    manual = stub.InvokeRule(pb.InvokeRuleRequest(
        rule_id=rule_id, device_iri=ENTITY_IRI, device_name="4号冲压机",
        trigger_note="demo manual invoke"))
    print(f"[demo] manual invoke: {pb.CheckStatus.Name(manual.check.status)} "
          f"rows={manual.check.select_rows}")
    if manual.check.message:
        print(f"[demo] manual invoke message: {manual.check.message}")

    hook_server.shutdown()
    ok = (check is not None and RECEIVED
          and manual.check.status == pb.CHECK_STATUS_HIT)
    print(f"[demo] {'ALL PASSED ✓' if ok else 'SOMETHING FAILED ✗'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
