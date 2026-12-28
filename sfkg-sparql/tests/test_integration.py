"""端到端集成测试：假平台 + 规则模块 gRPC + webhook 记录器。

链路：注册规则 → 属性更新通知（未命中/命中）→ 检查记录 → 动作发出且参数绑定正确。
"""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import grpc
import requests

import sparql_rule_pb2 as pb
import sparql_rule_pb2_grpc as pb_grpc
from tools import fake_platform_server as fps

NS = "http://gbuilder.org/ontology/ov_2001/"
GRAPH_ID = "g_3001"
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


def _free_port(server):
    return server.server_address[1]


def seed_entity(base_url, temperature):
    requests.post(f"{base_url}/_admin/entities", json={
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


def seed_action(base_url):
    requests.post(f"{base_url}/_admin/actions", json={
        "projectId": "p_1001",
        "actions": {
            "action_1": {
                "id": "action_1", "name": "通知值班员", "code": "notify_operator",
                "method": "POST", "url": "http://127.0.0.1:18999/hooks/alert",
                "queryParams": {}, "headers": {"Content-Type": "application/json"},
                "body": {"channel": "sms", "template": "temperature_alert",
                         "temperature": ""},
            },
        },
    }, timeout=5).raise_for_status()


def test_end_to_end(tmp_path):
    # ── 假平台 ──
    fake = ThreadingHTTPServer(("127.0.0.1", 0), fps.Handler)
    threading.Thread(target=fake.serve_forever, daemon=True).start()
    fake_base = f"http://127.0.0.1:{_free_port(fake)}"

    # ── webhook 记录器 ──
    hook = ThreadingHTTPServer(("127.0.0.1", 18999), WebhookHandler)
    threading.Thread(target=hook.serve_forever, daemon=True).start()

    seed_action(fake_base)

    # ── 规则模块 ──
    from app.rule_server import build_components
    from src.config import load_config
    config = load_config("config.yaml")
    config["platform"]["base_url"] = fake_base + "/internal/v1"
    config["platform"]["enabled"] = True
    config["watch"]["enabled"] = False
    config["storage"]["db_path"] = str(tmp_path / "sparql_rules.db")
    store, queue, syncer, servicer = build_components(config)
    queue.start()

    from concurrent import futures as cf
    server = grpc.server(cf.ThreadPoolExecutor(max_workers=8))
    pb_grpc.add_SparqlRuleServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    stub = pb_grpc.SparqlRuleServiceStub(
        grpc.insecure_channel(f"127.0.0.1:{port}"))

    try:
        # ── 注册（带 rdflib 提取：device_var 自动识别）──
        config_pb = pb.RuleConfig(
            project_id="p_1001", graph_id=GRAPH_ID, ontology_version_id="ov_2001",
            name="冲压机温度超限告警", description="", sparql_text=SPARQL,
            trigger_attributes=[pb.TriggerAttribute(property_iri=TEMP_IRI)],
            actions=[pb.ActionBinding(
                action_id="action_1",
                param_bindings={"temperature": "temperature"})],
            mode=pb.RULE_MODE_BOTH, enabled=True)
        reg = stub.RegisterRule(
            pb.RegisterRuleRequest(config=config_pb, extract_from_query=True))
        assert reg.success, reg.message
        rule_id = reg.rule_id
        assert list(reg.extracted_device_var) == ["press"]

        # ── 订阅表 ──
        watched = stub.GetWatchedAttributes(pb.GetWatchedAttributesRequest())
        assert any(a.property_iri == TEMP_IRI and a.graph_id == GRAPH_ID
                   for a in watched.attributes)

        # ── 温度 80：未命中 ──
        seed_entity(fake_base, 80)
        event = pb.AttributeUpdateEvent(
            graph_id=GRAPH_ID, entity_iri=ENTITY_IRI, entity_name="4号冲压机",
            property_iri=TEMP_IRI, time_ms=int(time.time() * 1000),
            source=pb.ATTRIBUTE_UPDATE_SOURCE_TIMESERIES_SYNC)
        event.value.double_value = 80.0
        ack = stub.NotifyAttributeUpdated(event)
        assert ack.accepted and ack.queued_check_count == 1

        miss = _wait_for_check(stub, rule_id, pb.CHECK_STATUS_MISS)
        assert miss is not None, "expected MISS check"

        # ── 温度 98.5：命中 + 动作绑定正确 ──
        seed_entity(fake_base, 98.5)
        event.value.double_value = 98.5
        event.time_ms = int(time.time() * 1000)
        ack = stub.NotifyAttributeUpdated(event)
        assert ack.queued_check_count == 1

        hit = _wait_for_check(stub, rule_id, pb.CHECK_STATUS_HIT)
        assert hit is not None, "expected HIT check"
        assert len(hit.select_rows) >= 1
        assert hit.select_rows[0].bindings["temperature"].double_value == 98.5
        assert len(hit.action_receipts) == 1
        assert hit.action_receipts[0].success

        # webhook 收到且绑定值正确
        deadline = time.time() + 5
        while not RECEIVED and time.time() < deadline:
            time.sleep(0.1)
        assert RECEIVED, "webhook not received"
        assert RECEIVED[0]["temperature"] == 98.5
        assert RECEIVED[0]["channel"] == "sms"

        # ── 手动调用 ──
        manual = stub.InvokeRule(pb.InvokeRuleRequest(
            rule_id=rule_id, device_iri=ENTITY_IRI, device_name="4号冲压机",
            trigger_note="integration test"))
        assert manual.check.status == pb.CHECK_STATUS_HIT

        # ── 规则列表/详情 ──
        listing = stub.ListRules(pb.ListRulesRequest(project_id="p_1001"))
        assert len(listing.rules) == 1
        detail = stub.GetRule(pb.GetRuleRequest(rule_id=rule_id))
        assert detail.config.name == "冲压机温度超限告警"
    finally:
        server.stop(grace=1)
        queue.stop()
        syncer.stop()
        store.close()
        fake.shutdown()
        hook.shutdown()


def _wait_for_check(stub, rule_id, status, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = stub.QueryChecks(pb.QueryChecksRequest(rule_id=rule_id, limit=5))
        for check in resp.checks:
            if check.status == status:
                return check
        time.sleep(0.1)
    return None


def test_scheduled_check(tmp_path):
    """定时规则：无 device_var/触发属性，到期后全图枚举执行，记录 SCHEDULED 触发。"""
    fake = ThreadingHTTPServer(("127.0.0.1", 0), fps.Handler)
    threading.Thread(target=fake.serve_forever, daemon=True).start()
    fake_base = f"http://127.0.0.1:{_free_port(fake)}"
    seed_entity(fake_base, 120)

    from app.rule_server import build_components
    from src.config import load_config
    config = load_config("config.yaml")
    config["platform"]["base_url"] = fake_base + "/internal/v1"
    config["platform"]["enabled"] = True
    config["watch"]["enabled"] = False
    config["storage"]["db_path"] = str(tmp_path / "sparql_sched.db")
    store, queue, syncer, servicer = build_components(config)
    queue.start()

    try:
        config_pb = pb.RuleConfig(
            project_id="p_1001", graph_id=GRAPH_ID, ontology_version_id="ov_2001",
            name="压机巡检", description="",
            sparql_text=(
                "SELECT ?press WHERE { ?press "
                "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
                "<http://gbuilder.org/ontology/ov_2001/StampingPress> . }"),
            mode=pb.RULE_MODE_MONITOR, enabled=True,
            schedule_interval_ms=60000)
        reg = servicer.RegisterRule(pb.RegisterRuleRequest(config=config_pb), None)
        assert reg.success, reg.message
        rule_id = reg.rule_id

        # 到期后由调度器提交（直接驱动 tick，避免依赖真实线程时序）
        servicer._scheduler._tick()
        deadline = time.time() + 10
        check = None
        while time.time() < deadline and check is None:
            resp = servicer.QueryChecks(
                pb.QueryChecksRequest(rule_id=rule_id, limit=5), None)
            for item in resp.checks:
                if item.status == pb.CHECK_STATUS_HIT:
                    check = item
                    break
            time.sleep(0.1)
        assert check is not None, "定时检查未在超时内完成"
        assert check.trigger.type == pb.CheckTrigger.TRIGGER_TYPE_SCHEDULED
        assert len(check.select_rows) == 1            # 全图枚举：1 台压机

        # 未到下一次间隔，不再重复提交
        servicer._scheduler._tick()
        resp = servicer.QueryChecks(pb.QueryChecksRequest(rule_id=rule_id), None)
        assert len(resp.checks) == 1

        # 列表回显调度间隔
        listing = servicer.ListRules(pb.ListRulesRequest(project_id="p_1001"), None)
        assert listing.rules[0].schedule_interval_ms == 60000

        # 定时规则允许缺省 device_var；非定时规则仍要求
        bad = pb.RuleConfig(
            project_id="p_1001", graph_id=GRAPH_ID, name="缺设备变量",
            sparql_text="SELECT ?x WHERE { ?x ?p ?o . }",
            mode=pb.RULE_MODE_MONITOR, enabled=True)
        rejected = servicer.RegisterRule(pb.RegisterRuleRequest(config=bad), None)
        assert not rejected.success and "device_var" in rejected.message
    finally:
        queue.stop()
        syncer.stop()
        store.close()
        fake.shutdown()
