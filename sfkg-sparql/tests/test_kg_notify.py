"""KG 变更通知测试：假平台 + 进程内 uvicorn + requests。

链路：注册（triggerEntities/triggerRelations）→ KG 实体/关系变更通知
→ 按索引找规则 → 检查记录（触发类型 ENTITY_UPDATE / RELATION_UPDATE）。
"""
import threading
import time
from http.server import ThreadingHTTPServer

import requests
import uvicorn

import sparql_rule_pb2 as pb  # noqa: F401
from app.rule_server import build_components
from src.config import load_config
from src.rest_api import build_app
from tools import fake_platform_server as fps
from tests.test_integration import ENTITY_IRI, GRAPH_ID, TEMP_IRI, seed_entity

REL_IRI = "http://gbuilder.org/ontology/ov_2001/responsibleArea"
QUERY = (
    "SELECT ?v WHERE { ?press <" + TEMP_IRI + "> ?v . FILTER(?v > 95) }"
)


def _start(tmp_path):
    fake = ThreadingHTTPServer(("127.0.0.1", 0), fps.Handler)
    threading.Thread(target=fake.serve_forever, daemon=True).start()
    fake_base = f"http://127.0.0.1:{fake.server_address[1]}"
    seed_entity(fake_base, 120)

    config = load_config("config.yaml")
    config["platform"]["base_url"] = fake_base + "/internal/v1"
    config["platform"]["enabled"] = True
    config["watch"]["enabled"] = False
    config["storage"]["db_path"] = str(tmp_path / "sparql_kg.db")
    store, queue, syncer, servicer = build_components(config)
    queue.start()

    rest = uvicorn.Server(uvicorn.Config(
        build_app(servicer), host="127.0.0.1", port=0,
        log_level="error", access_log=False))
    threading.Thread(target=rest.run, daemon=True).start()
    for _ in range(50):
        if rest.started:
            break
        time.sleep(0.1)
    base = f"http://127.0.0.1:{rest.servers[0].sockets[0].getsockname()[1]}"
    return fake, store, queue, syncer, servicer, rest, base


def _register(base, name, **extra):
    cfg = {
        "projectId": "p_1001", "graphId": GRAPH_ID,
        "name": name, "sparqlText": QUERY, "deviceVar": "press",
        "mode": "MONITOR", "enabled": True,
    }
    cfg.update(extra)
    r = requests.post(f"{base}/rules", json={"config": cfg}, timeout=5)
    body = r.json()
    assert body["code"] == 0, body
    return body["data"]["ruleId"]


def _wait_checks(base, rule_id, trigger_type, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = requests.get(f"{base}/rules/{rule_id}/checks", timeout=5)
        for item in r.json()["data"]:
            if item["trigger"]["type"] == trigger_type:
                return item
        time.sleep(0.1)
    return None


def test_entity_update_triggers_rule(tmp_path):
    fake, store, queue, syncer, servicer, rest, base = _start(tmp_path)
    try:
        rule_id = _register(base, "实体变更触发", triggerEntities=["StampingPress"])

        r = requests.post(f"{base}/kg/entities/updated", json={
            "graphId": GRAPH_ID, "entityIri": ENTITY_IRI,
            "entityName": "4号冲压机", "entityType": "StampingPress",
            "operation": "UPSERT"}, timeout=5)
        assert r.json()["data"]["queuedCheckCount"] == 1

        check = _wait_checks(base, rule_id, "ENTITY_UPDATE")
        assert check is not None, "实体通知未产生检查记录"
        assert check["status"] == "HIT" and check["deviceIri"] == ENTITY_IRI
    finally:
        rest.should_exit = True
        queue.stop(); syncer.stop(); store.close(); fake.shutdown()


def test_relation_update_triggers_rule(tmp_path):
    fake, store, queue, syncer, servicer, rest, base = _start(tmp_path)
    try:
        rule_id = _register(base, "关系变更触发", triggerRelations=[REL_IRI])

        r = requests.post(f"{base}/kg/relations/updated", json={
            "graphId": GRAPH_ID, "relationIri": REL_IRI,
            "subjectIri": ENTITY_IRI, "objectIri": "http://x/area-1",
            "operation": "ADD"}, timeout=5)
        assert r.json()["data"]["queuedCheckCount"] == 1

        check = _wait_checks(base, rule_id, "RELATION_UPDATE")
        assert check is not None, "关系通知未产生检查记录"
        assert check["status"] == "HIT"
    finally:
        rest.should_exit = True
        queue.stop(); syncer.stop(); store.close(); fake.shutdown()


def test_unmatched_and_invalid_notifications(tmp_path):
    fake, store, queue, syncer, servicer, rest, base = _start(tmp_path)
    try:
        rule_id = _register(base, "只关注属性", triggerEntities=["StampingPress"])

        # 实体类型不匹配 → 不触发
        r = requests.post(f"{base}/kg/entities/updated", json={
            "graphId": GRAPH_ID, "entityIri": ENTITY_IRI,
            "entityType": "其他类型", "operation": "UPSERT"}, timeout=5)
        assert r.json()["data"]["queuedCheckCount"] == 0

        # 缺必填字段 → 3005002
        r = requests.post(f"{base}/kg/entities/updated",
                          json={"graphId": GRAPH_ID}, timeout=5)
        assert r.json()["code"] == 3005002

        # 非法 operation → 3005002
        r = requests.post(f"{base}/kg/entities/updated", json={
            "graphId": GRAPH_ID, "entityIri": ENTITY_IRI,
            "entityType": "StampingPress", "operation": "HACK"}, timeout=5)
        assert r.json()["code"] == 3005002

        # 关系通知无规则关注 → 不触发
        r = requests.post(f"{base}/kg/relations/updated", json={
            "graphId": GRAPH_ID, "relationIri": REL_IRI,
            "subjectIri": ENTITY_IRI, "objectIri": "http://x/area-1",
            "operation": "ADD"}, timeout=5)
        assert r.json()["data"]["queuedCheckCount"] == 0
    finally:
        rest.should_exit = True
        queue.stop(); syncer.stop(); store.close(); fake.shutdown()
