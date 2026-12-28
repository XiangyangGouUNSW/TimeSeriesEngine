"""REST 接口层测试：假平台 + 进程内 uvicorn + requests。

链路：注册 → 列表/详情 → 手动调用(HIT) → 属性更新通知(HIT) → 检查记录
→ 更新/删除 → 错误外壳（业务拒绝 code=1、资源不存在 404）。
"""
import threading
import time
from http.server import ThreadingHTTPServer

import requests
import uvicorn

import sparql_rule_pb2 as pb  # noqa: F401  (供 servicer 使用)
from app.rule_server import build_components
from src.config import load_config
from src.rest_api import build_app
from tools import fake_platform_server as fps
from tests.test_integration import ENTITY_IRI, GRAPH_ID, NS, TEMP_IRI, seed_entity

QUERY = (
    "SELECT ?v WHERE { ?press <" + TEMP_IRI + "> ?v . FILTER(?v > 95) }"
)


def test_rest_end_to_end(tmp_path):
    # ── 假平台 ──
    fake = ThreadingHTTPServer(("127.0.0.1", 0), fps.Handler)
    threading.Thread(target=fake.serve_forever, daemon=True).start()
    fake_base = f"http://127.0.0.1:{fake.server_address[1]}"
    seed_entity(fake_base, 120)

    # ── 规则模块组件 ──
    config = load_config("config.yaml")
    config["platform"]["base_url"] = fake_base + "/internal/v1"
    config["platform"]["enabled"] = True
    config["watch"]["enabled"] = False
    config["storage"]["db_path"] = str(tmp_path / "sparql_rest.db")
    store, queue, syncer, servicer = build_components(config)
    queue.start()

    # ── REST 服务（进程内）──
    rest = uvicorn.Server(uvicorn.Config(
        build_app(servicer), host="127.0.0.1", port=0,
        log_level="error", access_log=False))
    threading.Thread(target=rest.run, daemon=True).start()
    for _ in range(50):
        if rest.started:
            break
        time.sleep(0.1)
    base = f"http://127.0.0.1:{rest.servers[0].sockets[0].getsockname()[1]}"

    try:
        # ── 业务拒绝：空配置 ──
        r = requests.post(f"{base}/rules", json={"config": {}}, timeout=5)
        assert r.status_code == 200 and r.json()["code"] == 3005002
        assert r.json()["msg"]  # 校验拒绝必须带原因说明

        # ── 注册 ──
        r = requests.post(f"{base}/rules", json={
            "config": {
                "projectId": "p_1001", "graphId": GRAPH_ID,
                "name": "温度超限告警", "sparqlText": QUERY,
                "deviceVar": "press",
                "triggerAttributes": [{"propertyIri": TEMP_IRI}],
                "actions": [{"actionId": "action_1",
                             "paramBindings": {"temperature": "v"}}],
                "mode": "BOTH", "enabled": True,
            },
            "extractFromQuery": False,
        }, timeout=5)
        body = r.json()
        assert body["code"] == 0, body
        rule_id = body["data"]["ruleId"]

        # ── 列表/详情 ──
        r = requests.get(f"{base}/rules?projectId=p_1001", timeout=5)
        assert len(r.json()["data"]) == 1
        assert r.json()["data"][0]["name"] == "温度超限告警"
        r = requests.get(f"{base}/rules/{rule_id}", timeout=5)
        detail = r.json()["data"]["config"]
        assert detail["sparqlText"] == QUERY and detail["mode"] == "BOTH"

        # ── 手动调用：HIT ──
        r = requests.post(f"{base}/rules/{rule_id}/invoke",
                          json={"deviceIri": ENTITY_IRI,
                                "triggerNote": "rest 测试"}, timeout=10)
        check = r.json()["data"]
        assert check["status"] == "HIT" and check["trigger"]["type"] == "MANUAL"
        assert len(check["selectRows"]) == 1
        assert check["selectRows"][0]["bindings"]["v"] == 120.0
        assert check["actionReceipts"][0]["actionCode"] == "notify_operator"

        # ── 属性更新通知：异步入队 → HIT，触发类型 ATTRIBUTE_UPDATE ──
        r = requests.post(f"{base}/attributes/updated", json={
            "graphId": GRAPH_ID, "entityIri": ENTITY_IRI,
            "propertyIri": TEMP_IRI, "value": 130.0,
            "source": "TIMESERIES_SYNC"}, timeout=5)
        assert r.json()["data"]["queuedCheckCount"] == 1
        deadline = time.time() + 10
        found = None
        while time.time() < deadline:
            r = requests.get(f"{base}/rules/{rule_id}/checks?status=HIT",
                             timeout=5)
            for item in r.json()["data"]:
                if item["trigger"]["type"] == "ATTRIBUTE_UPDATE":
                    found = item
                    break
            if found:
                break
            time.sleep(0.1)
        assert found is not None, "属性更新通知未产生检查记录"
        assert found["deviceIri"] == ENTITY_IRI

        # ── 检查详情 ──
        r = requests.get(f"{base}/checks/{found['checkId']}", timeout=5)
        assert r.json()["data"]["status"] == "HIT"

        # ── 更新规则 ──
        r = requests.put(f"{base}/rules/{rule_id}", json={"config": {
            "projectId": "p_1001", "graphId": GRAPH_ID,
            "name": "温度超限告警(改)", "sparqlText": QUERY,
            "deviceVar": "press",
            "triggerAttributes": [{"propertyIri": TEMP_IRI}],
            "mode": "BOTH", "enabled": True}}, timeout=5)
        assert r.json()["code"] == 0
        r = requests.get(f"{base}/rules/{rule_id}", timeout=5)
        assert r.json()["data"]["config"]["name"] == "温度超限告警(改)"

        # ── 订阅表 ──
        r = requests.get(f"{base}/watched-attributes", timeout=5)
        keys = [(a["graphId"], a["propertyIri"]) for a in r.json()["data"]]
        assert any(g == GRAPH_ID and "temperature" in p for g, p in keys)

        # ── 删除 + 404 ──
        r = requests.delete(f"{base}/rules/{rule_id}", timeout=5)
        assert r.json()["code"] == 0
        r = requests.get(f"{base}/rules/{rule_id}", timeout=5)
        assert r.status_code == 404 and r.json()["code"] == 3005003
        r = requests.get(f"{base}/checks/chk_missing", timeout=5)
        assert r.status_code == 404
    finally:
        rest.should_exit = True
        queue.stop()
        syncer.stop()
        store.close()
        fake.shutdown()
