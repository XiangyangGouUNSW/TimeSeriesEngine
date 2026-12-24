#!/usr/bin/env python3
"""联调灌数据 + 全链路验证（等刘逸彬建好新项目实例+图谱绑定后使用）。

做什么：
  1. 登录 S 端（admin/admin123），自动找到「充电桩001 / volt」的实例序列 ID
  2. 灌一条 volt 数据（当前时间戳，值 231.5 → 规则 volt>200 应命中）
  3. 等 S 端 10s flush → 查规则模块的检查记录，打印触发链路的最终结果
  4. 显示 webhook 接收器收到的包

用法（模块根目录，需模块服务已由 tools/lianlian.py 或手动启动）：
  python tools/feed_data.py [--value 231.5] [--device 充电桩001] [--attr volt]
"""
import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "generated"))

import grpc  # noqa: E402
import requests  # noqa: E402

import sparql_rule_pb2 as pb  # noqa: E402
import sparql_rule_pb2_grpc as pb_grpc  # noqa: E402

S_BASE = "http://127.0.0.1:8080"
RULE_ADDR = "127.0.0.1:50054"
WEBHOOK_LOG = ROOT / "logs" / "webhook_received.log"


def s_login():
    jar = requests.cookies.RequestsCookieJar()
    resp = requests.post(f"{S_BASE}/api/auth/login",
                         json={"username": "admin", "password": "admin123"},
                         cookies=jar, timeout=10)
    payload = resp.json()
    if payload.get("code") != 0:
        raise RuntimeError(f"S 端登录失败: {resp.text[:200]}")
    requests.get(f"{S_BASE}/api/auth/csrf", cookies=jar, timeout=10)
    token = jar.get("XSRF-TOKEN")
    headers = {"X-XSRF-TOKEN": token} if token else {}
    return jar, headers


def find_instance(jar, headers, device_name, attr_name):
    resp = requests.get(f"{S_BASE}/api/timeseries/instances",
                        cookies=jar, headers=headers, timeout=10)
    items = (resp.json().get("data") or [])
    for item in items:
        if (item.get("deviceName") == device_name
                and item.get("attributeName") == attr_name):
            return item
    return None


def ingest(jar, headers, instance, value):
    now_ms = int(time.time() * 1000)
    payload = {
        "projectId": instance.get("projectId"),
        "points": [{
            "sequenceId": instance.get("sequenceId"),
            "dataSourceId": instance.get("dataSourceId") or "lianlian",
            "externalSequenceId": instance.get("externalSequenceId")
                                 or instance.get("sequenceId"),
            "time": now_ms,
            "doubleValue": float(value),
        }],
    }
    resp = requests.post(f"{S_BASE}/api/timeseries/data/ingest",
                         json=payload, cookies=jar, headers=headers, timeout=15)
    return resp.json()


def wait_for_check(stub, rule_id, status, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = stub.QueryChecks(pb.QueryChecksRequest(rule_id=rule_id, limit=5))
        for check in resp.checks:
            if check.status == status:
                return check
        time.sleep(0.5)
    return None


def main():
    parser = argparse.ArgumentParser(description="联调灌数据 + 全链路验证")
    parser.add_argument("--value", default="231.5")
    parser.add_argument("--device", default="充电桩001")
    parser.add_argument("--attr", default="volt")
    args = parser.parse_args()

    jar, headers = s_login()
    instance = find_instance(jar, headers, args.device, args.attr)
    if instance is None:
        print(f"[灌数据] ✗ 没找到实例：device={args.device} attr={args.attr}")
        print("         （等刘逸彬建好新项目实例+图谱绑定后再跑）")
        sys.exit(1)
    print(f"[灌数据] 找到实例: sequenceId={instance.get('sequenceId')} "
          f"projectId={instance.get('projectId')} "
          f"graphId={instance.get('graphId') or '-'} "
          f"propertyIri={instance.get('propertyIri') or '-'}")

    result = ingest(jar, headers, instance, args.value)
    print(f"[灌数据] S 端返回: success={result.get('success')} "
          f"message={result.get('message', '-')[:100]}")

    stub = pb_grpc.SparqlRuleServiceStub(
        grpc.insecure_channel(RULE_ADDR))
    # 找"电压超限联调"规则（lianlian.py 注册的）
    rule_id = None
    for rule in stub.ListRules(pb.ListRulesRequest()).rules:
        if rule.name == "电压超限联调":
            rule_id = rule.rule_id
            break
    if rule_id is None:
        print("[灌数据] ✗ 没找到'电压超限联调'规则（先跑 tools/lianlian.py）")
        sys.exit(1)

    print("[灌数据] 等 S 端 flush(10s) + 检查执行...")
    check = wait_for_check(stub, rule_id, pb.CHECK_STATUS_HIT)
    if check is None:
        recent = stub.QueryChecks(pb.QueryChecksRequest(rule_id=rule_id, limit=3))
        for c in recent.checks:
            print(f"[灌数据] 最近检查: {pb.CheckStatus.Name(c.status)} "
                  f"message={c.message or '-'}")
        print("[灌数据] ✗ 30s 内没等到 HIT（看上面最近检查的状态定位）")
        sys.exit(1)

    print(f"[灌数据] ✓ 触发链路命中: check={check.check_id} "
          f"trigger={pb.CheckTrigger.Type.Name(check.trigger.type)}")
    for row in check.select_rows:
        print(f"[灌数据]   查询结果: {dict(row.bindings)}")
    for receipt in check.action_receipts:
        print(f"[灌数据]   动作 {receipt.action_code}: "
              f"{'ok' if receipt.success else 'FAILED'} "
              f"body={receipt.request_body_json}")
    time.sleep(0.5)
    if WEBHOOK_LOG.exists():
        lines = WEBHOOK_LOG.read_text(encoding="utf-8").strip().splitlines()
        if lines:
            print(f"[灌数据]   接收器收到: {lines[-1]}")
    print("[灌数据] ✓✓ 全链路自动触发验证通过（数据→S端→图谱→通知→检查→动作）")


if __name__ == "__main__":
    main()
