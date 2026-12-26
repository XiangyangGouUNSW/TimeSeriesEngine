#!/usr/bin/env python3
"""联调一条命令。

做什么（按顺序）：
  1. 清理旧的模块/接收器进程
  2. 起 webhook 接收器（:18999，收动作请求）
  3. 起规则模块服务（:50054）
  4. 确保联调规则已注册（按图谱和名称幂等，缺了自动注册、动作自动绑定 action_39）
  5. 手动自检：invoke 规则 → 打印命中状态 / 查询结果 / 动作回执 / 接收器收到的包
  6. 实时滚动模块日志——刘逸彬灌数据后，这里直接看到
     attribute update received → check done → 动作结果（Ctrl+C 退出并收尾）

用法（在模块根目录、sfkg conda 环境）：
    python tools/lianlian.py

环境变量（可选）：
    SPARQL_PLATFORM_SCENE_IDS   默认 a26c42bc-...（时序测试项目 ID）
    SPARQL_PYTHON               起模块服务用的解释器，默认当前解释器
"""
import json
import os
import signal
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# ── 联调环境标识（sparql/图谱.md，时序测试项目）──────────────
SCENE = os.environ.get("SPARQL_PLATFORM_SCENE_IDS",
                       "a26c42bc-6e58-496e-ad6f-08e0424a0166")
PROJECT = "a26c42bc-6e58-496e-ad6f-08e0424a0166"
GRAPH = "f7195142-9255-4980-abba-134976bb830d"
ONTO = ""                        # v0 不校验本体版本，留空
DEVICE_IRI = ("http://gbuilder.org/knowledge/graph/"
              "f7195142-9255-4980-abba-134976bb830d/entity/bd952e5f985f3516a42d3966")
DEVICE_NAME = "充电桩001"
ACTION_ID = "action_39"          # 新项目下测试动作（webhook → 本机 :18999）
RULE_NAME = "电压超限联调"
# 数值规则：新图谱已是独立三元组，volt > 200 平台端直接求值
TRIGGER_IRI = "http://gbuilder.org/knowledge/prop_volt"
LEGACY_IRI = "http://gbuilder.org/knowledge/property/volt"
LEGACY_QUERY = (
    "SELECT ?v WHERE {\n"
    '  ?press <http://gbuilder.org/knowledge/has_type> "新能源充电桩" ;\n'
    f"         <{LEGACY_IRI}> ?v .\n"
    "  FILTER(?v > 200)\n"
    "}"
)
RULE_SPARQL = """SELECT ?v WHERE {
  ?press <http://gbuilder.org/knowledge/has_type> "新能源充电桩" .
  { ?press <http://gbuilder.org/knowledge/prop_volt> ?v . }
  UNION {
    ?press <http://gbuilder.org/knowledge/property/volt> ?v .
    OPTIONAL { ?press <http://gbuilder.org/knowledge/prop_volt> ?current . }
    FILTER(!BOUND(?current))
  }
  FILTER(?v > 200)
}"""

LOG_DIR = ROOT / "logs"
RULE_SERVER_LOG = LOG_DIR / "rule_server.log"
WEBHOOK_LOG = LOG_DIR / "webhook_received.log"

_server_proc = None


# ── webhook 接收器 ──────────────────────────────────────────

class _Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
        with open(WEBHOOK_LOG, "a", encoding="utf-8") as f:
            f.write(body + "\n")
        print(f"[webhook] RECEIVED: {body}", flush=True)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"ok":true}')

    def log_message(self, *args):
        pass


def _start_receiver():
    server = ThreadingHTTPServer(("0.0.0.0", 18999), _Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


# ── 模块服务（子进程）────────────────────────────────────────

def _start_server():
    global _server_proc
    env = dict(os.environ)
    env["SPARQL_PLATFORM_SCENE_IDS"] = SCENE
    log = open(RULE_SERVER_LOG, "a", encoding="utf-8")
    _server_proc = subprocess.Popen(
        [sys.executable, "app/rule_server.py"],
        env=env, stdout=log, stderr=subprocess.STDOUT)
    return _server_proc


def _cleanup(*_args):
    global _server_proc
    if _server_proc is not None and _server_proc.poll() is None:
        _server_proc.terminate()
        try:
            _server_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _server_proc.kill()
    print("\n[联调] 已停止模块服务", flush=True)
    sys.exit(0)


# ── 规则就绪（幂等）─────────────────────────────────────────

def _ensure_rule(stub):
    import sparql_rule_pb2 as pb
    for rule in stub.ListRules(pb.ListRulesRequest(project_id=PROJECT)).rules:
        if rule.name == RULE_NAME and rule.graph_id == GRAPH:
            # 保证动作绑定是最新的（幂等）
            detail = stub.GetRule(pb.GetRuleRequest(rule_id=rule.rule_id))
            cfg = pb.RuleConfig()
            cfg.CopyFrom(detail.config)
            # 只迁移这个工具原先生成的示例，保留手工调整过的查询和触发器。
            if (cfg.sparql_text == LEGACY_QUERY and len(cfg.trigger_attributes) == 1
                    and cfg.trigger_attributes[0].property_iri == LEGACY_IRI):
                cfg.sparql_text = RULE_SPARQL
                cfg.trigger_attributes[0].property_iri = TRIGGER_IRI
            del cfg.actions[:]
            binding = cfg.actions.add()
            binding.action_id = ACTION_ID
            binding.param_bindings["temperature"] = "v"
            ack = stub.UpdateRule(pb.UpdateRuleRequest(rule_id=rule.rule_id, config=cfg))
            if not ack.success:
                print(f"[规则] 更新失败: {ack.message}")
                return None
            print(f"[规则] 已存在并刷新动作绑定: {rule.rule_id}")
            return rule.rule_id

    cfg = pb.RuleConfig(
        project_id=PROJECT, graph_id=GRAPH, ontology_version_id=ONTO,
        name=RULE_NAME, description="联调规则：volt > 200 的充电桩",
        sparql_text=RULE_SPARQL, device_var="press",
        trigger_attributes=[pb.TriggerAttribute(property_iri=TRIGGER_IRI)],
        actions=[pb.ActionBinding(
            action_id=ACTION_ID,
            param_bindings={"temperature": "v"})],
        mode=pb.RULE_MODE_BOTH, enabled=True)
    resp = stub.RegisterRule(pb.RegisterRuleRequest(config=cfg))
    if not resp.success:
        print(f"[规则] 注册失败: {resp.message}")
        return None
    print(f"[规则] 已注册: {resp.rule_id}")
    return resp.rule_id


# ── 手动自检 ────────────────────────────────────────────────

def _selfcheck(stub, rule_id):
    import sparql_rule_pb2 as pb
    resp = stub.InvokeRule(pb.InvokeRuleRequest(
        rule_id=rule_id, device_iri=DEVICE_IRI, device_name=DEVICE_NAME,
        trigger_note="lianlian selfcheck"))
    check = resp.check
    print(f"[自检] 手动调用: {pb.CheckStatus.Name(check.status)} "
          f"rows={len(check.select_rows)}")
    for row in check.select_rows:
        print(f"[自检]   {dict(row.bindings)}")
    for receipt in check.action_receipts:
        print(f"[自检]   动作 {receipt.action_code}: "
              f"{'ok' if receipt.success else 'FAILED'} "
              f"http={receipt.http_status} body={receipt.request_body_json}")
    time.sleep(0.5)
    received = []
    if WEBHOOK_LOG.exists():
        received = WEBHOOK_LOG.read_text(encoding="utf-8").strip().splitlines()
    if received:
        print(f"[自检] 接收器最近收到: {received[-1]}")
    return check.status == pb.CHECK_STATUS_HIT


# ── 实时日志 ────────────────────────────────────────────────

def _tail_log():
    with open(RULE_SERVER_LOG, "a", encoding="utf-8"):  # 确保存在
        pass
    with open(RULE_SERVER_LOG, "r", encoding="utf-8") as f:
        f.seek(0, os.SEEK_END)
        while True:
            if _server_proc is not None and _server_proc.poll() is not None:
                print("[联调] 模块服务退出", flush=True)
                return
            line = f.readline()
            if line:
                print(line.rstrip(), flush=True)
            else:
                time.sleep(0.2)


def main():
    import grpc
    import sparql_rule_pb2 as pb
    import sparql_rule_pb2_grpc as pb_grpc

    LOG_DIR.mkdir(exist_ok=True)
    if WEBHOOK_LOG.exists():
        WEBHOOK_LOG.unlink()

    print("[联调] 清理旧进程...", flush=True)
    subprocess.run(["pkill", "-f", "app/rule_server"], capture_output=True)
    time.sleep(1)

    print("[联调] 起 webhook 接收器 :18999", flush=True)
    _start_receiver()

    print("[联调] 起规则模块 :50054（平台 222.29.156.141）", flush=True)
    _start_server()

    stub = pb_grpc.SparqlRuleServiceStub(grpc.insecure_channel("127.0.0.1:50054"))
    deadline = time.time() + 30
    started = False
    while time.time() < deadline:
        try:
            stub.ListRules(pb.ListRulesRequest(project_id=PROJECT), timeout=1)
            started = True
            break
        except Exception:
            time.sleep(0.5)
    if not started:
        print("[联调] 模块服务启动超时，看 logs/rule_server.log", flush=True)
        _cleanup()

    rule_id = _ensure_rule(stub)
    if rule_id is None:
        _cleanup()
    ok = _selfcheck(stub, rule_id)
    print(f"[自检] {'✓ 命中 + 动作发出，链路正常' if ok else '✗ 自检未命中'}", flush=True)

    print("=" * 60)
    print("联调环境就绪。现在起实时滚动模块日志——")
    print("等刘逸彬灌数据，这里会出现 attribute update received / check done。")
    print("Ctrl+C 退出（自动停掉模块服务）。")
    print("=" * 60, flush=True)
    _tail_log()


if __name__ == "__main__":
    os.chdir(ROOT)
    sys.path.insert(0, str(ROOT))
    sys.path.insert(0, str(ROOT / "generated"))
    signal.signal(signal.SIGINT, _cleanup)
    signal.signal(signal.SIGTERM, _cleanup)
    main()
