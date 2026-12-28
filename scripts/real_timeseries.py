"""由 test-timeseries.sh real 在临时目录运行，真实 Core、TDengine 和 Analysis 共用一批数据。"""

import math
import os
from pathlib import Path
import random
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack

import grpc
from google.protobuf.empty_pb2 import Empty

# 先加载本轮生成的协议，避免 Analysis 自有 generated/ 中的旧版本遮蔽它们。
import timeseries_core_pb2 as core_pb
import timeseries_core_pb2_grpc
import timeseries_analysis_pb2 as pb
import timeseries_analysis_pb2_grpc as receiver_rpc
from analysis_engine import AnalysisEngine
from analysis_result_client import AnalysisResultClient
from grpc_client import GrpcCoreDataClient
from training_loop import ModelStore

HOST = "127.0.0.1"
PROJECT = "ts_integration"


def free_ports():
    # taosd 会使用主端口附近的多个端口，另外留一个给 Core。
    for base in random.sample(range(15000, 30000, 20), 25):
        try:
            with ExitStack() as stack:
                for port in range(base, base + 20):
                    stack.enter_context(socket.socket()).bind(("", port))
                return base, base + 19
        except OSError:
            continue
    raise RuntimeError("找不到空闲的测试端口段")


@contextmanager
def service(name, command, port, env):
    with open(name + ".log", "w") as log:
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=env)
        try:
            deadline = time.monotonic() + 25
            while proc.poll() is None:
                try:
                    with socket.create_connection((HOST, port), timeout=0.3):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"{name} 启动超时，端口 {port}")
                    time.sleep(0.2)
            else:
                raise RuntimeError(f"{name} 启动失败，退出码 {proc.returncode}")
            yield
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def wait_for_dnode(taosd, cfg, port, env):
    # 端口先于数据节点开放。此时建库可能返回 Out of dnodes。
    command = [Path(taosd).with_name("taos"), "-c", cfg, "-h", HOST,
               "-P", str(port), "-s", "show dnodes"]
    for _ in range(20):
        status = subprocess.run(command, env=env, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, timeout=5)
        if status.returncode == 0 and any(f"{HOST}:{port}" in row and "ready" in row
                                          for row in status.stdout.splitlines()):
            return
        time.sleep(0.4)
    raise RuntimeError(f"TDengine 数据节点未就绪\n{status.stdout[-600:]}")


def seed(client):
    def sync(method, request):
        response = method(request, timeout=15)
        assert response.operation.code == core_pb.OPERATION_CODE_OK, response.operation
        return response

    ids = ["x", "y", "z"]
    sync(client.syncInstanceConfigs, core_pb.SyncInstanceConfigsRequest(
        project_id=PROJECT, items=[core_pb.RuntimeInstanceConfig(
            sequence_id=s, data_source_id="sensor", external_sequence_id=s, category_id=s,
            data_type="double", series_kind=core_pb.SERIES_KIND_CONTINUOUS) for s in ids]))
    sync(client.syncWindowConfig, core_pb.SyncWindowConfigRequest(
        project_id=PROJECT, config=core_pb.RuntimeWindowConfig(window_size=8000)))
    task = pb.AnomalyTaskConfig(project_id=PROJECT, task_id="gcad", sequence_ids=ids)
    relations = core_pb.SyncRelationsRequest(project_id=PROJECT)
    for sid in ("x", "z"):
        rid = "corr_" + sid
        relation = relations.items.add(relation_id=rid, target_sequence_id="y",
                                       enabled=True, confidence=1, relation_type="correlation")
        relation.sources.add(source_sequence_id=sid, weight=1, fixed_lag=0)
        task.semantic_context.relations.add(relation_id=rid, source_sequence_id=sid,
                                            target_sequence_id="y", relation_type="CORRELATION")
    sync(client.syncRelations, relations)

    # 采样相位偏离整秒，同时检查 TDengine 桶左端与热窗口末点的区别。
    start = (int(time.time()) - 120) * 1000 + 175
    times = [start + i * 1000 for i in range(80)]
    rows = []
    batch = core_pb.IngestDataRequest(project_id=PROJECT, wait_for_storage=True)
    for i, t in enumerate(times):
        x = 10.25 + i * 0.5
        rows.append([x, 2 * x + 1, 100 - x])
        for sid, value in zip(ids, rows[-1]):
            batch.points.add(sequence_id=sid, time=t).value.double_value = value
    sync(client.ingestData, batch)

    # 入库后才注册约束，只触发预测预警。
    rules = core_pb.SyncConstraintsRequest(project_id=PROJECT)
    rule = rules.items.add(enabled=True).rule
    rule.constraint_id = "avg"
    rule.variable_mapping["v"] = "y"
    rule.upper_bound = -1000
    rule.terms.add(variable="v", coefficient=1, aggregation=core_pb.CONSTRAINT_AGGREGATION_AVERAGE)
    sync(client.syncConstraints, rules)
    return task, times, rows


class Receiver(receiver_rpc.AnalysisResultReceiverServiceServicer):
    def __init__(self):
        self.events = []

    def ReceiveAnomalyResult(self, request, context):
        self.events.append(request)
        return Empty()


def check(core, sender, events):
    task, times, rows = seed(core._stub)
    ids = list(task.sequence_ids)
    engine = AnalysisEngine(core, sender, {"forecast_model": {
        "type": "dlinear", "context_length": 16, "prediction_length": 3,
        "epochs": 1, "kernel_size": 3, "batch_size": 8}}, ModelStore("models"))
    history = core.get_history(ids, project_id=PROJECT)
    assert history.timestamps_ms == [t - t % 1000 for t in times] and history.values == rows, "历史回读不一致"
    hot = core.get_aligned_real_time_window(ids, project_id=PROJECT)
    assert hot.timestamps_ms == times[-8:] and hot.values == rows[-8:], "热窗口不一致"
    extended = engine._extend_context(PROJECT, hot, 16)
    assert extended.timestamps_ms == times[-16:] and extended.values == rows[-16:], "历史拼接不连续"
    corr = engine._get_correlation_prior(task, "y", ["x", "z"], ids)
    assert corr and math.isclose(corr[0], 1) and math.isclose(corr[2], -1), corr

    forecast = pb.ForecastTaskConfig(project_id=PROJECT, task_id="forecast",
                                     target_sequence_ids=["y"], forecast_horizon_steps=3)
    forecast.semantic_context.constraint_ids.append("avg")
    result = engine.run_forecast(forecast)
    assert result.status == pb.ANALYSIS_STATUS_SUCCESS and len(result.risk_findings) == 1, result
    expected = [times[-1] + step * 1000 for step in (1, 2, 3)]
    assert len(events) == 1 and list(events[0].forecast_times_ms) == list(result.timestamps_ms) == expected, events
    assert result.risk_findings[0].predicted_time_ms == events[0].event_time_ms == expected[-1], events
    forecast.observation_window_ms = 7000
    short = engine.run_forecast(forecast)
    assert short.status == pb.ANALYSIS_STATUS_DATA_NOT_READY and len(events) == 1, short


def main(taosd, server):
    td_port, core_port = free_ports()
    td = Path.cwd() / "td"
    for folder in ("data", "log", "tmp"):
        (td / folder).mkdir()
    (td / "cfg/taos.cfg").write_text(f"""firstEp {HOST}:{td_port}
fqdn {HOST}
serverPort {td_port}
dataDir {td}/data
logDir {td}/log
tempDir {td}/tmp
enableWhiteList 1
monitor 0
telemetryReporting 0
crashReporting 0
numOfCores 4
supportVnodes 4
""")
    # 不继承用户的数据库连接、集群配置或业务回调地址。
    env = {k: v for k, v in os.environ.items() if not k.startswith(("TAOS_", "SFKG_"))}
    env["HOME"] = str(Path.cwd())
    with ExitStack() as stack:
        stack.enter_context(service("td", [taosd, "-c", str(td / "cfg")], td_port, env))
        wait_for_dnode(taosd, td / "cfg", td_port, env)
        env.update(SFKG_TAOS_HOST=HOST, SFKG_TAOS_PORT=str(td_port), SFKG_TAOS_DB="ts_verify",
                   SFKG_CONSTRAINT_RESULT_RECEIVER_ADDRESS="")
        stack.enter_context(service("core", [server, f"{HOST}:{core_port}"], core_port, env))
        receiver = Receiver()
        listener = grpc.server(stack.enter_context(ThreadPoolExecutor(max_workers=1)))
        receiver_rpc.add_AnalysisResultReceiverServiceServicer_to_server(receiver, listener)
        port = listener.add_insecure_port(f"{HOST}:0")
        listener.start()
        stack.callback(listener.stop, 0)
        check(GrpcCoreDataClient(HOST, core_port, 6), AnalysisResultClient(HOST, port), receiver.events)
    print("PASS real | 240 点回读 | 8+8 窗口拼接 | 相关系数 ±1 | DLinear 三步预测、聚合预警时间和短窗口检查")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    main(*sys.argv[1:])
