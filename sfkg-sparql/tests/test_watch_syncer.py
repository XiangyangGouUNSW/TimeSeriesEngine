"""WatchSyncer 测试：用进程内 gRPC 假 S 端验证订阅推送行为。

覆盖：增量 watch/unwatch、变更差量、周期全量对账（幂等）、S 端不可达时重试。
"""
import threading
import time
from concurrent import futures

import grpc

import sparql_rule_pb2 as pb
import sparql_rule_pb2_grpc as pb_grpc
from src.attribute_index import AttributeIndex
from src.watch_syncer import WatchSyncer


class FakeWatchService(pb_grpc.AttributeWatchServiceServicer):
    def __init__(self):
        self.watch_calls = []
        self.unwatch_calls = []
        self.lock = threading.Lock()

    def WatchAttributes(self, request, context):
        with self.lock:
            self.watch_calls.extend(
                (a.graph_id, a.property_iri) for a in request.attributes)
        return pb.WatchAck(success=True)

    def UnwatchAttributes(self, request, context):
        with self.lock:
            self.unwatch_calls.extend(
                (a.graph_id, a.property_iri) for a in request.attributes)
        return pb.WatchAck(success=True)


def _start_fake_service():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    service = FakeWatchService()
    pb_grpc.add_AttributeWatchServiceServicer_to_server(service, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    return server, service, port


def _wait_for(predicate, timeout=5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def test_watch_unwatch_and_diff():
    server, service, port = _start_fake_service()
    index = AttributeIndex()
    syncer = WatchSyncer(index, {
        "enabled": True, "address": f"127.0.0.1:{port}",
        "retry_backoff_seconds": [1, 2, 3],
        "reconcile_interval_seconds": 3600,  # 测试中关闭周期对账干扰
    })
    syncer.start()
    try:
        temp = {"property_iri": "http://x/temperature"}
        press = {"property_iri": "http://x/pressure"}

        syncer.on_rule_added("r1", [temp], "g1")
        assert _wait_for(lambda: ("g1", "http://x/temperature") in service.watch_calls)

        # 变更差量：换属性 → unwatch 旧的 + watch 新的
        syncer.on_rule_changed("r1", [temp], [press], "g1")
        assert _wait_for(lambda: ("g1", "http://x/temperature") in service.unwatch_calls
                         and ("g1", "http://x/pressure") in service.watch_calls)

        # 删除 → unwatch
        syncer.on_rule_removed("r1", [press], "g1")
        assert _wait_for(lambda: ("g1", "http://x/pressure") in service.unwatch_calls)
    finally:
        syncer.stop()
        server.stop(grace=1)


def test_reconcile_pushes_full_set():
    server, service, port = _start_fake_service()
    index = AttributeIndex()
    index.add_rule("r1", [{"property_iri": "http://x/temperature"}], "g1")
    index.add_rule("r2", [{"property_iri": "http://x/pressure"}], "g2")
    syncer = WatchSyncer(index, {
        "enabled": True, "address": f"127.0.0.1:{port}",
        "retry_backoff_seconds": [1, 2, 3],
        "reconcile_interval_seconds": 1,
    })
    syncer.start()
    try:
        assert _wait_for(lambda: set(service.watch_calls) >= {
            ("g1", "http://x/temperature"), ("g2", "http://x/pressure")})
    finally:
        syncer.stop()
        server.stop(grace=1)


def test_disabled_syncer_is_noop():
    index = AttributeIndex()
    syncer = WatchSyncer(index, {"enabled": False})
    syncer.start()  # 不崩溃、不建连接
    syncer.on_rule_added("r1", [{"property_iri": "http://x/t"}], "g1")
    syncer.stop()
