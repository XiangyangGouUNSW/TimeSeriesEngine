"""订阅同步：把被监督属性推给写图谱侧（S 端）的 AttributeWatchService。

- 规则增删改时增量 WatchAttributes / UnwatchAttributes；
- 失败退避重试（后台线程 + 待处理队列）；
- 周期全量对账（幂等 WatchAttributes 全量推送）；
- watch.enabled=false 时全部降级为 no-op（模块可独立运行）。
"""
import logging
import queue
import threading
import time

import grpc

import sparql_rule_pb2 as pb
import sparql_rule_pb2_grpc as pb_grpc

LOG = logging.getLogger("sparql.watch_syncer")


class WatchSyncer:
    def __init__(self, index, config):
        self._index = index
        self._enabled = bool((config or {}).get("enabled"))
        self._address = (config or {}).get("address", "127.0.0.1:9105")
        backoff = (config or {}).get("retry_backoff_seconds") or [1, 2, 3]
        self._backoff = [int(x) for x in backoff] or [1]
        self._reconcile_interval = int(
            (config or {}).get("reconcile_interval_seconds") or 60)
        self._pending = queue.Queue()
        self._thread = None
        self._running = False

    def start(self):
        if not self._enabled:
            LOG.info("watch sync disabled (S 端 AttributeWatchService 未启用)")
            return
        self._running = True
        self._thread = threading.Thread(target=self._loop,
                                        name="sparql-watch-syncer", daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._thread is not None:
            self._thread.join(timeout=10)

    # ── 规则变更时由 servicer 调用 ─────────────────────────

    def on_rule_added(self, rule_id, attributes, graph_id):
        if not self._enabled:
            return
        self._enqueue(("watch", self._attrs_to_pb(attributes, graph_id)))

    def on_rule_removed(self, rule_id, attributes, graph_id):
        if not self._enabled:
            return
        self._enqueue(("unwatch", self._attrs_to_pb(attributes, graph_id)))

    def on_rule_changed(self, rule_id, old_attrs, new_attrs, graph_id):
        if not self._enabled:
            return
        old_set = {a.get("property_iri") for a in old_attrs}
        new_set = {a.get("property_iri") for a in new_attrs}
        if old_set - new_set:
            self._enqueue(("unwatch", self._attrs_to_pb(
                [{"property_iri": p} for p in old_set - new_set], graph_id)))
        if new_set - old_set:
            self._enqueue(("watch", self._attrs_to_pb(
                [{"property_iri": p} for p in new_set - old_set], graph_id)))

    @staticmethod
    def _attrs_to_pb(attributes, graph_id):
        result = []
        for attr in attributes:
            result.append(pb.AttributeRef(
                graph_id=attr.get("graph_id") or graph_id or "",
                property_iri=attr.get("property_iri") or ""))
        return result

    def _enqueue(self, op):
        try:
            self._pending.put_nowait(op)
        except queue.Full:
            LOG.warning("watch op queue full, dropping %s", op[0])

    # ── 后台线程：处理待发操作 + 周期对账 ──────────────────

    def _channel(self):
        return grpc.insecure_channel(self._address)

    def _send_watch(self, attributes):
        with self._channel() as channel:
            stub = pb_grpc.AttributeWatchServiceStub(channel)
            stub.WatchAttributes(
                pb.WatchAttributesRequest(attributes=attributes),
                timeout=5)
            return True
        return False

    def _send_unwatch(self, attributes):
        with self._channel() as channel:
            stub = pb_grpc.AttributeWatchServiceStub(channel)
            stub.UnwatchAttributes(
                pb.UnwatchAttributesRequest(attributes=attributes),
                timeout=5)
            return True
        return False

    def _loop(self):
        last_reconcile = 0.0
        pending = []
        while self._running:
            # 收集待发操作
            try:
                while True:
                    pending.append(self._pending.get_nowait())
            except queue.Empty:
                pass

            # 周期对账：全量推送当前订阅
            now = time.monotonic()
            if now - last_reconcile >= self._reconcile_interval:
                all_attrs = [
                    pb.AttributeRef(graph_id=g, property_iri=p)
                    for (g, p) in sorted(self._index.all_watched())
                    if g != "*" and p
                ]
                pending.insert(0, ("watch", all_attrs))
                last_reconcile = now

            # 逐条发送：失败保留待重试（退避后重发）
            retry = []
            for op in pending:
                kind, attrs = op
                if not attrs:
                    continue
                try:
                    if kind == "watch":
                        self._send_watch(attrs)
                    else:
                        self._send_unwatch(attrs)
                    LOG.info("watch op %s ok: %d attrs", kind, len(attrs))
                except grpc.RpcError as exc:
                    LOG.warning("watch op %s failed (%s), will retry", kind, exc)
                    retry.append(op)
                except Exception as exc:
                    LOG.warning("watch op %s failed (%s), will retry", kind, exc)
                    retry.append(op)
            pending = retry

            time.sleep(self._backoff[0] if pending else 0.5)
