"""逐点异常事件的进程内补发。每个任务按调度轮次共享同一发送上限。"""

from collections import deque
from collections.abc import Callable, Sequence
from itertools import islice
import logging
import threading

from execution import RunCancelled, check_active, publish


logger = logging.getLogger(__name__)

# 默认一次上报含重试约需 10 秒。服务不可用时，给 60 秒推理周期留出检测和写结果的时间。
_MAX_FAILURES_PER_ROUND = 3


class AnomalyDelivery:
    """调度器串行执行同一任务。跨任务只在修改队列时持锁，RPC 在锁外执行。"""

    def __init__(self, pending_limit: int, stats: dict[str, int]):
        self._limit = max(0, pending_limit)
        self._stats = stats
        self._pending: dict[str, tuple[tuple[int, str], deque]] = {}
        self._lock = threading.Lock()

    def has_pending(self, key: str) -> bool:
        with self._lock:
            entry = self._pending.get(key)
            return bool(entry and entry[1])

    def clear(self, key: str) -> None:
        """删除或重配任务时清掉其旧版本的事件。"""
        with self._lock:
            previous = self._pending.pop(key, None)
            if previous:
                self._stats["anomaly_discarded"] += len(previous[1])

    def deliver(self, key: str, version: tuple[int, str], sender, cap: int,
                events: Sequence[dict] = (),
                commit_progress: Callable[[], None] | None = None) -> str:
        """先入队再发送。每条每轮只尝试一次，失败排至队尾，下轮再发。"""
        cap = max(0, cap)

        def stage():
            with self._lock:
                old_version, queue = self._pending.get(key, (version, deque()))
                if old_version != version:
                    self._stats["anomaly_discarded"] += len(queue)
                    queue = deque()
                old = len(queue)
                # 允许本轮即将发送的 cap 条临时占位，其余待发事件严格限量。
                room = max(0, self._limit + cap - old)
                queue.extend(events[:room])
                self._pending[key] = (version, queue)
                if commit_progress is not None:
                    commit_progress()
                dropped = max(0, len(events) - room)
                delayed = max(0, len(events) - dropped - max(0, cap - old))
                self._stats["anomaly_cap"] += delayed
                self._stats["anomaly_dropped"] += dropped
                return queue, old, dropped

        queue, old, dropped = publish(stage)
        sent = failed = 0
        for event in list(islice(queue, cap)):
            check_active()
            try:
                ok = sender is not None and sender.send_event(**event)
            except RunCancelled:
                raise
            except Exception:
                logger.exception("[engine] 任务 %s 上报异常失败，保留待补发", key)
                ok = False

            def acknowledge(ok=ok, event=event):
                with self._lock:
                    current = self._pending.get(key)
                    if (current is None or current[0] != version or current[1] is not queue
                            or not queue or queue[0] is not event):
                        raise RunCancelled()
                    if ok:
                        queue.popleft()
                        if not queue:
                            del self._pending[key]
                        self._stats["anomaly_ok"] += 1
                    else:
                        queue.rotate(-1)
                        self._stats["anomaly_fail"] += 1

            if ok:
                # RPC 在途时可能停用或超时。先确认已送达的原队首，再阻止失效轮次继续。
                acknowledge()
                check_active()
                sent += 1
            else:
                publish(acknowledge)
                failed += 1
                if failed >= _MAX_FAILURES_PER_ROUND:
                    break  # 未尝试的事件仍在队列中，下轮优先补发

        def finish():
            with self._lock:
                overflow = max(0, len(queue) - self._limit)
                for _ in range(overflow):
                    queue.pop()
                self._stats["anomaly_dropped"] += overflow
                if not queue and self._pending.get(key, (None, None))[1] is queue:
                    del self._pending[key]
                return dropped + overflow

        dropped = publish(finish)
        if not (old or failed or dropped or queue):
            return ""
        note = f"；写 S 成功 {sent} 条"
        if failed:
            note += f"，失败 {failed} 条"
        if old or queue:
            note += f"，待补发 {len(queue)} 条"
        if dropped:
            note += f"，补发队列已满，丢弃 {dropped} 条"
            logger.warning("[engine] 任务 %s 补发队列已满，丢弃 %d 条", key, dropped)
        return note
