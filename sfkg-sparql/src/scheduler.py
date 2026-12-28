"""规则定时触发调度器。

按规则配置的 schedule_interval_ms 周期自动执行全图检查：
- 仅 MONITOR/BOTH 模式且 enabled 的规则参与；
- 到期规则通过 submit(rule) 回调交给 servicer，走与属性通知相同的入队流程；
- 规则增删改时由 servicer 调 on_rule_changed 重置节奏。
"""
import logging
import threading
import time

LOG = logging.getLogger("sparql.scheduler")

_AUTO_MODES = {"MONITOR", "BOTH"}

# 入队失败（队列满）后的重试间隔，避免热循环
_RETRY_MS = 5000


class ScheduleRunner:
    def __init__(self, store, submit, tick_seconds=1.0, now_ms=None):
        self._store = store
        self._submit = submit
        self._tick_seconds = tick_seconds
        self._now_ms = now_ms or (lambda: time.time() * 1000)
        self._next_due = {}          # rule_id -> 下次到期时间(ms)
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._loop, name="sparql-scheduler", daemon=True)
        self._thread.start()
        LOG.info("scheduler started (tick=%ss)", self._tick_seconds)

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=self._tick_seconds + 2)

    def on_rule_changed(self, rule_id):
        """规则新增/修改/删除后重置该规则的调度节奏。"""
        self._next_due.pop(rule_id, None)

    def _loop(self):
        while not self._stop.wait(self._tick_seconds):
            try:
                self._tick()
            except Exception:
                LOG.exception("scheduler tick failed")

    def _tick(self):
        now_ms = self._now_ms()
        due = [r for r in self._store.all_rules() if self._due_now(r, now_ms)]
        for rule in due:
            interval = int(rule.get("schedule_interval_ms") or 0)
            if self._submit(rule):
                self._next_due[rule["rule_id"]] = now_ms + interval
            else:
                self._next_due[rule["rule_id"]] = now_ms + _RETRY_MS
        # 清理已删除规则的残留节拍
        live = {r["rule_id"] for r in self._store.all_rules()}
        for rule_id in list(self._next_due):
            if rule_id not in live:
                self._next_due.pop(rule_id, None)

    def _due_now(self, rule, now_ms):
        interval = int(rule.get("schedule_interval_ms") or 0)
        if interval <= 0 or not rule.get("enabled"):
            return False
        if rule.get("mode") not in _AUTO_MODES:
            return False
        next_due = self._next_due.get(rule["rule_id"])
        return next_due is None or now_ms >= next_due
