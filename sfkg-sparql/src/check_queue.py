"""有界检查队列 + worker 池：属性更新通知的异步执行。

- 队列满：新通知丢弃（记日志），不阻塞写图谱侧；
- 每规则一把执行锁：同一规则串行，不同规则并行；
- worker 消费：执行检查 → 落库 CheckRecord。
"""
import logging
import queue
import threading

LOG = logging.getLogger("sparql.check_queue")


class CheckQueue:
    def __init__(self, engine, store, workers=2, queue_capacity=256):
        self._engine = engine
        self._store = store
        self._capacity = int(queue_capacity or 256)
        self._workers_count = max(1, int(workers or 1))
        self._queue = queue.Queue(maxsize=self._capacity)
        self._rule_locks = {}
        self._rule_locks_guard = threading.Lock()
        self._workers = []
        self._running = False

    def start(self):
        if self._running:
            return
        self._running = True
        for i in range(self._workers_count):
            thread = threading.Thread(target=self._worker_loop,
                                      name=f"sparql-check-{i}", daemon=True)
            thread.start()
            self._workers.append(thread)

    def stop(self):
        self._running = False
        # 放哨兵唤醒 worker
        for _ in self._workers:
            try:
                self._queue.put_nowait(None)
            except queue.Full:
                pass
        for thread in self._workers:
            thread.join(timeout=10)

    def submit(self, task):
        """task: {rule, context}；满则返回 False。"""
        try:
            self._queue.put_nowait(task)
            return True
        except queue.Full:
            LOG.warning("check queue full (%d), dropping one notification",
                        self._capacity)
            return False

    def _rule_lock(self, rule_id):
        with self._rule_locks_guard:
            lock = self._rule_locks.get(rule_id)
            if lock is None:
                lock = threading.Lock()
                self._rule_locks[rule_id] = lock
            return lock

    def _worker_loop(self):
        while True:
            task = self._queue.get()
            try:
                if task is None:
                    return
                self._run_task(task)
            except Exception:
                LOG.exception("check task failed unexpectedly")
            finally:
                self._queue.task_done()

    def _run_task(self, task):
        rule = task["rule"]
        context = task["context"]
        with self._rule_lock(rule["rule_id"]):
            check = self._engine.execute_check(rule, context)
            self._store.save_check(check)
        self._log_check(check)

    @staticmethod
    def _log_check(check):
        """联调可见性：每次检查完成打印一行（含命中行数与动作结果）。"""
        receipts = check.get("action_receipts") or []
        receipt_summary = ", ".join(
            f"{r.get('action_code') or r.get('action_id')}:"
            f"{'ok' if r.get('success') else 'FAILED'}"
            for r in receipts) or "-"
        line = (f"check done: id={check.get('check_id')} rule={check.get('rule_id')} "
                f"status={check.get('status')} device={check.get('entity_name') or '-'} "
                f"rows={len(check.get('select_rows') or [])} actions=[{receipt_summary}]")
        if check.get("status") in ("FAILED", "INSUFFICIENT"):
            LOG.warning("%s message=%s", line, check.get("message") or "-")
        else:
            LOG.info("%s", line)
