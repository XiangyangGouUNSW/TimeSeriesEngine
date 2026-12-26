"""任务调度器：固定周期扫描 + 有界任务队列 + 训练/推理双 worker 池。

职责：
  - producer 线程（Scheduler 本身）：每 interval_seconds 扫描所有 ENABLED 任务，
    按 engine.needs_training 路由到训练队列或推理队列；
  - train worker 池：模型未就绪的任务（重型训练，如 PatchTST 首训）串行执行，
    绝不占推理 worker → 其他任务的在线检测/预测不被训练阻塞（训练/推理资源隔离）；
  - infer worker 池：模型已就绪任务的在线检测/预测，并行执行。

并发正确性：
  - inflight 去重：同一任务同一周期只入队一次（先加 inflight 再 put_nowait）；
  - 队列满：put_nowait + queue.Full 捕获 → 跳过，下个 tick 重试，不阻塞不崩溃；
  - 消费前重校验：worker 弹任务后重取 rec，检查存在/ENABLED/kind/版本一致，
    丢弃 disable 中途、版本变更中途、已删除任务的过时 job；
  - 单任务超时：到点释放 worker，旧线程退出前不再并发执行同一任务；
  - worker 崩溃保护：worker 循环兜底 except，单次处理异常不杀 worker 线程。
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from collections import namedtuple
from typing import NamedTuple

from analysis_engine import AnalysisEngine
import timeseries_analysis_pb2 as pb
from execution import RunCancelled, execution_scope, publish
from project import scoped_key
from result_repository import ResultRepository
from task_registry import TaskKind, TaskRecord, TaskRegistry, TaskStatus

logger = logging.getLogger(__name__)

# 队列不存配置本体。generation 还能识别同版本删除重建或停用后重新启用。
Job = namedtuple("Job", ["project_id", "task_id", "kind", "config_version",
                         "generation", "manual"], defaults=(None, False))

# inflight 去重键：跨项目隔离（同 task_id 不同 project 是两条独立任务，可并发入队）
_job_key = lambda project_id, task_id: scoped_key(project_id, task_id)

_SENTINEL = object()   # 优雅退出哨兵


class _TrainingWait(NamedTuple):
    """动态异常任务仍有模型待训。已有检测结果时沿用引擎的下次到期时间。"""
    delay: int = 0
    retry_at: float = 0


class Scheduler(threading.Thread):
    """固定周期扫描 + 双队列双 worker 池。"""

    def __init__(self, engine: AnalysisEngine, registry: TaskRegistry,
                 repository: ResultRepository,
                 interval_seconds: float = 10.0,
                 train_queue_size: int = 8,
                 infer_queue_size: int = 32,
                 train_workers: int = 1,
                 infer_workers: int = 2,
                 train_timeout_s: float = 300.0,
                 infer_timeout_s: float = 60.0):
        super().__init__(name="analysis-scheduler", daemon=True)
        self.engine = engine
        self.registry = registry
        self.repository = repository
        self.interval = interval_seconds
        # 单任务执行超时上限（秒）：0 或负 = 不限制。训练/推理耗时差一个量级，
        # 分开配置更合理（训练分钟级、推理秒级）。
        self._train_timeout_s = train_timeout_s
        self._infer_timeout_s = infer_timeout_s
        # producer 轮转起点：有界队列 + 固定顺序遍历会让前面任务占死队列、后面饿死，
        # 每 tick 从不同位置开始遍历，饱和时所有任务都有机会进队列（公平性）。
        self._tick_start = 0
        self._next_run = {}
        # 以任务代次隔离退避，停用重启、重配或删除重建后不沿用旧状态。
        self._training_wait: dict[object, _TrainingWait] = {}
        # 注意：不能叫 _stop——Thread 内部有同名方法（join 依赖），覆盖会崩
        self._stop_event = threading.Event()

        self._train_queue = queue.Queue(maxsize=train_queue_size)
        self._infer_queue = queue.Queue(maxsize=infer_queue_size)
        self._train_inflight: set[str] = set()
        self._infer_inflight: set[str] = set()
        self._running: set[str] = set()  # 含超时后尚未退出的后台线程
        self._inflight_lock = threading.Lock()

        self._train_workers = [
            threading.Thread(target=self._worker_loop,
                             args=(self._train_queue, self._train_inflight, "train"),
                             daemon=True, name=f"train-worker-{i}")
            for i in range(train_workers)]
        self._infer_workers = [
            threading.Thread(target=self._worker_loop,
                             args=(self._infer_queue, self._infer_inflight, "infer"),
                             daemon=True, name=f"infer-worker-{i}")
            for i in range(infer_workers)]

    def stop(self) -> None:
        """请求停止；producer 退出循环并优雅收尾 worker。"""
        self._stop_event.set()

    # ---- producer：周期扫描入队 ----

    def run(self) -> None:
        logger.info("[scheduler] 启动，周期 %.1fs，train_workers=%d infer_workers=%d",
                    self.interval, len(self._train_workers), len(self._infer_workers))
        for w in self._train_workers + self._infer_workers:
            w.start()
        while not self._stop_event.wait(self.interval):
            self._tick()
        self._shutdown_workers()

    def _tick(self) -> None:
        tasks = self.registry.enabled_tasks()
        n = len(tasks)
        if n:
            start = self._tick_start % n
            self._tick_start += 1
            tasks = tasks[start:] + tasks[:start]   # 轮转起点：防固定顺序饿死
        now_ms = int(time.time() * 1000)
        now = time.monotonic()
        active = {(r.generation, getattr(r.task, "run_interval_seconds", 0)) for r in tasks}
        self._next_run = {key: due for key, due in self._next_run.items() if key in active}
        with self.registry.locked():
            self._training_wait = {g: wait for g, wait in self._training_wait.items()
                                   if (g, 0) in active}
        enq_train = enq_infer = skip_due = 0
        for rec in tasks:
            try:
                period = getattr(rec.task, "run_interval_seconds", 0)
                if period:
                    key = (rec.generation, period)
                    if now < self._next_run.get(key, 0):
                        skip_due += 1
                        continue
                    train = self.engine.needs_training(rec.task, rec.kind, rec.config_version)
                    pool = "train" if train else "infer"
                    if self._enqueue(self._train_queue if train else self._infer_queue,
                                     self._train_inflight if train else self._infer_inflight, rec, pool):
                        self._next_run[key] = now + period
                        enq_train += int(train)
                        enq_infer += int(not train)
                    continue
                if self.engine.needs_training(rec.task, rec.kind,
                                              rec.config_version):
                    if rec.kind == TaskKind.ANOMALY and not self._training_due(rec, now, now_ms):
                        skip_due += 1
                        continue
                    if self._enqueue(self._train_queue, self._train_inflight,
                                     rec, "train"):
                        enq_train += 1
                elif rec.kind == TaskKind.FORECAST and \
                        now_ms < self.engine.forecast_due_epoch(rec.project_id,
                                                                rec.task_id):
                    # 预测任务动态间隔：成功预测轮按「horizon × percent ÷ 频率」排了
                    # next_due，未到期 → 本轮跳过推理（省推理成本）
                    skip_due += 1
                elif rec.kind == TaskKind.ANOMALY and \
                        now_ms < self.engine.anomaly_due_epoch(rec.project_id,
                                                               rec.task_id):
                    # 异常任务动态间隔：每次真检测按「窗口 × recheck_fraction ÷ 频率」
                    # 排 next_due（有异常→热节奏盯住，无→等整个新窗口）。未到期跳过；
                    # 数据不足/失败轮不设 due → 维持固定周期重试。
                    skip_due += 1
                else:
                    if self._enqueue(self._infer_queue, self._infer_inflight,
                                     rec, "infer"):
                        enq_infer += 1
            except Exception:
                logger.exception("[scheduler] tick 中任务 %s 分派失败", rec.task_id)
        # 心跳：仅在本轮真正入队时打印（联调看「何时真的跑了」），
        # 避免每个 tick 的「动态间隔跳过」刷屏；队列积压随入队行一起看。
        if enq_train or enq_infer:
            logger.info("[scheduler] tick：任务 %d 个，入队 train=%d / infer=%d，"
                        "动态间隔跳过 %d，train_q=%d/%d infer_q=%d/%d",
                        n, enq_train, enq_infer, skip_due,
                        self._train_queue.qsize(), self._train_queue.maxsize,
                        self._infer_queue.qsize(), self._infer_queue.maxsize)

    def _training_due(self, rec: TaskRecord, now: float, now_ms: int) -> bool:
        """首次训练立即入队。补训遵守自动检测节奏，已有待发报警不受训练退避限制。"""
        with self.registry.locked():
            wait = self._training_wait.get(rec.generation)
        if wait is None:
            return True
        due = self.engine.anomaly_due_epoch(rec.project_id, rec.task_id)
        return ((now >= wait.retry_at and now_ms >= due)
                or self.engine.has_pending_anomaly_events(rec.project_id, rec.task_id))

    def run_once(self, project_id: str, task_id: str, kind: str) -> bool:
        rec = self.registry.get(project_id, task_id)
        if rec is None or rec.kind.value != kind or rec.status != TaskStatus.ENABLED:
            return False
        if self.engine.needs_training(rec.task, rec.kind, rec.config_version):
            return self._enqueue(self._train_queue, self._train_inflight, rec, "train", manual=True)
        return self._enqueue(self._infer_queue, self._infer_inflight, rec, "infer", manual=True)

    def _enqueue(self, q: queue.Queue, inflight: set[str], rec: TaskRecord,
                 pool: str, *, manual: bool = False) -> bool:
        """入队：先加 inflight 再 put_nowait；队列满回滚 inflight 并跳过。

        先加 inflight 防「worker 已消费完、producer 后加」造成永久残留；
        队列满回滚并跳过，下个 tick 重试。返回是否真正入队（inflight 去重 / 满 = False）。
        去重键 = 复合键 project::task_id：同 task_id 不同 project 互不占位。
        """
        key = _job_key(rec.project_id, rec.task_id)
        with self._inflight_lock:
            if key in self._train_inflight or key in self._infer_inflight or key in self._running:
                return False
            inflight.add(key)
        try:
            q.put_nowait(Job(rec.project_id, rec.task_id, rec.kind,
                             rec.config_version, rec.generation, manual))
            return True
        except queue.Full:
            with self._inflight_lock:
                inflight.discard(key)
            logger.warning("[scheduler] %s 队列满（maxsize=%d），跳过 %s，下个 tick 重试",
                           pool, q.maxsize, rec.task_id)
            return False

    # ---- worker：消费执行 ----

    def _worker_loop(self, q: queue.Queue, inflight: set[str],
                     pool: str) -> None:
        while True:
            job = q.get()
            if job is _SENTINEL:
                q.task_done()
                return
            try:
                self._run_job(job, pool)
            except Exception:
                # 崩溃保护：_run_job 的重校验段在自身 try 之外，任何异常到这儿兜底，
                # 记日志 + 清 inflight + task_done，worker 线程永不死亡（继续消费）。
                logger.exception("[scheduler] %s worker 处理 %s 异常（worker 继续存活）",
                                 pool, job.task_id)
            finally:
                with self._inflight_lock:
                    inflight.discard(_job_key(job.project_id, job.task_id))
                q.task_done()

    def _run_job(self, job: Job, pool: str) -> None:
        """消费前重校验：disable/删除/类型重建/版本变更中途的任务一律丢弃。"""
        rec = self.registry.get(job.project_id, job.task_id)
        if rec is None:
            return                                  # 已 DELETED
        if rec.status != TaskStatus.ENABLED:
            return                                  # disable/删除中途
        if rec.kind != job.kind:
            return                                  # 同 id 被删后以别的类型重建
        if rec.config_version != job.config_version:
            logger.info("[scheduler] 任务 %s 版本已变 %d→%d，丢弃过时 %s job",
                        job.task_id, job.config_version, rec.config_version, pool)
            return
        if job.generation is not None and job.generation is not rec.generation:
            return
        timeout = self._train_timeout_s if pool == "train" else self._infer_timeout_s
        if timeout and timeout > 0:
            self._run_job_with_timeout(rec, job, timeout, pool)
        else:
            self._execute_job(rec, job, pool)

    def _execute_job(self, rec: TaskRecord, job: Job, pool: str,
                     deadline: float | None = None) -> None:
        """在耗时操作之外，按轮次校验任务状态和超时，并原子提交本地结果。"""
        generation = job.generation if job.generation is not None else rec.generation

        def guard(action):
            with self.registry.locked():
                if (self._stop_event.is_set()
                        or (deadline is not None and time.monotonic() >= deadline)
                        or self.registry.get(job.project_id, job.task_id) is not rec
                        or rec.generation is not generation or rec.status != TaskStatus.ENABLED):
                    raise RunCancelled()
                return action()

        try:
            with execution_scope(guard, manual=job.manual):
                wait = publish(lambda: self._training_wait.get(generation))
                dynamic = not job.manual and not getattr(rec.task, "run_interval_seconds", 0)
                # 首次自动重训练才解除门控。补训时保留已有检测的热状态和连续正常轮数。
                if pool == "train" and dynamic and wait is None:
                    reset = (self.engine.reset_anomaly_due if rec.kind == TaskKind.ANOMALY
                             else self.engine.reset_forecast_due)
                    publish(lambda: reset(rec.project_id, rec.task_id))
                run = self.engine.run_anomaly if rec.kind == TaskKind.ANOMALY else self.engine.run_forecast
                result = run(rec.task, config_version=job.config_version)
                if dynamic and isinstance(result, pb.AnomalyResult):
                    self._record_automatic_anomaly(rec, generation, pool, wait, result)
                else:
                    publish(lambda: self.repository.put(rec.project_id, rec.task_id, result))
        except RunCancelled:
            logger.info("[scheduler] 任务 %s 本轮已失效，停止执行", job.task_id)
        except Exception:
            rec.error_count += 1
            logger.exception("[scheduler] 任务 %s 执行失败（第 %d 次）",
                             rec.task_id, rec.error_count)

    def _record_automatic_anomaly(self, rec: TaskRecord, generation: object, pool: str,
                                  wait: _TrainingWait | None, result: pb.AnomalyResult) -> None:
        # 真正检测过的成功轮即使没有异常也有模型版本。无新数据的跳过轮没有版本。
        success = result.status == pb.ANALYSIS_STATUS_SUCCESS
        skipped = success and not result.model_version and not result.findings
        next_wait = None
        if pool == "train":
            if (result.status == pb.ANALYSIS_STATUS_DATA_NOT_READY
                    or (skipped and not rec.task.slide_step_ms)):
                delay = min(30, 2 * wait.delay) if wait and wait.delay else 2
                next_wait = _TrainingWait(delay, time.monotonic() + delay)
            elif success and self.engine.needs_training(rec.task, rec.kind, rec.config_version):
                next_wait = _TrainingWait()

        def commit():
            if next_wait is None:
                self._training_wait.pop(generation, None)
            else:
                self._training_wait[generation] = next_wait
            # 补发已在引擎内完成。自动跳过轮不覆盖已有结果，首次查询仍能看到状态。
            if not skipped or self.repository.latest(rec.project_id, rec.task_id) is None:
                self.repository.put(rec.project_id, rec.task_id, result)

        publish(commit)

    def _run_job_with_timeout(self, rec: TaskRecord, job: Job, timeout: float,
                              pool: str) -> None:
        """到点释放 worker。Python 线程不能强杀，旧线程退出前仍占用该任务的执行位。"""
        deadline = time.monotonic() + timeout
        key = _job_key(job.project_id, job.task_id)

        def run():
            with self._inflight_lock:
                self._running.add(key)
            try:
                self._execute_job(rec, job, pool, deadline)
            finally:
                with self._inflight_lock:
                    self._running.discard(key)

        bg = threading.Thread(target=run, name=f"job-{pool}-{job.task_id}", daemon=True)
        bg.start()
        bg.join(timeout)
        if bg.is_alive():
            logger.warning("[scheduler] 任务 %s 执行超时（>%.1fs，%s 池），丢弃本轮",
                           job.task_id, timeout, pool)

    # ---- 优雅退出 ----

    def _shutdown_workers(self) -> None:
        """丢已排队 job，每 worker 放一个哨兵，短 join（超时靠 daemon 兜底）。

        被丢弃的排队 job 同步从 inflight 摘除：它们从没被 worker 执行，
        finally 不会清它们，不摘会在停服后留下残留（无泄漏不变量）。
        """
        for q, workers, inflight in (
                (self._train_queue, self._train_workers, self._train_inflight),
                (self._infer_queue, self._infer_workers, self._infer_inflight)):
            while True:
                try:
                    job = q.get_nowait()
                except queue.Empty:
                    break
                if job is not _SENTINEL:
                    with self._inflight_lock:
                        inflight.discard(_job_key(job.project_id, job.task_id))
            for _ in workers:
                q.put_nowait(_SENTINEL)
        for w in self._train_workers + self._infer_workers:
            w.join(timeout=5)
