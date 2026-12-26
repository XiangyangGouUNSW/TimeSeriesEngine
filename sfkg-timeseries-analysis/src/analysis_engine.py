"""P 端分析引擎：把「收任务 → 查C → 训练 → 预测 → 调C检查 → 调S写」串起来。

异常链路：methods 决定检测类型（KNOWN_METHODS 过滤，空 → DEFAULT_METHODS），
训练用历史、检测用 C 对齐后的实时窗口，逐点写 S 异常事件（不聚合）。
预测链路：数据推断路由目标类型（连续→DLinear 或 PatchTST / 因变量离散→CatBoost /
自变量离散→保持当前值），实时窗口预测未来。有约束时包成 WindowData 调 C
checkConstraints，违规写 S 预警。
模型复用 ModelStore（内存+磁盘，按任务版本和训练配置摘要失效重训，loader 按
model_type 分发）。实时窗口不足时，仅向前补取连续的模型上下文。
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import sys
import threading
import time
from bisect import bisect_right
from copy import copy
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

# 让生成的 stub 可以直接 import
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "generated"))
import numpy as np

import timeseries_analysis_pb2 as pb        # P↔S 的消息（ForecastResult/AnomalyResult）
import timeseries_core_pb2 as cpb           # P↔C 的消息（AlignedWindowData）
import torch

from analysis_result_client import AnalysisResultClient
from anomaly_delivery import AnomalyDelivery
from anomaly_models import (
    GcadAnomalyModel,
    KNOWN_METHODS,
    MutualCouplingModel,
    build_anomaly_model,
)
from catboost_forecaster import (
    CatBoostForecaster,
    ConstantForecaster,
    UnsupportedTargetError,
)
from core_client import CoreDataClient, coarsest_interval_ms, exclusive_history_end
from data_types import AlignedWindow, HistoricalDataChunk, SequenceDataScale
from grpc_client import CoreConstraintsNotEvaluated, CoreDataUnavailable
from dlinear_forecaster import DLinearForecaster
from execution import RunCancelled, check_active, is_manual, publish
from historical_matcher import HistoricalEvent, HistoricalEventMatcher
from patchtst_forecaster import PatchTSTForecaster
from project import scoped_key
from task_registry import TaskKind
from training_loop import ModelStore, _belongs_to_scoped, model_scope

logger = logging.getLogger(__name__)

# 异常检测类型：methods 空时的默认组合。实时约束检查已迁 C（P 不参与）；
# 2026-08-26 起默认三类全跑——模式偏移(GCAD)/离群点(DBSCAN)/趋势异常(TrendShift)，
# 对应合同验收「三类异常」口径（S 不配置 methods 时三类都检测）。
DEFAULT_METHODS = ["CAUSAL_PATTERN", "DISCRETE_OUTLIER", "TREND_SHIFT"]

# S 端 relation_type 规范取值（2026-08-13 定）：CAUSE / CAUSAL / CORRELATION /
# ASSOCIATION。因果型（有方向的因果边）用于 GCAD 候选结构门和互耦双向识别；
# CORRELATION/ASSOCIATION 是无向相关/关联，不做因果候选也不成互耦对。
_CAUSAL_TYPES = frozenset({"CAUSE", "CAUSAL"})
# 老自由字符串的互耦标记，兼容规范前下发的 relation_type
_MUTUAL_KEYWORDS = ("MUTUAL", "COUPLING", "BIDIRECTIONAL", "COUPLED")

# int64 上限（预测未来时间戳溢出检查用）
_INT64_MAX = 2 ** 63 - 1

# 时间网格、缺失值处理或列类型推断改变时递增，以免复用旧口径训练的模型。
_PREPROCESS_VERSION = 2  # 按最新采样间隔分桶，离散监督训练只用真实标签。


def _is_missing(v: Any) -> bool:
    """判断值是否缺失（float NaN / None；string 不触发 np.isnan 报错）。"""
    if v is None:
        return True
    try:
        return bool(np.isnan(v))
    except (TypeError, ValueError):
        return False


def _coerce_int(value: Any, default: int) -> int:
    """config 数值安全转 int：容忍 int/float/数字字符串（含科学计数法 1e3）。

    PyYAML 会把无小数点的科学计数法（如 1e3）解析成字符串，直接 int() 会崩；
    这里 int(float(v)) 一并兜住。真非法值（"abc"）抛 ValueError，让上层报错。
    """
    if value is None or value == "":
        return default
    try:
        return int(float(value))
    except (TypeError, ValueError):
        raise ValueError(f"配置数值非法（应为整数）：{value!r}") from None


def _coerce_float(value: Any, default: float) -> float:
    """config 数值安全转 float：容忍 int/float/数字字符串（含 1e-6）。"""
    if value is None or value == "":
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ValueError(f"配置数值非法（应为数字）：{value!r}") from None


class _DataNotReady(Exception):
    """没有足够的有效观测可供本轮训练或推理。"""


@dataclass
class _Progress:
    """上次检测成功的输入终点，及下一次评分所需的历史和待平滑点。"""
    latest: int
    step_ms: int
    times: list[int]
    rows: list[list[float]]
    # 历史匹配允许原窗口重查新确认的事件，只保留上次窗口的匹配标识。
    matches: set[tuple[str, int, int, int]] = field(default_factory=set)
    # 首次评分用过历史补齐的短热窗口，后续调度仍须考虑它能保留多少点。
    backfilled: bool = False


@dataclass
class _DetectionRound:
    max_advance: int
    remaining_ms: int | None = None  # 尚未走满滑步的方法中，最早一个还需等待的时间
    pending: list[str] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)
    progress: dict[str, _Progress] = field(default_factory=dict)
    # 仅在有不同采样频率时分组。组内列号始终对应任务声明顺序。
    trend_groups: dict[int | None, list[int]] = field(default_factory=dict)


class _SlideNotAdvanced(Exception):
    """窗口最新时间推进不足 slide_step_ms，本轮检测跳过（不是失败）。

    用异常做控制流：_run_anomaly_models 内部拿不到"跳过"的合适返回值，
    run_anomaly 捕获后转成 SUCCESS + 跳过消息（默认任务一定成功的语义）。
    """

    def __init__(self, slide_ms: int, remaining_ms: int):
        super().__init__(f"无新数据或不足 slide_step_ms={slide_ms}ms")
        self.remaining_ms = remaining_ms


class AnalysisEngine:
    """把调用链串起来的引擎。"""

    def __init__(self,
                 core_client: CoreDataClient,
                 result_client: AnalysisResultClient | None,
                 config: dict,
                 model_store: ModelStore | None = None,
                 historical_event_provider: Callable[[pb.AnomalyTaskConfig],
                                                     list[HistoricalEvent]] | None = None):
        self.core = core_client        # GrpcCoreDataClient（调 C 取数据/检查）
        self.sender = result_client    # AnalysisResultClient（调 S 写事件）
        self.cfg = config
        self.store = model_store or ModelStore()   # 模型复用缓存（内存+磁盘）
        self._historical_event_provider = historical_event_provider  # 确认历史事件源（框架预留）
        # 单轮限流和队列溢出分别统计；超限暂存，队列满才丢弃。
        self._event_stats: dict[str, int] = {
            "anomaly_ok": 0, "anomaly_fail": 0, "anomaly_cap": 0,
            "anomaly_dropped": 0, "anomaly_discarded": 0,
            "forecast_ok": 0, "forecast_fail": 0,
        }
        self._delivery = AnomalyDelivery(
            _coerce_int(config.get("anomaly", {}).get("max_pending_events_per_task"), 1000),
            self._event_stats)
        # 各方法独立记录进度。模型版本变化后不能复用旧模型的上下文。
        self._anomaly_watermarks: dict[str, _Progress] = {}
        # 预测任务动态运行间隔（负责人 08-13 定）：{scoped_key: 下次预测到期 epoch ms}。
        # 每次成功预测轮按 interval_ms = horizon × interval_percent × step_ms 排下一次
        # （step_ms = 实时窗口相邻时间戳差，frequency = 1/step_ms，即「步数 × 百分比 ÷
        # 频率」）；数据不足/不支持/失败轮不设 → 保持立即到期（默认周期重试）。
        # 仅用于动态预测任务。多推理 worker 并发写，用锁保护。
        self._forecast_due: dict[str, int] = {}
        self._forecast_due_lock = threading.Lock()
        fm = self.cfg.get("forecast_model", {})
        self._forecast_interval_percent = _coerce_float(fm.get("interval_percent"), 0.7)
        # 异常任务动态检测间隔（与预测同构，负责人 08-13 定）：{scoped_key: 下次到期 epoch ms}。
        # interval = window_size × recheck_fraction ÷ 频率（frequency = 1/step_ms）——
        # 一次检测吃一个窗口，所以按"检测窗口的百分比"定间隔：无异常 → 等一整个新窗口
        # （recheck_fraction_normal=1.0）；有异常 → 等 5% 窗口（recheck_fraction_hot=0.05）
        # 盯住事件；连续 hot_confirm_clean_runs 轮无异常 → 回正常节奏（确认恢复防抖动）。
        # 训练数据不足由调度器退避重试；滑步不足时按剩余时间复查。
        self._anomaly_due: dict[str, int] = {}
        self._anomaly_due_lock = threading.Lock()
        self._anomaly_clean_streak: dict[str, int] = {}   # {scoped_key: 热状态中连续无异常轮数}
        self._anomaly_hot: dict[str, bool] = {}           # {scoped_key: 是否处于热节奏（盯事件）}
        am = self.cfg.get("anomaly", {})
        self._window_size = _coerce_int(self.cfg.get("inference", {}).get("window_size"), 100)
        self._anomaly_recheck_fraction_normal = _coerce_float(am.get("recheck_fraction_normal"), 1.0)
        self._anomaly_recheck_fraction_hot = _coerce_float(am.get("recheck_fraction_hot"), 0.05)
        self._anomaly_hot_confirm_clean_runs = _coerce_int(am.get("hot_confirm_clean_runs"), 2)
        self._train_locks: dict = {}   # {key: Lock}，同 key 并发训练只训一次
        self._train_locks_lock = threading.RLock()  # 保护 _train_locks
        self._train_lock_timeout = _coerce_float(
            self.cfg.get("training", {}).get("lock_timeout_s"), 5.0)
        self._register_model_loader()

    # ================= 预测链路 =================

    def run_forecast(self, task: pb.ForecastTaskConfig,
                     config_version: int = 0) -> pb.ForecastResult:
        now = int(time.time() * 1000)
        t0 = time.perf_counter()   # 本轮总耗时起点（联调看每轮吞吐）
        target_ids = list(task.target_sequence_ids)
        if not target_ids:
            return self._forecast_result(task, pb.ANALYSIS_STATUS_INVALID_REQUEST,
                                         "预测任务没有目标序列")
        target = target_ids[0]
        try:
            # ① 查 C 数据规模，够不够训练（目标 + 特征全列）
            all_ids = list(dict.fromkeys(
                list(task.target_sequence_ids) + list(task.feature_sequence_ids)))
            scales = {s.sequence_id: s
                      for s in self.core.get_sequence_data_scale(
                          all_ids, project_id=task.project_id)}
            # 概览还没有列类型。先按任务门槛筛选，分桶后再检查模型实际需要的样本。
            need = task.minimum_points if task.minimum_points > 0 else self._min_train_points(task)
            counts = {sid: scales.get(sid).point_count if sid in scales else 0
                      for sid in all_ids}
            if any(counts[sid] < need for sid in all_ids):
                missing = [f"{sid}={counts[sid]}" for sid in all_ids
                           if counts[sid] < need]
                return self._forecast_result(task, pb.ANALYSIS_STATUS_DATA_NOT_READY,
                                             f"数据不足：{'，'.join(missing)}（需要 {need}）")

            # ② 预测模型复用：缓存命中就跳过训练，否则训练并保存
            _t = time.perf_counter()
            model = self._get_or_train_forecaster(task, all_ids, scales,
                                                  config_version)
            train_ms = (time.perf_counter() - _t) * 1e3

            # ③ 预测只使用指定观测区间内的数据。热窗口偏短时补足开头的上下文。
            ctx = self._context_length(task)
            _t = time.perf_counter()
            duration = task.observation_window_ms
            options = {}
            if duration > 0:
                interval = coarsest_interval_ms(scales.values())
                # 大跨度请求不让 Core 生成超出模型输入长度的空桶。
                options["observation_window_ms"] = min(duration, ctx * interval) if interval else duration
            window = self.core.get_aligned_real_time_window(
                all_ids, project_id=task.project_id, **options)
            if window.sequence_ids != all_ids or len(window.values) != len(window.timestamps_ms):
                raise _DataNotReady("实时窗口与请求的时间、序列不匹配")
            if duration > 0 and window.timestamps_ms:
                lower = window.timestamps_ms[-1] - duration
                first = bisect_right(window.timestamps_ms, lower)
                if first:
                    window = copy(window)
                    window.timestamps_ms = window.timestamps_ms[first:]
                    window.values = window.values[first:]
            if 0 < len(window.timestamps_ms) < ctx:
                window = self._extend_context(task.project_id, window, ctx, duration)
            fetch_ms = (time.perf_counter() - _t) * 1e3
            times = window.timestamps_ms[-ctx:]
            # 实时窗口不足（含空窗口）→ 数据未就绪；不得越界 times[-1]/喂模型
            if len(times) < ctx:
                return self._forecast_result(
                    task, pb.ANALYSIS_STATUS_DATA_NOT_READY,
                    f"实时窗口不足 context_length={ctx}（当前 {len(times)} 行）"
                    + (f"，观测时长 {duration} 毫秒" if duration > 0 else ""))
            # 推算步长至少需 2 个时间戳（防御极端配置 context_length=1）
            if len(times) < 2:
                return self._forecast_result(
                    task, pb.ANALYSIS_STATUS_DATA_NOT_READY,
                    f"实时窗口时间戳不足 2 个（当前 {len(times)} 个），无法推算预测步长")
            step_ms = times[-1] - times[-2]
            if any(b <= a for a, b in zip(times, times[1:])):
                return self._forecast_result(
                    task, pb.ANALYSIS_STATUS_INVALID_REQUEST,
                    "实时窗口时间戳未严格递增，无法预测")
            matrix = self._model_input(window.values[-ctx:], all_ids, len(times), realtime=True)
            horizon = task.forecast_horizon_steps or _coerce_int(
                self.cfg.get("inference", {}).get("horizon_steps"), 72)
            _t = time.perf_counter()
            check_active()
            pred_map = model.forecast(matrix, steps=horizon)
            pred_ms = (time.perf_counter() - _t) * 1e3
            preds = pred_map[target]
            if len(preds) != horizon or not np.isfinite(preds).all():
                return self._forecast_result(task, pb.ANALYSIS_STATUS_FAILED,
                                             "预测值数量与预测步数不符或包含非有限值")
            last_ts = times[-1]
            out_ts = [last_ts + step_ms * (i + 1) for i in range(horizon)]
            # 未来时间戳溢出 int64 → 无法表达，直接判失败
            if out_ts and out_ts[-1] >= _INT64_MAX:
                return self._forecast_result(
                    task, pb.ANALYSIS_STATUS_FAILED, "未来时间戳超出 int64 范围")
            check_active()
            logger.info(f"[engine] ③预测 {target} 未来 {horizon} 步，前 3 个值 {[round(v,2) for v in preds[:3]]}")

            # ④ 预测已完成。没有规则或 Core 核查失败时，仍返回曲线并标明风险未核查。
            _t = time.perf_counter()
            violations, check_note = self._check_forecast_risks(task, target, out_ts, preds)
            check_ms = (time.perf_counter() - _t) * 1e3
            # ⑤ 每轮仍只上报一条预警，逐条违规证据保留在查询结果中。
            if violations and not self._send_forecast_warning(task, target, out_ts, preds, violations):
                check_note += "；写 S 预警失败"

            if not is_manual():
                publish(lambda: self._record_forecast_due(
                    task.project_id, task.task_id, now, horizon, step_ms))

            round_ms = (time.perf_counter() - t0) * 1e3
            logger.info("[engine] 预测任务 %s 完成：总 %.1fms（训练 %.1fms / 取窗口 "
                        "%.1fms / 预测 %.1fms / 约束检查 %.1fms）",
                        task.task_id, round_ms, train_ms, fetch_ms, pred_ms, check_ms)
            return self._forecast_result(task, pb.ANALYSIS_STATUS_SUCCESS,
                                         f"预测完成（{horizon} 步，{check_note}）",
                                         out_ts, [target], preds,
                                         violations=violations,
                                         model_version=getattr(model, "model_type",
                                                               "patchtst-shell-v1"))
        except RunCancelled:
            raise
        except _DataNotReady as e:
            return self._forecast_result(task, pb.ANALYSIS_STATUS_DATA_NOT_READY, str(e))
        except UnsupportedTargetError as e:
            logger.info(f"[engine] 预测不支持：{e}")
            return self._forecast_result(task, pb.ANALYSIS_STATUS_NOT_IMPLEMENTED, str(e))
        except CoreDataUnavailable as e:
            logger.info(f"[engine] C 端不可用：{e}")
            return self._forecast_result(task, pb.ANALYSIS_STATUS_UPSTREAM_UNAVAILABLE, str(e))
        except Exception as e:
            logger.info(f"[engine] 预测链路异常：{e}")
            return self._forecast_result(task, pb.ANALYSIS_STATUS_FAILED, f"预测失败：{e}")

    # ================= 预测任务动态运行间隔（next_due）=================

    def forecast_due_epoch(self, project_id: str, task_id: str) -> int:
        """任务下一次预测的到期时间（epoch ms）。0 = 立即到期。

        新任务 / 未设（数据不足、失败轮）/ 异常任务 → 返回 0，调度器不门控。
        """
        with self._forecast_due_lock:
            return self._forecast_due.get(scoped_key(project_id, task_id), 0)

    def reset_forecast_due(self, project_id: str, task_id: str) -> None:
        """解除预测门控：模型需重训/版本变化 → 任务立即恢复可运行。

        调度器在 needs_training 为 True 时调用，保证重训完成立刻出新一轮预测，
        不等旧的动态间隔（否则新配置/新知识要等一个周期才生效）。
        """
        with self._forecast_due_lock:
            self._forecast_due.pop(scoped_key(project_id, task_id), None)

    def _record_forecast_due(self, project_id: str, task_id: str, now_ms: int,
                             horizon: int, step_ms: int) -> None:
        """成功预测后按「预测周期 × 百分比」排下一次运行。

        interval_ms = horizon × interval_percent × step_ms（step_ms 每步毫秒数，
        frequency = 1/step_ms，即「步数 × 百分比 ÷ 频率」）。只对真正产出预测值的
        轮设置未来到期；数据不足/不支持/失败轮不调此方法 → 任务保持立即到期，
        节流只对成功预测生效。
        """
        if horizon > 0 and step_ms and step_ms > 0:
            interval_ms = int(horizon * self._forecast_interval_percent * step_ms)
            with self._forecast_due_lock:
                self._forecast_due[scoped_key(project_id, task_id)] = now_ms + interval_ms

    # ================= 异常任务动态检测间隔（next_due）=================

    def anomaly_due_epoch(self, project_id: str, task_id: str) -> int:
        """任务下一次异常检测的到期时间（epoch ms）。0 = 立即到期。

        新任务 / 未设（数据不足、失败轮）/ 预测任务 → 返回 0，调度器不门控。
        """
        with self._anomaly_due_lock:
            return self._anomaly_due.get(scoped_key(project_id, task_id), 0)

    def reset_anomaly_due(self, project_id: str, task_id: str) -> None:
        """解除异常门控：模型需重训/版本变化 → 任务立即恢复可运行（同步清干净轮数与热标记）。"""
        with self._anomaly_due_lock:
            key = scoped_key(project_id, task_id)
            self._anomaly_due.pop(key, None)
            self._anomaly_clean_streak.pop(key, None)
            self._anomaly_hot.pop(key, None)

    def _record_anomaly_due(self, project_id: str, task_id: str, now_ms: int,
                            n_findings: int, step_ms: int, *,
                            max_advance: int | None = None, window_size: int | None = None,
                            remaining_ms: int | None = None) -> None:
        """按「检测窗口 × 百分比」排下一次异常检测（与预测同构）。

        interval_ms = window_size × recheck_fraction × step_ms（一次检测吃一个窗口）：
          - 无异常（n_findings==0）：正常节奏 = 等一整个新窗口；
          - 有异常：热节奏 = 等 5% 窗口（盯住事件）；连续 hot_confirm_clean_runs 轮
            无异常 → 回正常节奏（确认恢复，防"异常→干净→正常→又异常"抖动）；
          - step_ms = 实时窗口相邻时间戳差（frequency = 1/step_ms）。
        数据不足/窗口未推进/失败轮不调此方法 → 保持立即到期（默认周期重试）。
        """
        if not (step_ms and step_ms > 0):
            return
        key = scoped_key(project_id, task_id)
        if n_findings > 0:
            # 有异常 → 热节奏盯住；任务进入热状态（标记用于防抖确认）
            self._anomaly_hot[key] = True
            self._anomaly_clean_streak.pop(key, None)
            fraction = self._anomaly_recheck_fraction_hot
        elif self._anomaly_hot.get(key):
            # 热状态中连续干净 → 计数；达到确认轮数 → 回正常节奏（确认恢复防抖动）。
            # 从未热过的任务不走这里 → 直接正常节奏（不把"新任务首轮"当热后恢复）。
            streak = self._anomaly_clean_streak.get(key, 0) + 1
            self._anomaly_clean_streak[key] = streak
            if streak >= self._anomaly_hot_confirm_clean_runs:
                self._anomaly_hot.pop(key, None)
                self._anomaly_clean_streak.pop(key, None)
                fraction = self._anomaly_recheck_fraction_normal
            else:
                fraction = self._anomaly_recheck_fraction_hot
        else:
            fraction = self._anomaly_recheck_fraction_normal
        # 正常间隔不能超过一次能新评分的点数；热状态仍按原窗口比例调度。
        advance = (window_size or self._window_size) * fraction
        if max_advance is not None:
            advance = min(advance, max_advance)
        interval_ms = int(advance * step_ms)
        if remaining_ms is not None:
            interval_ms = min(interval_ms, remaining_ms)
        with self._anomaly_due_lock:
            self._anomaly_due[key] = now_ms + interval_ms

    # ================= PatchTST 预测模型复用 =================

    def _register_model_loader(self) -> None:
        """磁盘缓存加载：按存盘负载的 model_type 分发。

        catboost/constant → 各自 load_dict；无 model_type 的旧文件（legacy PatchTST）
        回退到 PatchTSTForecaster.load。
        """

        def loader(key: str, path):
            ckpt = torch.load(path, map_location="cpu")
            mtype = ckpt.get("model_type")
            if mtype == "dlinear":
                fc = DLinearForecaster(sequence_ids=[])
                fc.load(path)
                return fc
            if mtype == "catboost":
                fc = CatBoostForecaster(sequence_ids=ckpt["sequence_ids"],
                                        target_sequence_id=ckpt["target_sequence_id"])
                fc.load_dict(ckpt)
                return fc
            if mtype == "constant":
                fc = ConstantForecaster(sequence_ids=ckpt["sequence_ids"],
                                        target_sequence_id=ckpt.get("target_sequence_id"))
                fc.load_dict(ckpt)
                return fc
            if mtype == "historical-match":
                fc = HistoricalEventMatcher()
                fc.load_dict(ckpt)
                return fc
            if mtype == "gcad":
                fc = GcadAnomalyModel()
                fc.load_dict(ckpt)
                return fc
            if mtype == "mutual-coupling":
                fc = MutualCouplingModel()
                fc.load_dict(ckpt)
                return fc
            fc = PatchTSTForecaster(sequence_ids=[])
            fc.load(path)
            return fc

        self.store.set_loader(loader)

    def _min_train_points(self, task: pb.ForecastTaskConfig,
                          column_kinds: dict[str, str] | None = None) -> int:
        """任务可提高训练门槛。只有不使用连续预测器的离散任务可降低窗口要求。"""
        f = self.cfg.get("forecast_model", {})
        window = (_coerce_int(f.get("context_length"), 96)
                  + _coerce_int(f.get("prediction_length"), 72))
        if task.minimum_points <= 0:
            return window
        if column_kinds and column_kinds.get(task.target_sequence_ids[0]) == "discrete":
            if not task.feature_sequence_ids:
                return max(task.minimum_points, 1)
            if "continuous" not in column_kinds.values():
                return max(task.minimum_points, 2)
        return max(task.minimum_points, window)

    def _extend_context(self, project_id: str, window: AlignedWindow,
                        required: int, duration: int = 0) -> AlignedWindow:
        """只向连续的实时窗口前补足缺少的输入。时间网格或任一列不完整则继续等数据。"""
        times = window.timestamps_ms
        missing = required - len(times)
        if not times or missing <= 0:
            return window
        step = getattr(window, "_bucket_ms", 0) or (times[1] - times[0] if len(times) > 1 else 0)
        if step <= 0 or any(b - a != step for a, b in zip(times, times[1:])):
            return window
        first = times[0] - missing * step
        lower = times[-1] - duration + 1 if duration > 0 else -2**63
        if first < lower or first < -2**63:
            return window
        # 查询截止于第一个实时桶左端，不能把该桶中的观测再算一次。
        end = times[0] - getattr(window, "_bucket_offset_ms", 0)
        start = max(lower, end - missing * step, -2**63)
        check_active()
        prefix = self.core.get_history(window.sequence_ids, start_time_ms=start,
                                       end_time_ms=end, project_id=project_id)
        if (not isinstance(prefix, HistoricalDataChunk) or not prefix.is_last_chunk
                or prefix.sequence_ids != window.sequence_ids
                or len(prefix.timestamps_ms) != missing or len(prefix.values) != missing
                or any(len(row) != len(window.sequence_ids) for row in prefix.values)):
            return window
        expected = list(range(first, times[0], step))
        # 历史分桶时间为 TDengine 的 _wstart，实时桶时间已平移到末次采样的相位。
        if prefix._granularity_ms is not None:
            if prefix._granularity_ms != step or prefix.timestamps_ms != [t - t % step for t in expected]:
                return window
        elif prefix.timestamps_ms != expected:
            return window
        matrix = self._chunk_to_float_matrix(prefix)
        if matrix.shape != (missing, len(window.sequence_ids)) or not np.isfinite(matrix).all():
            return window
        return AlignedWindow(expected + times, window.sequence_ids, prefix.values + window.values)

    def _context_length(self, task: pb.ForecastTaskConfig) -> int:
        # ForecastTaskConfig 无 context_length（那是 AnomalyTaskConfig 的），用 getattr 兜底
        ctx = getattr(task, "context_length", None) or 0
        if ctx > 0:
            return ctx
        return _coerce_int(self.cfg.get("forecast_model", {}).get("context_length"), 96)

    def _model_key(self, task, name: str, ver: int, knowledge_version: str,
                   **settings) -> str:
        """只对训练输入和配置取摘要，保留原 @v 版本尾缀供清理和回滚使用。"""
        settings.update(
            preprocessing=_PREPROCESS_VERSION,
            max_train_points=_coerce_int(self.cfg.get("training", {}).get("max_train_points"), 0),
            knowledge_version=knowledge_version,
            data_types={s.sequence_id: s.data_type for s in task.semantic_context.sequences
                        if s.data_type},
        )
        data = json.dumps(settings, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(data.encode()).hexdigest()[:16]
        scope = model_scope(task.project_id, task.task_id)
        return f"{scope}:{name}:f{digest}@v{ver}{self._kv_part(knowledge_version)}"

    def _forecast_type(self, task) -> str:
        model = task.model_key.strip().lower()
        if model not in ("dlinear", "patchtst"):
            model = self.cfg.get("forecast_model", {}).get("type", "patchtst")
        return "dlinear" if model == "dlinear" else "patchtst"

    def _forecast_key(self, task, ver: int,
                      knowledge_version: str = "") -> str:
        model = self._forecast_type(task)
        # 目标类型在读历史后判定。有特征时还需考虑离散目标的 CatBoost 和内部 PatchTST。
        fields = ["context_length", "prediction_length", "epochs", "batch_size", "learning_rate"]
        if model == "dlinear":
            fields.extend(["kernel_size", "seed"])
        if model == "patchtst" or task.feature_sequence_ids:
            fields.extend(["patch_size", "patch_stride", "d_model", "n_heads", "num_layers"])
        if task.feature_sequence_ids:
            fields.append("catboost")
        config = self.cfg.get("forecast_model", {})
        params = {k: config[k] for k in fields if k in config}
        if model == "patchtst" or task.feature_sequence_ids:
            # 旧模型把分块长度传给了未生效的 patch_size，包括离散因变量的内部预测器。
            params["patch_length_mapping"] = 1
        return self._model_key(
            task, model, ver, knowledge_version,
            targets=list(task.target_sequence_ids), features=list(task.feature_sequence_ids),
            params=params)

    def _anomaly_key(self, task, method: str, ver: int,
                     knowledge_version: str = "") -> str:
        ids = list(task.sequence_ids)
        params = {}
        if method in ("CAUSAL_PATTERN", "MUTUAL_COUPLING"):
            params = dict(self.cfg.get("anomaly", {}).get("gcad") or {})
        if method == "MUTUAL_COUPLING":
            params.pop("corr_threshold", None)  # 与模型工厂一致
            params["pairs"] = self._extract_coupled_pairs(task, ids)
        elif method == "TREND_SHIFT":
            params["targets"] = self._trend_targets(task, ids)
            params["minimum_points"] = max(2, self._anomaly_min_points(task, method))
        elif method == "CAUSAL_PATTERN":
            target, sources = self._extract_roles(task, ids)
            params["target"] = target
            params["sources"] = sources
            params["relations"] = self._extract_relations_prior(task, target, ids)
            params["correlations"] = self._correlation_relations(task, target, sources)
        elif method == "HISTORICAL_MATCH":
            # 已确认事件在每轮检测前增量刷新，不计入训练配置。
            params = self.cfg.get("historical_match", {})
        span = task.history_range
        return self._model_key(
            task, method, ver, knowledge_version, ids=ids, params=params,
            history=(span.start_time_ms, span.end_time_ms) if task.HasField("history_range") else None)

    @staticmethod
    def _kv_part(knowledge_version: str) -> str:
        """语义知识版本进 key 的安全片段。空 → 不附加可读后缀；
        非空 → `:k<版本>`。知识版本可能是 "2026-08-11-v3" 之类，只留安全字符防
        污染文件名（ModelStore 用 key 落盘）。"""
        kv = (knowledge_version or "").strip()
        if not kv:
            return ""
        safe = re.sub(r"[^A-Za-z0-9_.-]", "_", kv)[:32]
        return f":k{safe}"

    @staticmethod
    def _knowledge_version(task) -> str:
        """任务语义上下文的 knowledge_version（S 更新语义知识后递增 → 触发重训）。"""
        return getattr(task.semantic_context, "knowledge_version", "") or ""

    def _get_or_train_forecaster(
            self, task: pb.ForecastTaskConfig, all_ids: list[str],
            scales: dict[str, SequenceDataScale],
            config_version: int = 0
    ) -> (PatchTSTForecaster | DLinearForecaster | CatBoostForecaster
          | ConstantForecaster):
        """缓存命中返回模型；未命中训练预测模型并存入 store。

        训练配置或任务版本变化时使用新 key，
        天然免疫「旧版本在飞训练覆盖新版本 key」的竞态。同 key 并发到达时
        拿 per-task 锁 double-check，只训一次。
        """
        key = self._forecast_key(task, config_version,
                                 self._knowledge_version(task))
        model = self.store.get(key)
        if model is not None:
            logger.info(f"[engine] ②命中预测模型缓存 task_id={key}，跳过训练")
            return model

        # 未命中：拿 per-task 锁，再确认一次（防并发重复训练，训练在锁内串行）。
        # 锁带超时：持锁线程卡死时，等待方限时放弃本轮、下 tick 重试，不无限阻塞。
        lock = self._train_lock(key)
        if not lock.acquire(timeout=self._train_lock_timeout):
            logger.warning("[engine] 训练锁超时（>%.1fs），放弃本轮 %s，下 tick 重试",
                           self._train_lock_timeout, key)
            raise RuntimeError(f"训练锁超时：{key}")
        try:
            model = self.store.get(key)
            if model is not None:
                logger.info(f"[engine] ②等待后命中缓存 task_id={key}，跳过训练")
                return model

            # 拉多元历史训练：与异常检测同口径，直接取「最近 max_train_points 点」。
            # 不再用 train_ratio 按时间切「前 80%」——数据时间分布可能极不均匀
            # （历史分块 + 多年空档），按时间比例切会落到空档里拿到 0 行。
            chunk = self._training_chunk(task.project_id, all_ids, scales)

            # 数据推断路由（#6）：先看原始取值类型再转 float——chunk.values 保留
            # C 端原始 Python 类型（int/bool/float/string），缺失=NaN，类型不丢。
            col_kinds = self._infer_column_kinds(chunk)
            offender = next((s for s, k in col_kinds.items() if k == "string"), None)
            if offender is not None:
                raise UnsupportedTargetError(
                    f"序列 {offender} 为标签类离散（字符串），暂不支持预测")
            target = task.target_sequence_ids[0]
            target_kind = col_kinds.get(target, "continuous")
            raw = np.asarray(chunk.values, dtype=np.float32)
            # 首列是目标。离散因变量的门槛只统计有真实标签的行，不能用其它行补足特征点数。
            samples = raw
            if target_kind == "discrete" and task.feature_sequence_ids:
                samples = raw[np.isfinite(raw[:, 0])]
            self._require_training_points(samples, all_ids, self._min_train_points(task, col_kinds))
            history = self._model_input(raw, all_ids, len(chunk.timestamps_ms))
            logger.info("[engine] ②训练预测模型：%d 行 × %d 列，目标 %s=%s",
                        len(history), len(all_ids), target, target_kind)

            f = self.cfg.get("forecast_model", {})
            model_type = self._forecast_type(task)
            if target_kind == "discrete" and not task.feature_sequence_ids:
                # 自变量类离散（[54]）：无特征 → 保持当前值（预测 = 窗口末值，
                # 用户 08-13 确认不做计划值查询接口，直接用过去值）。
                fc = ConstantForecaster(sequence_ids=all_ids,
                                        target_sequence_id=target)
            elif target_kind == "discrete":
                # 因变量类离散（[56]）：有特征 → CatBoost 条件期望
                if not any(np.ptp(col[np.isfinite(col)]) for col in samples[:, 1:].T):
                    raise _DataNotReady("离散预测的训练特征尚无变化")
                if not f.get("catboost", {}).get("allow_const_label") and not np.ptp(samples[:, 0]):
                    raise _DataNotReady("离散预测的训练目标尚无变化")
                # 特征保留完整时间轴和原有缺口填充，恢复目标缺失位置供监督训练过滤。
                history[:, 0] = raw[:, 0]
                fc = CatBoostForecaster(
                    sequence_ids=all_ids, target_sequence_id=target,
                    column_kinds=col_kinds,
                    context_length=_coerce_int(f.get("context_length"), 96),
                    prediction_length=_coerce_int(f.get("prediction_length"), 72),
                    patch_size=_coerce_int(f.get("patch_size"), 16),
                    patch_stride=_coerce_int(f.get("patch_stride"), 8),
                    d_model=_coerce_int(f.get("d_model"), 64),
                    n_heads=_coerce_int(f.get("n_heads"), 4),
                    num_layers=_coerce_int(f.get("num_layers"), 2),
                    epochs=_coerce_int(f.get("epochs"), 20),
                    batch_size=_coerce_int(f.get("batch_size"), 64),
                    learning_rate=_coerce_float(f.get("learning_rate"), 1e-3),
                    catboost_params=dict(f.get("catboost", {})),
                )
            elif model_type == "dlinear":
                # 合同验收方法（DLinear @ PSM 72 步 m1440 达标）：逐通道线性族，
                # 同种子完全可复现（seed 固定模型初始化与训练洗牌）。
                fc = DLinearForecaster(
                    sequence_ids=all_ids,
                    context_length=_coerce_int(f.get("context_length"), 96),
                    prediction_length=_coerce_int(f.get("prediction_length"), 72),
                    kernel_size=_coerce_int(f.get("kernel_size"), 25),
                    epochs=_coerce_int(f.get("epochs"), 20),
                    batch_size=_coerce_int(f.get("batch_size"), 64),
                    learning_rate=_coerce_float(f.get("learning_rate"), 1e-3),
                    seed=_coerce_int(f.get("seed"), 0),
                )
            else:
                fc = PatchTSTForecaster(
                    sequence_ids=all_ids,
                    context_length=_coerce_int(f.get("context_length"), 96),
                    prediction_length=_coerce_int(f.get("prediction_length"), 72),
                    patch_size=_coerce_int(f.get("patch_size"), 16),
                    patch_stride=_coerce_int(f.get("patch_stride"), 8),
                    d_model=_coerce_int(f.get("d_model"), 64),
                    n_heads=_coerce_int(f.get("n_heads"), 4),
                    num_layers=_coerce_int(f.get("num_layers"), 2),
                    epochs=_coerce_int(f.get("epochs"), 20),
                    batch_size=_coerce_int(f.get("batch_size"), 64),
                    learning_rate=_coerce_float(f.get("learning_rate"), 1e-3),
                )
            check_active()
            fc.fit(history)
            check_active()
            self.store.save(key, fc)
            return fc
        finally:
            lock.release()

    def _train_lock(self, key: str) -> threading.Lock:
        """取 key 对应的训练锁（惰性创建）。"""
        with self._train_locks_lock:
            lock = self._train_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._train_locks[key] = lock
            return lock

    def invalidate_task(self, project_id: str, task_id: str,
                        keep_version: int | None = None) -> None:
        """清理任务旧版本模型（保留最近 2 版，见 ModelStore.invalidate_task）。

        keep_version=None 全删（任务删除）。顺带 prune _train_locks，
        防其随版本数缓慢增长。模型、评分进度和训练锁使用相同的任务归属判断。
        """
        self.store.invalidate_task(project_id, task_id, keep_version)
        self._delivery.clear(scoped_key(project_id, task_id))
        with self._anomaly_due_lock:
            for key in list(self._anomaly_watermarks):
                if _belongs_to_scoped(key, project_id, task_id):
                    self._anomaly_watermarks.pop(key)
        self.reset_anomaly_due(project_id, task_id)
        self.reset_forecast_due(project_id, task_id)
        with self._train_locks_lock:
            stale = [k for k in self._train_locks if _belongs_to_scoped(k, project_id, task_id)]
            for k in stale:
                self._train_locks.pop(k, None)

    # ================= 异常链路 =================

    def run_anomaly(self, task: pb.AnomalyTaskConfig,
                    config_version: int = 0) -> pb.AnomalyResult:
        now = int(time.time() * 1000)
        t0 = time.perf_counter()   # 本轮总耗时起点（联调看每轮吞吐）
        findings = []   # 收集异常（模型检测）

        # 检测类型显式化：methods 决定检什么（异常约束检查已迁 C，P 只做模型方法）。
        # 与 needs_training 同一过滤（KNOWN_METHODS）：保证「needs_training=False →
        # 一定不会走到数据门槛」，纯未知方法/只约束任务永不进训练队列也不查数据规模。
        methods = list(task.methods) or DEFAULT_METHODS
        model_methods = self._model_methods(task)
        if not model_methods or not task.sequence_ids:
            only_constraints = set(methods) == {"CONSTRAINT_CHECK"}
            return pb.AnomalyResult(
                task_id=task.task_id, run_id=f"run-{now}", generated_at_ms=now,
                status=(pb.ANALYSIS_STATUS_SUCCESS if only_constraints
                        else pb.ANALYSIS_STATUS_INVALID_REQUEST),
                message=("约束检查由 Core 执行，本轮未运行模型" if only_constraints
                         else "未指定有效的检测方法或序列"))
        logger.info("[engine] 任务 %s 检测类型：methods=%s → 模型=%s",
                    task.task_id, methods, model_methods)
        key = scoped_key(task.project_id, task.task_id)
        kv = self._knowledge_version(task)
        delivery_started = False

        def deliver(events=(), commit_progress=None):
            nonlocal delivery_started
            if delivery_started:
                return ""
            delivery_started = True
            note = self._delivery.deliver(key, (config_version, kv), self.sender,
                                          self._event_write_cap(), events, commit_progress)
            if note:
                self._log_event_stats()
            return note

        try:
            # ① 数据门槛（按方法）：各方法有各自的训练数据门槛（config 可调）。
            #    未就绪的方法：数据够 → 本轮训练+检测；不够 → 推迟（不训练不检测），
            #    等数据增长后自动开始。已就绪的方法不再拉训练数据。
            #    本轮一个方法都跑不了 → DATA_NOT_READY；能跑一部分 → SUCCESS + 推迟说明。
            #    查 C 数据规模失败 → 走外层 except 报 FAILED（与预测链路一致）。
            training_matrix = None
            detected = []
            run_methods: list[str] = []
            deferred: list[str] = []
            ws = task.context_length if task.context_length > 0 else self._window_size
            report = _DetectionRound(ws)
            if model_methods:
                all_ids = list(task.sequence_ids)
                scales = None
                if "TREND_SHIFT" in model_methods and len(all_ids) > 1:
                    overview = self.core.get_sequence_data_scale(all_ids, project_id=task.project_id)
                    if isinstance(overview, list):
                        scales = {s.sequence_id: s for s in overview}
                        report.trend_groups = self._trend_groups(task, all_ids, scales)
                if any(not self.store.is_ready(
                        self._anomaly_key(task, m, config_version, kv))
                        for m in model_methods):
                    if task.HasField("history_range") and not (
                            report.trend_groups and model_methods == ["TREND_SHIFT"]):
                        training_matrix = self._get_history_matrix(
                            task.project_id, all_ids, task.history_range)
                        counts = dict(zip(all_ids, np.isfinite(training_matrix).sum(axis=0)))
                    else:
                        if scales is None:
                            scales = {s.sequence_id: s for s in self.core.get_sequence_data_scale(
                                all_ids, project_id=task.project_id)}
                        counts = {sid: scales[sid].point_count if sid in scales else 0 for sid in all_ids}
                    for m in model_methods:
                        if self.store.is_ready(
                                self._anomaly_key(task, m, config_version, kv)):
                            run_methods.append(m)        # 已就绪：只检测，不卡门槛
                            continue
                        if m == "HISTORICAL_MATCH":
                            # 语义事件异常双门槛：点数（默认 0 不卡）+ 确认事件数
                            # （技术方案 [43]：事件库达到一定规模才能启用）。
                            reasons = self._historical_match_gate_reasons(
                                task, counts, all_ids)
                            if reasons:
                                deferred.extend(reasons)
                            else:
                                run_methods.append(m)
                            continue
                        need = self._anomaly_min_points(task, m)
                        if m == "TREND_SHIFT":
                            # 趋势基线相互独立，具体到每个目标的门槛在取到历史后再查。
                            targets = [all_ids[i] for i in self._trend_targets(task, all_ids)]
                            # 多变量历史的粗粒度点数不能用于拒绝高频目标，分组取数后再逐列检查。
                            enough = any(counts[sid] >= need for sid in targets) or bool(
                                report.trend_groups and training_matrix is not None)
                        else:
                            targets = all_ids
                            enough = all(counts[sid] >= need for sid in targets)
                        if enough:
                            run_methods.append(m)
                        else:
                            missing = [f"{sid}={counts[sid]}" for sid in targets
                                       if counts[sid] < need]
                            deferred.append(f"{m}（{'，'.join(missing)} 需要 {need}）")
                else:
                    run_methods = list(model_methods)

                if not run_methods:
                    raise _DataNotReady(f"数据不足：{'；'.join(deferred)}（暂不训练不检测）")

                # ② 模型检测（模式偏离异常；无模型方法则跳过）。
                #    以实时窗口为准，首次评分可能需要更早的上下文。
                detected, step_ms = self._run_anomaly_models(
                    task, run_methods, config_version, training_matrix=training_matrix,
                    report=report)
                # warningRule 可填自由文本，仅明确的等级名用于分级。
                severity = self._resolve_severity(task.warning_rule, pb.SEVERITY_HIGH)
                level = pb.Severity.Name(severity).removeprefix("SEVERITY_")
                for f in detected:
                    # 模型列序与请求序列顺序一致。自连接边只保留一个测点。
                    related = list(dict.fromkeys(task.sequence_ids[i]
                                                 for i in f.get("related_indices", ())))
                    if not related and len(task.sequence_ids) == 1:
                        related = list(task.sequence_ids)
                    finding = pb.AnomalyFinding(
                        anomaly_type=f["anomaly_type"],
                        severity=level,
                        related_sequence_ids=related,
                        description=f["description"])
                    if f.get("score") is not None:
                        finding.score = f["score"]
                    if f.get("time") is not None:
                        finding.detected_time_ms = f["time"]
                    findings.append(finding)

            # ③ 各事件保留原始时间、窗口及依据。入队与评分进度一次提交，
            #    补发不重复评分，也不占用新一轮 findings。
            events = []
            sequences = list(task.sequence_ids)
            for i, f in enumerate(findings):
                if detected[i].get("repeat_match"):
                    continue
                ts = detected[i].get("time", now)
                if ts <= 0:  # Service 只接收正的 epoch 毫秒，保留相对时间回放的兜底。
                    ts = now
                events.append(dict(
                    task_id=task.task_id,
                    project_id=task.project_id,
                    event_type=pb.ANOMALY_EVENT_TYPE_ANOMALY,
                    event_time_ms=ts,
                    detection_window=detected[i].get("detection_window"),
                    trigger_basis=f"{f.anomaly_type} {f.description}".strip(),
                    sequence_ids=list(f.related_sequence_ids) or sequences,
                    values=[f.score] if f.score is not None else [],
                    severity=severity,
                    source=pb.ANOMALY_SOURCE_MODEL_ANOMALY_DETECTION,
                ))
            write_note = deliver(events, lambda: self._commit_progress(report))
            if not report.failures and not is_manual():
                publish(lambda: self._record_anomaly_due(
                    task.project_id, task.task_id, now, len(findings), step_ms,
                    max_advance=report.max_advance, window_size=ws,
                    remaining_ms=report.remaining_ms if not task.run_interval_seconds else None))

            note = (f"；推迟：{'；'.join(deferred)}（数据不足，待增长后自动开始）"
                    if deferred else "")
            if report.pending:
                note += "；本轮未评分：" + "；".join(report.pending)
            if report.failures:
                note += "；检测异常：" + "；".join(report.failures)
            round_ms = (time.perf_counter() - t0) * 1e3
            logger.info("[engine] 异常任务 %s 完成：总 %.1fms，检出 %d 条%s",
                        task.task_id, round_ms, len(findings), write_note)
            summary = "异常检测未完整执行" if report.failures else "异常检测完成"
            return pb.AnomalyResult(
                task_id=task.task_id, run_id=f"run-{now}",
                generated_at_ms=now, status=(pb.ANALYSIS_STATUS_FAILED if report.failures
                                             else pb.ANALYSIS_STATUS_SUCCESS),
                message=f"{summary}，发现 {len(findings)} 条{note}{write_note}",
                findings=findings, model_version="shell-v1")
        except _DataNotReady as e:
            return pb.AnomalyResult(
                task_id=task.task_id, run_id=f"run-{now}", generated_at_ms=now,
                status=pb.ANALYSIS_STATUS_DATA_NOT_READY, message=str(e) + deliver())
        except _SlideNotAdvanced as e:
            # 只等待尚未推进的部分。手动触发和固定周期均不改动态到期时间。
            if e.remaining_ms > 0 and not is_manual() and not task.run_interval_seconds:
                def defer():
                    with self._anomaly_due_lock:
                        self._anomaly_due[key] = now + e.remaining_ms
                publish(defer)
            logger.info("[engine] 任务 %s %s（本轮跳过）", task.task_id, e)
            return pb.AnomalyResult(
                task_id=task.task_id, run_id=f"run-{now}",
                generated_at_ms=now, status=pb.ANALYSIS_STATUS_SUCCESS,
                message=f"窗口未推进，本轮跳过（{e}）" + deliver(),
                findings=[], model_version="")
        except CoreDataUnavailable as e:
            logger.info(f"[engine] C 端不可用：{e}")
            return pb.AnomalyResult(
                task_id=task.task_id, run_id=f"run-{now}",
                generated_at_ms=now, status=pb.ANALYSIS_STATUS_UPSTREAM_UNAVAILABLE,
                message=str(e) + deliver(), findings=[], model_version="")
        except RunCancelled:
            raise
        except Exception as e:
            logger.info(f"[engine] 异常链路异常：{e}")
            # 这里只补发既有事件，不提交评分进度。deliver 统一限制每轮发送次数和总量。
            try:
                write_note = deliver()
            except RunCancelled:
                raise
            except Exception:
                logger.exception("[engine] 任务 %s 待发事件补发失败", key)
                write_note = "；待发事件补发失败"
            return pb.AnomalyResult(
                task_id=task.task_id, run_id=f"run-{now}",
                generated_at_ms=now, status=pb.ANALYSIS_STATUS_FAILED,
                message=f"异常检测失败：{e}{write_note}", findings=[], model_version="")

    def has_pending_anomaly_events(self, project_id: str, task_id: str) -> bool:
        return self._delivery.has_pending(scoped_key(project_id, task_id))

    def needs_training(self, task: pb.AnomalyTaskConfig | pb.ForecastTaskConfig,
                       kind: TaskKind, config_version: int = 0) -> bool:
        """任务模型（按当前版本）是否未就绪——决定进训练队列还是推理队列。

        调度器 producer 每 tick 调一次。判定与 _get_or_train_forecaster /
        _run_anomaly_models 内部一致（KNOWN_METHODS 过滤未知方法，
        只含未知方法/只约束的任务永不进训练队列）。
        """
        kv = self._knowledge_version(task)
        if kind == TaskKind.FORECAST:
            return not self.store.is_ready(
                self._forecast_key(task, config_version, kv))
        for method in self._model_methods(task):
            key = self._anomaly_key(task, method, config_version, kv)
            if not self.store.is_ready(key):
                return True
            # 趋势基线只驻留内存。部分目标训练完成时，其余目标仍需等待训练。
            if method == "TREND_SHIFT" and not getattr(self.store.get(key), "fitted", False):
                return True
        return False

    def _model_methods(self, task: pb.AnomalyTaskConfig) -> list[str]:
        """训练队列和执行使用同一方法列表。全部为协变量时不启动趋势检测。"""
        methods = dict.fromkeys(task.methods or DEFAULT_METHODS)
        return [m for m in methods if m in KNOWN_METHODS
                and (m != "TREND_SHIFT" or self._trend_targets(task, list(task.sequence_ids)))]

    def _anomaly_min_points(self, task: pb.AnomalyTaskConfig, method: str) -> int:
        """异常模型训练最少点数（按方法）。

        优先级：任务显式 minimum_points > 方法级门槛（config.anomaly.minimum_points_by_method）
        > 全局默认（config.anomaly.minimum_points）。各方法数据需求不同（HISTORICAL_MATCH
        索引式、不依赖历史训练数据 → 0），统一放 config 可调，不需要改代码。
        """
        if task.minimum_points and task.minimum_points > 0:
            return task.minimum_points
        by_method = self.cfg.get("anomaly", {}).get("minimum_points_by_method", {})
        return _coerce_int(by_method.get(
            method, self.cfg.get("anomaly", {}).get("minimum_points", 100)), 100)

    def _anomaly_min_confirmed_events(self, task: pb.AnomalyTaskConfig) -> int:
        """HISTORICAL_MATCH（语义事件异常）启用门槛：已确认历史事件条数。

        技术方案 [43]：语义事件异常只有在知识库已确认异常事件达到一定规模后才能
        启用。默认 1 = 至少 1 条确认事件；生产按事件库积累情况调 config。
        任务没有"事件数"字段（minimum_points 是点数门槛），只走 config。
        """
        return _coerce_int(self.cfg.get("anomaly", {}).get("minimum_confirmed_events"), 1)

    def _event_write_cap(self) -> int:
        """每任务每轮新发与补发共用的上限。"""
        return _coerce_int(self.cfg.get("anomaly", {}).get("max_events_per_run"), 50)

    def _log_event_stats(self) -> None:
        """打印累计写事件计数。"""
        s = self._event_stats
        logger.info("[engine] 写事件累计：异常成功 %d/失败 %d/延后 %d/溢出 %d/版本清理 %d；"
                    "预警成功 %d/失败 %d",
                    s["anomaly_ok"], s["anomaly_fail"], s["anomaly_cap"],
                    s["anomaly_dropped"], s["anomaly_discarded"],
                    s["forecast_ok"], s["forecast_fail"])

    def _historical_match_gate_reasons(self, task: pb.AnomalyTaskConfig,
                                       counts: dict[str, int],
                                       all_ids: list[str]) -> list[str]:
        """HISTORICAL_MATCH 双门槛（返回失败原因列表，空 = 都过）。

        - 点数：复用 _anomaly_min_points（config 里 HISTORICAL_MATCH: 0 → 默认不卡）；
        - 确认事件数：_anomaly_min_confirmed_events（语义事件异常依赖事件库规模）。
        """
        reasons: list[str] = []
        need = self._anomaly_min_points(task, "HISTORICAL_MATCH")
        if not all(counts[sid] >= need for sid in all_ids):
            missing = [f"{sid}={counts[sid]}" for sid in all_ids if counts[sid] < need]
            reasons.append(f"HISTORICAL_MATCH（{'，'.join(missing)} 需要 {need}）")
        need_ev = self._anomaly_min_confirmed_events(task)
        have_ev = len(self._confirmed_historical_events(task))
        if have_ev < need_ev:
            reasons.append(
                f"HISTORICAL_MATCH（确认事件 {have_ev} 条，需要 {need_ev} 条）")
        return reasons

    def _run_anomaly_models(self, task: pb.AnomalyTaskConfig,
                            model_methods: list[str],
                            config_version: int = 0, *,
                            training_matrix: np.ndarray | None = None,
                            report: _DetectionRound | None = None) -> tuple[list[dict], int]:
        """按检测类型复用/训练异常模型，检测模式偏离。

        返回 (findings, step_ms)。动态调度用的 step_ms 由实时窗口的采样间隔
        估计，点数不足时沿用上一轮，无法估计时取 0（立即到期）。

        各方法按训练配置和版本复用已训模型。未知方法名 → logger.warning 跳过；
        仅当存在未训方法时才拉历史数据。

        多自变量→单因变量场景：
          - 因变量/自变量由 semantic_context.sequences 的 role（TARGET/FEATURE）确定；
          - 相关性先验：调 C computeBasicStatistics 拿 {序列ID: 系数}，
            转成列索引后传给 GCAD 筛选自变量；拿不到先验就降级为不用。
        """
        seq_ids = list(task.sequence_ids)
        if not seq_ids or not model_methods:
            return [], 0
        findings = []

        # ① 语义上下文 → 因变量/自变量（列索引）、相关性先验、互耦对
        target_id, source_ids = self._extract_roles(task, seq_ids)
        target_index = seq_ids.index(target_id) if target_id in seq_ids else None
        source_indices = [seq_ids.index(sid) for sid in source_ids if sid in seq_ids]
        # 语义关系图先验（技术方案 [42]）：source→target 关联指向因变量的列当 GCAD 候选
        relations_prior = self._extract_relations_prior(task, target_id, seq_ids) \
            if target_id else {}
        coupled_pairs = self._extract_coupled_pairs(task, seq_ids)

        # ② 方法 → 模型：缓存命中直接复用；未命中才建模型待训
        ws = task.context_length if task.context_length > 0 else self._window_size
        standalone = report is None
        report = report or _DetectionRound(ws)
        kv = self._knowledge_version(task)
        ready: dict[str, object] = {}
        to_train: list[str] = []
        for method in model_methods:
            key = self._anomaly_key(task, method, config_version, kv)
            model = self.store.get(key)
            if model is not None:
                ready[method] = model
                if method == "TREND_SHIFT" and not model.fitted:
                    # 只缺部分基线时，先查概览。测点仍不足时不反复拉取整段历史。
                    if training_matrix is None and not task.HasField("history_range"):
                        waiting = [seq_ids[b.target_index] for b in model.models if not b.fitted]
                        need = max(2, self._anomaly_min_points(task, method))
                        scales = self.core.get_sequence_data_scale(waiting, project_id=task.project_id)
                        if not any(s.point_count >= need for s in scales if s.sequence_id in waiting):
                            report.pending.append(f"TREND_SHIFT（{'，'.join(waiting)} 需要 {need} 点）")
                            continue
                    to_train.append(method)
                continue
            # 仅模式偏离模型的首次训练使用 Core 相关性先验，纯推理无需重复查询。
            corr_prior = None
            if method == "CAUSAL_PATTERN" and target_id and source_ids:
                check_active()
                try:
                    corr_prior = self._get_correlation_prior(
                        task, target_id, source_ids, seq_ids)
                except RunCancelled:
                    raise
                except Exception as e:
                    logger.info("[engine] 获取相关性先验失败，降级为不用先验：%s", e)
            model = build_anomaly_model(
                method,
                target_index=target_index,
                target_indices=self._trend_targets(task, seq_ids) if method == "TREND_SHIFT" else None,
                source_indices=source_indices,
                correlation_prior=corr_prior,
                relations_prior=relations_prior,
                coupled_pairs=coupled_pairs,
                sequence_ids=seq_ids,
                # 深度 GCAD 超参（CAUSAL_PATTERN/MUTUAL_COUPLING 用；其他方法忽略）
                gcad=self.cfg.get("anomaly", {}).get("gcad", {}),
                # 历史语义匹配超参（其他方法忽略这些 kwargs）；命中阈值可调低误报
                min_deviation_z=self.cfg.get("historical_match", {}).get(
                    "min_deviation_z", 2.0),
                top_k=self.cfg.get("historical_match", {}).get("top_k", 3),
            )
            if model is None:
                logger.warning("[engine] 未知检测方法 %s，跳过", method)
                continue
            ready[method] = model
            to_train.append(method)

        # 历史语义匹配：每次检测前把当前确认事件并进索引（幂等增量）。
        # 新模型（空索引）和已缓存模型都刷新——S 每次同步的事件 ID 都会生效，
        # 索引始终反映最新事件库，不只停留在首训那一刻。
        for model in ready.values():
            if isinstance(model, HistoricalEventMatcher):
                model.load_confirmed_events(self._confirmed_historical_events(task))

        if not ready:
            return [], 0

        # ③ 拉数据：训练用历史矩阵；检测用实时窗口对齐矩阵（统一 [时间×序列]）。
        #    训练点不足会推迟相应方法，Core 查询错误则交给 run_anomaly 处理。
        if to_train:
            span = task.history_range if task.HasField("history_range") else None
            if training_matrix is None and not (report.trend_groups and to_train == ["TREND_SHIFT"]):
                training_matrix = self._get_history_matrix(
                    task.project_id, seq_ids, span)
            if "TREND_SHIFT" in to_train:
                to_train.remove("TREND_SHIFT")
                trend = ready["TREND_SHIFT"]
                if report.trend_groups:
                    columns = {}
                    for period, group in report.trend_groups.items():
                        if period is None:
                            # 该组尚无可估计周期的观测，Core 无法确定历史范围。
                            columns.update((col, np.empty((0, 1))) for col in group)
                            continue
                        check_active()
                        data = self._get_history_matrix(task.project_id, [seq_ids[i] for i in group], span)
                        columns.update((col, data[:, j:j + 1]) for j, col in enumerate(group))
                else:
                    columns = {i: training_matrix[:, i:i + 1] for i in self._trend_targets(task, seq_ids)}
                trained = self._fit_trend_targets(trend, columns, task, report)
                if trained is None:
                    ready.pop("TREND_SHIFT")
                elif trained is not trend:
                    ready["TREND_SHIFT"] = trained
                    self.store.save(self._anomaly_key(task, "TREND_SHIFT", config_version, kv), trained)
            # 概览点数在截断、分桶后可能减少。逐方法复查，保留其它可用模型。
            for method in to_train:
                try:
                    self._require_training_points(
                        training_matrix, seq_ids, self._anomaly_min_points(task, method))
                except _DataNotReady as e:
                    report.pending.append(f"{method}（{e}）")
                    ready.pop(method)
            if not ready:
                if report.failures:
                    raise RuntimeError("；".join(report.failures + report.pending))
                raise _DataNotReady("；".join(report.pending))
            if any(method in ready for method in to_train):
                history = self._model_input(training_matrix, seq_ids, len(training_matrix))
        # 联合检测仍用公共时间轴，独立趋势目标按各自采样间隔取数。
        trend_windows = {}
        if "TREND_SHIFT" in ready and report.trend_groups:
            trend = ready["TREND_SHIFT"]
            fitted = {b.target_index for b in getattr(trend, "models", [trend]) if b.fitted}
            for period, group in report.trend_groups.items():
                if fitted.isdisjoint(group):
                    continue
                ids = [seq_ids[i] for i in group]
                if period is None:
                    part, step = AlignedWindow([], ids, []), 0
                else:
                    part, step = self._live_window(task.project_id, ids)
                for j, col in enumerate(group):
                    trend_windows[col] = (part._with_prefix or part, j, step)
        window, step_ms = None, 0
        if not trend_windows or len(ready) > 1:
            window, step_ms = self._live_window(task.project_id, seq_ids)

        # ④ 逐模型训练/检测：单模型异常不影响其他模型
        completed = 0
        detectors = []
        for method, model in ready.items():
            key = self._anomaly_key(task, method, config_version, kv)
            if method == "TREND_SHIFT":
                for branch in getattr(model, "models", [model]):
                    if branch.fitted:
                        col = branch.target_index
                        detectors.append((method, f"{key}#{col}", branch, col))
            else:
                detectors.append((method, key, model, None))
        trend_start = None
        trend_hits = []
        stalled_step = None
        for method, key, model, col in detectors:
            check_active()
            previous = self._anomaly_watermarks.get(key)
            incremental = hasattr(type(model), "score_bounds")
            method_step = step_ms
            current = window
            full = window
            if col is not None:
                if trend_start is None:
                    trend_start = len(findings)
                if col in trend_windows:
                    full, local, method_step = trend_windows[col]
                else:
                    full, local = window._with_prefix or window, col
                current = (full._trend_column(local, ws, previous.latest if previous else None)
                           if full.timestamps_ms else full)
            times = current.timestamps_ms
            if not times:
                report.pending.append(f"{method}（无有效实时数据：{'，'.join(current.sequence_ids)}）")
                if col is not None:
                    report.max_advance = 1
                continue
            if previous:
                advance = times[-1] - previous.latest
                if advance < task.slide_step_ms or (incremental and advance <= 0):
                    if task.slide_step_ms > 0:
                        wait = task.slide_step_ms - max(0, advance)
                        report.remaining_ms = min(report.remaining_ms or wait, wait)
                    elif col in trend_windows and previous.step_ms:
                        stalled_step = min(stalled_step or previous.step_ms, previous.step_ms)
                    continue
                if len(times) < 3:
                    # 两个新点与上轮水位形成两个相同间隔，才足以确认采样周期变化。
                    confirmed = len(times) == 2 and times[0] - previous.latest == method_step
                    if not confirmed:
                        method_step = previous.step_ms or method_step or advance
            try:
                if method in to_train:
                    model.fit(history)
                    check_active()
                if not getattr(model, "fitted", True):
                    raise _DataNotReady("模型尚未完成训练")
                if method in to_train:
                    self.store.save(key, model)
                detected, progress = self._detect_window(
                    model, method, current, ws, previous if incremental else None, report, method_step,
                    task.project_id)
                # 低频设备的热窗口可能短于可评分步数。给调度抖动留一个桶，
                # 以裁剪增量前的实际窗口为准，避免下一轮到期时新点已被淘汰。
                available = len(full.timestamps_ms)
                if incremental and available < ws and (getattr(full, "_bucket_ms", 0) or progress.backfilled):
                    report.max_advance = min(report.max_advance, max(1, available - 1))
                if detected is None:  # 断档后的连续新段尚短，保留有效历史等待后续数据
                    report.progress[key] = progress
                    continue
                if method == "HISTORICAL_MATCH":
                    for hit in detected:
                        event_id = hit.get("matched_event_id")
                        if event_id:
                            span = hit["detection_window"]
                            match = (event_id, hit["time"], span.start_time_ms, span.end_time_ms)
                            if previous and match in previous.matches:
                                hit["repeat_match"] = True  # 保留查询结果，避免重复入队
                            progress.matches.add(match)
                # 成功的方法先暂存进度，生成待发事件后一起提交，避免中途取消造成漏报。
                report.progress[key] = progress
                completed += 1
                if col is not None:
                    # 单列模型的局部列号为 0，恢复为原始任务中的测点位置。
                    for hit in detected:
                        hit["related_indices"] = (col,)
                    trend_hits.extend(detected)
                else:
                    findings.extend(detected)
            except RunCancelled:
                raise
            except _DataNotReady as e:
                if col is not None:
                    # 已有基线的目标迟到时，下一采样周期复查，不能等整个窗口。
                    report.max_advance = 1
                report.pending.append(f"{method}（{e}）")
            except CoreDataUnavailable as e:
                if len(detectors) == 1:
                    raise
                report.failures.append(f"{method}（上游数据不可用：{e}）")
            except Exception as e:
                logger.exception("[engine] 模型 %s 检测异常", method)
                report.failures.append(f"{method}（{type(e).__name__}）")
        if trend_hits:
            findings[trend_start:trend_start] = sorted(trend_hits, key=lambda f: f["time"])
        if not completed:
            if report.progress:
                # 本轮只有等待补齐的历史片段，无已评分点和新事件。
                publish(lambda: self._commit_progress(report))
            if report.failures:
                raise RuntimeError("；".join(report.failures + report.pending))
            if report.pending:
                raise _DataNotReady("；".join(report.pending))
            raise _SlideNotAdvanced(task.slide_step_ms, report.remaining_ms or 0)
        if standalone:
            publish(lambda: self._commit_progress(report))
        step = min((p.step_ms for p in report.progress.values() if p.step_ms), default=step_ms)
        if stalled_step and stalled_step < step:
            # 快列迟到时不能改用慢列的周期来安排整个任务。
            report.max_advance = 1
            step = stalled_step
        return findings, step

    def _live_window(self, project_id: str, ids: list[str]) -> tuple[AlignedWindow, int]:
        check_active()
        window = self.core.get_aligned_real_time_window(ids, project_id=project_id)
        full = getattr(window, "_with_prefix", None) or window
        times = full.timestamps_ms
        if len(times) != len(full.values) or full.sequence_ids != ids:
            raise _DataNotReady("实时窗口与请求的时间、序列不匹配")
        intervals = sorted(b - a for a, b in zip(times, times[1:]))
        if intervals and intervals[0] <= 0:
            raise _DataNotReady("实时窗口时间戳未严格递增")
        # 取下中位数，避免末尾断档放大调度间隔。
        return window, intervals[(len(intervals) - 1) // 2] if intervals else getattr(full, "_bucket_ms", 0)

    def _trend_groups(self, task: pb.AnomalyTaskConfig, ids: list[str],
                      scales: dict[str, SequenceDataScale]) -> dict[int | None, list[int]]:
        """同频时复用公共窗口。异频时只保留趋势目标，不把协变量传入分桶。"""
        rates = {sid: coarsest_interval_ms([s]) for sid, s in scales.items()}
        known = {v for v in rates.values() if v}
        if len(known) <= 1:
            return {}
        groups = {}
        for col in self._trend_targets(task, ids):
            groups.setdefault(rates.get(ids[col]), []).append(col)
        return groups

    def _fit_trend_targets(self, model, columns, task, report):
        """按测点检查实测数量并建立基线。其它目标晚到时保留已训练的基线。"""
        need = max(2, self._anomaly_min_points(task, "TREND_SHIFT"))
        branches = list(getattr(model, "models", [model]))
        changed = False
        for i, branch in enumerate(branches):
            if branch.fitted:
                continue
            check_active()
            col = branch.target_index
            sid = task.sequence_ids[col]
            values = columns[col]
            valid = np.flatnonzero(np.isfinite(values[:, 0]))
            if len(valid) < need:
                report.pending.append(f"TREND_SHIFT（{sid}={len(valid)}，需要 {need}）")
                continue
            # 趋势模型只存标量参数。在副本上训练，失败或取消均不改变已发布的基线。
            candidate = copy(branch)
            try:
                candidate.fit(self._clean_matrix(values[valid[0]:valid[-1] + 1]))
                branches[i] = candidate
                changed = True
            except RunCancelled:
                raise
            except Exception as e:
                logger.exception("[engine] 趋势测点 %s 训练异常", sid)
                report.failures.append(f"TREND_SHIFT（{sid}，{type(e).__name__}）")
        if not changed:
            return model if any(b.fitted for b in branches) else None
        if len(branches) == 1:
            return branches[0]
        trained = copy(model)
        trained.models = branches
        return trained

    def _commit_progress(self, report: _DetectionRound) -> None:
        with self._anomaly_due_lock:
            self._anomaly_watermarks.update(report.progress)

    def _detect_window(self, model, method: str, window: AlignedWindow, ws: int,
                       previous: _Progress | None,
                       report: _DetectionRound, step: int,
                       project_id: str) -> tuple[list[dict] | None, _Progress]:
        """保留模型所需的最短上下文，分段覆盖两次调度之间的新增点。"""
        start, stop = (model.score_bounds(ws) if hasattr(type(model), "score_bounds")
                       else (0, ws))
        capacity = stop - start
        if capacity <= 0:
            raise _DataNotReady(f"窗口长度 {ws} 不足以评分")
        # 例：100 点窗口可评分 [71,99)，需保留 71 点历史和 1 个待平滑点。
        overlap = ws - capacity
        backfilled = previous.backfilled if previous else False
        if previous is None and len(window.timestamps_ms) <= overlap:
            # 仅补至首次可评分，禁止回放早于本次实时窗口的历史报警。
            if len(window.timestamps_ms) > ws - stop:
                window = self._extend_context(project_id, window, overlap + 1)
                backfilled = len(window.timestamps_ms) > overlap
        times, rows = window.timestamps_ms, window.values
        if previous:
            new = bisect_right(times, previous.latest)
            # Core 对齐后按最新观测平移整条时间轴。重叠桶可能略晚于上轮末点，
            # 仅在后面还有完整新桶时按最近采样周期识别重叠，保留真实末点。
            period = min(previous.step_ms or step, step)
            if (new + 1 < len(times) and (not new or times[new - 1] != previous.latest)
                    and 2 * (times[new] - previous.latest) < period
                    and times[new + 1] - times[new] == step):
                new += 1
            times = previous.times + times[new:]
            rows = previous.rows + rows[new:]
        else:
            times, rows = times[-ws:], rows[-ws:]
        # 只检查上次水位之后。相邻间隔达到 1.5 个采样周期即按漏采断开，容忍小幅抖动。
        cached = len(previous.times) if previous else 0
        last = previous.latest if previous else None
        # 如果新一批的采样变慢，不能用新的大间隔掩盖与旧窗口交界处的缺口。
        boundary_step = min(step, previous.step_ms) if previous and previous.step_ms else step
        cuts = []
        for i in range(cached, len(times)):
            interval = boundary_step if i == cached else step
            if last is not None and interval and 2 * (times[i] - last) >= 3 * interval:
                cuts.append(i)
            last = times[i]
        if cuts and hasattr(type(model), "score_bounds"):
            first = cuts[0]
            before = times[first - 1] if first else previous.latest
            report.failures.append(f"{method} 实时数据不连续，共 {len(cuts)} 处，"
                                   f"{before} 至 {times[first]} 之间缺少数据")
        if not previous and not cuts and len(times) <= overlap:
            raise _DataNotReady(f"实时窗口仅 {len(times)} 点，至少需要 {overlap + 1} 点")
        report.max_advance = min(report.max_advance, capacity)
        findings = []
        scored = False
        for left, right in zip([0] + cuts, cuts + [len(times)]):
            if right <= cached:
                continue
            # 每段独立清洗，前值填充、趋势与平滑均不能跨越断点。
            # 仅最终段的末行代表最新采样点。旧段局部缺失可在段内填补。
            final_segment = right == len(times)
            try:
                matrix = self._model_input(rows[left:right], window.sequence_ids, right - left,
                                           realtime=final_segment)
            except _DataNotReady as e:
                if final_segment:
                    raise
                report.pending.append(f"{method}（{times[left]} 至 {times[right - 1]}，{e}）")
                continue
            for offset in range(0, len(matrix) - overlap, capacity):
                check_active()
                segment = times[left + offset:min(left + offset + ws, right)]
                span = pb.TimeRange(start_time_ms=segment[0], end_time_ms=segment[-1])
                for finding in model.detect(matrix[offset:offset + ws]):
                    idx = finding["index"]
                    if not start <= idx < len(segment) - (ws - stop):
                        raise ValueError("异常点索引超出可评分范围")
                    findings.append(dict(finding, time=segment[idx], detection_window=span))
                scored = True
        if cuts and isinstance(model, HistoricalEventMatcher):
            # 分段后仍按整个查询窗口取前 K 个事件，同一事件只保留最强匹配。
            best = {}
            for hit in sorted(findings, key=lambda f: f["score"], reverse=True):
                best.setdefault(hit["matched_event_id"], hit)
            findings = list(best.values())[:model.top_k]
        tail = cuts[-1] if cuts else 0
        if len(times) - tail <= overlap:
            report.pending.append(f"{method}（连续新段仅 {len(times) - tail} 点，至少需要 {overlap + 1} 点）")
        keep = max(tail, len(times) - overlap)
        progress = _Progress(times[-1], step, times[keep:], rows[keep:], backfilled=backfilled)
        return findings if scored else None, progress

    def _confirmed_historical_events(self,
                                     task: pb.AnomalyTaskConfig) -> list[HistoricalEvent]:
        """确认历史事件 → 历史语义匹配索引的输入源。

        数据源优先级：
          1. 构造时注入的 provider（AnalysisEngine 构造参数，测试/框架预留），取
             task → list[HistoricalEvent]，可拿到完整事件特征；
          2. 默认 = 解析 S 下发的 semantic_context.confirmed_historical_event_ids
             （proto 已有字段）。P 不检索图谱（设计原则）拿不到事件特征，先用
             「事件 ID + 任务序列集合」建轮廓索引——至少让 S 同步的事件 ID 生效，
             当前窗口有显著偏差时可命中并指向该历史事件；等 S 确认事件特征协议
             后再填真实特征（换 provider 或默认来源升级）。

        无 provider 也无 ID → 空索引 → HISTORICAL_MATCH 无命中（安全）。
        """
        if self._historical_event_provider is not None:
            try:
                evs = self._historical_event_provider(task)
                if evs:
                    return list(evs)
            except Exception as e:
                logger.info("[engine] 历史事件 provider 异常，按空处理：%s", e)
        ids = list(getattr(task.semantic_context,
                           "confirmed_historical_event_ids", []) or [])
        if not ids:
            return []
        return [
            HistoricalEvent(event_id=eid, event_type="ANOMALY",
                            sequence_ids=tuple(task.sequence_ids),
                            source="semantic-context")
            for eid in ids
        ]

    @staticmethod
    def _trend_targets(task: pb.AnomalyTaskConfig, ids: list[str]) -> list[int]:
        """趋势检测逐目标执行。没有标注目标时，检测未被标成协变量的任务测点。"""
        meta = task.semantic_context.sequences
        targets = {s.sequence_id for s in meta if s.role.upper() == "TARGET"}
        selected = [i for i, sid in enumerate(ids) if sid in targets]
        if selected:
            return selected
        features = {s.sequence_id for s in meta if s.role.upper() == "FEATURE"}
        return [i for i, sid in enumerate(ids) if sid not in features]

    def _extract_roles(self, task: pb.AnomalyTaskConfig,
                       seq_ids: list[str]) -> tuple[str | None, list[str]]:
        """从 semantic_context.sequences 的 role 确定因变量/自变量序列 ID。

        返回 (target_sequence_id, source_sequence_ids)。
        没有 TARGET/FEATURE 标注时退回默认：最后一条序列当因变量，其余当自变量。
        """
        seq_set = set(seq_ids)
        target_id = None
        source_ids: list[str] = []
        for meta in getattr(task.semantic_context, "sequences", []):
            role = (getattr(meta, "role", "") or "").upper()
            if meta.sequence_id not in seq_set:
                continue
            if role == "TARGET":
                target_id = meta.sequence_id
            elif role == "FEATURE":
                source_ids.append(meta.sequence_id)
        if target_id is None and seq_ids:
            target_id = seq_ids[-1]
        if not source_ids:
            source_ids = [sid for sid in seq_ids if sid != target_id]
        return target_id, source_ids

    def _extract_coupled_pairs(self, task: pb.AnomalyTaskConfig,
                               seq_ids: list[str]) -> list[tuple[int, int]]:
        """从 semantic_context.relations 提取互耦对（列索引）。

        relation_type 已按 S 端规范取值：CAUSE / CAUSAL / CORRELATION / ASSOCIATION。
        互耦 = 双向因果，规范后主信号是**成对反向因果边**：A→B 且 B→A 同时存在
        （都属因果型 CAUSE/CAUSAL）→ 推断互耦。CORRELATION/ASSOCIATION 是无向
        相关/关联，不成互耦对。老自由字符串的互耦标记（MUTUAL/COUPLING/
        BIDIRECTIONAL/COUPLED 关键词）保留兼容，两边都算标记对。
        返回按列索引排序的 [(a_idx, b_idx), ...]，序列不在任务里的跳过。
        """
        seq_index = {sid: i for i, sid in enumerate(seq_ids)}
        relations = list(getattr(task.semantic_context, "relations", []))
        causal_out: dict[str, set[str]] = {}     # 因果边 src → {tgt}（新规范主信号）
        marked = set()                           # 老关键词标的互耦边（兼容）
        for r in relations:
            src = getattr(r, "source_sequence_id", "")
            tgt = getattr(r, "target_sequence_id", "")
            if not src or not tgt or src == tgt:
                continue
            rtype = (getattr(r, "relation_type", "") or "").upper()
            if any(k in rtype for k in _MUTUAL_KEYWORDS):
                marked.add((src, tgt))
                marked.add((tgt, src))
            if rtype in _CAUSAL_TYPES:
                causal_out.setdefault(src, set()).add(tgt)
        pairs = set()
        # 规范后主信号：A→B 且 B→A 都是因果边 → 互耦
        for src, tgts in causal_out.items():
            for tgt in tgts:
                if src in causal_out.get(tgt, ()):
                    if src in seq_index and tgt in seq_index:
                        pairs.add(tuple(sorted((seq_index[src], seq_index[tgt]))))
        # 兼容老自由字符串互耦标记
        for src, tgt in marked:
            if src in seq_index and tgt in seq_index:
                pairs.add(tuple(sorted((seq_index[src], seq_index[tgt]))))
        return sorted(pairs)

    @staticmethod
    def _correlation_relations(task, target_id, source_ids):
        """仅使用 Service 已为当前目标展开的相关关系，不能用因果关系替代。"""
        candidates = {}
        for r in task.semantic_context.relations:
            if (r.relation_type.upper() == "CORRELATION" and r.relation_id
                    and r.target_sequence_id == target_id and r.source_sequence_id in source_ids):
                candidates.setdefault(r.source_sequence_id, set()).add((r.relation_id, r.lag_steps))
        # 模型每列只能接收一个系数，不能按下发顺序任选一条滞后关系。
        return {sid: next(iter(pairs)) for sid, pairs in candidates.items() if len(pairs) == 1}

    def _get_correlation_prior(self, task: pb.AnomalyTaskConfig, target_id: str,
                               source_ids: list[str],
                               seq_ids: list[str]) -> dict[int, float] | None:
        """调 C computeBasicStatistics 拿相关性先验，转成 {列索引: 系数}。"""
        relations = self._correlation_relations(task, target_id, source_ids)
        if not relations:
            return None
        by_id = self.core.get_correlation_vector(
            target_id, source_ids, project_id=task.project_id,
            relation_ids={sid: pair[0] for sid, pair in relations.items()})
        if not by_id:
            return None
        seq_index = {sid: i for i, sid in enumerate(seq_ids)}
        return {seq_index[sid]: coef for sid, coef in by_id.items() if sid in relations}

    def _extract_relations_prior(self, task: pb.AnomalyTaskConfig,
                                 target_id: str,
                                 seq_ids: list[str]) -> dict[int, float]:
        """从 semantic_context.relations 提取指向因变量的静态关联先验（技术方案 [42]）。

        只取"方向指向因变量、且为因果型（CAUSE/CAUSAL）"的 relation
        （source→target=target_id），转成 {source列索引: confidence}，序列不在任务里的
        跳过。GCAD 用它做候选列的结构门：知识库里标注了"谁影响因变量"，因果发现就只在
        这批列里找，不跑偏到无关列。CORRELATION/ASSOCIATION（无向相关/关联）不算因果
        候选；门全被筛掉 → 返回空，engine 退回全部非目标列（抗不完整，不削减）。
        confidence 的软权重语义待 S 冻结，v1 只用"有没有 relation"，值存着备用。
        """
        seq_index = {sid: i for i, sid in enumerate(seq_ids)}
        if target_id not in seq_index:
            return {}
        prior: dict[int, float] = {}
        for r in getattr(task.semantic_context, "relations", []):
            src = getattr(r, "source_sequence_id", "")
            tgt = getattr(r, "target_sequence_id", "")
            if not src or tgt != target_id or src not in seq_index:
                continue
            rtype = (getattr(r, "relation_type", "") or "").upper()
            if rtype not in _CAUSAL_TYPES:
                continue   # 相关/关联不算因果候选
            prior[seq_index[src]] = float(getattr(r, "confidence", 0.0) or 0.0)
        return prior

    @staticmethod
    def _require_training_points(matrix: np.ndarray, seq_ids: list[str], need: int) -> None:
        """逐列统计实际训练区间的有效观测，不把补值算入门槛。"""
        if not len(matrix):
            raise _DataNotReady("训练窗口为空，未取得有效采样点")
        if matrix.ndim != 2 or matrix.shape[1] != len(seq_ids):
            raise _DataNotReady("训练窗口列数与请求不一致")
        counts = np.isfinite(matrix).sum(axis=0)
        missing = [f"{sid}={n}" for sid, n in zip(seq_ids, counts) if n < need]
        if missing:
            raise _DataNotReady(f"训练区间有效点不足：{'，'.join(missing)}（需要 {need}）")

    def _training_chunk(self, project_id: str, seq_ids: list[str],
                        scales: dict[str, SequenceDataScale],
                        history_range: pb.TimeRange | None = None) -> HistoricalDataChunk:
        """显式、自动区间均先限制请求跨度，再限制实际行数，保留原始值类型。"""
        starts = [s.start_time_ms for s in scales.values() if s.start_time_ms is not None]
        ends = [s.end_time_ms for s in scales.values() if s.end_time_ms is not None]
        if history_range is not None:
            start_ms, end_ms = history_range.start_time_ms, history_range.end_time_ms
        elif starts and ends:
            start_ms, end_ms = min(starts), exclusive_history_end(max(ends))
        else:
            start_ms = end_ms = None
        if start_ms is not None:
            # 显式区间可能延伸到最后一个观测之后，空白时段不占训练点数。
            cap_end = min(end_ms, exclusive_history_end(max(ends))) if ends else end_ms
            start_ms = self._cap_train_start(start_ms, cap_end, scales)
            chunk = self.core.get_history(seq_ids, start_time_ms=start_ms, end_time_ms=end_ms,
                                          project_id=project_id)
        else:
            chunk = self.core.get_history(seq_ids, project_id=project_id)
        if chunk.sequence_ids != seq_ids or any(len(row) != len(seq_ids) for row in chunk.values):
            raise _DataNotReady("训练窗口与请求的序列不匹配")
        limit = self._max_train_points()
        if limit and len(chunk.values) > limit:
            return HistoricalDataChunk(chunk.timestamps_ms[-limit:], chunk.sequence_ids,
                                       chunk.values[-limit:], chunk.is_last_chunk)
        return chunk

    def _get_history_matrix(self, project_id: str, seq_ids: list[str],
                            history_range: pb.TimeRange | None = None) -> np.ndarray:
        scales = {}
        if history_range is None or self._max_train_points():
            scales = {s.sequence_id: s for s in self.core.get_sequence_data_scale(
                seq_ids, project_id=project_id)}
        chunk = self._training_chunk(project_id, seq_ids, scales, history_range)
        if not len(chunk.values):
            return np.empty((0, len(seq_ids)))
        return self._chunk_to_float_matrix(chunk)

    @staticmethod
    def _chunk_to_float_matrix(chunk: HistoricalDataChunk) -> np.ndarray:
        """历史 chunk.values → float 矩阵，字符串/非法值按缺失(NaN)处理。

        异常路径无类型路由（预测路径走 _infer_column_kinds 报 NOT_IMPLEMENTED），
        这里直接兜底：任何不能转 float 的值（string 标签等）→ NaN，杜绝
        np.array(values, dtype=float) 因字符串崩溃。
        """
        rows = []
        for row in chunk.values:
            out = []
            for v in row:
                if isinstance(v, str) or _is_missing(v):
                    out.append(float("nan"))
                else:
                    try:
                        out.append(float(v))
                    except (TypeError, ValueError):
                        out.append(float("nan"))
            rows.append(out)
        return np.array(rows, dtype=float)

    def _max_train_points(self) -> int:
        return max(0, _coerce_int(self.cfg.get("training", {}).get("max_train_points"), 0))

    def _cap_train_start(self, start_ms: int, end_ms: int,
                         scales: dict) -> int:
        """用与 Core 分桶一致的最粗采样间隔换算跨度。0 表示不限。"""
        max_pts = self._max_train_points()
        if not max_pts:
            return start_ms
        step_ms = coarsest_interval_ms(scales.values())
        if step_ms is None:
            return start_ms
        return max(start_ms, end_ms - max_pts * step_ms)

    # ================= 工具 =================

    @classmethod
    def _model_input(cls, rows, sequence_ids: list[str], n: int, *,
                     realtime: bool = False) -> np.ndarray:
        """只填补局部缺口。窗口为空、列停更或无有效观测时，不推断整列为零。"""
        matrix = np.asarray(rows, dtype=np.float32)
        if not n or matrix.shape != (n, len(sequence_ids)):
            raise _DataNotReady("输入窗口为空或行列数与请求不一致")
        # 实时尾部缺失表示数据尚未到齐，不能用上一轮缓存的旧值代替本次观测。
        valid = np.isfinite(matrix[-1]) if realtime else np.isfinite(matrix).any(axis=0)
        missing = [sid for sid, ok in zip(sequence_ids, valid) if not ok]
        if missing:
            where = "最新采样点" if realtime else "历史窗口"
            raise _DataNotReady(f"{where}无有效数据：{'，'.join(missing)}")
        return cls._clean_matrix(matrix)

    @staticmethod
    def _clean_matrix(matrix: np.ndarray) -> np.ndarray:
        """模型入口 NaN 清洗（P1-5）：逐列前值填充 NaN，仍缺的补 0。

        C 对齐补的 NaN 统一在这里处理，不喂进模型（PatchTST 训练/推理、异常检测
        训练矩阵都走这里）。返回 float32 [T, C]。
        """
        m = np.array(matrix, dtype=np.float32)
        if m.ndim == 1:
            m = m.reshape(-1, 1)
        if m.ndim != 2 or m.shape[1] == 0:
            return m
        for c in range(m.shape[1]):
            col = m[:, c]
            last = np.nan
            for i in range(len(col)):
                v = col[i]
                if not np.isfinite(v):
                    col[i] = np.nan
                    if not np.isnan(last):
                        col[i] = last
                else:
                    last = v
            col[np.isnan(col)] = 0.0
        return m

    def _infer_column_kinds(self, chunk: HistoricalDataChunk) -> dict[str, str]:
        """按历史原始取值类型推断每列是连续还是离散（数据推断路由，不改 proto）。

        必须在 np.array(chunk.values, float32) 之前调用——chunk.values 保留 C 端
        原始 Python 类型（int/bool/float/string），缺失=NaN，类型不丢。
        int/bool → discrete；string → string（标签类离散，暂不支持）；其余
        （float/混合/空列）→ continuous。
        """
        kinds: dict[str, str] = {}
        for c, sid in enumerate(chunk.sequence_ids):
            vals = [row[c] for row in chunk.values]
            non_missing = [v for v in vals if not _is_missing(v)]
            if not non_missing:
                kinds[sid] = "continuous"            # 空列保守默认连续
            elif any(isinstance(v, str) for v in non_missing):
                kinds[sid] = "string"
            elif all(isinstance(v, (int, bool)) for v in non_missing):
                kinds[sid] = "discrete"
            else:
                kinds[sid] = "continuous"
        return kinds

    def _resolve_severity(self, rule: str | None, default: int) -> int:
        """仅识别明确的等级名（如 HIGH 或 SEVERITY_HIGH），自由文本保留原意并使用默认等级。"""
        name = (rule or "").strip().upper()
        if not name:
            return default
        if not name.startswith("SEVERITY_"):
            name = "SEVERITY_" + name
        try:
            return pb.Severity.Value(name) or default  # UNSPECIFIED 视为未配置
        except ValueError:
            return default

    def _check_forecast_risks(
            self, task: pb.ForecastTaskConfig, target: str,
            timestamps: list[int], preds: list[float]
    ) -> tuple[list[cpb.ConstraintViolation], str]:
        ctx = task.semantic_context
        if not ctx.constraint_ids and not ctx.rule_set_instances:
            return [], "未配置约束，风险未核查"
        refs = [cpb.RuleSetInstanceRef(rule_set_id=r.rule_set_id,
                                       rule_instance_id=r.rule_instance_id)
                for r in ctx.rule_set_instances]
        try:
            satisfied, violations = self.core.check_constraints(
                list(ctx.constraint_ids), window_data=self._build_window(target, timestamps, preds),
                project_id=task.project_id, rule_set_instances=refs)
        except CoreConstraintsNotEvaluated as exc:
            return [], f"{exc}，风险未核查"
        except Exception as exc:
            logger.warning("[engine] 任务 %s 预测约束检查失败：%s", task.task_id, exc)
            return [], "约束检查失败，风险未核查"
        if satisfied == bool(violations):
            return [], "约束检查结果不一致，风险未核查"
        # Core 的窗口聚合以右开边界为锚点。对外预警与风险明细应落在曲线末点。
        for violation in violations:
            if (timestamps and violation.anchor_time == timestamps[-1] + 1
                    and any(t.aggregation != cpb.CONSTRAINT_AGGREGATION_SAMPLE
                            for t in violation.term_values)):
                violation.anchor_time = timestamps[-1]
        return violations, f"违规 {len(violations)} 条"

    def _send_forecast_warning(
            self, task: pb.ForecastTaskConfig, target: str, timestamps: list[int],
            preds: list[float], violations: list[cpb.ConstraintViolation]
    ) -> bool:
        # Core 只返回约束 ID，多个规则实例时无法据此推断所属实例。
        refs = task.semantic_context.rule_set_instances
        # Service 可同时下发旧约束 ID 和实例。Core 在有实例时优先按实例核查。
        ref = refs[0] if len(refs) == 1 else None
        first = min((v.anchor_time for v in violations if v.anchor_time > 0), default=None)
        basis = "预测违反约束：" + ", ".join(dict.fromkeys(v.constraint_id for v in violations))
        if first is None:
            basis += "（未提供违规时刻，事件时间取预测区间起点）"
        check_active()
        try:
            ok = self.sender is not None and self.sender.send_event(
                task_id=task.task_id, project_id=task.project_id,
                event_type=pb.ANOMALY_EVENT_TYPE_WARNING,
                event_time_ms=first if first is not None else timestamps[0],
                sequence_ids=[target], values=preds, forecast_times_ms=timestamps,
                detection_window=pb.TimeRange(start_time_ms=timestamps[0], end_time_ms=timestamps[-1]),
                trigger_basis=basis, severity=pb.SEVERITY_MEDIUM,
                source=pb.ANOMALY_SOURCE_FORECAST,
                rule_set_id=ref.rule_set_id if ref is not None else "",
                rule_instance_id=ref.rule_instance_id if ref is not None else "")
        except RunCancelled:
            raise
        except Exception:
            logger.exception("[engine] 任务 %s 预警上报失败", task.task_id)
            ok = False
        self._event_stats["forecast_ok" if ok else "forecast_fail"] += 1
        if not ok:
            self._log_event_stats()
        return ok

    def _forecast_result(self, task: pb.ForecastTaskConfig, status: int,
                         message: str, timestamps: list[int] | None = None,
                         sequence_ids: list[str] | None = None,
                         values: list[float] | None = None,
                         model_version: str = "patchtst-shell-v1",
                         violations: list[cpb.ConstraintViolation] | None = None
                         ) -> pb.ForecastResult:
        risks = []
        for violation in violations or []:
            related = list(dict.fromkeys(t.sequence_id for t in violation.term_values
                                         if t.sequence_id))
            risk = pb.RiskFinding(
                rule_id=violation.constraint_id, severity="MEDIUM",
                description=f"预测违反约束：{violation.constraint_id}，计算值为 {violation.evaluated_value}",
                related_sequence_ids=related or sequence_ids or [])
            if violation.anchor_time > 0:
                risk.predicted_time_ms = violation.anchor_time
            risks.append(risk)
        return pb.ForecastResult(
            task_id=task.task_id, run_id=f"run-{int(time.time()*1000)}",
            generated_at_ms=int(time.time()*1000), status=status, message=message,
            timestamps_ms=timestamps or [], sequence_ids=sequence_ids or [],
            values=values or [], risk_findings=risks, model_version=model_version)

    def _build_window(self, target: str, timestamps: list[int],
                      preds: list[float]) -> cpb.WindowData:
        """把预测值包成 C 端认识的 WindowData（原始点，供 checkConstraints）。

        用原始点而不是 AlignedWindowData：C 的窗口聚合规则（AVERAGE/MAX/MIN）
        需要原始窗口统计量，无法从对齐后的单点样本求值（C 会拒绝
        "window aggregate rules require raw window statistics"）。
        """
        return cpb.WindowData(
            window_start_time=timestamps[0] if timestamps else 0,
            window_end_time=timestamps[-1] + 1 if timestamps else 0,
            sequences=[cpb.SequenceWindow(
                sequence_id=target,
                points=[cpb.TimeValuePoint(
                    time=t, value=cpb.TimeseriesValue(double_value=v))
                    for t, v in zip(timestamps, preds)])],
        )
