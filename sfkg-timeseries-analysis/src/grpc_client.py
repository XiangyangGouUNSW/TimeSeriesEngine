"""GrpcCoreDataClient：通过 gRPC 访问真正的 C 端（sfkg-timeseries-core）。

实现 CoreDataClient 的方法：
  get_sequence_data_scale       → queryHistoryOverview（数据规模）
  get_history                   → queryHistoryData + raw_points_to_aligned（历史数据，训练用）
  get_aligned_real_time_window  → alignWindowData（C 端对齐，检测/预测输入）
  check_constraints             → checkConstraints（约束检查，仅预测预警用）

分析服务入口 app/analysis_server.py 使用此客户端。
"""

from __future__ import annotations

import logging
import math
import sys
import time
from pathlib import Path

import grpc
from typing import Any, Callable

from core_client import (CoreDataClient, coarsest_interval_ms, exclusive_history_end,
                         raw_points_to_aligned)
from data_types import RawValue, SequenceDataScale, HistoricalDataChunk, AlignedWindow
from execution import check_active

# 让生成的 stub 可以直接 import（flat 方式，避免生成代码的绝对 import 出问题）
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "generated"))
import timeseries_core_pb2 as pb
import timeseries_core_pb2_grpc as pb_grpc

logger = logging.getLogger(__name__)


class CoreDataException(Exception):
    """C 端 gRPC 调用失败。上层 catch 后转成 UPSTREAM_UNAVAILABLE。"""


class CoreDataUnavailable(CoreDataException):
    """C 端 gRPC 网络层多次重试后仍无响应（对应 UPSTREAM_UNAVAILABLE）。

    业务级失败（operation.code != OK）仍是 CoreDataException，不重试、不归此类。
    """


class CoreConstraintsNotEvaluated(CoreDataException):
    """Core 成功响应，但未实际执行约束判定。"""


class GrpcCoreDataClient(CoreDataClient):
    def __init__(self, address: str = "localhost", port: int = 50051,
                 timeout_seconds: float = 1.0):
        # 调大接收上限：历史数据一次可能很大（真 C 端全量历史实测 >130MB）。
        # 512MB 是「顶住当前 + 留余量」的临时值；根治要限幅取数（见 engine 训练取数）。
        channel = grpc.insecure_channel(
            f"{address}:{port}",
            options=[("grpc.max_receive_message_length", 512 * 1024 * 1024)],
        )
        self._stub = pb_grpc.TimeseriesCoreServiceStub(channel)
        self._timeout = timeout_seconds

    # ---- 工具 ----

    def _check(self, response: Any) -> None:
        """允许对齐缺测或统计指标不完整时使用 Core 已返回的有效值。"""
        if (response.operation.code == pb.OPERATION_CODE_PARTIAL_SUCCESS
                and (isinstance(response, pb.AlignWindowDataResponse)
                     or (isinstance(response, pb.ComputeStatisticsResponse)
                         and response.HasField("correlation_vector")))):
            return
        if response.operation.code != pb.OPERATION_CODE_OK:
            raise CoreDataException(
                f"Core 返回 {pb.OperationCode.Name(response.operation.code)}: "
                f"{response.operation.message}")

    def _call(self, method: Callable[..., Any], request: Any) -> Any:
        """统一包一层：gRPC 网络错误退避重试（首次 + 3 次重试，共 4 次）。

        单次 deadline = self._timeout（默认 1s）；重试间隔 1s / 2s / 3s；
        总重试预算 ≈ 10s（4 × 1s deadline + 1s + 2s + 3s）。第 4 次仍无响应才抛
        CoreDataUnavailable（上层映射 UPSTREAM_UNAVAILABLE）；业务级失败
        （operation.code != OK）不重试，直接抛 CoreDataException。
        """
        backoffs = (1.0, 2.0, 3.0)     # 重试间隔（第 1/2/3 次失败后各等 1s/2s/3s）
        last_err: grpc.RpcError | None = None
        for attempt in range(1, 5):     # 1, 2, 3, 4（首次 + 3 次重试）
            try:
                resp = method(request, timeout=self._timeout)
                self._check(resp)
                return resp
            except grpc.RpcError as e:
                last_err = e
                if attempt < 4:
                    wait = backoffs[attempt - 1]
                    logger.warning(
                        "[GrpcCoreDataClient] 调用失败（第 %d/4 次），%.0fs 后重试：%s",
                        attempt, wait, e)
                    time.sleep(wait)
        raise CoreDataUnavailable(f"gRPC 调用失败（4 次后仍无响应）: {last_err}")

    # ---- 三个能力 ----

    def get_sequence_data_scale(
        self, sequence_ids: list[str], project_id: str = ""
    ) -> list[SequenceDataScale]:
        resp = self._call(
            self._stub.queryHistoryOverview,
            pb.QueryHistoryOverviewRequest(sequence_ids=sequence_ids,
                                           project_id=project_id),
        )
        by_id = {s.sequence_id: s for s in resp.overview.series}
        result = []
        for sid in sequence_ids:
            s = by_id.get(sid)
            result.append(SequenceDataScale(
                sequence_id=sid,
                point_count=s.point_count if s else 0,
                start_time_ms=s.first_time if s and s.HasField("first_time") else None,
                end_time_ms=s.last_time if s and s.HasField("last_time") else None,
            ))
        return result

    def get_history(
        self,
        sequence_ids: list[str],
        start_time_ms: int | None = None,
        end_time_ms: int | None = None,
        project_id: str = "",
    ) -> HistoricalDataChunk:
        # C 的 queryHistoryData 必须给时间范围；没给就用 overview 补全
        scales = None
        if start_time_ms is None or end_time_ms is None:
            scales = self.get_sequence_data_scale(sequence_ids,
                                                  project_id=project_id)
            starts = [s.start_time_ms for s in scales if s.start_time_ms is not None]
            ends = [s.end_time_ms for s in scales if s.end_time_ms is not None]
            start_time_ms = start_time_ms if start_time_ms is not None else (min(starts) if starts else None)
            if end_time_ms is None and ends:
                end_time_ms = exclusive_history_end(max(ends))
        if start_time_ms is None or end_time_ms is None:
            raise CoreDataException("查询不到数据范围，无法拉历史")

        # Core 按 granularity 对每列取每桶 LAST，保留原始类型，不填充缺失桶。
        # 只有单点等无法推断周期的情况仍允许读取原始历史。
        bucket = self._infer_bucket_interval(sequence_ids, project_id, scales)
        resp = self._call(
            self._stub.queryHistoryData,
            pb.QueryHistoryDataRequest(
                sequence_ids=sequence_ids,
                start_time=start_time_ms,
                end_time=end_time_ms,
                granularity=bucket,
                project_id=project_id,
            ),
        )
        points = [p for p in (self._to_point(p) for p in resp.data.points) if p is not None]
        timestamps, rows = raw_points_to_aligned(points, sequence_ids)
        chunk = HistoricalDataChunk(
            timestamps_ms=timestamps,
            sequence_ids=sequence_ids,
            values=rows,
            is_last_chunk=True,
        )
        chunk._granularity_ms = bucket
        return chunk

    def get_aligned_real_time_window(
        self,
        sequence_ids: list[str],
        bucket_interval_ms: int | None = None,
        project_id: str = "",
        *, observation_window_ms: int = 0,
    ) -> AlignedWindow:
        """取 C 实时窗口并对齐成 [时间×序列] 矩阵（检测/预测输入）。

        对齐由 C 端 alignWindowData 完成（分桶、聚合、缺失填充、lag 调整），
        P 不做对齐。window_query 让 C 先读自己的热窗口再对齐；返回统一时间轴的
        AlignedWindowData，这里只转成模型要的矩阵（行=时间，列=sequence_ids）。
        行数由 C 的窗口和 bucket_interval 决定，引擎按模型需要取尾部。
        bucket_interval_ms 缺省时按本轮历史概览推断采样周期（取最粗的）。
        """
        # 同一份概览同时用于推断桶宽和识别停更列。
        scales = self.get_sequence_data_scale(sequence_ids, project_id=project_id)
        if not any(s.point_count for s in scales):
            return AlignedWindow([], sequence_ids, [])
        if bucket_interval_ms is None:
            # 冷启动或设备重置后，每列最多一个点，尚不能估计采样间隔。
            if all(s.point_count < 2 for s in scales):
                return AlignedWindow([], sequence_ids, [])
            bucket_interval_ms = self._infer_bucket_interval(sequence_ids, project_id, scales)
            if bucket_interval_ms is None:
                raise CoreDataException("推断不出采样间隔，无法对齐实时窗口")
        config = pb.AlignmentConfig(
            bucket_interval=bucket_interval_ms,
            sequences=[
                pb.SequenceAlignmentConfig(
                    sequence_id=sid,
                    aggregation=pb.BUCKET_AGGREGATION_LAST,
                    # 与训练入口的前值填充一致，避免离散值被插成小数。
                    fill_method=pb.GAP_FILL_METHOD_PREVIOUS,
                )
                for sid in sequence_ids
            ],
        )
        query = pb.QueryWindowDataRequest(sequence_ids=sequence_ids, project_id=project_id)
        if observation_window_ms > 0:
            ends = [s.end_time_ms for s in scales if s.point_count and s.end_time_ms is not None]
            if not ends:
                return AlignedWindow([], sequence_ids, [])
            query.end_time = exclusive_history_end(max(ends))
            query.start_time = max(-(1 << 63), query.end_time - observation_window_ms)
        resp = self._call(
            self._stub.alignWindowData,
            pb.AlignWindowDataRequest(
                window_query=query,
                config=config,
                project_id=project_id,
            ),
        )
        return self._aligned_to_window(resp.aligned_data, sequence_ids, scales, bucket_interval_ms)

    def _infer_bucket_interval(self, sequence_ids: list[str], project_id: str = "",
                               scales: list[SequenceDataScale] | None = None) -> int | None:
        """按项目当前概览重估。首批样本不足或重新接入后，不沿用之前的桶宽。"""
        if scales is None:
            scales = self.get_sequence_data_scale(sequence_ids, project_id=project_id)
        return coarsest_interval_ms(scales)

    def _aligned_to_window(self, aligned: pb.AlignedWindowData, sequence_ids: list[str],
                           scales: list[SequenceDataScale], bucket_ms: int) -> AlignedWindow:
        """C 的 AlignedWindowData（统一时间轴）→ AlignedWindow（行=时间，列=序列）。

        桶时间是左端。只保留与该列实际观测区间相交的桶，避免把两端填充值当成观测。
        """
        timestamps: list[int] = []
        rows: list[list[float]] = []
        common_start = None
        bounds = {s.sequence_id: (s.start_time_ms, s.end_time_ms) for s in scales
                  if s.point_count and s.start_time_ms is not None and s.end_time_ms is not None}
        if not bounds:
            return AlignedWindow([], sequence_ids, [])
        first = min(start for start, _ in bounds.values())
        last = max(end for _, end in bounds.values())
        for sample in aligned.samples:
            if sample.time + bucket_ms <= first or sample.time > last:
                continue
            by_id = {v.sequence_id: v.value for v in sample.values}
            row = []
            for sid in sequence_ids:
                span = bounds.get(sid)
                if span is None or sample.time + bucket_ms <= span[0] or sample.time > span[1]:
                    row.append(float("nan"))
                    continue
                v = by_id.get(sid)
                kind = v.WhichOneof("kind") if v is not None else None
                if kind in ("double_value", "int64_value", "bool_value"):
                    row.append(getattr(v, kind))
                else:
                    row.append(float("nan"))   # string / 缺失值
            if common_start is None:
                if all(math.isfinite(v) for v in row):
                    common_start = len(rows)
                elif not rows and not any(math.isfinite(v) for v in row):
                    continue
            timestamps.append(sample.time)
            rows.append(row)
        # Core 的分桶起点跟随整个项目的热窗口移动。仅在末桶确实包含
        # 本任务末次观测时，用该时刻定位时间轴，避免其他设备更新触发重复评分。
        full = AlignedWindow(timestamps, sequence_ids, rows)
        full._bucket_ms = bucket_ms
        if timestamps and timestamps[-1] <= last < timestamps[-1] + bucket_ms:
            left = timestamps[-1]
            # 独立趋势仅用落在末桶内的本列真实时间。停更列仍保留尾部缺值。
            full._column_ends = {sid: end for sid, (_, end) in bounds.items() if left <= end < last}
            offset = last - left
            if offset:
                full._bucket_offset_ms = offset
                full.timestamps_ms = [t + offset for t in timestamps]
        if common_start == 0 or not rows:
            return full
        # 保持原有公共起点；前面仅部分列就绪的观测留给独立趋势检测。
        start = len(rows) if common_start is None else common_start
        common = AlignedWindow(full.timestamps_ms[start:], sequence_ids, rows[start:])
        common._bucket_ms = bucket_ms
        common._bucket_offset_ms = full._bucket_offset_ms
        common._with_prefix = full
        return common

    def check_constraints(
        self, constraint_ids: list[str] | None,
        window_data: pb.WindowData,
        project_id: str = "",
        rule_set_instances: list[pb.RuleSetInstanceRef] | None = None,
    ) -> tuple[bool, list[pb.ConstraintViolation]]:
        """调 C 的 checkConstraints 检查预测值是否违反约束（仅预测预警用）。

        window_data: 把预测值包成 WindowData 原始点（P 端 _build_window 生成），
        C 检查这些未来值是否会违反约束；用原始点而非 AlignedWindowData 是因为
        C 的窗口聚合规则需要原始窗口统计量。返回 (satisfied, violations)。
        评估次数为零时抛出 CoreConstraintsNotEvaluated，避免把未核查当作满足约束。
        实时约束检查已迁 C（C 自执行、违规 C 直接写 S），不再有 window_query 分支。
        """
        request = pb.CheckConstraintsRequest(
            constraint_ids=list(constraint_ids or []), window_data=window_data,
            project_id=project_id,
            rule_set_instances=list(rule_set_instances or []))
        resp = self._call(self._stub.checkConstraints, request)
        if resp.evaluated_count == 0:
            # 例如预测点数不足以计算变化率时，Core 仍可返回 satisfied=True。
            if not resp.satisfied or resp.violations:
                raise CoreConstraintsNotEvaluated("约束检查结果不一致")
            raise CoreConstraintsNotEvaluated("无可评估样本")
        return resp.satisfied, list(resp.violations)

    def get_correlation_vector(
        self,
        target_sequence_id: str,
        independent_sequence_ids: list[str],
        project_id: str = "",
        *, relation_ids: dict[str, str] | None = None,
    ) -> dict[str, float] | None:
        """Service 为每对测点注册独立关系。Core 只对已对齐数据按关系计算相关系数。"""
        pairs = {sid: relation_ids[sid] for sid in independent_sequence_ids
                 if sid != target_sequence_id and relation_ids and relation_ids.get(sid)}
        if not pairs:
            return None
        scales = {s.sequence_id: s for s in self.get_sequence_data_scale(
            [target_sequence_id, *pairs], project_id=project_id)}
        coefficients = {}
        for sid, relation_id in pairs.items():
            ids = [target_sequence_id, sid]
            if any(key not in scales or scales[key].point_count < 2 for key in ids):
                continue
            bucket = coarsest_interval_ms(scales[key] for key in ids)
            if not bucket:
                continue
            config = pb.AlignmentConfig(bucket_interval=bucket, sequences=[
                pb.SequenceAlignmentConfig(
                    sequence_id=key, role=role, aggregation=pb.BUCKET_AGGREGATION_LAST,
                    fill_method=pb.GAP_FILL_METHOD_PREVIOUS)
                for key, role in zip(ids, (pb.VARIABLE_ROLE_DEPENDENT, pb.VARIABLE_ROLE_INDEPENDENT))
            ])
            try:
                # 每次只传一条关系，避免同一目标的多个滞后配置冲突。
                check_active()
                aligned = self._call(self._stub.alignWindowData, pb.AlignWindowDataRequest(
                    project_id=project_id, config=config, relation_ids=[relation_id],
                    window_query=pb.QueryWindowDataRequest(project_id=project_id, sequence_ids=ids)))
                if len(aligned.aligned_data.samples) < 2:
                    continue
                check_active()
                response = self._call(self._stub.computeBasicStatistics, pb.ComputeStatisticsRequest(
                    project_id=project_id, relation_id=relation_id, aligned_data=aligned.aligned_data,
                    alignment_config=config))
            except CoreDataUnavailable:
                raise
            except CoreDataException as exc:
                logger.info("跳过未能计算相关性的关系 %s: %s", relation_id, exc)
                continue
            vector = response.correlation_vector
            if vector.dependent_sequence_id == target_sequence_id:
                for item in vector.correlations:
                    if item.independent_sequence_id == sid and math.isfinite(item.coefficient):
                        coefficients[sid] = item.coefficient
        return coefficients or None

    def _to_point(self, raw: pb.RawTimeseriesPoint) -> tuple[int, str, RawValue] | None:
        """proto RawTimeseriesPoint → (time, sequence_id, value)。
        value 的 oneof 没设置（空值）返回 None，调用处过滤。
        """
        value = raw.value
        kind = value.WhichOneof("kind")
        if kind is None:
            return None
        return (raw.time, raw.sequence_id, getattr(value, kind))
