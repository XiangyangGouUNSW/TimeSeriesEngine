"""S 端客户端：P 检测到异常/预警后，调 S 的 ReceiveAnomalyResult（写事件）。

S 端提供 AnalysisResultReceiverService 服务（proto 见 timeseries_analysis.proto），
P 端作为客户端调用，告诉 S"发现异常/预警"，S 负责写图谱。
"""

from __future__ import annotations

import logging
import sys
import time
from pathlib import Path

import grpc

from execution import check_active

# 让生成的 stub 可以直接 import
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "generated"))
import timeseries_analysis_pb2 as pb
import timeseries_analysis_pb2_grpc as pb_grpc

logger = logging.getLogger(__name__)


class AnalysisResultClient:
    """调 S 端 AnalysisResultReceiverService.ReceiveAnomalyResult 的客户端。"""

    def __init__(self, address: str = "localhost", port: int = 50054,
                 timeout_seconds: float = 1.0):
        self._stub = pb_grpc.AnalysisResultReceiverServiceStub(
            grpc.insecure_channel(f"{address}:{port}"))
        self._timeout = timeout_seconds

    def send_event(
        self,
        *,
        task_id: str,               # 产生该事件的任务（S 端写图谱时关联任务）
        project_id: str = "",       # 归属项目（S 端按项目写图谱/隔离知识）
        event_type: int,            # pb.ANOMALY_EVENT_TYPE_ANOMALY / _WARNING
        event_time_ms: int,         # 实际发生或预测触发时刻
        sequence_ids: list[str],    # 关联序列
        values: list[float],        # 异常/预警数值
        severity: int,              # pb.SEVERITY_LOW / _MEDIUM / _HIGH
        source: int,                # pb.ANOMALY_SOURCE_...
        rule_set_id: str = "",
        rule_instance_id: str = "",
        detection_window: pb.TimeRange | None = None,
        forecast_times_ms: list[int] | None = None,
        trigger_basis: str = "",
    ) -> bool:
        """把异常/预警结果发给 S，S 写图谱。成功返回 True。"""
        msg = pb.AnomalyResultMessage(
            task_id=task_id,
            project_id=project_id,
            event_type=event_type,
            event_time_ms=event_time_ms,
            sequence_ids=list(sequence_ids),
            values=list(values),
            severity=severity,
            source=source,
            rule_set_id=rule_set_id,
            rule_instance_id=rule_instance_id,
            detection_window=detection_window,
            forecast_times_ms=forecast_times_ms,
            trigger_basis=trigger_basis,
        )
        # 退避重试（首次 + 3 次重试，共 4 次）：单次 deadline = self._timeout（默认 1s），
        # 重试间隔 1s/2s/3s，总重试预算 ≈ 10s（4×1s + 1s+2s+3s）。第 4 次仍无响应才返回
        # False，由上层计数可观测，不再单次失败就静默丢失事件。
        backoffs = (1.0, 2.0, 3.0)
        for attempt in range(1, 5):
            check_active()
            try:
                self._stub.ReceiveAnomalyResult(msg, timeout=self._timeout)
                return True
            except grpc.RpcError as e:
                if attempt < 4:
                    wait = backoffs[attempt - 1]
                    logger.warning("[AnalysisResultClient] 调 S 失败（第 %d/4 次），%.0fs 后重试：%s",
                                   attempt, wait, e)
                    time.sleep(wait)
                else:
                    logger.info("[AnalysisResultClient] 调 S 失败（4 次后仍无响应）: %s", e)
        return False
