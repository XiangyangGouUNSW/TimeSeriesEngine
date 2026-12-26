"""低频序列的实时窗口与历史上下文拼接，覆盖实际 Core 客户端的分桶转换。"""

import unittest
from unittest.mock import Mock, patch

import numpy as np

import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as core_pb
from analysis_engine import AnalysisEngine
from anomaly_models import GcadAnomalyModel
from grpc_client import CoreDataUnavailable, GrpcCoreDataClient


HOUR = 3_600_000
IDS = ["y", "x"]


def hour(i):
    # 每小时第 15 分钟采样，观测时刻、实时桶左端和 TDengine 的 _wstart 分别不同。
    return (5000 + i) * HOUR + HOUR // 4


class ContextHistory(unittest.TestCase):
    def setUp(self):
        self.data = np.random.default_rng(13).normal(size=(501, 2)).astype("float32")
        self.core = GrpcCoreDataClient.__new__(GrpcCoreDataClient)
        self.core._timeout = 1
        self.stub = self.core._stub = Mock()
        self.stub.alignWindowData.side_effect = self.align
        self.stub.queryHistoryData.side_effect = self.history
        self.set_live(499)

        self.store, self.sender = Mock(), Mock()
        self.store.is_ready.return_value = True
        self.sender.send_event.return_value = True
        self.fc = self.store.get.return_value
        self.fc.model_type = "dlinear"
        self.fc.forecast.return_value = {"y": [1.] * 36}
        self.engine = AnalysisEngine(self.core, self.sender, {
            "forecast_model": {"type": "dlinear", "context_length": 336, "prediction_length": 36},
        }, self.store)
        self.forecast = pb.ForecastTaskConfig(
            project_id="p", task_id="f", target_sequence_ids=["y"],
            feature_sequence_ids=["x"], forecast_horizon_steps=36)
        self.anomaly = pb.AnomalyTaskConfig(
            project_id="p", task_id="a", sequence_ids=IDS, methods=["CAUSAL_PATTERN"])

    def set_live(self, last, length=72):
        self.last = last
        self.live = range(last + 1 - length, last + 1)
        response = self.stub.queryHistoryOverview.return_value = core_pb.QueryHistoryOverviewResponse()
        for sid in IDS:
            response.overview.series.add(sequence_id=sid, point_count=last + 1,
                                         first_time=hour(0), last_time=hour(last))

    def align(self, request, timeout):
        # Core 在 [start,end) 按查询起点分桶，热窗口外的前导桶没有实测值。
        q = request.window_query
        start = q.start_time if q.HasField("start_time") else hour(self.last) + 1 - 72 * HOUR
        end = q.end_time if q.HasField("end_time") else hour(self.last) + 1
        bucket = request.config.bucket_interval
        result = core_pb.AlignWindowDataResponse()
        if not self.live:
            return result
        observed = {(hour(i) - start) // bucket: i for i in self.live if start <= hour(i) < end}
        for k, left in enumerate(range(start, end, bucket)):
            sample = result.aligned_data.samples.add(time=left)
            if k not in observed:
                result.operation.code = core_pb.OPERATION_CODE_PARTIAL_SUCCESS
                continue
            for sid, v in zip(IDS, self.data[observed[k]]):
                sample.values.add(sequence_id=sid).value.double_value = float(v)
        return result

    def history(self, request, timeout):
        # 先按实测时间筛选，再给每个点标记整点桶左端，按列返回。
        result = core_pb.QueryHistoryDataResponse()
        for j, sid in enumerate(IDS):
            for i in range(self.last + 1):
                if request.start_time <= hour(i) < request.end_time:
                    left = hour(i) - hour(i) % request.granularity
                    point = result.data.points.add(time=left, sequence_id=sid)
                    point.value.double_value = float(self.data[i, j])
        return result

    def assert_history(self, start, end):
        self.stub.queryHistoryData.assert_called_once()
        request = self.stub.queryHistoryData.call_args.args[0]
        self.assertEqual((request.project_id, list(request.sequence_ids)), ("p", IDS))
        self.assertEqual((request.start_time, request.end_time, request.granularity),
                         (start, end, HOUR))

    def test_hourly_forecast_only_fetches_missing_264_buckets(self):
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        request = self.stub.alignWindowData.call_args.args[0]
        self.assertEqual(request.project_id, "p")
        self.assertEqual(request.window_query, core_pb.QueryWindowDataRequest(
            project_id="p", sequence_ids=IDS))
        self.assertEqual(request.config.bucket_interval, HOUR)
        self.assertEqual([s.sequence_id for s in request.config.sequences], IDS)
        # 首个实时桶 [hour(427)+1, hour(428)+1)，不把该桶的值再取进历史。
        self.assert_history(hour(163) + 1, hour(427) + 1)
        np.testing.assert_array_equal(self.fc.forecast.call_args.args[0], self.data[164:500])
        self.assertEqual(list(result.timestamps_ms), [hour(i) for i in range(500, 536)])

    def test_observation_window_excludes_left_endpoint_includes_last(self):
        self.forecast.observation_window_ms = 335 * HOUR
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY, result.message)
        q = self.stub.alignWindowData.call_args.args[0].window_query
        self.assertEqual((q.start_time, q.end_time), (hour(164) + 1, hour(499) + 1))
        self.stub.queryHistoryData.assert_not_called()
        self.fc.forecast.assert_not_called()

        self.forecast.observation_window_ms += 1
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        q = self.stub.alignWindowData.call_args.args[0].window_query
        self.assertEqual((q.start_time, q.end_time), (hour(164), hour(499) + 1))
        self.assert_history(hour(164), hour(428))
        np.testing.assert_array_equal(self.fc.forecast.call_args.args[0], self.data[164:500])

    def test_long_observation_window_still_limits_core_buckets_to_model_input(self):
        self.forecast.observation_window_ms = 900 * HOUR
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        query = self.stub.alignWindowData.call_args.args[0].window_query
        self.assertLessEqual(query.end_time - query.start_time, 336 * HOUR)
        self.assert_history(hour(163) + 1, hour(427) + 1)
        np.testing.assert_array_equal(self.fc.forecast.call_args.args[0], self.data[164:500])

    def test_empty_live_cannot_use_history_alone(self):
        self.set_live(499, length=0)
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY, result.message)
        self.stub.queryHistoryData.assert_not_called()
        self.fc.forecast.assert_not_called()

    def test_gap_in_live_window_cannot_be_patched_with_an_older_bucket(self):
        def with_gap(request, timeout):
            response = self.align(request, timeout)
            del response.aligned_data.samples[10]
            return response

        self.stub.alignWindowData.side_effect = with_gap
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY, result.message)
        self.stub.queryHistoryData.assert_not_called()
        self.fc.forecast.assert_not_called()

    def test_incomplete_or_misaligned_prefix_cannot_reach_forecaster(self):
        get_history = self.core.get_history
        for case in ("gap", "order", "column", "unfinished", "off_grid"):
            with self.subTest(case=case):
                def incomplete(*args, **kwargs):
                    chunk = get_history(*args, **kwargs)
                    if case == "gap":
                        chunk.timestamps_ms.pop(2)
                        chunk.values.pop(2)
                    elif case == "order":
                        chunk.timestamps_ms.reverse()
                        chunk.values.reverse()
                    elif case == "column":
                        chunk.values[2][1] = float("nan")
                    elif case == "unfinished":
                        chunk.is_last_chunk = False
                    else:
                        chunk.timestamps_ms[2] += 1
                    return chunk

                with patch.object(self.core, "get_history", side_effect=incomplete):
                    result = self.engine.run_forecast(self.forecast)
                self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY, result.message)
                self.fc.forecast.assert_not_called()

    def test_failed_history_query_produces_no_forecast(self):
        self.stub.queryHistoryData.side_effect = CoreDataUnavailable("offline")
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_UPSTREAM_UNAVAILABLE, result.message)
        self.assertFalse(result.values)
        self.fc.forecast.assert_not_called()
        self.sender.send_event.assert_not_called()

    def test_failed_gcad_prefix_does_not_advance_progress(self):
        model = GcadAnomalyModel(tau=70, device="cpu")
        model.fitted = True
        self.store.get.return_value = model
        self.stub.queryHistoryData.side_effect = CoreDataUnavailable("offline")
        result = self.engine.run_anomaly(self.anomaly)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_UPSTREAM_UNAVAILABLE, result.message)
        self.assertFalse(result.findings)
        self.assertFalse(self.engine._anomaly_watermarks)
        self.sender.send_event.assert_not_called()

    def test_short_hot_window_limits_future_rechecks_after_bootstrap(self):
        model = GcadAnomalyModel(tau=70, device="cpu")
        model.fitted = True
        model.detect = Mock(return_value=[])
        self.store.get.return_value = model
        for last in (450, 461, 472):
            self.set_live(last, length=12)
            result = self.engine.run_anomaly(self.anomaly)
            self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
            due = self.engine.anomaly_due_epoch("p", "a")
            self.assertEqual(due - result.generated_at_ms, 11 * HOUR)
        self.stub.queryHistoryData.assert_called_once()
        self.assertEqual([len(call.args[0]) for call in model.detect.call_args_list], [73, 83, 83])

    def test_gcad_scores_live_points_once_with_one_historical_bucket(self):
        model = GcadAnomalyModel(tau=70, ff_dim=8, n_block=1, epochs=1, device="cpu")
        model.fit(np.random.default_rng(23).normal(size=(500, 2)).astype("float32"))
        self.assertTrue(model.fitted)
        model._threshold = -1.  # 使每个可评分点都进入结果，以核对是否漏报、重报。
        self.store.get.return_value = model
        self.set_live(499, length=1)
        result = self.engine.run_anomaly(self.anomaly)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY, result.message)
        self.stub.queryHistoryData.assert_not_called()
        self.sender.send_event.assert_not_called()

        with patch.object(model, "detect", wraps=model.detect) as detect:
            for last in (499, 500):
                self.set_live(last)
                result = self.engine.run_anomaly(self.anomaly)
                self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
                self.assertEqual([f.detected_time_ms for f in result.findings], [hour(last - 1)])
                np.testing.assert_array_equal(detect.call_args.args[0], self.data[last - 72:last + 1])
            self.assertFalse(self.engine.run_anomaly(self.anomaly).findings)
            self.assertEqual(detect.call_count, 2)
        self.assert_history(hour(426) + 1, hour(427) + 1)
        self.assertEqual([c.kwargs["event_time_ms"] for c in self.sender.send_event.call_args_list],
                         [hour(498), hour(499)])
