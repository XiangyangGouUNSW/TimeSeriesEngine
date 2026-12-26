"""异频目标只在趋势检测时分开取数，联合模型仍按原列顺序对齐。"""
import tempfile
import unittest
from unittest.mock import Mock

import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as cpb
from analysis_engine import AnalysisEngine
from grpc_client import GrpcCoreDataClient
from training_loop import ModelStore


class TrendSampling(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        core = GrpcCoreDataClient.__new__(GrpcCoreDataClient)
        core._timeout, core._stub = 1, Mock()
        self.history_requests, self.live_requests = [], []
        self.rates = {"slow": 10000, "fast": 1000, "other": 1000}
        self.end = 200000
        self.stopped = {}
        self.spike = {"fast"}
        core._stub.queryHistoryOverview.side_effect = self.overview
        core._stub.queryHistoryData.side_effect = self.history
        core._stub.alignWindowData.side_effect = self.window
        self.sender = Mock()
        self.sender.send_event.return_value = True
        self.engine = AnalysisEngine(core, self.sender, {}, ModelStore(folder.name))
        self.task = pb.AnomalyTaskConfig(
            task_id="t", project_id="p", sequence_ids=["slow", "fast"],
            methods=["TREND_SHIFT"], minimum_points=15)

    def overview(self, req, timeout):
        response = cpb.QueryHistoryOverviewResponse()
        for sid in req.sequence_ids:
            interval = self.rates[sid]
            if not interval:
                continue
            count = self.stopped.get(sid, self.end) // interval
            response.overview.series.add(sequence_id=sid, point_count=count + 1,
                                         first_time=0, last_time=count * interval)
        return response

    def history(self, req, timeout):
        self.assertEqual(req.project_id, "p")
        self.history_requests.append((tuple(req.sequence_ids), req.granularity,
                                      req.start_time, req.end_time))
        response = cpb.QueryHistoryDataResponse()
        for t in range(req.start_time, req.end_time, req.granularity):
            for sid in req.sequence_ids:
                response.data.points.add(sequence_id=sid, time=t).value.double_value = 0.
        return response

    def window(self, req, timeout):
        self.assertEqual(req.project_id, "p")
        ids = tuple(req.window_query.sequence_ids)
        step = req.config.bucket_interval
        self.live_requests.append((ids, step))
        response = cpb.AlignWindowDataResponse()
        for t in range(0, self.end + 1, step):
            sample = response.aligned_data.samples.add(time=t)
            for sid in ids:
                value = 10. if t == self.end and sid in self.spike else 0.
                sample.values.add(sequence_id=sid).value.double_value = value
        return response

    def run_task(self):
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        return [(f.anomaly_type, f.detected_time_ms, tuple(f.related_sequence_ids))
                for f in result.findings]

    def test_sparse_feature_cannot_reduce_target_training_or_live_points(self):
        self.rates["slow"] = 100000
        self.task.semantic_context.sequences.add(sequence_id="slow", role="FEATURE")
        self.task.semantic_context.sequences.add(sequence_id="fast", role="TARGET")
        self.task.history_range.CopyFrom(pb.TimeRange(start_time_ms=10000, end_time_ms=30000))
        self.assertEqual(self.run_task(), [("TREND_SHIFT", 200000, ("fast",))])
        self.assertEqual(self.history_requests, [(("fast",), 1000, 10000, 30000)])
        self.assertEqual(self.live_requests, [(("fast",), 1000)])
        self.assertEqual(self.run_task(), [])
        self.assertEqual(len(self.history_requests), 1)

    def test_keep_column_ids_fast_progress_and_shared_same_rate_window(self):
        self.task.sequence_ids.append("other")
        self.spike = {"slow"}
        self.assertEqual(self.run_task(), [("TREND_SHIFT", 200000, ("slow",))])
        self.assertEqual(self.live_requests, [(("slow",), 10000), (("fast", "other"), 1000)])
        self.end += 1000
        self.spike = {"fast", "other"}
        self.assertEqual(self.run_task(), [
            ("TREND_SHIFT", 201000, ("fast",)), ("TREND_SHIFT", 201000, ("other",))])
        self.assertEqual(self.sender.send_event.call_count, 3)
        self.assertEqual(len(self.history_requests), 2)

    def test_multivariate_model_still_uses_original_columns_and_bucket(self):
        self.task.methods.append("DISCRETE_OUTLIER")
        self.task.history_range.CopyFrom(pb.TimeRange(start_time_ms=0, end_time_ms=200000))
        hits = self.run_task()
        self.assertIn(("TREND_SHIFT", 200000, ("fast",)), hits)
        self.assertIn(("DISCRETE_OUTLIER", 200000, ("fast",)), hits)
        self.assertIn((("slow", "fast"), 10000), self.live_requests)
        self.assertIn((("slow", "fast"), 10000, 0, 200000), self.history_requests)

    def test_explicit_range_too_short_for_one_group(self):
        self.task.history_range.CopyFrom(pb.TimeRange(start_time_ms=0, end_time_ms=20000))
        self.assertEqual(self.run_task(), [("TREND_SHIFT", 200000, ("fast",))])
        self.assertNotIn((("slow", "fast"), 10000), self.live_requests)
        self.assertEqual(self.live_requests, [(("fast",), 1000)])

    def test_target_without_data_waits_without_blocking_other_groups(self):
        self.rates["other"] = None
        self.task.sequence_ids.append("other")
        self.assertEqual(self.run_task(), [("TREND_SHIFT", 200000, ("fast",))])
        self.assertFalse(any("other" in r[0] for r in self.history_requests + self.live_requests))
        self.rates["other"] = 2000
        self.spike = {"other"}
        self.assertEqual(self.run_task(), [("TREND_SHIFT", 200000, ("other",))])

    def test_missing_fast_update_never_defers_fast_task_by_slow_period(self):
        self.spike.clear()
        self.assertFalse(self.run_task())
        self.stopped["fast"] = self.end
        self.end += 90000
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - result.generated_at_ms, 1000)
