"""同一批序列重新采样后，历史查询、实时对齐和训练跨度保持一致。"""

import unittest
from unittest.mock import Mock

import timeseries_analysis_pb2 as analysis_pb
import timeseries_core_pb2 as pb
from analysis_engine import AnalysisEngine
from grpc_client import CoreDataException, GrpcCoreDataClient


class BucketRefresh(unittest.TestCase):
    def setUp(self):
        self.core = GrpcCoreDataClient.__new__(GrpcCoreDataClient)
        self.core._timeout = 1
        self.core._stub = self.stub = Mock()
        self.stub.queryHistoryData.return_value = pb.QueryHistoryDataResponse()
        self.stub.alignWindowData.return_value = pb.AlignWindowDataResponse()
        self.overview = self.stub.queryHistoryOverview.return_value = pb.QueryHistoryOverviewResponse()
        self.a = self.overview.overview.series.add(
            sequence_id="a", point_count=11, first_time=0, last_time=10000)

    def live_bucket(self, ids, project="p", explicit=None):
        self.core.get_aligned_real_time_window(ids, bucket_interval_ms=explicit, project_id=project)
        return self.stub.alignWindowData.call_args.args[0].config.bucket_interval

    def test_refresh_both_directions_and_explicit_history(self):
        slow = self.overview.overview.series.add(
            sequence_id="b", point_count=1, first_time=0, last_time=0)
        self.assertEqual(self.live_bucket(["a", "b"]), 1000)
        slow.point_count, slow.last_time = 6, 10000
        self.core.get_history(["b", "a"], 0, 9000, project_id="p")
        req = self.stub.queryHistoryData.call_args.args[0]
        self.assertEqual((req.start_time, req.end_time, req.granularity), (0, 9000, 2000))
        self.assertEqual(self.live_bucket(["a", "b"]), 2000)
        slow.point_count = 21
        self.assertEqual(self.live_bucket(["a", "b"]), 1000)
        self.core.get_history(["a", "b"], project_id="p")
        self.assertEqual(self.stub.queryHistoryData.call_args.args[0].granularity, 1000)

    def test_project_and_explicit_interval_are_independent(self):
        other = pb.QueryHistoryOverviewResponse()
        other.overview.series.add(sequence_id="a", point_count=3, first_time=0, last_time=10000)
        self.stub.queryHistoryOverview.side_effect = (
            lambda req, timeout: {"p": self.overview, "q": other}[req.project_id])
        self.assertEqual(self.live_bucket(["a"]), 1000)
        self.assertEqual(self.live_bucket(["a"], "q"), 5000)
        self.assertEqual(self.live_bucket(["a"], explicit=750), 750)
        self.assertEqual(self.live_bucket(["a"]), 1000)
        self.assertEqual(self.stub.queryHistoryOverview.call_count, 4)

    def test_single_point_after_reset_does_not_reuse_old_interval(self):
        self.assertEqual(self.live_bucket(["a"]), 1000)
        self.a.point_count, self.a.last_time = 1, 0
        self.core.get_history(["a"], 0, 100, project_id="p")
        self.assertFalse(self.stub.queryHistoryData.call_args.args[0].HasField("granularity"))
        self.stub.alignWindowData.reset_mock()
        window = self.core.get_aligned_real_time_window(["a"], project_id="p")
        self.assertEqual(window.timestamps_ms, [])
        self.stub.alignWindowData.assert_not_called()
        self.assertEqual(self.live_bucket(["a"], explicit=500), 500)

    def test_forecast_waits_for_second_point_after_reset(self):
        self.assertEqual(self.live_bucket(["a"]), 1000)
        self.stub.alignWindowData.reset_mock()
        self.a.point_count, self.a.last_time = 1, 0
        self.stub.queryHistoryData.return_value.data.points.add(
            time=0, sequence_id="a").value.int64_value = 1
        store = Mock()
        store.get.return_value = None
        engine = AnalysisEngine(self.core, None, {}, store)
        task = analysis_pb.ForecastTaskConfig(
            project_id="p", task_id="f", target_sequence_ids=["a"], minimum_points=1)
        result = engine.run_forecast(task)
        self.assertEqual(result.status, analysis_pb.ANALYSIS_STATUS_DATA_NOT_READY, result.message)
        self.assertIn("实时窗口不足", result.message)
        self.stub.alignWindowData.assert_not_called()

    def test_inconsistent_multi_point_overview_still_fails(self):
        self.a.point_count, self.a.last_time = 2, 0
        with self.assertRaises(CoreDataException):
            self.live_bucket(["a"])

    def test_small_endpoint_jitter_does_not_shift_grid_or_training_limit(self):
        engine = AnalysisEngine(self.core, None, {"training": {"max_train_points": 4}})
        for last in (9999, 10001, 10000):
            self.a.last_time = last
            engine._get_history_matrix("p", ["a"])
            req = self.stub.queryHistoryData.call_args.args[0]
            self.assertEqual(req.granularity, 1000)
            self.assertEqual(req.end_time - req.start_time, 4000)
            self.assertEqual(self.live_bucket(["a"]), 1000)
