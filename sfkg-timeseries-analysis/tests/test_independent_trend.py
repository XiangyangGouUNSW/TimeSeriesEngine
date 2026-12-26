"""单测点的趋势检测不依赖其它列，跨轮进度和训练门槛也要独立。"""

import tempfile
import unittest
from unittest.mock import Mock, patch

import numpy as np
import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as cpb
from analysis_engine import AnalysisEngine
from anomaly_models import TrendShiftAnomalyModel
from data_types import AlignedWindow, HistoricalDataChunk, SequenceDataScale
from grpc_client import GrpcCoreDataClient
from task_registry import TaskKind
from training_loop import ModelStore


class IndependentTrend(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.core, self.sender = Mock(), Mock()
        self.sender.send_event.return_value = True
        self.engine = AnalysisEngine(self.core, self.sender, {}, ModelStore(tmp.name))
        self.ids = ["a", "b"]
        self.task = pb.AnomalyTaskConfig(task_id="t", project_id="p", sequence_ids=self.ids,
                                        methods=["TREND_SHIFT"], minimum_points=15)
        self.history(20)
        self.live([20., np.nan])

    def history(self, b_count):
        self.core.get_sequence_data_scale.return_value = [
            SequenceDataScale("a", 20, 1, 20), SequenceDataScale("b", b_count, 1, b_count)]
        self.core.get_history.return_value = HistoricalDataChunk(
            list(range(1, 21)), self.ids,
            [[0., 0. if i < b_count else np.nan] for i in range(20)])

    def live(self, last):
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            list(range(21, 32)), self.ids, [[0., 0.]] * 10 + [last])

    def detect(self, expected, status=pb.ANALYSIS_STATUS_SUCCESS):
        self.sender.reset_mock()
        r = self.engine.run_anomaly(self.task)
        self.assertEqual(status, r.status, r.message)
        self.assertEqual([(f.detected_time_ms, list(f.related_sequence_ids))
                          for f in r.findings], expected)
        self.assertEqual([(c.kwargs["event_time_ms"], c.kwargs["sequence_ids"])
                          for c in self.sender.send_event.call_args_list], expected)
        return r

    def test_late_target_replays_without_repeating_other_target(self):
        r = self.detect([(31, ["a"])])
        self.assertIn("b", r.message)
        self.live([20., 20.])
        self.detect([(31, ["b"])])
        self.detect([])
        self.core.get_history.assert_called_once()
        self.assertEqual(self.core.get_aligned_real_time_window.call_count, 3)

    def test_cold_start_partial_training_then_recovery(self):
        self.history(5)
        r = self.detect([(31, ["a"])])
        self.assertIn("b", r.message)
        self.assertTrue(self.engine.needs_training(self.task, TaskKind.ANOMALY))
        window = self.core.get_aligned_real_time_window.return_value
        window.timestamps_ms.append(32)
        window.values.append([0., np.nan])
        with patch.object(self.engine.store, "save", wraps=self.engine.store.save) as save:
            self.detect([(32, ["a"])])
            save.assert_not_called()
        self.core.get_history.assert_called_once()
        self.history(20)
        window.values[-1][1] = 20.
        self.detect([(32, ["b"])])
        self.assertFalse(self.engine.needs_training(self.task, TaskKind.ANOMALY))

    def test_change_to_minimum_points_rechecks_cached_targets(self):
        self.history(5)
        self.detect([(31, ["a"])])
        self.task.minimum_points = 25
        self.detect([], pb.ANALYSIS_STATUS_DATA_NOT_READY)

    def test_late_training_obeys_configured_range(self):
        self.task.history_range.start_time_ms = 3
        self.task.history_range.end_time_ms = 19
        self.history(5)
        self.detect([(31, ["a"])])
        self.history(20)
        self.live([20., 20.])
        self.detect([(31, ["b"])])
        self.assertEqual([(c.kwargs["start_time_ms"], c.kwargs["end_time_ms"])
                          for c in self.core.get_history.call_args_list], [(3, 19), (3, 19)])

    def test_failed_fit_does_not_publish_partial_baseline_or_block_peer(self):
        original = TrendShiftAnomalyModel.fit

        def fail_second(model, history):
            original(model, history)
            if model.target_index == 1:
                raise ValueError("训练未完成")

        self.live([20., 20.])
        with patch.object(TrendShiftAnomalyModel, "fit", fail_second), \
                self.assertLogs("analysis_engine", level="ERROR"):
            self.detect([(31, ["a"])], pb.ANALYSIS_STATUS_FAILED)
        self.assertTrue(self.engine.needs_training(self.task, TaskKind.ANOMALY))
        self.detect([(31, ["b"])])
        self.assertFalse(self.engine.needs_training(self.task, TaskKind.ANOMALY))

    def test_lagging_target_catches_up_after_both_started(self):
        self.live([0., 0.])
        self.detect([])
        window = self.core.get_aligned_real_time_window.return_value
        window.timestamps_ms.append(32)
        window.values.append([np.nan, 20.])
        r = self.detect([(32, ["b"])])
        self.assertLessEqual(self.engine.anomaly_due_epoch("p", "t"), r.generated_at_ms + 1)
        window.values[-1][0] = 20.
        window.timestamps_ms.append(33)
        window.values.append([0., 0.])
        self.detect([(32, ["a"]), (33, ["a"]), (33, ["b"])])
        self.detect([])

    def test_feature_missing_throughout_does_not_gate_trend(self):
        self.history(0)
        self.task.semantic_context.sequences.add(sequence_id="a", role="TARGET")
        self.task.semantic_context.sequences.add(sequence_id="b", role="FEATURE")
        self.task.history_range.start_time_ms = 1
        self.task.history_range.end_time_ms = 21
        self.core.get_aligned_real_time_window.return_value.values = (
            [[0., np.nan]] * 10 + [[20., np.nan]])
        self.detect([(31, ["a"])])
        self.assertFalse(self.engine.needs_training(self.task, TaskKind.ANOMALY))

    def test_delayed_column_does_not_relax_multi_variable_checks(self):
        self.task.methods.append("DISCRETE_OUTLIER")
        first = self.detect([(31, ["a"])])
        self.assertIn("DISCRETE_OUTLIER", first.message)
        self.live([20., 0.])
        self.detect([(31, ["a"])])

    def test_missing_all_latest_points_cannot_advance(self):
        self.live([np.nan, np.nan])
        self.detect([], pb.ANALYSIS_STATUS_DATA_NOT_READY)
        self.assertFalse(self.engine._anomaly_watermarks)
        self.live([20., 20.])
        self.detect([(31, ["a"]), (31, ["b"])])

    def test_grpc_preserves_valid_target_if_other_never_started(self):
        core = GrpcCoreDataClient.__new__(GrpcCoreDataClient)
        core._timeout, core._stub = 1, Mock()
        self.engine.core = core
        overview = core._stub.queryHistoryOverview.return_value = cpb.QueryHistoryOverviewResponse()
        overview.overview.series.add(sequence_id="a", point_count=31, first_time=1, last_time=31)
        history = core._stub.queryHistoryData.return_value = cpb.QueryHistoryDataResponse()
        aligned = core._stub.alignWindowData.return_value = cpb.AlignWindowDataResponse()
        aligned.operation.code = cpb.OPERATION_CODE_PARTIAL_SUCCESS
        for t in range(1, 21):
            history.data.points.add(time=t, sequence_id="a").value.double_value = 0.
        for t in range(21, 32):
            sample = aligned.aligned_data.samples.add(time=t)
            sample.values.add(sequence_id="a").value.double_value = 20. if t == 31 else 0.
        self.detect([(31, ["a"])])
        core._stub.alignWindowData.assert_called_once()
