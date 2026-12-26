"""逐点检测的连续覆盖、重试和数据就绪语义。"""

import unittest
from unittest.mock import Mock, patch

import numpy as np
import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from anomaly_models import GcadAnomalyModel, DbscanAnomalyModel
from data_types import AlignedWindow, HistoricalDataChunk, SequenceDataScale


class AnomalyProgress(unittest.TestCase):
    def setUp(self):
        self.core, self.store, self.sender = Mock(), Mock(), Mock()
        self.store.is_ready.return_value = True
        self.engine = AnalysisEngine(self.core, self.sender, {
            "anomaly": {"max_events_per_run": 500},
        }, self.store)
        self.task = pb.AnomalyTaskConfig(
            project_id="p", task_id="t", sequence_ids=["a", "b"], methods=["CAUSAL_PATTERN"])
        self.data = np.random.default_rng(42).normal(size=(800, 2)).astype("float32")
        self.model = GcadAnomalyModel(tau=70, ff_dim=8, n_block=1, epochs=1, device="cpu")
        self.store.get.return_value = self.model
        self.window(1, 100)

    def window(self, first, last):
        window = AlignedWindow(list(range(first, last + 1)), ["a", "b"],
                               self.data[first - 1:last].tolist())
        self.core.get_aligned_real_time_window.return_value = window
        return window

    def train(self):
        self.model.fit(self.data[300:])
        self.assertTrue(self.model.fitted)
        # 仅为观测每个有效点的位置、核对分数，测试中令全部有效点进入 findings。
        self.model._threshold = -1.0

    def test_gcad_matches_one_pass_across_nonoverlapping_and_overlapping_windows(self):
        self.train()
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual([f.detected_time_ms for f in result.findings], list(range(72, 100)))
        scores = [f.score for f in result.findings]
        for a, b in [(101, 200), (106, 205), (107, 206)]:
            self.window(a, b)
            result = self.engine.run_anomaly(self.task)
            self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
            scores.extend(f.score for f in result.findings)
        events = self.sender.send_event.call_args_list
        self.assertEqual([x.kwargs["event_time_ms"] for x in events], list(range(72, 206)))
        expected = [f["score"] for f in self.model.detect(self.data[:206])]
        np.testing.assert_allclose(scores, expected, rtol=1e-4, atol=1e-5)
        self.assertIn("跳过", self.engine.run_anomaly(self.task).message)
        self.assertEqual(self.sender.send_event.call_count, len(expected))

    def test_normal_interval_and_pending_tail(self):
        self.train()
        self.model._threshold = np.finfo(float).max
        self.window(1, 72)
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY)
        self.assertFalse(self.engine._anomaly_watermarks)
        self.window(1, 100)
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - result.generated_at_ms, 28)
        self.model._threshold = -1.0
        self.window(2, 101)
        result = self.engine.run_anomaly(self.task)
        self.assertEqual([f.detected_time_ms for f in result.findings], [100])
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - result.generated_at_ms, 5)

    def test_zero_time_replay_preserves_sample_but_sends_positive_event_time(self):
        self.train()
        self.window(1, 100).timestamps_ms = list(range(-71, 29))
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.findings[0].detected_time_ms, 0)
        event = self.sender.send_event.call_args_list[0].kwargs
        self.assertEqual(event["event_time_ms"], result.generated_at_ms)
        self.assertGreater(event["event_time_ms"], 0)

    def test_version_isolation_and_missing_segment(self):
        self.train()
        self.task.context_length = 80
        for version in (1, 2):
            result = self.engine.run_anomaly(self.task, version)
            self.assertEqual([f.detected_time_ms for f in result.findings], list(range(92, 100)))
        self.window(121, 220)
        result = self.engine.run_anomaly(self.task, 2)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_FAILED)
        self.assertIn("不连续", result.message)
        # 缺口后从 121 重新积累历史，分段处理所有可用点，不能跨缺口或只取末 80 行。
        self.assertEqual([f.detected_time_ms for f in result.findings], list(range(192, 220)))
        self.engine.invalidate_task("p", "t")
        self.assertFalse(self.engine._anomaly_watermarks)

    def test_invalid_threshold_cannot_report_clean_detection(self):
        self.train()
        self.model._threshold = float("nan")
        with self.assertLogs("analysis_engine", level="ERROR"):
            result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_FAILED)
        self.assertFalse(self.engine._anomaly_watermarks)

    def test_failed_method_retries_without_repeating_successful_method(self):
        self.train()
        self.task.methods.append("DISCRETE_OUTLIER")
        self.task.slide_step_ms = 100
        other = DbscanAnomalyModel()
        other.fit(np.zeros((10, 2)))
        self.store.get.side_effect = lambda key: self.model if "CAUSAL" in key else other
        with patch.object(self.model, "detect", side_effect=RuntimeError("test")), \
                self.assertLogs("analysis_engine", level="ERROR"):
            failed = self.engine.run_anomaly(self.task)
        self.assertEqual(failed.status, pb.ANALYSIS_STATUS_FAILED)
        self.assertIn("CAUSAL_PATTERN", failed.message)
        self.assertTrue(failed.findings)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), 0)
        retried = self.engine.run_anomaly(self.task)
        self.assertEqual([f.detected_time_ms for f in retried.findings], list(range(72, 100)))

    def test_empty_invalid_and_missing_columns(self):
        self.train()
        for first, last in [(1, 0), (1, 100)]:
            window = self.window(first, last)
            for row in window.values:
                row[1] = float("inf")
            result = self.engine.run_anomaly(self.task)
            self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY)
        self.window(1, 100).timestamps_ms[1] = 1
        self.assertEqual(self.engine.run_anomaly(self.task).status, pb.ANALYSIS_STATUS_DATA_NOT_READY)
        self.assertFalse(self.engine._anomaly_watermarks)
        self.sender.send_event.assert_not_called()

    def test_stale_input_cannot_advance_or_be_hidden_by_cached_context(self):
        self.train()
        self.engine.run_anomaly(self.task)
        window = self.window(2, 101)
        last = window.values[-1][0]
        window.values[-1][0] = float("nan")
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY)
        window.values[-1][0] = last
        result = self.engine.run_anomaly(self.task)
        self.assertEqual([f.detected_time_ms for f in result.findings], [100])

    def test_unfit_or_failed_training_cannot_advance_slide(self):
        self.task.minimum_points = 1
        self.task.slide_step_ms = 30
        self.store.get.return_value = None
        self.store.is_ready.return_value = False
        self.core.get_sequence_data_scale.return_value = [
            SequenceDataScale(s, 2, 0, 1) for s in ("a", "b")]
        self.core.get_history.return_value = HistoricalDataChunk(
            [0, 1], ["a", "b"], [[1., 2.], [3., 4.]])
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY)
        self.assertEqual(self.core.get_history.call_args.kwargs["end_time_ms"], 2)
        with patch.object(GcadAnomalyModel, "fit", side_effect=ValueError("test")), \
                self.assertLogs("analysis_engine", level="ERROR"):
            self.assertEqual(self.engine.run_anomaly(self.task).status, pb.ANALYSIS_STATUS_FAILED)
        self.store.save.assert_not_called()
        self.assertFalse(self.engine._anomaly_watermarks)
