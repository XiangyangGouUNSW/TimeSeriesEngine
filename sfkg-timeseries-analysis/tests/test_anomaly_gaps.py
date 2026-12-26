"""验证异常检测在时间轴断档和滑步不足时的评分范围与下次到期时间。"""

import unittest
from unittest.mock import Mock

import numpy as np
import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from anomaly_models import DbscanAnomalyModel, GcadAnomalyModel, TrendShiftAnomalyModel
from data_types import AlignedWindow
from execution import execution_scope


class AnomalyGaps(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = np.random.default_rng(42).normal(size=(800, 2)).astype("float32")
        cls.gcad = GcadAnomalyModel(tau=70, ff_dim=8, n_block=1, epochs=1, device="cpu")
        cls.gcad.fit(cls.data[300:])
        # 仅为核对所有可评分点的位置和分数。
        cls.gcad._threshold = -1.0

    def setUp(self):
        self.core, self.sender, self.store = Mock(), Mock(), Mock()
        self.store.is_ready.return_value = True
        self.store.get.return_value = self.gcad
        self.sender.send_event.return_value = True
        self.engine = AnalysisEngine(self.core, self.sender, {}, self.store)
        self.task = pb.AnomalyTaskConfig(project_id="p", task_id="t", sequence_ids=["a", "b"],
                                         methods=["CAUSAL_PATTERN"])

    def detect(self, times, rows=None):
        times = list(times)
        if rows is None:
            rows = self.data[np.array(times) - 1].tolist()
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(times, ["a", "b"], rows)
        return self.engine.run_anomaly(self.task)

    @staticmethod
    def times(result):
        return [f.detected_time_ms for f in result.findings]

    def test_interior_gap_scores_each_side_with_its_own_context(self):
        self.detect(range(1, 101))
        self.sender.send_event.reset_mock()
        result = self.detect([*range(101, 106), *range(121, 216)])
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_FAILED)
        self.assertIn("105 至 121", result.message)
        self.assertEqual(self.times(result), [*range(100, 105), *range(192, 215)])
        expected = self.gcad.detect(self.data[120:215])
        np.testing.assert_allclose([f.score for f in result.findings[5:]],
                                   [f["score"] for f in expected], rtol=1e-4, atol=1e-5)
        for call in self.sender.send_event.call_args_list:
            span = call.kwargs["detection_window"]
            self.assertTrue(span.end_time_ms <= 105 or span.start_time_ms >= 121)

    def test_short_tail_after_gap_resumes_with_single_sample_updates(self):
        self.detect(range(1, 101))
        result = self.detect([101, 102, 200, 201])
        self.assertEqual(self.times(result), [100, 101])
        self.assertIn("连续新段仅 2 点", result.message)
        self.assertEqual(self.detect([202]).status, pb.ANALYSIS_STATUS_DATA_NOT_READY)
        self.assertEqual(self.times(self.detect(range(203, 273))), [271])
        self.assertEqual(self.times(self.detect([273])), [272])

    def test_single_sample_across_gap_cannot_reuse_earlier_context(self):
        self.detect(range(1, 101))
        gap = self.detect([120])
        self.assertEqual(gap.status, pb.ANALYSIS_STATUS_FAILED)
        self.assertFalse(gap.findings)
        self.assertIn("100 至 120", gap.message)
        self.assertEqual(self.times(self.detect(range(121, 193))), [191])

    def use_trend(self):
        model = TrendShiftAnomalyModel(window=3)
        model.fit(np.zeros((20, 2)))
        self.store.get.return_value = model
        self.task.methods[:] = ["TREND_SHIFT"]

    def test_trend_first_window_with_multiple_gaps_and_a_short_final_segment(self):
        self.use_trend()
        result = self.detect([1, 2, 3, 4, 5, 20, 21, 22, 23, 50], [[10., 10.]] * 10)
        self.assertIn("共 2 处", result.message)
        self.assertEqual(self.times(result), [4, 5, 23])
        self.assertEqual(self.times(self.detect([51, 52, 53], [[10., 10.]] * 3)), [53])

    def test_missing_value_before_gap_is_not_a_stale_latest_sample(self):
        self.use_trend()
        rows = [[10., 10.]] * 3 + [[np.nan, 10.]] + [[10., 10.]] * 6
        result = self.detect([1, 2, 3, 4, *range(20, 26)], rows)
        self.assertNotIn("最新采样点", result.message)
        self.assertEqual(self.times(result), [4, 23, 24, 25])

    def test_missing_column_skips_only_the_affected_old_segment(self):
        self.use_trend()
        rows = [[np.nan, 10.]] * 4 + [[10., 10.]] * 6
        result = self.detect([1, 2, 3, 4, *range(20, 26)], rows)
        self.assertIn("本轮未评分", result.message)
        self.assertIn("1 至 4", result.message)
        self.assertEqual(self.times(result), [23, 24, 25])

    def test_missing_latest_value_after_gap_cannot_advance_progress(self):
        self.use_trend()
        ticks = [1, 2, 3, 4, *range(20, 26)]
        result = self.detect(ticks, [[10., 10.]] * 9 + [[np.nan, 10.]])
        self.assertIn("最新采样点", result.message)
        self.assertFalse(self.engine._anomaly_watermarks)
        self.sender.send_event.assert_not_called()
        self.assertEqual(self.times(self.detect(ticks, [[10., 10.]] * 10)), [4, 23, 24, 25])

    def test_sampling_step_is_robust_to_jitter_and_last_gap(self):
        model = DbscanAnomalyModel()
        model.fit(np.zeros((8, 2)))
        self.store.get.return_value = model
        self.task.methods[:] = ["DISCRETE_OUTLIER"]
        first = self.detect([100, 200, 301, 400, 530], [[10., 10.]] * 5)
        self.assertEqual(first.status, pb.ANALYSIS_STATUS_SUCCESS)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - first.generated_at_ms, 500)
        gap = self.detect([630, 730, 100730], [[10., 10.]] * 3)
        self.assertEqual(gap.status, pb.ANALYSIS_STATUS_FAILED)
        self.assertEqual(self.times(gap), [630, 730, 100730])
        self.assertLessEqual(self.engine.anomaly_due_epoch("p", "t"), gap.generated_at_ms + 500)
        next_point = self.detect([100830], [[10., 10.]])
        self.assertEqual(next_point.status, pb.ANALYSIS_STATUS_SUCCESS)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - next_point.generated_at_ms, 500)

    def test_slower_new_sampling_cannot_hide_a_gap_at_the_boundary(self):
        self.use_trend()
        self.detect(range(1, 6), [[10., 10.]] * 5)
        gap = self.detect([10, 15, 20, 25, 30], [[10., 10.]] * 5)
        self.assertIn("5 至 10", gap.message)
        self.assertEqual(self.times(gap), [25, 30])
        next_point = self.detect([35], [[10., 10.]])
        self.assertEqual(self.times(next_point), [35])
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - next_point.generated_at_ms, 25)

    def test_two_new_points_can_confirm_a_slower_sampling_period(self):
        self.use_trend()
        self.detect(range(1, 6), [[10., 10.]] * 5)
        gap = self.detect([10, 15], [[10., 10.]] * 2)
        self.assertIn("5 至 10", gap.message)
        self.assertFalse(gap.findings)
        resumed = self.detect([20, 25], [[10., 10.]] * 2)
        self.assertEqual(resumed.status, pb.ANALYSIS_STATUS_SUCCESS)
        self.assertEqual(self.times(resumed), [25])
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - resumed.generated_at_ms, 25)
        self.assertEqual(self.times(self.detect([30, 35], [[10., 10.]] * 2)), [30, 35])

    def test_slide_waits_only_for_remainder_and_leaves_manual_and_fixed_runs_alone(self):
        self.task.slide_step_ms = 1000
        self.detect(range(1, 101))
        skipped = self.detect([1099], [[1., 2.]])
        self.assertIn("跳过", skipped.message)
        due = self.engine.anomaly_due_epoch("p", "t")
        self.assertEqual(due - skipped.generated_at_ms, 1)
        with execution_scope(lambda action: action(), manual=True):
            self.detect([200])
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), due)
        self.task.run_interval_seconds = 60
        self.detect([200])
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), due)

    def test_earliest_remaining_slide_among_methods_wins(self):
        self.task.slide_step_ms = 1000
        self.detect(range(1, 101))
        trend = TrendShiftAnomalyModel(window=3)
        trend.fit(np.zeros((20, 2)))
        self.store.get.side_effect = lambda key: self.gcad if "CAUSAL" in key else trend
        self.task.methods[:] = ["TREND_SHIFT"]
        self.detect(range(101, 201))
        self.task.methods.append("CAUSAL_PATTERN")
        skipped = self.detect([1099], [[1., 2.]])
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - skipped.generated_at_ms, 1)

    def test_completed_method_does_not_delay_another_pending_slide(self):
        self.task.slide_step_ms = 1000
        discrete, trend = DbscanAnomalyModel(), TrendShiftAnomalyModel(window=3)
        for model in (discrete, trend):
            model.fit(np.zeros((20, 2)))
        self.store.get.side_effect = lambda key: discrete if "DISCRETE" in key else trend
        self.task.methods[:] = ["DISCRETE_OUTLIER"]
        self.detect(range(1, 101), [[0., 0.]] * 100)
        self.task.methods[:] = ["TREND_SHIFT"]
        self.detect(range(2, 102), [[0., 0.]] * 100)
        self.task.methods.append("DISCRETE_OUTLIER")
        result = self.detect(range(101, 1101), [[0., 0.]] * 1000)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t") - result.generated_at_ms, 1)
