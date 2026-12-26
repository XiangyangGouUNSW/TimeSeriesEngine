"""按实际训练窗口检查点数和历史查询上限。"""

import unittest
from unittest.mock import Mock

import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from data_types import AlignedWindow, HistoricalDataChunk, SequenceDataScale


class TrainingLimits(unittest.TestCase):
    def setUp(self):
        self.core = Mock()
        self.store = Mock()
        self.store.get.return_value = None
        self.store.is_ready.return_value = False
        self.engine = AnalysisEngine(self.core, Mock(), {
            "forecast_model": {"context_length": 8, "prediction_length": 4,
                               "epochs": 1, "kernel_size": 3, "catboost": {"iterations": 2}},
            "training": {"max_train_points": 0},
        }, self.store)
        self.forecast = pb.ForecastTaskConfig(
            task_id="f", project_id="p", model_key="DLinear", target_sequence_ids=["s"],
            minimum_points=1, forecast_horizon_steps=2)
        self.anomaly = pb.AnomalyTaskConfig(
            task_id="a", project_id="p", sequence_ids=["s", "t"],
            methods=["DISCRETE_OUTLIER"], minimum_points=6)

    def history(self, rows, counts=None):
        ids = ["s", "t"][:len(rows[0])]
        self.core.get_sequence_data_scale.return_value = [
            SequenceDataScale(s, n, 0, n - 1)
            for s, n in zip(ids, counts or [len(rows)] * len(ids))]
        self.core.get_history.return_value = HistoricalDataChunk(
            list(range(len(rows))), ids, rows)
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            list(range(100, 108)), ids, [[1.] * len(ids)] * 8)

    def assert_pending(self, result, reason):
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY, result.message)
        self.assertIn(reason, result.message)
        self.store.save.assert_not_called()
        self.core.get_aligned_real_time_window.assert_not_called()

    def test_continuous_models_require_full_training_window_even_for_short_forecast(self):
        self.history([[float(i)] for i in range(11)])
        for model in ("PatchTST", "DLinear"):
            with self.subTest(model=model):
                self.forecast.model_key = model
                self.assert_pending(self.engine.run_forecast(self.forecast), "需要 12")
        self.history([[float(i)] for i in range(12)])
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual(len(result.values), 2)

    def test_raised_minimum_and_finite_counts_checked_before_filling(self):
        self.forecast.minimum_points = 14
        self.forecast.feature_sequence_ids.append("t")
        self.history([[1., 2.]] * 13 + [[1., float("nan")]], counts=[100, 100])
        self.assert_pending(self.engine.run_forecast(self.forecast), "t=13")
        self.anomaly.minimum_points = 14
        self.assert_pending(self.engine.run_anomaly(self.anomaly), "t=13")

    def test_empty_bucketed_history_does_not_train(self):
        self.forecast.feature_sequence_ids.append("t")
        self.history([[1., 2.]], counts=[100, 100])
        self.core.get_history.return_value = HistoricalDataChunk([], ["s", "t"], [])
        self.assert_pending(self.engine.run_forecast(self.forecast), "训练窗口为空")
        self.assert_pending(self.engine.run_anomaly(self.anomaly), "训练窗口为空")
        self.anomaly.history_range.end_time_ms = 99
        self.assert_pending(self.engine.run_anomaly(self.anomaly), "s=0")

    def test_discrete_default_and_explicit_minimum(self):
        self.history([[1]])
        self.forecast.minimum_points = 0
        self.assert_pending(self.engine.run_forecast(self.forecast), "需要 12")
        self.core.get_history.assert_not_called()
        self.forecast.minimum_points = 1
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual(result.model_version, "constant")

    def test_discrete_with_features_depends_on_feature_types(self):
        self.forecast.feature_sequence_ids.append("t")
        self.history([[1, 0], [2, 1.]])
        self.assert_pending(self.engine.run_forecast(self.forecast), "需要 12")
        self.history([[1, 0]])
        self.assert_pending(self.engine.run_forecast(self.forecast), "需要 2")
        self.history([[1, 0], [2, 0]])
        self.assert_pending(self.engine.run_forecast(self.forecast), "特征")
        self.history([[1, 0], [1, 1]])
        self.assert_pending(self.engine.run_forecast(self.forecast), "目标")
        self.history([[1, 0], [2, 1]])
        result = self.engine.run_forecast(self.forecast)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual(result.model_version, "catboost")

    def test_cap_rechecks_actual_rows_and_keeps_latest(self):
        self.engine.cfg["training"]["max_train_points"] = 5
        self.history([[float(i), 1.] for i in range(7)])
        self.core.get_sequence_data_scale.return_value = [
            SequenceDataScale("s", 100, 0, 99), SequenceDataScale("t", 10, 0, 90)]
        self.forecast.feature_sequence_ids.append("t")
        self.assert_pending(self.engine.run_forecast(self.forecast), "s=5")
        self.core.get_history.assert_called_once_with(
            ["s", "t"], start_time_ms=50, end_time_ms=100, project_id="p")
        self.assert_pending(self.engine.run_anomaly(self.anomaly), "s=5")
        span = self.anomaly.history_range
        span.start_time_ms, span.end_time_ms = 20, 90
        self.assert_pending(self.engine.run_anomaly(self.anomaly), "s=5")
        self.core.get_history.assert_called_with(
            ["s", "t"], start_time_ms=40, end_time_ms=90, project_id="p")
        matrix = self.engine._get_history_matrix("p", ["s", "t"], span)
        self.assertEqual(matrix[:, 0].tolist(), [2., 3., 4., 5., 6.])

    def test_explicit_range_no_cap_short_range_and_future_end(self):
        self.history([[1., 2.]] * 7, counts=[100, 100])
        span = pb.TimeRange(start_time_ms=20, end_time_ms=90)
        self.assertEqual(len(self.engine._get_history_matrix("p", ["s", "t"], span)), 7)
        self.core.get_sequence_data_scale.assert_not_called()
        self.core.get_history.assert_called_once_with(
            ["s", "t"], start_time_ms=20, end_time_ms=90, project_id="p")
        self.engine.cfg["training"]["max_train_points"] = 5
        span.start_time_ms = 88
        self.engine._get_history_matrix("p", ["s", "t"], span)
        self.core.get_history.assert_called_with(
            ["s", "t"], start_time_ms=88, end_time_ms=90, project_id="p")
        span.end_time_ms = 120
        self.engine._get_history_matrix("p", ["s", "t"], span)
        self.core.get_history.assert_called_with(
            ["s", "t"], start_time_ms=95, end_time_ms=120, project_id="p")

    def test_anomaly_defers_only_methods_without_enough_samples(self):
        self.anomaly.minimum_points = 0
        self.anomaly.methods.append("TREND_SHIFT")
        self.engine.cfg["anomaly"] = {"minimum_points_by_method": {
            "DISCRETE_OUTLIER": 5, "TREND_SHIFT": 6}}
        self.history([[1., 1.]] * 5, counts=[100, 100])
        result = self.engine.run_anomaly(self.anomaly)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertIn("TREND_SHIFT", result.message)
        self.assertIn("需要 6", result.message)
        self.store.save.assert_called_once()
        self.assertIn("DISCRETE_OUTLIER", self.store.save.call_args.args[0])
