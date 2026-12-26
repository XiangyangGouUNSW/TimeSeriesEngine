"""离散目标预测不能把缺失或异常的协变量预测当作真实工况。"""

import unittest
from unittest.mock import Mock

import numpy as np

import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as cpb
from analysis_engine import AnalysisEngine
from catboost_forecaster import CatBoostForecaster
from data_types import AlignedWindow, SequenceDataScale


class DiscreteFeatures(unittest.TestCase):
    def setUp(self):
        self.ids = ["target", "gear", "temp", "speed"]
        self.window = [[1, 3, 2., 3.], [2, 0, 4., 5.]]
        self.fc = CatBoostForecaster(self.ids, "target", {
            "target": "discrete", "gear": "discrete", "temp": "continuous",
            "speed": "continuous"}, context_length=2, prediction_length=2)
        self.fc._patchtst = self.continuous = Mock()
        self.fc._model = self.tree = Mock()
        self.tree.predict.return_value = [0.25, 0.5]

    def test_mixed_features_preserve_training_order_and_real_zero(self):
        self.continuous.forecast.return_value = {"speed": [2., 0.], "temp": [0., 3.]}
        self.assertEqual(self.fc.forecast(self.window), {"target": [0.25, 0.5]})
        features = self.tree.predict.call_args.args[0]
        self.assertEqual(features.dtype, np.float32)
        np.testing.assert_array_equal(features, [[0., 2., 0.], [3., 0., 0.]])

    def test_discrete_only_uses_last_valid_state_without_continuous_model(self):
        fc = CatBoostForecaster(["target", "gear"], "target",
                                {"target": "discrete", "gear": "discrete"})
        fc._model = self.tree
        self.tree.predict.return_value = 0.25
        self.assertEqual(fc.forecast([[1, 0], [2, np.nan]], steps=1), {"target": [0.25]})
        np.testing.assert_array_equal(self.tree.predict.call_args.args[0], [[0.]])
        with self.assertRaises(ValueError):
            fc.forecast([[1, np.nan], [2, np.nan]], steps=1)
        self.tree.predict.assert_called_once()

    def test_missing_model_or_invalid_continuous_column_never_reaches_tree(self):
        self.fc._patchtst = None
        with self.assertRaises(RuntimeError):
            self.fc.forecast(self.window)
        self.fc._patchtst = self.continuous
        for invalid in (None, [], [1.], [1., 2., 3.], [[1.], [2.]], 3.,
                        [0., np.nan], [np.inf, 1.], [-np.inf, 2.], [0., 1e40]):
            with self.subTest(invalid=invalid):
                columns = {"temp": [1., 2.]}
                if invalid is not None:
                    columns["speed"] = invalid
                self.continuous.forecast.return_value = columns
                with self.assertRaisesRegex(ValueError, "speed"):
                    self.fc.forecast(self.window)
        self.tree.predict.assert_not_called()

    def test_invalid_tree_output_is_not_truncated_or_returned(self):
        self.continuous.forecast.return_value = {"speed": [2., 0.], "temp": [0., 3.]}
        for invalid in ([1., 2., 3.], [1.], [[1.], [2.]], [1., np.nan], [1., np.inf]):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.tree.predict.return_value = invalid
                self.fc.forecast(self.window)

    def test_failed_feature_forecast_does_not_check_constraints_or_send_warning(self):
        core, store, sender = Mock(), Mock(), Mock()
        store.get.return_value = self.fc
        core.get_sequence_data_scale.return_value = [SequenceDataScale(s, 20, 1, 20)
                                                     for s in self.ids]
        core.get_aligned_real_time_window.return_value = AlignedWindow([19, 20], self.ids, self.window)
        core.check_constraints.return_value = False, [cpb.ConstraintViolation(constraint_id="r")]
        engine = AnalysisEngine(core, sender, {"forecast_model": {
            "context_length": 2, "prediction_length": 2}}, store)
        task = pb.ForecastTaskConfig(task_id="f", project_id="p", target_sequence_ids=["target"],
                                     feature_sequence_ids=self.ids[1:], forecast_horizon_steps=2)
        task.semantic_context.constraint_ids.append("r")
        self.continuous.forecast.side_effect = [
            {}, {"temp": [1., 2.], "speed": [3., np.inf]}, RuntimeError("子模型失败")]
        for _ in range(3):
            result = engine.run_forecast(task)
            self.assertEqual(result.status, pb.ANALYSIS_STATUS_FAILED, result.message)
            self.assertFalse(result.values)
            self.assertFalse(result.risk_findings)
        core.check_constraints.assert_not_called()
        sender.send_event.assert_not_called()
        self.tree.predict.assert_not_called()
