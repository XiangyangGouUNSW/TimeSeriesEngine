"""离散因变量只用真实标签训练，连续特征仍按原时间轴训练。"""

import unittest
from unittest.mock import Mock, patch

import numpy as np

import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from catboost_forecaster import CatBoostForecaster
from data_types import HistoricalDataChunk, SequenceDataScale


class DiscreteLabels(unittest.TestCase):
    def setUp(self):
        self.core = Mock()
        self.store = Mock()
        self.store.get.return_value = None
        self.config = {"forecast_model": {"context_length": 4, "prediction_length": 2}}
        self.engine = AnalysisEngine(self.core, None, self.config, self.store)
        self.task = pb.ForecastTaskConfig(
            project_id="p", task_id="f", model_key="DLinear", minimum_points=2,
            target_sequence_ids=["y"], feature_sequence_ids=["x"])
        self.ids = ["y", "x"]

    def history(self, rows):
        self.core.get_history.return_value = HistoricalDataChunk(
            list(range(len(rows))), self.ids, rows)
        self.core.get_sequence_data_scale.return_value = [
            SequenceDataScale(sid, len(rows), 0, len(rows) - 1) for sid in self.ids]

    def train(self):
        scales = {s.sequence_id: s for s in self.core.get_sequence_data_scale.return_value}
        return self.engine._get_or_train_forecaster(self.task, self.ids, scales)

    def test_missing_labels_skip_only_supervised_rows(self):
        self.history([[np.nan, 0.], [1, 1.], [np.nan, 2.], [2, 3.],
                      [1, 4.], [2, 5.], [1, 6.], [2, 7.]])
        with patch("catboost_forecaster.PatchTSTForecaster") as continuous, \
                patch("catboost_forecaster._CatBoostRegressor") as regressor:
            self.train()
        np.testing.assert_array_equal(continuous.return_value.fit.call_args.args[0],
                                      np.arange(8).reshape(-1, 1))
        x, y = regressor.return_value.fit.call_args.args
        np.testing.assert_array_equal(x[:, 0], [1., 3., 4., 5., 6., 7.])
        np.testing.assert_array_equal(y, [1, 2, 1, 2, 1, 2])

    def test_only_labeled_observations_count_for_minimum_and_variation(self):
        for rows, reason in (
                ([[np.nan, 3], [1, 1], [1, 2]], "目标尚无变化"),
                ([[1, 3], [np.nan, 4], [2, 3]], "特征尚无变化"),
                ([[1, np.nan], [2, 3], [1, 3]], "特征尚无变化"),
                ([[1, 1], [2, np.nan], [np.nan, 2]], "x=1"),
                ([[1, 1], [np.nan, 2], [np.nan, 3]], "y=1")):
            with self.subTest(rows=rows):
                self.history(rows)
                result = self.engine.run_forecast(self.task)
                self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY, result.message)
                self.assertIn(reason, result.message)
        self.store.save.assert_not_called()
        self.core.get_aligned_real_time_window.assert_not_called()

    def test_explicit_constant_label_option_and_real_zero_are_preserved(self):
        self.config["forecast_model"]["catboost"] = {"allow_const_label": True}
        self.history([[0, 1], [np.nan, 2], [0, 3]])
        with patch("catboost_forecaster._CatBoostRegressor") as regressor:
            self.train()
        x, y = regressor.return_value.fit.call_args.args
        np.testing.assert_array_equal(x[:, 0], [1, 3])
        np.testing.assert_array_equal(y, [0, 0])

    def test_forecaster_filters_nonfinite_labels_by_target_index(self):
        with patch("catboost_forecaster._CatBoostRegressor") as regressor:
            model = CatBoostForecaster(["x", "y"], "y", {"x": "discrete", "y": "discrete"})
            model.fit(np.array([[1, 7], [2, np.inf], [3, -np.inf], [4, 9]]))
        x, y = regressor.return_value.fit.call_args.args
        np.testing.assert_array_equal(x[:, 0], [1, 4])
        np.testing.assert_array_equal(y, [7, 9])

    def test_previous_preprocessing_version_cannot_reuse_filled_labels(self):
        with patch("analysis_engine._PREPROCESS_VERSION", 1):
            previous_key = self.engine._forecast_key(self.task, 1)
        self.assertNotEqual(previous_key, self.engine._forecast_key(self.task, 1))
