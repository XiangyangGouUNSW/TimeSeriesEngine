"""同一任务版本下，缓存按训练参数、输入列和语义先验复用。"""

import tempfile
import unittest
from unittest.mock import Mock, patch

import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from data_types import AlignedWindow, HistoricalDataChunk, SequenceDataScale
from task_registry import TaskKind
from training_loop import ModelStore, _version_of


class ModelCache(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.core = Mock()
        self.cfg = {
            "forecast_model": {"type": "dlinear", "context_length": 8, "prediction_length": 2,
                               "epochs": 1, "kernel_size": 3},
            "anomaly": {"gcad": {"tau": 20, "score_quantile": .98}},
        }
        self.engine = AnalysisEngine(self.core, None, self.cfg, ModelStore(self.tmp.name))
        self.task = pb.ForecastTaskConfig(
            task_id="t", model_key="AUTO", target_sequence_ids=["a"], forecast_horizon_steps=2)

    def test_auto_disk_reuse_and_version_cleanup(self):
        self.core.get_sequence_data_scale.return_value = [SequenceDataScale("a", 40, 1, 40)]
        self.core.get_history.return_value = HistoricalDataChunk(
            list(range(1, 41)), ["a"], [[float(i)] for i in range(40)])
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            list(range(41, 49)), ["a"], [[float(i)] for i in range(8)])
        self.engine.store.save("default::t@v11", object())  # 无指纹的旧模型
        self.assertTrue(self.engine.needs_training(self.task, TaskKind.FORECAST, 11))
        result = self.engine.run_forecast(self.task, 11)
        self.assertEqual(result.model_version, "dlinear", result.message)
        restarted = AnalysisEngine(self.core, None, self.cfg, ModelStore(self.tmp.name))
        self.cfg["forecast_model"]["interval_percent"] = 0.3
        self.task.run_interval_seconds = 30
        self.assertEqual(restarted.run_forecast(self.task, 11).model_version, "dlinear")
        self.assertEqual(self.core.get_history.call_count, 1)
        self.cfg["forecast_model"]["type"] = "patchtst"
        self.assertTrue(restarted.needs_training(self.task, TaskKind.FORECAST, 11))
        self.task.model_key = "DLinear"
        self.assertFalse(restarted.needs_training(self.task, TaskKind.FORECAST, 11))
        restarted.invalidate_task("default", "t")
        self.assertTrue(restarted.needs_training(self.task, TaskKind.FORECAST, 11))
        self.assertFalse(list(restarted.store._model_dir.glob("*.pt")))

    def test_forecast_inputs_and_parameters(self):
        self.task.feature_sequence_ids.extend(["b", "c"])
        key = self.engine._forecast_key(self.task, 1)
        for name in ("context_length", "prediction_length", "kernel_size", "epochs", "seed"):
            with self.subTest(name=name), patch.dict(self.cfg["forecast_model"], {name: 17}):
                self.assertNotEqual(key, self.engine._forecast_key(self.task, 1))
        with patch.dict(self.cfg, training={"max_train_points": 1500}):
            self.assertNotEqual(key, self.engine._forecast_key(self.task, 1))
        with patch("analysis_engine._PREPROCESS_VERSION", 999):
            self.assertNotEqual(key, self.engine._forecast_key(self.task, 1))
        self.task.feature_sequence_ids.reverse()
        self.assertNotEqual(key, self.engine._forecast_key(self.task, 1))

    def test_long_project_and_task_ids_fit_disk_and_clean_up_independently(self):
        task = pb.AnomalyTaskConfig(project_id="p" * 128, task_id="a" * 58,
                                    sequence_ids=["x"], methods=["DISCRETE_OUTLIER"])
        version = 1798265266000
        task.semantic_context.knowledge_version = str(version)
        self.assertTrue(self.engine.needs_training(task, TaskKind.ANOMALY, version))
        model = Mock()
        model.save.side_effect = lambda path: path.write_bytes(b"test")
        keys = []
        for project in ("p" * 128, "p" * 127 + "q"):
            task.project_id = project
            key = self.engine._anomaly_key(task, task.methods[0], version, str(version))
            self.assertLessEqual(len((key + ".pt.tmp").encode()), 255)
            self.engine.store.save(key, model)
            self.assertFalse(self.engine.needs_training(task, TaskKind.ANOMALY, version))
            keys.append(key)
        restarted = ModelStore(self.tmp.name)
        self.assertTrue(restarted.is_ready(keys[0]))
        restarted.invalidate_task("p" * 128, task.task_id)
        self.assertFalse(restarted.is_ready(keys[0]))
        self.assertTrue(restarted.is_ready(keys[1]))

    def test_anomaly_method_scope_and_history(self):
        task = pb.AnomalyTaskConfig(task_id="a", sequence_ids=["x", "y", "z"])

        def key(method="CAUSAL_PATTERN", kv="v1"):
            return self.engine._anomaly_key(task, method, 1777777777777, kv)

        original, dbscan, hist = key(), key("DISCRETE_OUTLIER"), key("HISTORICAL_MATCH")
        self.assertEqual(_version_of(original), 1777777777777)
        self.assertNotEqual(key(kv="a?b"), key(kv="a/b"))  # 文件名净化后同名
        task.run_interval_seconds = 90
        task.slide_step_ms = 5
        task.semantic_context.confirmed_historical_event_ids.append("event")
        self.cfg["anomaly"]["max_events_per_run"] = 10
        self.assertEqual(original, key())
        self.assertEqual(hist, key("HISTORICAL_MATCH"))
        for name, value in (("tau", 70), ("score_quantile", .9)):
            with patch.dict(self.cfg["anomaly"]["gcad"], {name: value}):
                self.assertNotEqual(original, key())
                self.assertEqual(dbscan, key("DISCRETE_OUTLIER"))
        task.semantic_context.sequences.add(sequence_id="x", role="TARGET")
        self.assertNotEqual(original, key())
        task.ClearField("semantic_context")
        task.history_range.end_time_ms = 20
        self.assertNotEqual(original, key())
        task.ClearField("history_range")
        task.sequence_ids.reverse()
        self.assertNotEqual(original, key())
