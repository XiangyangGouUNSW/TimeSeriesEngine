"""实际训练和恢复 PatchTST，检查分块长度确实进入模型。"""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

import numpy as np

import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from patchtst_forecaster import PatchTSTForecaster


class PatchTSTConfigTest(unittest.TestCase):
    def test_old_patch_cache_is_not_reused_even_for_nested_model(self):
        engine = AnalysisEngine(Mock(), None, {}, Mock())
        for name, features in (("patchtst", []), ("dlinear", ["feature"]), ("dlinear", [])):
            task = pb.ForecastTaskConfig(task_id="t", target_sequence_ids=["s"],
                                         feature_sequence_ids=features, model_key=name)
            old = engine._model_key(task, name, 1, "", targets=["s"], features=features, params={})
            current = engine._forecast_key(task, 1)
            self.assertEqual(old == current, name == "dlinear" and not features)

    def test_custom_patch_length_in_real_model_and_checkpoint(self):
        t = np.arange(32, dtype=np.float32)
        data = np.column_stack([np.sin(t), np.cos(t)])
        fc = PatchTSTForecaster(
            ["a", "b"], context_length=16, prediction_length=3,
            patch_size=4, patch_stride=2, d_model=8, n_heads=2, num_layers=1,
            epochs=1, batch_size=8, device="cpu")
        fc.fit(data)
        restored = PatchTSTForecaster(sequence_ids=[], device="cpu")
        with TemporaryDirectory() as folder:
            path = Path(folder) / "model.pt"
            fc.save(path)
            restored.load(path)
        for predictor in (fc, restored):
            self.assertEqual(predictor._model.config.patch_length, 4)
            patchifier = predictor._model.model.patchifier
            self.assertEqual(patchifier.patch_length, 4)
            self.assertEqual(patchifier.patch_stride, 2)
            self.assertEqual(patchifier.num_patches, 7)
            self.assertEqual((predictor.patch_size, predictor.patch_stride), (4, 2))

        expected = fc.forecast(data[-16:], steps=5)
        actual = restored.forecast(data[-16:], steps=5)
        for sid in fc.sequence_ids:
            self.assertEqual(len(actual[sid]), 5)
            self.assertTrue(np.isfinite(actual[sid]).all())
            np.testing.assert_allclose(actual[sid], expected[sid])


if __name__ == "__main__":
    unittest.main()
