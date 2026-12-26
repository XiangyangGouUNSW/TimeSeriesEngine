"""GCAD 评分边界和训练就绪条件。运行时将 src 加入 PYTHONPATH。"""
import unittest
from io import BytesIO

import numpy as np

from anomaly_models import GcadAnomalyModel, MutualCouplingModel


class GcadBoundsTests(unittest.TestCase):
    def setUp(self):
        self.data = np.random.default_rng(7).normal(size=(100, 2)).astype(np.float32)
        self.cfg = dict(tau=5, n_block=1, ff_dim=8, epochs=1, batch_size=16, device="cpu")

    def test_default_bounds(self):
        for model in (GcadAnomalyModel(device="cpu"), MutualCouplingModel(device="cpu")):
            for n in (0, 69, 70, 71, 72):
                self.assertEqual(model.score_bounds(n), (0, 0))
            self.assertEqual(model.score_bounds(73), (71, 72))
            self.assertEqual(model.score_bounds(100), (71, 99))

    def test_centered_scores_and_restored_coupling(self):
        model = GcadAnomalyModel(**self.cfg)
        model.fit(self.data)
        self.assertTrue(model.fitted)
        model._threshold = -1.0  # 让所有有效分数触发，检查首尾位置及分数
        coupling = MutualCouplingModel(device="cpu")
        coupling.load_dict({"pairs": [[0, 1]], "deep": [model._ckpt()]})
        for detector in (model, coupling):
            for n in (5, 6, 7):
                self.assertEqual(detector.detect(self.data[:n]), [])
            for n in (8, 16):
                window = self.data[:n]
                self.assertEqual(detector.score_bounds(n), (6, n - 1))
                findings = detector.detect(window)
                self.assertEqual([f["index"] for f in findings], list(range(6, n - 1)))
                expected = np.convolve(model.score_segment(window), np.ones(3) / 3, "valid")
                np.testing.assert_allclose([f["score"] for f in findings], expected)

    def test_unsmoothed_can_score_one_point(self):
        model = GcadAnomalyModel(**self.cfg, sma_window=1)
        model.fit(self.data)
        model._threshold = -1.0
        self.assertEqual(model.score_bounds(6), (5, 6))
        self.assertEqual([f["index"] for f in model.detect(self.data[:6])], [5])

    def test_no_training_step_cannot_publish_model(self):
        # 100 点按 8:2 切分后有 75 个训练窗口，超过内部下限，但不足 128 个。
        for change in (dict(batch_size=128), dict(max_train_windows=15), dict(epochs=0)):
            with self.subTest(change=change):
                model = GcadAnomalyModel(**{**self.cfg, **change})
                model.fit(self.data)
                self.assertFalse(model.fitted)
                with self.assertRaises(RuntimeError):
                    model.save(BytesIO())

    def test_exact_batch_and_failed_refit(self):
        model = GcadAnomalyModel(**self.cfg, max_train_windows=16)
        model.fit(self.data)
        self.assertTrue(model.fitted)
        model.max_train_windows = 15
        model.fit(self.data)
        self.assertFalse(model.fitted)
        with self.assertRaises(RuntimeError):
            model.save(BytesIO())
