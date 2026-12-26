"""离散工况去重后的密度、边界点与告警应和逐行聚类一致。"""

import unittest
from unittest.mock import patch

import numpy as np
from sklearn.cluster import DBSCAN
from threadpoolctl import threadpool_limits

from anomaly_models import DbscanAnomalyModel


class DbscanRepeatsTest(unittest.TestCase):
    def test_matches_uncompressed_fit_and_detection(self):
        rng = np.random.default_rng(37)
        for dims, repetitions in ((1, 1), (1, 7), (3, 1), (3, 5)):
            with self.subTest(dims=dims, repetitions=repetitions):
                states = rng.choice(10**dims, size=10, replace=False)
                states = (states[:, None] // 10**np.arange(dims)) % 10
                history = rng.permutation(np.repeat(
                    states, rng.integers(1, repetitions + 1, size=len(states)), axis=0))
                window = rng.integers(-2, 12, size=(50, dims))
                with threadpool_limits(limits=1):
                    baseline = DBSCAN(eps=2, min_samples=4).fit(history)
                reference = DbscanAnomalyModel(eps=2, min_samples=4)
                reference._normal_points = history[baseline.labels_ != -1].astype(float)
                expected = list(dict.fromkeys(map(tuple, reference._normal_points)))

                for limit in (0, 4096):
                    model = DbscanAnomalyModel(eps=2, min_samples=4)
                    model._MAX_FULL_NEIGHBORHOODS = limit
                    model.fit(history.ravel() if dims == 1 else history)
                    self.assertEqual(list(map(tuple, model._normal_points)), expected)
                    self.assertEqual(model.fitted, reference.fitted)
                    self.assertEqual(model.detect(window), reference.detect(window))

    def test_dense_distinct_points_do_not_build_full_neighborhoods(self):
        # 每个点都在其它点的半径内，十万种不同工况也不能生成平方级邻接表。
        history = np.linspace(0, 0.4, 100000)
        model = DbscanAnomalyModel()
        with patch.object(DBSCAN, "fit", side_effect=AssertionError("full neighborhoods")):
            model.fit(np.append(history, 100.))
        np.testing.assert_array_equal(model._normal_points[:, 0], history)
        self.assertEqual(model.detect([0.1, 100.])[0]["index"], 1)

    def test_core_border_and_noise(self):
        model = DbscanAnomalyModel(eps=1, min_samples=5)
        # 0 和 1 是核心点，2 只有两个邻居（含自身），仍应作为边界点保留。
        model.fit([0, 0, 0, 0, 1, 2, 6])
        np.testing.assert_array_equal(model._normal_points, [[0], [1], [2]])
        self.assertEqual(model.detect([3]), [])
        self.assertEqual(model.detect([6])[0]["score"], 4)
        model.fit([0, 0, 0, 0])
        self.assertFalse(model.fitted)
        self.assertEqual(model.detect([6]), [])

    def test_nearest_tie_uses_first_observed_state(self):
        for first, second, index in (([2, 0], [0, 2], 0), ([0, 2], [2, 0], 1)):
            with self.subTest(first=first):
                model = DbscanAnomalyModel()
                model.fit([first, second] * 5)
                self.assertEqual(model.detect([[0, 0]])[0]["related_indices"], [index])

    def test_nearby_large_codes_stay_distinct(self):
        # 压缩后只有两行，不能因平方距离计算相消而把相差 1 的工况视为同一工况。
        model = DbscanAnomalyModel(eps=0.5)
        model.fit([100_000_000] * 12 + [100_000_001])
        np.testing.assert_array_equal(model._normal_points, [[100_000_000]])
        self.assertEqual(model.detect([100_000_001])[0]["score"], 1)

    def test_only_distinct_rows_reach_dbscan(self):
        history = np.repeat([[2, 0], [0, 2], [9, 9]], [60000, 39999, 1], axis=0)
        original = DBSCAN.fit

        def guarded_fit(estimator, rows, **kwargs):
            # 实现若退回全量拟合，先让测试失败，避免构造十万行稠密邻域。
            self.assertEqual(rows.shape, (3, 2))
            np.testing.assert_array_equal(kwargs["sample_weight"], [60000, 39999, 1])
            return original(estimator, rows, **kwargs)

        model = DbscanAnomalyModel()
        with patch.object(DBSCAN, "fit", autospec=True, side_effect=guarded_fit) as fit:
            model.fit(history)
        fit.assert_called_once()
        np.testing.assert_array_equal(model._normal_points, [[2, 0], [0, 2]])


if __name__ == "__main__":
    unittest.main()
