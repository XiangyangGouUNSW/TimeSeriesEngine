"""趋势多目标、逐点关联测点、相关性先验按需获取。"""
import tempfile
import unittest
from unittest.mock import Mock, patch

import numpy as np
import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from anomaly_models import GcadAnomalyModel, MutualCouplingModel, TrendShiftAnomalyModel
from data_types import AlignedWindow, HistoricalDataChunk, SequenceDataScale
from task_registry import TaskKind
from training_loop import ModelStore


class AnomalyTargets(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.core, self.sender = Mock(), Mock()
        self.core.get_correlation_vector.return_value = {"a": .9}
        self.sender.send_event.return_value = True
        self.engine = AnalysisEngine(self.core, self.sender, {
            "anomaly": {"max_events_per_run": 200,
                        "gcad": {"tau": 5, "ff_dim": 8, "n_block": 1,
                                 "batch_size": 16, "epochs": 1, "device": "cpu"}},
        }, ModelStore(self.tmp.name))

    def task(self, ids=("a", "b"), method="TREND_SHIFT", targets=None, rising=("a",)):
        t = pb.AnomalyTaskConfig(project_id="p", task_id="t", sequence_ids=ids,
                                 methods=[method])
        if targets is not None:
            for sid in ids:
                t.semantic_context.sequences.add(sequence_id=sid,
                    role="TARGET" if sid in targets else "FEATURE")
        self.core.get_sequence_data_scale.return_value = [
            SequenceDataScale(s, 200, 1, 200) for s in ids]
        self.core.get_history.return_value = HistoricalDataChunk(
            list(range(1, 201)), list(ids), [[0.] * len(ids)] * 200)
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            list(range(201, 301)), list(ids),
            [[float(i - 49) if i >= 50 and sid in rising else 0. for sid in ids]
             for i in range(100)])
        return t

    def run_detection(self, task):
        self.sender.reset_mock()
        result = self.engine.run_anomaly(task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        reported = [(c.kwargs["event_time_ms"], c.kwargs["sequence_ids"])
                    for c in self.sender.send_event.call_args_list]
        queried = [(f.detected_time_ms, list(f.related_sequence_ids)) for f in result.findings]
        self.assertEqual(reported, queried)
        return queried

    def test_trend_order_and_unannotated_targets(self):
        for ids, targets in [(("a", "b"), ["a", "b"]), (("b", "a"), ["a", "b"]),
                             (("a", "b"), None)]:
            with self.subTest(ids=ids, targets=targets):
                self.engine.invalidate_task("p", "t")
                task = self.task(ids, targets=targets)
                self.assertEqual(self.run_detection(task), [(i, ["a"]) for i in range(251, 301)])
        self.core.get_correlation_vector.assert_not_called()

    def test_batched_trend_slope_baseline_matches_single_windows(self):
        rng = np.random.default_rng(18)
        for n, w in ((2, 2), (3, 2), (11, 10), (9000, 10), (9000, 27)):
            y = rng.normal(size=n) + 1e6
            model = TrendShiftAnomalyModel(window=w)
            model.fit(y)
            slopes = [model._window_slope(y[i-w:i]) for i in range(w, n)]
            self.assertAlmostEqual(model._slope_mean, np.mean(slopes) if slopes else 0., places=12)
            self.assertAlmostEqual(model._slope_std,
                                   (np.std(slopes) if slopes else 0.) + 1e-8, places=12)

    def test_two_targets_same_time_and_excluded_feature(self):
        task = self.task(("a", "b", "c"), targets=["a", "b"], rising=["a", "b", "c"])
        self.assertEqual(self.run_detection(task),
                         [(i, [s]) for i in range(251, 301) for s in ("a", "b")])
        self.assertFalse(self.run_detection(task))
        only_b = self.task(("a", "b", "c"), targets=["b"], rising=["a", "c"])
        self.assertNotEqual(self.engine._anomaly_key(task, "TREND_SHIFT", 1),
                            self.engine._anomaly_key(only_b, "TREND_SHIFT", 1))
        self.assertFalse(self.run_detection(only_b))

    def test_dbscan_identifies_changed_columns(self):
        task = self.task(method="DISCRETE_OUTLIER", rising=())
        rows = self.core.get_aligned_real_time_window.return_value.values
        rows[-2:] = [[0., 8.], [7., 2.]]
        self.assertEqual(self.run_detection(task), [(299, ["b"]), (300, ["a", "b"])])
        self.core.get_correlation_vector.assert_not_called()

    def test_explicit_features_only_are_never_promoted_to_trend_targets(self):
        task = self.task(targets=[], rising=["a", "b"])
        self.assertFalse(self.engine.needs_training(task, TaskKind.ANOMALY))
        self.assertEqual(self.engine.run_anomaly(task).status, pb.ANALYSIS_STATUS_INVALID_REQUEST)
        self.core.get_history.assert_not_called()
        self.sender.send_event.assert_not_called()
        task.methods.append("DISCRETE_OUTLIER")
        self.assertEqual(len(self.run_detection(task)), 50)
        self.assertFalse(self.engine.needs_training(task, TaskKind.ANOMALY))

    def test_historical_match_uses_contributing_sequence(self):
        task = self.task(method="HISTORICAL_MATCH", rising=())
        self.core.get_aligned_real_time_window.return_value.values[-1] = [0., 9.]
        task.semantic_context.confirmed_historical_event_ids.append("example")
        self.assertEqual(self.run_detection(task), [(300, ["b"])])
        self.core.get_correlation_vector.assert_not_called()

    def test_historical_match_keeps_best_hit_per_event_across_segments(self):
        task = self.task(method="HISTORICAL_MATCH", rising=())
        self.engine.cfg["historical_match"] = {"top_k": 1}
        window = self.core.get_aligned_real_time_window.return_value
        window.timestamps_ms[40:] = list(range(301, 361))
        window.values[30] = [10., 0.]
        window.values[-1] = [0., 10.]
        task.semantic_context.confirmed_historical_event_ids.extend(["example", "second"])
        self.assertEqual(self.run_detection(task), [(360, ["b"])])

    def test_correlation_scope_and_cache(self):
        task = self.task(method="CAUSAL_PATTERN")
        key = self.engine._anomaly_key(task, "CAUSAL_PATTERN", 1)
        rel = task.semantic_context.relations.add(relation_id="r1", relation_type="CAUSE",
                                                  source_sequence_id="a", target_sequence_id="b")
        self.assertIsNone(self.engine._get_correlation_prior(task, "b", ["a"], ["a", "b"]))
        self.core.get_correlation_vector.assert_not_called()
        rel.relation_type = "correlation"
        self.assertNotEqual(key, self.engine._anomaly_key(task, "CAUSAL_PATTERN", 1))
        self.assertEqual(self.engine._get_correlation_prior(task, "b", ["a"], ["a", "b"]), {0: .9})

    def test_prior_only_on_uncached_causal_training(self):
        task = self.task(method="CAUSAL_PATTERN")
        task.semantic_context.relations.add(relation_id="r1", relation_type="CORRELATION",
                                            source_sequence_id="a", target_sequence_id="b")
        task.methods.append("DISCRETE_OUTLIER")
        self.run_detection(task)
        self.core.get_correlation_vector.assert_called_once_with(
            "b", ["a"], project_id="p", relation_ids={"a": "r1"})
        self.run_detection(task)
        self.assertEqual(self.core.get_correlation_vector.call_count, 1)
        self.engine.invalidate_task("p", "t")
        self.core.get_correlation_vector.side_effect = RuntimeError("unavailable")
        self.run_detection(task)
        self.assertEqual(self.core.get_correlation_vector.call_count, 2)

    def test_graph_edges_and_coupling_map_to_task_columns(self):
        task = self.task(("a", "b", "c"), method="CAUSAL_PATTERN", rising=())
        cfg = self.engine.cfg["anomaly"]["gcad"]
        model = GcadAnomalyModel(**cfg)
        model.fit(np.random.default_rng(2).normal(size=(200, 3)))
        model._threshold = -1.
        model._A_norm = np.ones((3, 3))
        graphs = np.ones((95, 3, 3))
        graphs[1, 2, 0] = 5.
        graphs[2, 1, 1] = 5.
        with patch.object(self.engine.store, "get", return_value=model), \
                patch.object(self.engine.store, "is_ready", return_value=True), \
                patch.object(model, "_sparsify", return_value=graphs):
            hits = self.run_detection(task)
        self.assertEqual(hits[:2], [(207, ["c", "a"]), (208, ["b"])])
        task.methods[:] = ["MUTUAL_COUPLING"]
        pair = GcadAnomalyModel(**cfg)
        pair.fit(np.random.default_rng(3).normal(size=(200, 2)))
        pair._threshold = -1.
        coupled = MutualCouplingModel(device="cpu")
        coupled.load_dict({"pairs": [[0, 2]], "deep": [pair._ckpt()]})
        with patch.object(self.engine.store, "get", return_value=coupled), \
                patch.object(self.engine.store, "is_ready", return_value=True):
            hits = self.run_detection(task)
        self.assertTrue(hits)
        self.assertTrue(all(sids == ["a", "c"] for _, sids in hits))
        self.core.get_correlation_vector.assert_not_called()

    def test_reported_graph_uses_the_same_smoothing_as_the_alarm(self):
        model = GcadAnomalyModel(**self.engine.cfg["anomaly"]["gcad"])
        model.fit(np.random.default_rng(2).normal(size=(200, 3)))
        model._threshold = 1.
        model._A_norm = np.ones((3, 3))
        graphs = np.ones((3, 3, 3))
        graphs[0, 2, 0] = 9001.
        graphs[1, 1, 1] = 1.001
        with patch.object(model, "_sparsify", return_value=graphs):
            hit, = model.detect(np.zeros((8, 3)))
        self.assertEqual(hit["related_indices"], (2, 0))
        self.assertIn(f"Sc={hit['score']:.2f}", hit["description"])
