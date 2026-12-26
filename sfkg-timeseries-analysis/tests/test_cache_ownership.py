"""清理模型时，完整的项目和任务标识决定归属，不能只匹配前缀。"""

import tempfile
import unittest
from pathlib import Path

import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from training_loop import ModelStore, model_scope


class _Model:
    def save(self, path):
        path.touch()


class CacheOwnership(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.store = ModelStore(self.folder)
        self.engine = AnalysisEngine(None, None, {}, self.store)

    def trend(self, project, task_id, version=12):
        task = pb.AnomalyTaskConfig(project_id=project, task_id=task_id,
                                    sequence_ids=["x", "y"], methods=["TREND_SHIFT"])
        return self.engine._anomaly_key(task, "TREND_SHIFT", version, "2026.12-v_3")

    def populate(self, keys):
        for key in keys:
            self.store.save(key, _Model())

    def assert_models(self, expected):
        self.assertEqual(set(self.store._models), expected)
        self.assertEqual({p.stem for p in self.folder.glob("*.pt")}, expected)

    def test_default_legacy_cleanup_respects_project_boundary(self):
        owned = {"alpha", "alpha@v3", "alpha:CAUSAL_PATTERN@v4:krev.1",
                 "default::alpha@v5", "default::alpha:patchtst@v7",
                 self.trend("", "alpha")}
        default = self.trend("default", "default")
        others = {self.trend("alpha", "other"), self.trend("beta", "alpha"),
                  self.trend("default", "other"), "alpha::other@v5"}
        self.populate(owned | others | {default})
        self.engine.invalidate_task("", "alpha")
        self.assert_models(others | {default})
        self.engine.invalidate_task("default", "default")
        self.assert_models(others)

    def test_task_delimiters_do_not_match_model_suffixes(self):
        names = ("a", "a:b", "a@v2", "a:b@v2", "a:dlinear")
        keys = {name: self.trend("p", name) for name in names}
        self.populate(keys.values())
        locks = {key: self.engine._train_lock(key) for key in keys.values()}
        progress = {key + "#1": object() for key in keys.values()}
        self.engine._anomaly_watermarks.update(progress)
        for name, key in keys.items():
            self.engine.invalidate_task("p", name)
            del locks[key]
            del progress[key + "#1"]
            self.assertEqual(self.engine._train_locks, locks)
            self.assertEqual(self.engine._anomaly_watermarks, progress)
            self.assert_models(set(locks))

    def test_version_like_id_does_not_own_another_tasks_legacy_auto_model(self):
        legacy = {"p::a@v2", "p::a:b@v2"}
        names = ("a@v2", "a:b@v2")
        self.populate(legacy | {self.trend("p", name) for name in names})
        for name in names:
            self.engine.invalidate_task("p", name)
        self.assert_models(legacy)

    def test_keep_version_ignores_versions_from_other_tasks(self):
        task = pb.ForecastTaskConfig(project_id="p", task_id="a", model_key="DLinear")
        old, previous, current = [self.engine._forecast_key(task, v, "rev") for v in (10, 20, 30)]
        others = {self.trend("p", "a:b", v) for v in (25, 35)}
        self.populate({old, previous, current} | others)
        self.store._models.clear()  # 重启后只有磁盘缓存
        self.engine.invalidate_task("p", "a", keep_version=30)
        self.assertEqual({p.stem for p in self.folder.glob("*.pt")}, {previous, current} | others)

    def test_long_scope_is_not_a_legacy_task_id(self):
        name = "长任务" * 40
        scope = model_scope("p", name)
        key = self.trend("p", name)
        self.populate({key, self.trend("default", scope)})
        self.engine.invalidate_task("default", scope)
        self.assert_models({key})
        self.engine.invalidate_task("p", name)
        self.assert_models(set())
