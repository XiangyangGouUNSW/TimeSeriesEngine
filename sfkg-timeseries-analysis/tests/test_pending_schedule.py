"""自动异常训练重试、无新数据时的查询结果和停用任务的提示。"""

import unittest
from unittest.mock import Mock, patch

import numpy as np
import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from analysis_servicer import AnalysisServicer
from anomaly_models import DbscanAnomalyModel
from data_types import AlignedWindow, SequenceDataScale
from result_repository import ResultRepository
from scheduler import Scheduler
from task_registry import TaskRegistry


class PendingSchedule(unittest.TestCase):
    def setUp(self):
        self.core, self.store, self.sender = Mock(), Mock(), Mock()
        self.sender.send_event.return_value = True
        self.core.get_sequence_data_scale.return_value = [SequenceDataScale("x", 100, 60000, 6000000)]
        self.window = AlignedWindow([60000 * i for i in range(1, 101)], ["x"],
                                    [[0.]] * 99 + [[10.]])
        self.core.get_aligned_real_time_window.return_value = self.window
        self.store.is_ready.side_effect = lambda key: "CAUSAL_PATTERN" not in key
        model = DbscanAnomalyModel()
        model.fit(np.zeros((10, 1)))
        self.store.get.return_value = model
        self.engine = AnalysisEngine(self.core, self.sender, {
            "anomaly": {"minimum_points_by_method": {"CAUSAL_PATTERN": 500}},
        }, self.store)
        self.repo, registry = ResultRepository(maxlen=2), TaskRegistry()
        self.scheduler = Scheduler(self.engine, registry, self.repo, interval_seconds=1,
                                   train_timeout_s=0, infer_timeout_s=0)
        self.service = AnalysisServicer(registry, self.repo, self.engine, self.scheduler)
        self.sync = pb.AnalysisSyncAnomalyTaskRequest(config_version=1, task=pb.AnomalyTaskConfig(
            task_id="t", project_id="p", sequence_ids=["x"],
            methods=["DISCRETE_OUTLIER", "CAUSAL_PATTERN"]))
        self.service.SyncAnomalyTask(self.sync, None)

    def status(self, value):
        ack = self.service.UpdateTaskStatus(pb.AnalysisUpdateTaskStatusRequest(
            project_id="p", task_id="t", status=value), None)
        self.assertTrue(ack.accepted)

    def tick(self, offset, manual=False):
        s = self.scheduler
        with patch("scheduler.time.time", return_value=6000 + offset), \
                patch("scheduler.time.monotonic", return_value=6000 + offset):
            if manual:
                self.assertTrue(s.run_once("p", "t", "anomaly"))
            else:
                s._tick()
            for pool, queue, inflight in (("train", s._train_queue, s._train_inflight),
                                          ("infer", s._infer_queue, s._infer_inflight)):
                if not queue.empty():
                    s._run_job(queue.get_nowait(), pool)
                    inflight.clear()
                    queue.task_done()
                    return pool
        return None

    def test_partial_training_honors_due_and_preserves_hot_cadence(self):
        self.assertEqual(self.tick(0), "train")
        self.assertEqual(len(self.repo.latest("p", "t").findings), 1)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), 6300000)
        for second in (1, 49, 299):
            self.assertIsNone(self.tick(second))
        self.core.get_sequence_data_scale.assert_called_once()
        self.core.get_aligned_real_time_window.assert_called_once()
        self.window.timestamps_ms.extend(range(6060000, 6300001, 60000))
        self.window.values.extend([[0.]] * 5)
        self.assertEqual(self.tick(300), "train")
        self.assertFalse(self.repo.latest("p", "t").findings)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), 6600000)

    def test_unadvanced_auto_round_keeps_last_detection_and_still_retries_events(self):
        self.engine.cfg["anomaly"]["max_events_per_run"] = 1
        self.window.values[-2] = [10.]
        self.tick(0)
        first = self.repo.latest("p", "t")
        self.assertEqual(len(first.findings), 2)
        self.assertEqual(self.sender.send_event.call_count, 1)
        self.assertEqual(self.tick(1), "train")
        self.assertEqual(self.sender.send_event.call_count, 2)
        self.assertIsNone(self.tick(2))
        for second in (300, 301, 302):
            self.tick(second)
        self.assertEqual(self.repo.history("p", "t"), [first])
        self.assertEqual(self.sender.send_event.call_count, 2)

    def test_waiting_for_data_backs_off_until_30s_and_manual_still_runs(self):
        self.store.is_ready.side_effect = lambda key: False
        self.core.get_sequence_data_scale.return_value = []
        attempts = [i for i in range(91) if self.tick(i)]
        self.assertEqual(attempts, [0, 2, 6, 14, 30, 60, 90])
        self.assertEqual(self.repo.latest("p", "t").status, pb.ANALYSIS_STATUS_DATA_NOT_READY)
        self.assertEqual(self.tick(91, manual=True), "train")
        self.assertIsNone(self.tick(92))
        self.status(pb.TASK_STATUS_DISABLED)
        self.status(pb.TASK_STATUS_ENABLED)
        self.assertEqual(self.tick(93), "train")
        self.sync.config_version += 1
        self.service.SyncAnomalyTask(self.sync, None)
        self.assertEqual(self.tick(94), "train")

    def test_ready_model_keeps_results_on_skip_but_records_clean_and_failed_rounds(self):
        self.sync.task.methods[:] = ["DISCRETE_OUTLIER"]
        self.service.SyncAnomalyTask(self.sync, None)
        self.assertEqual(self.tick(0), "infer")
        self.assertEqual(self.tick(300), "infer")
        self.assertEqual(len(self.repo.latest("p", "t").findings), 1)
        self.window.timestamps_ms.append(6060000)
        self.window.values.append([0.])
        self.assertEqual(self.tick(301), "infer")
        self.assertFalse(self.repo.latest("p", "t").findings)
        self.core.get_aligned_real_time_window.side_effect = ValueError("bad data")
        self.assertEqual(self.tick(601), "infer")
        self.assertEqual(self.repo.latest("p", "t").status, pb.ANALYSIS_STATUS_FAILED)

    def test_partial_training_waits_only_remaining_slide_after_due(self):
        self.sync.task.slide_step_ms = 360000
        self.service.SyncAnomalyTask(self.sync, None)
        self.assertEqual(self.tick(0), "train")
        self.window.timestamps_ms.extend(range(6060000, 6300001, 60000))
        self.window.values.extend([[0.]] * 5)
        self.assertEqual(self.tick(300), "train")
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), 6360000)
        self.assertIsNone(self.tick(359))
        self.window.timestamps_ms.append(6360000)
        self.window.values.append([0.])
        self.assertEqual(self.tick(360), "train")
        self.assertFalse(self.repo.latest("p", "t").findings)

    def test_fixed_period_and_manual_runs_keep_individual_results(self):
        self.sync.task.run_interval_seconds = 10
        self.service.SyncAnomalyTask(self.sync, None)
        self.assertEqual(self.tick(0), "train")
        self.assertEqual(self.tick(1, manual=True), "train")
        self.assertIsNone(self.tick(9))
        self.assertEqual(self.tick(10), "train")
        self.assertEqual([r.generated_at_ms for r in self.repo.history("p", "t")],
                         [6001000, 6010000])

    def test_disabled_tasks_do_not_advertise_pending_training(self):
        forecast = pb.AnalysisSyncForecastTaskRequest(
            task=pb.ForecastTaskConfig(project_id="p", task_id="f", target_sequence_ids=["x"]))
        self.service.SyncForecastTask(forecast, None)
        self.store.is_ready.side_effect = lambda key: False
        for tid, query, request, result in (
            ("t", self.service.QueryAnomalyResults, pb.QueryAnomalyResultsRequest, pb.AnomalyResult),
            ("f", self.service.QueryForecastResults, pb.QueryForecastResultsRequest, pb.ForecastResult),
        ):
            q = request(query=pb.ResultQuery(project_id="p", task_id=tid, latest_only=True))
            self.assertEqual(query(q, None).results[0].status, pb.ANALYSIS_STATUS_MODEL_NOT_READY)
            self.service.UpdateTaskStatus(pb.AnalysisUpdateTaskStatusRequest(
                project_id="p", task_id=tid, status=pb.TASK_STATUS_DISABLED), None)
            for latest in (True, False):
                q.query.latest_only = latest
                self.assertFalse(query(q, None).results)
            self.repo.put("p", tid, result(task_id=tid, run_id="real"))
            self.assertEqual(query(q, None).results[0].run_id, "real")
