"""任务重配、手动调度和取消的边界，用实际服务入口和调度器执行。"""

import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import grpc
import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as cpb
from analysis_engine import AnalysisEngine
from analysis_result_client import AnalysisResultClient
from analysis_servicer import AnalysisServicer
from data_types import AlignedWindow, SequenceDataScale
from result_repository import ResultRepository
from scheduler import Scheduler
from task_registry import TaskRegistry
from training_loop import ModelStore


class ExecutionLifecycle(unittest.TestCase):
    def setUp(self):
        self.registry, self.repo = TaskRegistry(), ResultRepository()
        self.core, self.store, self.sender = Mock(), Mock(), Mock()
        self.core.get_sequence_data_scale.return_value = [SequenceDataScale("x", 100, 1, 100)]
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            [1000, 2000], ["x"], [[1.], [2.]])
        self.model = self.store.get.return_value
        self.model.model_type = "dlinear"
        self.model.forecast.return_value = {"x": [3., 4.]}
        self.model.detect.return_value = []
        self.store.is_ready.return_value = True
        self.engine = AnalysisEngine(self.core, self.sender, {
            "forecast_model": {"context_length": 2, "prediction_length": 2},
            "inference": {"window_size": 2},
        }, self.store)
        self.scheduler = Scheduler(self.engine, self.registry, self.repo, infer_timeout_s=0)
        self.service = AnalysisServicer(self.registry, self.repo, self.engine, self.scheduler)
        self.forecast = pb.AnalysisSyncForecastTaskRequest(task_timestamp_ms=100,
            task=pb.ForecastTaskConfig(project_id="p", task_id="t", target_sequence_ids=["x"],
                                       forecast_horizon_steps=2))
        self.anomaly = pb.AnalysisSyncAnomalyTaskRequest(config_version=1,
            task=pb.AnomalyTaskConfig(project_id="p", task_id="t", sequence_ids=["x"],
                                      methods=["DISCRETE_OUTLIER"], slide_step_ms=1000))

    def status(self, status):
        ack = self.service.UpdateTaskStatus(pb.AnalysisUpdateTaskStatusRequest(
            project_id="p", task_id="t", status=status), None)
        self.assertTrue(ack.accepted)

    def enqueue(self, kind):
        ack = self.service.RunTaskOnce(pb.AnalysisRunTaskOnceRequest(
            project_id="p", task_id="t", task_kind=kind), None)
        return ack.accepted

    def consume(self):
        q = self.scheduler._infer_queue
        job = q.get_nowait()
        try:
            self.scheduler._run_job(job, "infer")
        finally:
            self.scheduler._infer_inflight.clear()
            q.task_done()

    def test_sync_replay_update_delete_and_project_isolation(self):
        self.service.SyncForecastTask(self.forecast, None)
        self.repo.put("other", "t", "untouched")
        self.repo.put("p", "t", pb.ForecastResult(task_id="t", run_id="old"))
        self.forecast.config_version = 9  # task_timestamp_ms 优先
        self.service.SyncForecastTask(self.forecast, None)
        self.assertEqual(self.repo.latest("p", "t").run_id, "old")
        self.forecast.task_timestamp_ms += 1
        self.service.SyncForecastTask(self.forecast, None)
        for latest_only in (True, False):
            query = pb.ResultQuery(project_id="p", task_id="t", latest_only=latest_only)
            response = self.service.QueryForecastResults(pb.QueryForecastResultsRequest(query=query), None)
            self.assertFalse(response.results)
        self.repo.put("p", "t", pb.ForecastResult(task_id="t", run_id="new"))
        self.forecast.task.target_sequence_ids[0] = "y"
        self.service.SyncForecastTask(self.forecast, None)
        self.assertFalse(self.repo.history("p", "t"))
        self.status(pb.TASK_STATUS_DELETED)
        self.service.SyncAnomalyTask(self.anomaly, None)
        self.repo.put("p", "t", pb.AnomalyResult(task_id="t"))
        self.status(pb.TASK_STATUS_DELETED)
        self.service.SyncAnomalyTask(self.anomaly, None)
        self.assertFalse(self.repo.history("p", "t"))
        self.assertEqual(self.repo.latest("other", "t"), "untouched")

    def test_manual_forecast_preserves_due_time_and_returns_curve(self):
        self.service.SyncForecastTask(self.forecast, None)
        self.engine._record_forecast_due("p", "t", 10000, 2, 1000)
        due = self.engine.forecast_due_epoch("p", "t")
        self.assertTrue(self.enqueue("forecast"))
        self.consume()
        self.assertEqual(self.engine.forecast_due_epoch("p", "t"), due)
        self.assertEqual(list(self.repo.latest("p", "t").values), [3., 4.])
        self.scheduler._tick()
        self.consume()
        self.assertGreater(self.engine.forecast_due_epoch("p", "t"), due)

    def test_schedule_only_sync_keeps_progress_and_unsent_events(self):
        self.engine.cfg["anomaly"] = {"max_events_per_run": 1}
        self.model.detect.return_value = [
            dict(index=i, anomaly_type="DISCRETE_OUTLIER", description="alarm") for i in range(2)]
        self.service.SyncAnomalyTask(self.anomaly, None)
        self.assertTrue(self.enqueue("anomaly"))
        self.consume()
        self.assertIn("待补发 1 条", self.repo.latest("p", "t").message)
        self.anomaly.task.run_interval_seconds = 30
        self.anomaly.task.semantic_context.confirmed_historical_event_ids.append("new")
        self.service.SyncAnomalyTask(self.anomaly, None)
        self.assertTrue(self.enqueue("anomaly"))
        self.consume()
        self.model.detect.assert_called_once()
        self.assertEqual([c.kwargs["event_time_ms"] for c in self.sender.send_event.call_args_list],
                         [1000, 2000])

    def test_period_preserved_on_rename_and_history_refresh(self):
        self.anomaly.task.run_interval_seconds = 300
        self.service.SyncAnomalyTask(self.anomaly, None)
        with patch("scheduler.time.monotonic") as clock:
            clock.return_value = 100
            self.scheduler._tick()
            self.consume()
            self.anomaly.task.task_name = "renamed"
            self.service.SyncAnomalyTask(self.anomaly, None)
            clock.return_value = 102
            self.scheduler._tick()
            self.assertTrue(self.scheduler._infer_queue.empty())
            self.anomaly.task.semantic_context.confirmed_historical_event_ids.append("new")
            self.service.SyncAnomalyTask(self.anomaly, None)
            clock.return_value = 399
            self.scheduler._tick()
            self.assertTrue(self.scheduler._infer_queue.empty())
            clock.return_value = 400
            self.scheduler._tick()
            self.assertEqual(self.scheduler._infer_queue.qsize(), 1)

    def test_auto_scan_cannot_reset_due_when_manual_training_is_queued(self):
        self.service.SyncForecastTask(self.forecast, None)
        self.store.is_ready.return_value = False
        self.engine._record_forecast_due("p", "t", 10000, 2, 1000)
        due = self.engine.forecast_due_epoch("p", "t")
        self.assertTrue(self.enqueue("forecast"))
        self.scheduler._tick()
        self.assertEqual(self.scheduler._train_queue.qsize(), 1)
        self.scheduler._run_job(self.scheduler._train_queue.get_nowait(), "train")
        self.assertEqual(self.engine.forecast_due_epoch("p", "t"), due)

    def test_manual_detection_and_skipped_window_preserve_hot_cadence(self):
        self.service.SyncAnomalyTask(self.anomaly, None)
        self.engine._record_anomaly_due("p", "t", 10000, 1, 1000)
        due = self.engine.anomaly_due_epoch("p", "t")
        for _ in range(2):
            self.assertTrue(self.enqueue("anomaly"))
            self.consume()
            self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), due)
            self.assertTrue(self.engine._anomaly_hot["p::t"])
            self.assertFalse(self.engine._anomaly_clean_streak)
        self.assertEqual(self.model.detect.call_count, 1)
        self.assertIn("跳过", self.repo.latest("p", "t").message)

    def test_stale_queue_and_running_task_cannot_publish_after_reenable(self):
        self.service.SyncAnomalyTask(self.anomaly, None)
        self.assertTrue(self.enqueue("anomaly"))
        self.status(pb.TASK_STATUS_DELETED)
        self.service.SyncAnomalyTask(self.anomaly, None)
        self.consume()
        self.model.detect.assert_not_called()

        def detect(matrix):
            self.status(pb.TASK_STATUS_DISABLED)
            self.status(pb.TASK_STATUS_ENABLED)
            return [dict(index=0, anomaly_type="DISCRETE_OUTLIER", description="alarm")]

        self.model.detect.side_effect = detect
        self.scheduler._tick()
        self.consume()
        self.model.detect.assert_called_once()
        self.sender.send_event.assert_not_called()
        self.assertFalse(self.repo.history("p", "t"))
        self.assertFalse(self.engine._anomaly_watermarks)
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), 0)

    def test_update_during_constraint_check_cancels_warning_and_result(self):
        self.forecast.task.semantic_context.constraint_ids.append("c")
        self.service.SyncForecastTask(self.forecast, None)

        def check(*args, **kwargs):
            self.forecast.task_timestamp_ms += 1
            self.service.SyncForecastTask(self.forecast, None)
            return False, [cpb.ConstraintViolation(constraint_id="c", anchor_time=3000)]

        self.core.check_constraints.side_effect = check
        self.scheduler._tick()
        self.consume()
        self.core.check_constraints.assert_called_once()
        self.sender.send_event.assert_not_called()
        self.assertFalse(self.repo.history("p", "t"))
        self.assertEqual(self.engine.forecast_due_epoch("p", "t"), 0)

    def test_stop_during_rpc_prevents_retries_and_next_event(self):
        self.service.SyncAnomalyTask(self.anomaly, None)
        client = AnalysisResultClient.__new__(AnalysisResultClient)
        client._stub, client._timeout = Mock(), 1
        self.engine.sender = client
        self.model.detect.return_value = [
            dict(index=i, anomaly_type="DISCRETE_OUTLIER", description="alarm") for i in range(2)]

        def fail(*args, **kwargs):
            self.status(pb.TASK_STATUS_DISABLED)
            raise grpc.RpcError()

        client._stub.ReceiveAnomalyResult.side_effect = fail
        self.scheduler._tick()
        with patch("analysis_result_client.time.sleep"):
            self.consume()
        client._stub.ReceiveAnomalyResult.assert_called_once()
        self.assertFalse(self.repo.history("p", "t"))
        self.assertEqual(self.engine.anomaly_due_epoch("p", "t"), 0)

    def test_timeout_during_detection_prevents_overlap_and_late_publication(self):
        self.service.SyncAnomalyTask(self.anomaly, None)
        entered, release = threading.Event(), threading.Event()
        workers = []

        def detect(matrix):
            workers.append(threading.current_thread())
            entered.set()
            release.wait(5)
            return [dict(index=0, anomaly_type="DISCRETE_OUTLIER", description="alarm")]

        self.model.detect.side_effect = detect
        self.scheduler._infer_timeout_s = .15
        self.scheduler._tick()
        try:
            self.consume()
            self.assertTrue(entered.is_set())
            self.assertFalse(self.enqueue("anomaly"))
        finally:
            release.set()
            for worker in workers:
                worker.join(2)
        self.sender.send_event.assert_not_called()
        self.assertFalse(self.engine._anomaly_watermarks)
        self.assertFalse(self.repo.history("p", "t"))
        self.assertTrue(self.enqueue("anomaly"))

    def test_deleted_task_cannot_republish_model_during_save(self):
        self.service.SyncForecastTask(self.forecast, None)
        with tempfile.TemporaryDirectory() as tmp:
            store, model = ModelStore(tmp), Mock()

            def save(path):
                path.write_bytes(b"partial")
                self.status(pb.TASK_STATUS_DELETED)

            model.save.side_effect = save
            self.engine.run_forecast = Mock(side_effect=lambda *a, **kw: store.save("p::t@v100", model))
            self.scheduler._tick()
            self.consume()
            model.save.assert_called_once()
            self.assertFalse(store.is_ready("p::t@v100"))
            self.assertFalse(list(Path(tmp).iterdir()))
            self.assertFalse(self.repo.history("p", "t"))
