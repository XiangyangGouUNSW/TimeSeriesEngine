"""Run with src and generated on PYTHONPATH."""
import unittest
from unittest.mock import Mock, patch

import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as core_pb
from analysis_engine import AnalysisEngine
from analysis_result_client import AnalysisResultClient
from analysis_servicer import AnalysisServicer
from data_types import AlignedWindow, HistoricalDataChunk, SequenceDataScale
from result_repository import ResultRepository
from scheduler import Scheduler
from task_registry import TaskKind, TaskRegistry


class TaskWindows(unittest.TestCase):
    def setUp(self):
        self.core = Mock()
        self.sender = AnalysisResultClient.__new__(AnalysisResultClient)
        self.sender._stub = Mock()
        self.sender._timeout = 1
        self.store = Mock()
        self.store.get.return_value = None
        self.store.is_ready.return_value = False
        self.engine = AnalysisEngine(self.core, self.sender, {
            "forecast_model": {"context_length": 8, "prediction_length": 2,
                               "epochs": 1, "kernel_size": 3},
        }, self.store)

    def test_periods_manual_run_and_update(self):
        registry = TaskRegistry()
        scheduler = Scheduler(self.engine, registry, ResultRepository())
        forecast = pb.ForecastTaskConfig(task_id="t", run_interval_seconds=10)
        anomaly = pb.AnomalyTaskConfig(task_id="t", run_interval_seconds=20)
        registry.register("a", forecast, TaskKind.FORECAST, 1)
        registry.register("b", anomaly, TaskKind.ANOMALY, 1)
        with patch("scheduler.time.monotonic") as clock, patch.object(
                scheduler, "_enqueue", return_value=True) as enqueue:
            clock.return_value = 10
            scheduler._tick()
            self.assertEqual(enqueue.call_count, 2)
            clock.return_value = 19
            scheduler._tick()
            self.assertEqual(enqueue.call_count, 2)
            self.assertTrue(scheduler.run_once("b", "t", "anomaly"))
            clock.return_value = 20
            scheduler._tick()
            self.assertEqual(enqueue.call_count, 4)
            self.assertEqual(enqueue.call_args.args[2].project_id, "a")
            registry.register("b", anomaly, TaskKind.ANOMALY, 2)
            scheduler._tick()
            self.assertEqual(enqueue.call_count, 5)

    def test_range_and_detection_window(self):
        task = pb.AnomalyTaskConfig(task_id="a", project_id="p", sequence_ids=["s", "t"],
                    methods=["DISCRETE_OUTLIER"], minimum_points=5,
                    history_range=pb.TimeRange(start_time_ms=10, end_time_ms=20))
        self.core.get_history.return_value = HistoricalDataChunk(
            list(range(10, 16)), ["s", "t"], [[1., 1.]] * 6)
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            [21, 22, 23], ["s", "t"], [[1., 1.], [8., 1.], [1., 1.]])
        result = self.engine.run_anomaly(task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.core.get_history.assert_called_once_with(
            ["s", "t"], start_time_ms=10, end_time_ms=20, project_id="p")
        msg = self.sender._stub.ReceiveAnomalyResult.call_args.args[0]
        self.assertEqual(msg.event_time_ms, 22)
        self.assertEqual(msg.detection_window, pb.TimeRange(start_time_ms=21, end_time_ms=23))
        self.assertIn("DISCRETE_OUTLIER", msg.trigger_basis)
        task.minimum_points = 7
        self.assertEqual(self.engine.run_anomaly(task).status, pb.ANALYSIS_STATUS_DATA_NOT_READY)

    def test_invalid_range_rejected_before_register(self):
        registry = TaskRegistry()
        service = AnalysisServicer(registry, ResultRepository())
        req = pb.AnalysisSyncAnomalyTaskRequest(task=pb.AnomalyTaskConfig(
            task_id="a", project_id="p", history_range=pb.TimeRange(start_time_ms=20, end_time_ms=10)))
        self.assertFalse(service.SyncAnomalyTask(req, None).accepted)
        self.assertEqual(len(registry), 0)

    def test_forecast_model_and_warning_curve(self):
        task = pb.ForecastTaskConfig(task_id="f", project_id="p", model_key="DLinear",
                                     target_sequence_ids=["s"], forecast_horizon_steps=2)
        task.semantic_context.constraint_ids.append("c")
        self.core.get_sequence_data_scale.return_value = [SequenceDataScale("s", 40, 10, 50)]
        self.core.get_history.return_value = HistoricalDataChunk(
            list(range(10, 50)), ["s"], [[float(i)] for i in range(40)])
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            list(range(50, 58)), ["s"], [[float(i)] for i in range(8)])
        self.core.check_constraints.return_value = False, [
            core_pb.ConstraintViolation(constraint_id="c", anchor_time=59)]
        result = self.engine.run_forecast(task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual(result.model_version, "dlinear")
        msg = self.sender._stub.ReceiveAnomalyResult.call_args.args[0]
        self.assertEqual(list(msg.forecast_times_ms), [58, 59])
        self.assertEqual(list(msg.values), list(result.values))
        self.assertEqual(self.core.check_constraints.call_args.kwargs["window_data"].window_end_time, 60)
