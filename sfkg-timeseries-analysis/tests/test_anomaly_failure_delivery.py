"""检测失败时，先前已评分的待发事件应独立补发。"""

import unittest
from unittest.mock import Mock, patch

import numpy as np
import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from anomaly_models import DbscanAnomalyModel
from data_types import AlignedWindow
from execution import RunCancelled, execution_scope


class AnomalyFailureDelivery(unittest.TestCase):
    def setUp(self):
        self.model = DbscanAnomalyModel()
        self.model.fit(np.zeros((8, 1)))
        core, store, self.sender = Mock(), Mock(), Mock()
        store.is_ready.return_value = True
        store.get.return_value = self.model
        self.engine = AnalysisEngine(core, self.sender, {"anomaly": {"max_events_per_run": 1}}, store)
        self.task = pb.AnomalyTaskConfig(project_id="p", task_id="a", sequence_ids=["s"],
                                         methods=["DISCRETE_OUTLIER"])
        core.get_aligned_real_time_window.return_value = AlignedWindow([1, 2], ["s"], [[10.], [10.]])
        self.sender.send_event.return_value = False
        self.assertIn("待补发 2 条", self.engine.run_anomaly(self.task).message)
        self.sender.send_event.reset_mock()
        self.sender.send_event.return_value = True
        core.get_aligned_real_time_window.return_value = AlignedWindow([3], ["s"], [[10.]])

    def test_failed_round_retries_only_pending_events_within_cap(self):
        with patch.object(self.model, "detect", side_effect=ValueError("bad model")), \
                self.assertLogs("analysis_engine", level="ERROR"):
            for remaining in (1, 0):
                result = self.engine.run_anomaly(self.task)
                self.assertEqual(result.status, pb.ANALYSIS_STATUS_FAILED)
                self.assertIn("DISCRETE_OUTLIER（ValueError）", result.message)
                self.assertIn("成功 1 条", result.message)
                self.assertIn(f"待补发 {remaining} 条", result.message)
                self.assertFalse(result.findings)
        calls = self.sender.send_event.call_args_list
        self.assertEqual([c.kwargs["event_time_ms"] for c in calls], [2, 1])
        recovered = self.engine.run_anomaly(self.task)
        self.assertEqual([f.detected_time_ms for f in recovered.findings], [3])

    def test_error_after_delivery_cannot_trigger_another_send(self):
        with patch.object(self.engine, "_record_anomaly_due", side_effect=ValueError("due failed")):
            result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_FAILED)
        self.assertIn("due failed", result.message)
        self.sender.send_event.assert_called_once()

    def test_cancel_during_failed_detection_prevents_delivery(self):
        active = True

        def guard(action):
            if not active:
                raise RunCancelled()
            return action()

        def stop_and_fail(_):
            nonlocal active
            active = False
            raise ValueError("bad model")

        with execution_scope(guard, manual=False), \
                patch.object(self.model, "detect", side_effect=stop_and_fail), \
                self.assertLogs("analysis_engine", level="ERROR"), self.assertRaises(RunCancelled):
            self.engine.run_anomaly(self.task)
        self.sender.send_event.assert_not_called()

    def test_delivery_error_does_not_mask_detection_failure(self):
        with patch.object(self.model, "detect", side_effect=ValueError("bad model")), \
                patch.object(self.engine._delivery, "deliver", side_effect=RuntimeError("queue failed")), \
                self.assertLogs("analysis_engine", level="ERROR"):
            result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_FAILED)
        self.assertIn("DISCRETE_OUTLIER（ValueError）", result.message)
        self.assertIn("补发失败", result.message)
