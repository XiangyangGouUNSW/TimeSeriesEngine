"""逐点异常事件的限流、跨轮补发、取消和等级一致性。"""
import unittest
from unittest.mock import Mock, patch

import grpc
import numpy as np
import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from analysis_result_client import AnalysisResultClient
from anomaly_models import DbscanAnomalyModel
from data_types import AlignedWindow
from execution import RunCancelled, execution_scope
from grpc_client import CoreDataUnavailable
from historical_matcher import HistoricalEventMatcher


class EventDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.core = Mock()
        self.sender = Mock()
        self.sender.send_event.return_value = True
        self.model = DbscanAnomalyModel()
        self.model.fit(np.zeros((8, 1)))
        self.store = Mock()
        self.store.is_ready.return_value = True
        self.store.get.return_value = self.model
        self.engine = AnalysisEngine(self.core, self.sender, {}, self.store)
        self.task = pb.AnomalyTaskConfig(project_id="p", task_id="a", sequence_ids=["s"],
                                         methods=["DISCRETE_OUTLIER"])
        self.window(1, 60)

    def window(self, start, end):
        times = list(range(start, end + 1))
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            times, ["s"], [[10.]] * len(times))

    def sent_times(self):
        return [call.kwargs["event_time_ms"] for call in self.sender.send_event.call_args_list]

    def test_same_window_drains_without_rescoring_or_repeating_results(self):
        with patch.object(self.model, "detect", wraps=self.model.detect) as detect:
            first = self.engine.run_anomaly(self.task)
            self.assertEqual(len(first.findings), 60)
            self.assertEqual(self.sent_times(), list(range(1, 51)))
            self.assertIn("待补发 10 条", first.message)
            second = self.engine.run_anomaly(self.task)
            self.assertIn("成功 10 条", second.message)
            self.assertFalse(second.findings)
            self.engine.run_anomaly(self.task)
            self.assertEqual(detect.call_count, 1)
        self.assertEqual(self.sent_times(), list(range(1, 61)))
        self.assertFalse(self.engine._delivery._pending)

    def test_failures_keep_original_payload_and_share_cap_with_new_events(self):
        self.engine.cfg["anomaly"] = {"max_events_per_run": 2}
        self.window(1, 2)
        self.sender.send_event.side_effect = [False, True, True, True, True]
        first = self.engine.run_anomaly(self.task)
        self.assertIn("失败 1 条", first.message)
        self.window(1, 4)
        second = self.engine.run_anomaly(self.task)
        self.assertEqual([f.detected_time_ms for f in second.findings], [3, 4])
        self.assertEqual(self.sent_times(), [1, 2, 1, 3])
        calls = self.sender.send_event.call_args_list
        self.assertEqual(calls[0].kwargs, calls[2].kwargs)
        self.assertIn("待补发 1 条", second.message)
        self.core.get_aligned_real_time_window.side_effect = CoreDataUnavailable("offline")
        third = self.engine.run_anomaly(self.task)
        self.assertEqual(third.status, pb.ANALYSIS_STATUS_UPSTREAM_UNAVAILABLE)
        self.assertEqual(self.sent_times(), [1, 2, 1, 3, 4])
        self.assertEqual(self.engine._event_stats["anomaly_ok"], 4)
        self.assertEqual(self.engine._event_stats["anomaly_fail"], 1)

    def test_send_exception_keeps_event_for_next_round_only(self):
        self.window(1, 1)
        self.sender.send_event.side_effect = [CoreDataUnavailable("offline"), True]
        with self.assertLogs("anomaly_delivery", level="ERROR"):
            first = self.engine.run_anomaly(self.task)
        self.assertIn("待补发 1 条", first.message)
        self.assertEqual(self.sent_times(), [1])
        self.engine.run_anomaly(self.task)
        self.assertEqual(self.sent_times(), [1, 1])
        self.assertFalse(self.engine._delivery._pending)

    def test_unavailable_receiver_does_not_exhaust_inference_timeout(self):
        self.window(1, 10)
        client = AnalysisResultClient.__new__(AnalysisResultClient)
        client._stub, client._timeout = Mock(), 1
        self.engine.sender = client
        elapsed = 0

        def advance(seconds):
            nonlocal elapsed
            elapsed += seconds

        def offline(message, timeout):
            advance(timeout)
            raise grpc.RpcError()

        def guard(action):
            if elapsed >= 60:
                raise RunCancelled()
            return action()

        rpc = client._stub.ReceiveAnomalyResult
        rpc.side_effect = offline
        with patch("analysis_result_client.time.sleep", side_effect=advance), \
                self.assertLogs("analysis_result_client", level="WARNING"), \
                execution_scope(guard, manual=False):
            first = self.engine.run_anomaly(self.task)
        self.assertEqual(elapsed, 30)
        self.assertEqual(len(first.findings), 10)
        self.assertIn("失败 3 条", first.message)
        self.assertIn("待补发 10 条", first.message)
        rpc.reset_mock(side_effect=True)
        second = self.engine.run_anomaly(self.task)
        self.assertFalse(second.findings)
        self.assertEqual(sorted(c.args[0].event_time_ms for c in rpc.call_args_list),
                         list(range(1, 11)))
        self.assertFalse(self.engine._delivery._pending)

    def test_historical_matches_keep_query_results_without_requeueing(self):
        self.engine.cfg["anomaly"] = {"max_events_per_run": 2}
        self.task.methods[:] = ["HISTORICAL_MATCH"]
        ids = self.task.semantic_context.confirmed_historical_event_ids
        ids.extend(["ev-1", "ev-2", "ev-3"])
        self.store.get.return_value = HistoricalEventMatcher(["s"], top_k=4)
        self.window(1, 10)
        self.core.get_aligned_real_time_window.return_value.values[-1] = [50.]
        for sent in (2, 3, 3):
            result = self.engine.run_anomaly(self.task)
            self.assertEqual(len(result.findings), 3)
            self.assertEqual(self.sent_times(), [10] * sent)
        self.assertFalse(self.engine._delivery._pending)
        ids.append("ev-4")
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(len(result.findings), 4)
        self.assertEqual(self.sent_times(), [10] * 4)
        self.assertIn("ev-4", self.sender.send_event.call_args.kwargs["trigger_basis"])

    def test_overflow_is_visible(self):
        config = {"anomaly": {"max_events_per_run": 2, "max_pending_events_per_task": 3}}
        engine = AnalysisEngine(self.core, self.sender, config, self.store)
        self.window(1, 8)
        with self.assertLogs("anomaly_delivery", level="WARNING"):
            first = engine.run_anomaly(self.task)
        self.assertIn("丢弃 3 条", first.message)
        self.assertIn("待补发 3 条", first.message)
        self.assertEqual(engine._event_stats["anomaly_dropped"], 3)
        for _ in range(2):
            engine.run_anomaly(self.task)
        self.assertEqual(self.sent_times(), [1, 2, 3, 4, 5])

    def test_project_isolation_version_change_and_deletion(self):
        for project in ("p", "q"):
            self.task.project_id = project
            self.engine.run_anomaly(self.task, 1)
        self.engine.invalidate_task("p", "a")
        self.assertEqual(self.engine._event_stats["anomaly_discarded"], 10)
        self.window(101, 160)
        self.engine.run_anomaly(self.task, 2)
        self.assertEqual(self.engine._event_stats["anomaly_discarded"], 20)
        self.assertEqual(self.sent_times()[-50:], list(range(101, 151)))
        self.task.semantic_context.knowledge_version = "changed"
        self.window(201, 201)
        self.engine.run_anomaly(self.task, 2)
        self.assertEqual(self.engine._event_stats["anomaly_discarded"], 30)
        self.assertEqual(self.sent_times()[-1], 201)

    def test_cancel_before_queueing_and_during_delivery(self):
        self.window(1, 2)
        def cancel(action):
            raise RunCancelled()

        with self.assertRaises(RunCancelled), execution_scope(cancel, manual=False):
            self.engine.run_anomaly(self.task)
        self.sender.send_event.assert_not_called()
        self.assertFalse(self.engine._delivery._pending)
        self.assertFalse(self.engine._anomaly_watermarks)

        self.sender.send_event.side_effect = [True, RunCancelled(), True]
        with self.assertRaises(RunCancelled):
            self.engine.run_anomaly(self.task)
        self.engine.run_anomaly(self.task)
        self.assertEqual(self.sent_times(), [1, 2, 2])
        self.assertFalse(self.engine._delivery._pending)

    def test_rule_name_or_fallback_is_consistent_in_query_and_event(self):
        for i, (rule, expected) in enumerate([
            ("", "HIGH"), ("温度越界时提示", "HIGH"), ("medium", "MEDIUM"),
            (" SEVERITY_LOW ", "LOW"), ("HIGH", "HIGH"), ("SEVERITY_UNSPECIFIED", "HIGH"),
        ], start=1):
            self.task.warning_rule = rule
            self.window(i, i)
            result = self.engine.run_anomaly(self.task)
            self.assertEqual(result.findings[0].severity, expected)
            event = self.sender.send_event.call_args.kwargs
            self.assertEqual(event["severity"], pb.Severity.Value("SEVERITY_" + expected))
            self.assertEqual(self.task.warning_rule, rule)
