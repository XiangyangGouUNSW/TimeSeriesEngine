"""预测曲线、风险明细及预警上报的边界测试。"""

import unittest
from unittest.mock import Mock

import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as cpb
from analysis_engine import AnalysisEngine
from data_types import AlignedWindow, SequenceDataScale
from grpc_client import CoreDataException, CoreDataUnavailable


class ForecastRisks(unittest.TestCase):
    def setUp(self):
        self.core = Mock()
        self.core.get_sequence_data_scale.return_value = [SequenceDataScale("s", 100, 10, 1000)]
        self.core.get_aligned_real_time_window.return_value = AlignedWindow(
            [990, 1000], ["s"], [[1.], [2.]])
        store = Mock()
        store.get.return_value.model_type = "dlinear"
        store.get.return_value.forecast.return_value = {"s": [3., 4., 5.]}
        self.sender = Mock()
        self.sender.send_event.return_value = True
        self.engine = AnalysisEngine(self.core, self.sender, {
            "forecast_model": {"context_length": 2, "prediction_length": 3},
        }, store)
        self.task = pb.ForecastTaskConfig(task_id="f", project_id="p",
                                          target_sequence_ids=["s"], forecast_horizon_steps=3)

    def forecast(self):
        result = self.engine.run_forecast(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual(list(result.values), [3., 4., 5.])
        self.assertEqual(list(result.timestamps_ms), [1010, 1020, 1030])
        return result

    def test_no_rules_skips_check(self):
        result = self.forecast()
        self.core.check_constraints.assert_not_called()
        self.sender.send_event.assert_not_called()
        self.assertIn("未配置约束", result.message)
        self.assertNotIn("违规 0 条", result.message)
        self.assertFalse(result.risk_findings)

    def test_check_error_and_inconsistent_reply_preserve_curve(self):
        self.task.semantic_context.constraint_ids.append("limit")
        self.core.check_constraints.side_effect = [
            CoreDataException("missing rule"), CoreDataUnavailable("timeout"), (False, [])]
        for _ in range(3):
            result = self.forecast()
            self.assertIn("风险未核查", result.message)
            self.assertNotIn("违规 0 条", result.message)
            self.assertFalse(result.risk_findings)
        self.sender.send_event.assert_not_called()

    def test_checked_clean(self):
        self.task.semantic_context.constraint_ids.append("limit")
        self.core.check_constraints.return_value = True, []
        result = self.forecast()
        self.core.check_constraints.assert_called_once()
        self.assertIn("违规 0 条", result.message)
        self.assertFalse(result.risk_findings)
        self.sender.send_event.assert_not_called()

    def test_missing_latest_value_and_invalid_predictions(self):
        self.task.semantic_context.constraint_ids.append("limit")
        window = self.core.get_aligned_real_time_window.return_value
        window.values[-1][0] = float("nan")
        result = self.engine.run_forecast(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_DATA_NOT_READY)
        window.values[-1][0] = 2.
        for values in ([1.], [1., float("inf"), 3.]):
            self.engine.store.get.return_value.forecast.return_value = {"s": values}
            result = self.engine.run_forecast(self.task)
            self.assertEqual(result.status, pb.ANALYSIS_STATUS_FAILED)
        self.core.check_constraints.assert_not_called()
        self.sender.send_event.assert_not_called()

    def test_related_series_come_from_actual_terms(self):
        self.task.semantic_context.constraint_ids.append("limit")
        violation = cpb.ConstraintViolation(constraint_id="limit", anchor_time=1010)
        for sid in ("a", "s", "a"):
            violation.term_values.add(sequence_id=sid)
        self.core.check_constraints.return_value = False, [violation]
        self.assertEqual(list(self.forecast().risk_findings[0].related_sequence_ids), ["a", "s"])

    def test_multiple_scopes_use_earliest_time_without_guessing_rule_set(self):
        for key in ("a", "b"):
            self.task.semantic_context.rule_set_instances.add(
                rule_set_id=key, rule_instance_id="instance-" + key)
        self.core.check_constraints.return_value = False, [
            cpb.ConstraintViolation(constraint_id="high", anchor_time=1030, evaluated_value=5),
            cpb.ConstraintViolation(constraint_id="jump", anchor_time=1020, evaluated_value=4)]
        result = self.forecast()
        self.assertEqual([(r.rule_id, r.predicted_time_ms) for r in result.risk_findings],
                         [("high", 1030), ("jump", 1020)])
        self.assertEqual(list(result.risk_findings[0].related_sequence_ids), ["s"])
        self.sender.send_event.assert_called_once()
        event = self.sender.send_event.call_args.kwargs
        self.assertEqual(event["event_time_ms"], 1020)
        self.assertEqual((event["rule_set_id"], event["rule_instance_id"]), ("", ""))
        self.assertIn("high", event["trigger_basis"])
        self.assertIn("jump", event["trigger_basis"])
        self.assertEqual(event["detection_window"], pb.TimeRange(start_time_ms=1010, end_time_ms=1030))

    def test_unique_scope_and_legacy_missing_anchor(self):
        self.task.semantic_context.constraint_ids.append("c")
        self.task.semantic_context.rule_set_instances.add(rule_set_id="a", rule_instance_id="i")
        self.core.check_constraints.return_value = False, [cpb.ConstraintViolation(constraint_id="c")]
        result = self.forecast()
        event = self.sender.send_event.call_args.kwargs
        self.assertEqual((event["rule_set_id"], event["rule_instance_id"]), ("a", "i"))
        self.assertEqual(event["event_time_ms"], 1010)
        self.assertIn("未提供违规时刻", event["trigger_basis"])
        self.assertFalse(result.risk_findings[0].HasField("predicted_time_ms"))

    def test_report_failure_preserves_risk_details(self):
        self.task.semantic_context.constraint_ids.append("limit")
        self.core.check_constraints.return_value = False, [
            cpb.ConstraintViolation(constraint_id="limit", anchor_time=1030)]
        self.sender.send_event.return_value = False
        result = self.forecast()
        self.assertIn("预警失败", result.message)
        self.assertEqual(result.risk_findings[0].predicted_time_ms, 1030)
