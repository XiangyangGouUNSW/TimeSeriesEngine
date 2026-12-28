"""从 Core 的约束检查回包到预测结果和预警的回归测试。"""

import unittest
from unittest.mock import Mock

import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as cpb
from analysis_engine import AnalysisEngine
from data_types import AlignedWindow, SequenceDataScale
from grpc_client import GrpcCoreDataClient


class ConstraintEvaluation(unittest.TestCase):
    def setUp(self):
        self.core = GrpcCoreDataClient.__new__(GrpcCoreDataClient)
        self.core._timeout = 1
        self.core._stub = Mock()
        self.rpc = self.core._stub.checkConstraints
        self.core.get_sequence_data_scale = Mock(return_value=[SequenceDataScale("s", 100, 1, 100)])
        self.core.get_aligned_real_time_window = Mock(return_value=AlignedWindow(
            [99, 100], ["s"], [[1.], [2.]]))
        store = Mock()
        store.get.return_value.model_type = "dlinear"
        store.get.return_value.forecast.return_value = {"s": [3.]}
        self.sender = Mock()
        self.engine = AnalysisEngine(self.core, self.sender, {
            "forecast_model": {"context_length": 2, "prediction_length": 1},
        }, store)
        self.task = pb.ForecastTaskConfig(task_id="f", project_id="p",
                                          target_sequence_ids=["s"], forecast_horizon_steps=1)
        self.task.semantic_context.constraint_ids.append("rate")
        self.violation = cpb.ConstraintViolation(constraint_id="rate", anchor_time=101)

    def forecast(self, **response):
        self.rpc.return_value = cpb.CheckConstraintsResponse(**response)
        result = self.engine.run_forecast(self.task)
        self.assertEqual(result.status, pb.ANALYSIS_STATUS_SUCCESS, result.message)
        self.assertEqual(list(result.timestamps_ms), [101])
        self.assertEqual(list(result.values), [3.])
        return result

    def test_no_evaluation_preserves_curve_without_claiming_zero_violations(self):
        # 单点预测不足以计算变化率。Core 成功返回，但没有执行任何一次规则判定。
        result = self.forecast(satisfied=True, evaluated_count=0)
        self.assertIn("无可评估样本", result.message)
        self.assertIn("风险未核查", result.message)
        self.assertNotIn("违规 0 条", result.message)
        self.assertFalse(result.risk_findings)
        self.sender.send_event.assert_not_called()

    def test_aggregate_end_is_exclusive_but_warning_uses_last_prediction(self):
        hit = cpb.ConstraintViolation(constraint_id="avg", anchor_time=102)
        hit.term_values.add(sequence_id="s", aggregation=cpb.CONSTRAINT_AGGREGATION_AVERAGE)
        result = self.forecast(satisfied=False, evaluated_count=1, violations=[hit])
        self.assertEqual(self.rpc.call_args.args[0].window_data.window_end_time, 102)
        self.assertEqual(result.risk_findings[0].predicted_time_ms, 101)
        self.assertEqual(self.sender.send_event.call_args.kwargs["event_time_ms"], 101)

    def test_contradictory_replies_do_not_generate_warnings(self):
        for count, satisfied, violations in (
                (0, False, [self.violation]), (0, False, []),
                (1, True, [self.violation]), (1, False, [])):
            with self.subTest(count=count, satisfied=satisfied, violations=violations):
                result = self.forecast(evaluated_count=count, satisfied=satisfied,
                                       violations=violations)
                self.assertIn("结果不一致", result.message)
                self.assertIn("风险未核查", result.message)
                self.assertFalse(result.risk_findings)
        self.sender.send_event.assert_not_called()

    def test_core_error_is_not_an_empty_evaluation(self):
        result = self.forecast(operation=cpb.OperationResult(
            code=cpb.OPERATION_CODE_FAILED_PRECONDITION), evaluated_count=0)
        self.assertIn("约束检查失败", result.message)
        self.sender.send_event.assert_not_called()

    def test_evaluated_results_keep_tuple_and_warning_behavior(self):
        clean = self.forecast(satisfied=True, evaluated_count=1)
        self.assertIn("违规 0 条", clean.message)
        self.assertEqual(self.core.check_constraints(["rate"], cpb.WindowData()), (True, []))
        self.sender.send_event.assert_not_called()
        violation = self.forecast(satisfied=False, evaluated_count=1, violations=[self.violation])
        self.assertIn("违规 1 条", violation.message)
        self.assertEqual(violation.risk_findings[0].rule_id, "rate")
        self.sender.send_event.assert_called_once()
