"""Core 按桶左端返回数据，展示时间轴随最新观测平移。重叠桶只能评分一次。"""

import unittest
from unittest.mock import Mock

import numpy as np
import timeseries_analysis_pb2 as pb
import timeseries_core_pb2 as core_pb
from analysis_engine import AnalysisEngine
from anomaly_models import DbscanAnomalyModel, GcadAnomalyModel, build_anomaly_model
from grpc_client import GrpcCoreDataClient


class AnomalyJitter(unittest.TestCase):
    def setUp(self):
        self.core = GrpcCoreDataClient.__new__(GrpcCoreDataClient)
        self.core._timeout = 1
        self.core._stub = self.stub = Mock()
        self.store, self.sender = Mock(), Mock()
        self.sender.send_event.return_value = True
        model = DbscanAnomalyModel()
        model.fit(np.zeros((20, 1)))
        self.store.is_ready.return_value = True
        self.store.get.return_value = model
        self.engine = AnalysisEngine(self.core, self.sender, {}, self.store)
        self.task = pb.AnomalyTaskConfig(
            project_id="p", task_id="t", sequence_ids=["a"], methods=["DISCRETE_OUTLIER"])

    def window(self, last, values, *, step=1000, phase=500, missing=0):
        # 历史从 0 开始，实时窗口只含末尾若干桶。phase 表示桶左端与整点的偏移。
        self.step = step
        tick = (last + step // 2) // step
        overview = self.stub.queryHistoryOverview.return_value = core_pb.QueryHistoryOverviewResponse()
        overview.overview.series.add(
            sequence_id="a", point_count=tick + 1 - missing, first_time=0, last_time=last)
        aligned = self.stub.alignWindowData.return_value = core_pb.AlignWindowDataResponse()
        for i, value in enumerate(values, tick - len(values) + 1):
            sample = aligned.aligned_data.samples.add(time=i * step - phase)
            sample.values.add(sequence_id="a").value.double_value = value

    def detect(self, expected, status=pb.ANALYSIS_STATUS_SUCCESS):
        self.sender.reset_mock()
        result = self.engine.run_anomaly(self.task)
        self.assertEqual(result.status, status, result.message)
        config = self.stub.alignWindowData.call_args.args[0].config
        self.assertEqual(config.bucket_interval, self.step)
        self.assertEqual([f.detected_time_ms for f in result.findings], expected)
        self.assertEqual([c.kwargs["event_time_ms"] for c in self.sender.send_event.call_args_list],
                         expected)
        return result

    def test_positive_jitter_does_not_repeat_a_spike(self):
        self.window(10000, [0, 0, 10])
        self.detect([10000])
        self.window(11001, [0, 10, 0])
        # 展示语义不变，上一桶的展示时间变成 10001，但它不是新观测。
        window = self.core.get_aligned_real_time_window(["a"], project_id="p")
        self.assertEqual(window.timestamps_ms, [9001, 10001, 11001])
        self.detect([])
        self.window(12002, [10, 0, 10])
        self.detect([12002])

    def test_adjacent_equal_spikes_survive_positive_jitter(self):
        self.window(10000, [0, 0, 10])
        self.detect([10000])
        self.window(11001, [0, 10, 10])
        self.detect([11001])
        # 项目内其他设备推进热窗口，不会生成本任务的新采样。
        self.window(11001, [0, 10, 10], phase=250)
        self.detect([])

    def test_regular_then_early_sample_and_multiple_new_buckets(self):
        self.window(10000, [0, 0, 0])
        self.detect([])
        self.window(11000, [0, 0, 10])
        self.detect([11000])
        self.window(11999, [0, 10, 10])
        self.detect([11999])
        self.window(14000, [10, 10, 10])
        self.detect([13000, 14000])

    def test_one_millisecond_is_a_real_step_at_high_frequency(self):
        self.window(10000, [0, 0, 10], step=1, phase=0)
        self.detect([10000])
        self.window(10001, [0, 10, 10], step=1, phase=0)
        self.detect([10001])

    def test_late_trend_target_in_same_bucket_does_not_replay_first_target(self):
        self.task.sequence_ids.append("b")
        self.task.methods[:] = ["TREND_SHIFT"]
        model = build_anomaly_model("TREND_SHIFT", target_indices=[0, 1])
        model.fit(np.zeros((20, 2)))
        self.store.get.return_value = model
        self.step = 1000
        for b_last, expected, target in [(10000, 11000, "a"), (11001, 11001, "b")]:
            overview = core_pb.QueryHistoryOverviewResponse()
            series = overview.overview.series
            series.add(sequence_id="a", point_count=12, first_time=0, last_time=11000)
            series.add(sequence_id="b", point_count=b_last // 1000 + 1, first_time=0, last_time=b_last)
            self.stub.queryHistoryOverview.return_value = overview
            # Core 热窗右端为项目最新观测 + 1。b 晚到 1 ms，桶左端整体随之移动。
            end = max(11000, b_last) + 1
            response = self.stub.alignWindowData.return_value = core_pb.AlignWindowDataResponse()
            aligned = response.aligned_data
            aligned.window_start_time, aligned.window_end_time = end - 11000, end
            for i in range(11):
                sample = aligned.samples.add(time=aligned.window_start_time + i * self.step)
                sample.values.add(sequence_id="a").value.double_value = 10. if i == 10 else 0.
                # 首轮 b 的末桶是前值填充，第二轮才有真实观测。
                sample.values.add(sequence_id="b").value.double_value = (
                    10. if i == 10 and b_last == 11001 else 0.)
            result = self.detect([expected])
            self.assertEqual(list(result.findings[0].related_sequence_ids), [target])
            self.assertEqual(self.sender.send_event.call_args.kwargs["sequence_ids"], [target])

    def test_cross_round_gap_is_still_reported(self):
        # 历史足够长，缺四个点后从概览估计的平均间隔仍四舍五入为 1000 ms。
        self.window(10_000_000, [0, 0, 10])
        self.detect([10_000_000])
        self.window(10_007_001, [10, 0, 10], missing=4)
        result = self.detect([10_005_001, 10_007_001], pb.ANALYSIS_STATUS_FAILED)
        self.assertIn("不连续", result.message)
        self.window(10_008_002, [0, 10, 0], missing=4)
        self.detect([])

    def test_centered_smoothing_scores_the_pending_sample_once(self):
        model = GcadAnomalyModel(tau=5, ff_dim=8, n_block=1, batch_size=16, epochs=1, device="cpu")
        model.fit(np.random.default_rng(42).normal(size=(200, 1)))
        model._threshold = -1.0  # 让所有可评分点可见，只核对位置和次数。
        self.store.get.return_value = model
        self.task.methods[:] = ["CAUSAL_PATTERN"]
        self.window(10000, range(10))
        self.detect([7000, 8000, 9000])
        self.window(11001, range(1, 11))
        self.detect([10000])
        self.window(12000, range(2, 12))
        self.detect([11001])
