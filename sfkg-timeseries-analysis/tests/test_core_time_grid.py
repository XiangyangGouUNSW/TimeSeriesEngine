import math
import unittest
from tempfile import NamedTemporaryFile
from unittest.mock import Mock

import timeseries_core_pb2 as pb
from core_client import MockCoreDataClient, exclusive_history_end
from grpc_client import CoreDataException, GrpcCoreDataClient


class CoreTimeGrid(unittest.TestCase):
    def setUp(self):
        self.core = GrpcCoreDataClient.__new__(GrpcCoreDataClient)
        self.core._stub = self.stub = Mock()
        self.core._timeout = 1
        self.core._bucket_cache = {}
        self.stub.queryHistoryData.return_value = pb.QueryHistoryDataResponse()
        self.series = self.stub.queryHistoryOverview.return_value = pb.QueryHistoryOverviewResponse()

    def add_series(self, sid, count, first, last):
        return self.series.overview.series.add(
            sequence_id=sid, point_count=count, first_time=first, last_time=last)

    def test_mock_end_includes_last_only_when_inferred(self):
        with NamedTemporaryFile("w") as file:
            file.write("date,x\n1970-01-01 00:00:00,1\n1970-01-01 00:00:01,2\n")
            file.flush()
            core = MockCoreDataClient(file.name)
        self.assertEqual(core.get_history(["ETTh1_x"]).timestamps_ms, [0, 1000])
        self.assertEqual(core.get_history(["ETTh1_x"], end_time_ms=1000).timestamps_ms, [0])
        self.assertEqual(exclusive_history_end((1 << 63) - 1), (1 << 63) - 1)

    def test_single_observation_and_explicit_range(self):
        self.add_series("a", 1, 50, 50)
        self.core.get_history(["a"])
        request = self.stub.queryHistoryData.call_args.args[0]
        self.assertEqual((request.start_time, request.end_time), (50, 51))
        self.assertFalse(request.HasField("granularity"))
        self.core.get_history(["a"], 15, 50)
        request = self.stub.queryHistoryData.call_args.args[0]
        self.assertEqual((request.start_time, request.end_time), (15, 50))

    def test_no_observations_give_empty_window(self):
        window = self.core.get_aligned_real_time_window(["a"])
        self.assertEqual(window.timestamps_ms, [])
        self.stub.alignWindowData.assert_not_called()

    def test_history_and_window_use_same_interval_and_preserve_observations(self):
        self.add_series("a", 7, 0, 30)
        self.add_series("b", 4, 0, 30)
        points = self.stub.queryHistoryData.return_value.data.points
        points.add(time=0, sequence_id="a").value.int64_value = 4
        points.add(time=0, sequence_id="b").value.bool_value = True
        points.add(time=20, sequence_id="a").value.int64_value = 5
        chunk = self.core.get_history(["a", "b"], project_id="p")
        request = self.stub.queryHistoryData.call_args.args[0]
        self.assertEqual((request.project_id, request.end_time, request.granularity), ("p", 31, 10))
        self.assertEqual(chunk.timestamps_ms, [0, 20])
        self.assertIs(type(chunk.values[0][0]), int)
        self.assertIs(chunk.values[0][1], True)
        self.assertTrue(math.isnan(chunk.values[1][1]))

        response = self.stub.alignWindowData.return_value = pb.AlignWindowDataResponse()
        sample = response.aligned_data.samples.add(time=0)
        sample.values.add(sequence_id="a").value.int64_value = 4
        sample.values.add(sequence_id="b").value.bool_value = True
        window = self.core.get_aligned_real_time_window(["b", "a"], project_id="p")
        config = self.stub.alignWindowData.call_args.args[0].config
        self.assertEqual(config.bucket_interval, 10)
        for seq in config.sequences:
            self.assertEqual(seq.aggregation, pb.BUCKET_AGGREGATION_LAST)
            self.assertEqual(seq.fill_method, pb.GAP_FILL_METHOD_PREVIOUS)
        self.assertIs(window.values[0][0], True)
        self.assertIs(type(window.values[0][1]), int)

    def test_trim_extrapolation_and_refresh_stale_column(self):
        self.add_series("a", 3, 10, 30)
        b = self.add_series("b", 2, 10, 20)
        response = self.stub.alignWindowData.return_value = pb.AlignWindowDataResponse()
        for t in [-9, 1, 11, 21, 31]:
            sample = response.aligned_data.samples.add(time=t)
            for sid in ("a", "b"):
                sample.values.add(sequence_id=sid).value.double_value = 7.0
        window = self.core.get_aligned_real_time_window(["a", "b"])
        # [1, 11) 包含首点 10，[21, 31) 仅 a 有观测。
        self.assertEqual(window.timestamps_ms, [10, 20, 30])
        self.assertEqual(window.values[0], [7., 7.])
        self.assertTrue(math.isnan(window.values[-1][1]))
        b.last_time, b.point_count = 30, 3
        window = self.core.get_aligned_real_time_window(["a", "b"])
        self.assertEqual(window.values[-1], [7., 7.])

    def test_partial_alignment_with_missing_prefix_preserves_valid_data(self):
        self.add_series("a", 4, 0, 30)
        response = self.stub.alignWindowData.return_value = pb.AlignWindowDataResponse()
        response.operation.code = pb.OPERATION_CODE_PARTIAL_SUCCESS
        response.aligned_data.samples.add(time=0)
        for t in (10, 20, 30):
            sample = response.aligned_data.samples.add(time=t)
            sample.values.add(sequence_id="a").value.int64_value = t
        self.assertEqual(self.core.get_aligned_real_time_window(["a"]).timestamps_ms, [10, 20, 30])
        self.stub.queryHistoryData.return_value.operation.code = pb.OPERATION_CODE_PARTIAL_SUCCESS
        with self.assertRaises(CoreDataException):
            self.core.get_history(["a"])

    def test_other_devices_cannot_advance_the_same_observations(self):
        self.add_series("a", 3, 98000, 100000)
        for phase in (1, 251):
            response = self.stub.alignWindowData.return_value = pb.AlignWindowDataResponse()
            for t in (97000, 98000, 99000):
                sample = response.aligned_data.samples.add(time=t + phase)
                sample.values.add(sequence_id="a").value.int64_value = t + 1000
            window = self.core.get_aligned_real_time_window(["a"])
            self.assertEqual(window.timestamps_ms, [98000, 99000, 100000])
