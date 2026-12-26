"""发送期间任务失效时，只确认原队列中已经明确送达的事件。"""

from collections import defaultdict
import unittest
from unittest.mock import Mock

import timeseries_analysis_pb2 as pb
from analysis_engine import AnalysisEngine
from anomaly_delivery import AnomalyDelivery
from data_types import AlignedWindow
from execution import RunCancelled, execution_scope
from result_repository import ResultRepository
from scheduler import Job, Scheduler
from task_registry import TaskKind, TaskRegistry, TaskStatus


class DeliveryAckTests(unittest.TestCase):
    def setUp(self):
        self.stats = defaultdict(int)
        self.delivery = AnomalyDelivery(10, self.stats)
        self.sender = Mock()
        self.sender.send_event.return_value = True
        self.live = True

    def guard(self, action):
        if not self.live:
            raise RunCancelled()
        return action()

    def sent(self):
        return [call.kwargs["event_time_ms"] for call in self.sender.send_event.call_args_list]

    def deliver(self, *events, version=(1, ""), cap=2):
        return self.delivery.deliver("p::t", version, self.sender, cap, events)

    def test_disable_during_send_then_resume_only_unsent_events(self):
        registry, repo = TaskRegistry(), ResultRepository()
        core, store = Mock(), Mock()
        core.get_aligned_real_time_window.return_value = AlignedWindow(
            [1000, 2000], ["s"], [[1.], [2.]])
        store.is_ready.return_value = True
        model = store.get.return_value
        model.detect.return_value = [
            dict(index=i, anomaly_type="DISCRETE_OUTLIER", description="alarm") for i in range(2)]
        task = pb.AnomalyTaskConfig(project_id="p", task_id="t", sequence_ids=["s"],
                                    methods=["DISCRETE_OUTLIER"], slide_step_ms=1000)
        rec = registry.register("p", task, TaskKind.ANOMALY, 1)
        engine = AnalysisEngine(core, self.sender, {"inference": {"window_size": 2}}, store)
        scheduler = Scheduler(engine, registry, repo, infer_timeout_s=0)

        def disable(**event):
            registry.set_status("p", "t", TaskStatus.DISABLED)
            return True

        self.sender.send_event.side_effect = disable
        scheduler._run_job(Job("p", "t", rec.kind, 1, rec.generation), "infer")
        self.assertEqual(self.sent(), [1000])
        self.assertIsNone(repo.latest("p", "t"))

        registry.set_status("p", "t", TaskStatus.ENABLED)
        self.sender.send_event.side_effect = None
        scheduler._run_job(Job("p", "t", rec.kind, 1, rec.generation), "infer")
        self.assertEqual(self.sent(), [1000, 2000])
        model.detect.assert_called_once()
        self.assertEqual(engine._event_stats["anomaly_ok"], 2)
        self.assertFalse(engine._delivery._pending)

    def test_expired_round_acknowledges_last_event_but_still_exits(self):
        def expire(**event):
            self.live = False
            return True

        self.sender.send_event.side_effect = expire
        with execution_scope(self.guard, manual=False), self.assertRaises(RunCancelled):
            self.deliver(dict(event_time_ms=1))
        self.assertEqual(self.stats["anomaly_ok"], 1)
        self.assertFalse(self.delivery._pending)

    def test_reconfigured_or_recreated_queue_rejects_old_ack(self):
        for new_version in ((2, ""), (1, "")):
            with self.subTest(new_version=new_version):
                original = dict(event_time_ms=1)

                def replace(**event):
                    self.delivery.clear("p::t")
                    self.deliver(original, version=new_version, cap=0)
                    self.live = False
                    return True

                self.live = True
                self.sender.send_event.side_effect = replace
                before = self.stats["anomaly_ok"]
                with execution_scope(self.guard, manual=False), self.assertRaises(RunCancelled):
                    self.deliver(original)
                self.assertEqual(self.stats["anomaly_ok"], before)
                self.sender.send_event.side_effect = None
                self.deliver(version=new_version)
                self.assertEqual(self.stats["anomaly_ok"], before + 1)
                self.assertFalse(self.delivery._pending)

    def test_equal_replacement_at_queue_head_is_not_acknowledged(self):
        original = dict(event_time_ms=1)

        def replace_head(**event):
            with self.delivery._lock:
                self.delivery._pending["p::t"][1][0] = original.copy()
            self.live = False
            return True

        self.sender.send_event.side_effect = replace_head
        with execution_scope(self.guard, manual=False), self.assertRaises(RunCancelled):
            self.deliver(original)
        self.assertEqual(self.stats["anomaly_ok"], 0)
        self.sender.send_event.side_effect = None
        self.deliver()
        self.assertEqual(self.sent(), [1, 1])

    def test_unconfirmed_send_survives_cancellation(self):
        def expire(**event):
            self.live = False
            return False

        self.sender.send_event.side_effect = expire
        with execution_scope(self.guard, manual=False), self.assertRaises(RunCancelled):
            self.deliver(dict(event_time_ms=1), dict(event_time_ms=2))
        self.sender.send_event.side_effect = [RunCancelled(), True, True]
        with self.assertRaises(RunCancelled):
            self.deliver()
        self.deliver()
        self.assertEqual(self.sent(), [1, 1, 1, 2])
        self.assertEqual(self.stats["anomaly_ok"], 2)

    def test_active_failure_rotates_behind_unsent_events(self):
        self.sender.send_event.side_effect = [False, True, True, True]
        self.deliver(*(dict(event_time_ms=i) for i in (1, 2, 3)))
        self.deliver()
        self.assertEqual(self.sent(), [1, 2, 3, 1])
        self.assertEqual(self.stats["anomaly_ok"], 3)
        self.assertEqual(self.stats["anomaly_fail"], 1)
        self.assertFalse(self.delivery._pending)
