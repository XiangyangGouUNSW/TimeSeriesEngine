"""ScheduleRunner 测试：用假存储和注入时钟，直接驱动 _tick（不起线程）。"""
import unittest

from src.scheduler import ScheduleRunner


def _rule(rule_id, interval=60000, mode="BOTH", enabled=True):
    return {
        "rule_id": rule_id,
        "name": f"rule-{rule_id}",
        "schedule_interval_ms": interval,
        "mode": mode,
        "enabled": enabled,
    }


class FakeStore:
    def __init__(self, rules):
        self._rules = {r["rule_id"]: r for r in rules}

    def all_rules(self):
        return list(self._rules.values())

    def put(self, rule):
        self._rules[rule["rule_id"]] = rule

    def delete(self, rule_id):
        self._rules.pop(rule_id, None)


class ScheduleRunnerTests(unittest.TestCase):
    def _runner(self, rules):
        clock = {"now": 0}
        store = FakeStore(rules)
        submitted = []
        runner = ScheduleRunner(
            store, lambda rule: submitted.append(rule) or True,
            now_ms=lambda: clock["now"])
        return store, submitted, clock, runner

    def test_due_rule_fires_and_advances_interval(self):
        store, submitted, clock, runner = self._runner([_rule("r1", 60000)])
        runner._tick()                                  # t=0：首次到期
        self.assertEqual([r["rule_id"] for r in submitted], ["r1"])
        runner._tick()                                  # t=0：未到下一次
        self.assertEqual(len(submitted), 1)
        clock["now"] = 60000
        runner._tick()                                  # t=60s：第二次到期
        self.assertEqual([r["rule_id"] for r in submitted], ["r1", "r1"])

    def test_disabled_or_no_interval_or_manual_never_fire(self):
        store, submitted, clock, runner = self._runner([
            _rule("no_interval", interval=0),
            _rule("disabled", enabled=False),
            _rule("manual", mode="MANUAL"),
        ])
        clock["now"] = 999999
        runner._tick()
        self.assertEqual(submitted, [])

    def test_on_rule_changed_resets_rhythm(self):
        store, submitted, clock, runner = self._runner([_rule("r1", 60000)])
        runner._tick()                                  # t=0 首次
        clock["now"] = 30000
        runner._tick()                                  # 未到期
        store.put(_rule("r1", 10000))                   # 修改规则
        runner.on_rule_changed("r1")                    # 重置节奏
        runner._tick()                                  # 修改后立即到期
        self.assertEqual(len(submitted), 2)
        clock["now"] = 40000
        runner._tick()
        self.assertEqual(len(submitted), 3)             # 新间隔 10s 生效

    def test_failed_submit_retries_after_backoff(self):
        store, submitted, clock, runner = self._runner([_rule("r1", 60000)])
        attempts = []

        def _fail(rule):
            attempts.append(rule["rule_id"])
            return False

        runner._submit = _fail                         # 模拟队列满
        runner._tick()
        self.assertEqual(len(attempts), 1)             # t=0 尝试一次
        runner._tick()
        clock["now"] = 3000
        runner._tick()
        self.assertEqual(len(attempts), 1)             # 退避期内不重试
        clock["now"] = 5000
        runner._tick()                                 # 达到退避时间，重试
        self.assertEqual(len(attempts), 2)

    def test_deleted_rule_cleans_rhythm(self):
        store, submitted, clock, runner = self._runner([_rule("r1", 60000)])
        runner._tick()
        store.delete("r1")
        clock["now"] = 120000
        runner._tick()
        self.assertEqual(len(submitted), 1)
        self.assertNotIn("r1", runner._next_due)


if __name__ == "__main__":
    unittest.main()
