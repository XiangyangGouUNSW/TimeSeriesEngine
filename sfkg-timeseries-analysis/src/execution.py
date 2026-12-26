"""调度线程内的执行状态。直接调用引擎时仍按普通自动运行处理。"""

from contextlib import contextmanager
from contextvars import ContextVar


class RunCancelled(Exception):
    """任务已失效，停止本轮后续操作。"""


_current = ContextVar("analysis_execution", default=None)


@contextmanager
def execution_scope(guard, *, manual: bool):
    token = _current.set((guard, manual))
    try:
        yield
    finally:
        _current.reset(token)


def is_manual() -> bool:
    current = _current.get()
    return current is not None and current[1]


def publish(action):
    """校验任务和提交短操作共用注册表锁。耗时训练、网络调用必须放在锁外。"""
    current = _current.get()
    return action() if current is None else current[0](action)


def check_active() -> None:
    """发起外部调用前检查任务，避免停用、变更或超时后再执行。"""
    publish(lambda: None)
