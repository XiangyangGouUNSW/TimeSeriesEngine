"""分析端与 Core 客户端之间的历史数据和实时窗口。"""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass, field
from math import isfinite

# C 端原始取值类型：int/bool/float/string；缺失统一用 NaN（float）。喂模型前才转 float32。
RawValue = float | int | bool | str


@dataclass
class SequenceDataScale:
    """一条序列的数据规模，用来判断数据够不够训练。"""
    sequence_id: str
    point_count: int                    # 数据点数
    start_time_ms: int | None = None    # 最早时间
    end_time_ms: int | None = None      # 最晚时间


@dataclass
class HistoricalDataChunk:
    """一段历史数据。行 = 时间，列 = sequence_ids。

    values 保留 C 端原始类型（int/bool/float/string，缺失=NaN），
    离散/连续路由靠它推断（_infer_column_kinds 在转 float 前调用）。
    """
    timestamps_ms: list[int]
    sequence_ids: list[str]             # 列顺序
    values: list[list[RawValue]]        # 每行是 [列1, 列2, ...]
    is_last_chunk: bool = True          # 分块用；现在一次给完
    # Core 按粒度查询时返回 TDengine 桶左端，可能早于实际观测时刻。
    _granularity_ms: int | None = field(default=None, init=False, repr=False, compare=False)


@dataclass
class AlignedWindow:
    """对齐窗口：多条序列对齐到同一时间轴（推理的模型输入）。"""
    timestamps_ms: list[int]
    sequence_ids: list[str]             # 列顺序
    values: list[list[float]]           # 每行是 [列1, 列2, ...]
    # 多变量模型从各列同时就绪处起算，独立趋势还可使用更早的单列观测。
    _with_prefix: AlignedWindow | None = field(default=None, init=False, repr=False, compare=False)
    _column_ends: dict[str, int] = field(default_factory=dict, init=False, repr=False, compare=False)
    # 对齐后将末桶标在实际末点上。补历史时要排除首个实时桶，避免重复读取。
    _bucket_offset_ms: int = field(default=0, init=False, repr=False, compare=False)
    _bucket_ms: int = field(default=0, init=False, repr=False, compare=False)

    def _trend_column(self, index: int, size: int, latest: int | None) -> AlignedWindow:
        """只取独立趋势所需的单列数据，同桶其它列的更新不改变本列的末点时间。"""
        sid = self.sequence_ids[index]
        times = self.timestamps_ms
        offset = self._column_ends.get(sid, times[-1]) - times[-1]
        # 增量时历史已在进度中，保留交界附近的桶供重叠判断。
        start = len(times) - size if latest is None else bisect_right(times, latest - offset) - 2
        start = max(0, start)
        while start < len(times) and not isfinite(self.values[start][index]):
            start += 1
        column = AlignedWindow([t + offset for t in times[start:]], [sid],
                               [[row[index]] for row in self.values[start:]])
        column._bucket_offset_ms = self._bucket_offset_ms + offset
        column._bucket_ms = self._bucket_ms
        return column


@dataclass
class HistorySeriesSummary:
    """一条序列的历史数据规模摘要（对应 C 端 overview.series）。"""
    sequence_id: str
    point_count: int
    first_time_ms: int | None = None
    last_time_ms: int | None = None


@dataclass
class HistoryOverview:
    """历史数据总体信息（对应 C 端 queryHistoryOverview 返回）。"""
    total_point_count: int
    sequence_count: int
    column_names: list[str]             # 范围内实际有数据的 sequence_id
    first_time_ms: int | None = None
    last_time_ms: int | None = None
    series: list[HistorySeriesSummary] = field(default_factory=list)
