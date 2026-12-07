"""模拟时钟：默认冻结，只随 /control/advance 推进（模拟秒）。

时刻持久化在本端 SQLite（kv 表，键 sim_now），重启后从同一卷恢复，
保证重启前后 sim_now、租约剩余时间与可发集合一致。
两台服务器各持独立 db，因此各自独立计时。
"""
from __future__ import annotations

import threading
from typing import Callable, Optional

DEFAULT_START = 1_000_000
SIM_NOW_KEY = "sim_now"


class ClockPersistError(RuntimeError):
    """时钟推进落盘失败：内存时刻保持上一次成功推进的值不变。"""


class SimClock:
    def __init__(
        self,
        load: Optional[Callable[[], int | None]] = None,
        persist: Optional[Callable[[int], None]] = None,
        start: int = DEFAULT_START,
    ):
        """load: 从持久层读取已保存的时刻（无记录返回 None）；
        persist: 把新时刻写入持久层，抛异常表示写入失败。"""
        self._lock = threading.Lock()
        self._persist = persist
        saved = load() if load is not None else None
        self._now = saved if isinstance(saved, int) else start

    def now(self) -> int:
        with self._lock:
            return self._now

    def advance(self, seconds: int) -> int:
        if seconds < 0:
            raise ValueError("不能回拨时钟")
        with self._lock:
            new_now = self._now + seconds
            if self._persist is not None:
                # 先落盘：写入失败则不更新内存，继续按上一次成功推进的时刻服务
                try:
                    self._persist(new_now)
                except Exception as exc:  # noqa: BLE001 - 统一转成持久化错误上抛
                    raise ClockPersistError(f"模拟时钟推进写入失败: {exc}") from exc
            self._now = new_now
            return self._now
