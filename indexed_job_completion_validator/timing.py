"""Small deterministic clock used by failure-recovery scenarios."""

from __future__ import annotations

import time
from dataclasses import dataclass


@dataclass
class Clock:
    now_ms: int = 0

    def set(self, value_ms: int) -> int:
        self.now_ms = max(0, int(value_ms))
        return self.now_ms

    def advance(self, delta_ms: int) -> int:
        self.now_ms += max(0, int(delta_ms))
        return self.now_ms

    def elapsed_ms_since(self, started_at_ms: int) -> int:
        return max(0, self.now_ms - int(started_at_ms))


def wall_ms() -> float:
    return time.perf_counter() * 1000.0


def wall_elapsed_ms(started_at: float) -> float:
    return max(0.0, (time.perf_counter() - started_at) * 1000.0)


wall_elapsed = wall_elapsed_ms
