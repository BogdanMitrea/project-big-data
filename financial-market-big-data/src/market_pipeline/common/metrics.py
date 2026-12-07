"""Tiny counters + throughput helper used by producers, archivers and experiments."""
from __future__ import annotations

import time
from collections import defaultdict


class Counters:
    def __init__(self) -> None:
        self._c: dict[str, int] = defaultdict(int)

    def incr(self, name: str, n: int = 1) -> None:
        self._c[name] += n

    def get(self, name: str) -> int:
        return self._c.get(name, 0)

    def as_dict(self) -> dict[str, int]:
        return dict(self._c)


class Throughput:
    """pipeline_throughput = processed_event_count / elapsed_time."""

    def __init__(self) -> None:
        self.start = time.monotonic()
        self.count = 0

    def add(self, n: int = 1) -> None:
        self.count += n

    @property
    def elapsed(self) -> float:
        return time.monotonic() - self.start

    @property
    def per_second(self) -> float:
        e = self.elapsed
        return self.count / e if e > 0 else 0.0
