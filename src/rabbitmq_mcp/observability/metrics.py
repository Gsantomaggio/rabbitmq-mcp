"""Minimal in-process metrics registry (counters + duration summaries).

Kept dependency-free; ``render_prometheus`` emits the text exposition format so
an HTTP scrape endpoint or Prometheus extension can be added later.
"""

from __future__ import annotations

import threading
from collections import defaultdict

Labels = tuple[tuple[str, str], ...]


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, Labels], float] = defaultdict(float)
        self._sums: dict[tuple[str, Labels], tuple[int, float]] = {}

    @staticmethod
    def _l(labels: dict[str, str]) -> Labels:
        return tuple(sorted(labels.items()))

    def inc(self, name: str, value: float = 1, **labels: str) -> None:
        with self._lock:
            self._counters[(name, self._l(labels))] += value

    def observe(self, name: str, seconds: float, **labels: str) -> None:
        key = (name, self._l(labels))
        with self._lock:
            n, s = self._sums.get(key, (0, 0.0))
            self._sums[key] = (n + 1, s + seconds)

    def get(self, name: str, **labels: str) -> float:
        return self._counters.get((name, self._l(labels)), 0.0)

    def render_prometheus(self) -> str:
        def fmt(ls: Labels) -> str:
            return "{" + ",".join(f'{k}="{v}"' for k, v in ls) + "}" if ls else ""

        lines: list[str] = []
        with self._lock:
            for (n, ls), v in sorted(self._counters.items()):
                lines.append(f"{n}{fmt(ls)} {v}")
            for (n, ls), (c, s) in sorted(self._sums.items()):
                lines.append(f"{n}_count{fmt(ls)} {c}")
                lines.append(f"{n}_sum{fmt(ls)} {s}")
        return "\n".join(lines) + "\n"
