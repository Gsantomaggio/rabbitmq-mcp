"""Run blocking client code on dedicated threads so the MCP event loop never blocks."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any, TypeVar

T = TypeVar("T")


class ThreadWorker:
    """``max_workers=1`` gives strict thread affinity (required by Pika connections/channels)."""

    def __init__(self, name: str, max_workers: int = 1) -> None:
        self._ex = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix=name)

    async def run(self, fn: Callable[..., T], *args: Any) -> T:
        return await asyncio.get_running_loop().run_in_executor(self._ex, lambda: fn(*args))

    def shutdown(self) -> None:
        self._ex.shutdown(wait=False, cancel_futures=True)
