"""Dispatcher implementations: procrastinate in production, in-process for unit tests."""

import contextlib
from collections import deque
from collections.abc import Awaitable, Callable

from procrastinate import App
from procrastinate.exceptions import AlreadyEnqueued

from ingest.generations import Deferral


class ProcrastinateDispatcher:
    """Defers stage jobs with two locks that make repeating a defer safe.

    queueing_lock "<stage>:<generation_id>": at most one waiting job per stage and
    generation; a second defer raises AlreadyEnqueued, which counts as success.
    lock "doc:<sha256>": jobs for one document never run at the same time, while
    different documents run in parallel across the workers.
    """

    def __init__(self, app: App) -> None:
        self.app = app

    async def defer(self, stage: str, sha256: str, generation_id: int) -> None:
        with contextlib.suppress(AlreadyEnqueued):
            await self.app.configure_task(
                name=stage,
                queueing_lock=f"{stage}:{generation_id}",
                lock=f"doc:{sha256}",
            ).defer_async(sha256=sha256, generation_id=generation_id)

    async def defer_fetch(self, url: str) -> None:
        # lock "edgar": one fetch at a time across all workers keeps us under SEC's limit.
        with contextlib.suppress(AlreadyEnqueued):
            await self.app.configure_task(
                name="fetch", queueing_lock=f"fetch:{url}", lock="edgar"
            ).defer_async(url=url)


class InlineDispatcher:
    """Collects deferrals in memory; drain() runs them in-process, in order."""

    def __init__(self) -> None:
        self.pending: deque[Deferral] = deque()
        self.history: list[Deferral] = []
        self.fetches: list[str] = []

    async def defer(self, stage: str, sha256: str, generation_id: int) -> None:
        d = Deferral(stage, sha256, generation_id)
        if d not in self.pending:  # same rule as the queueing lock
            self.pending.append(d)
            self.history.append(d)

    async def defer_fetch(self, url: str) -> None:
        if url not in self.fetches:
            self.fetches.append(url)

    async def drain(self, run: Callable[[Deferral], Awaitable[None]]) -> None:
        while self.pending:
            await run(self.pending.popleft())
