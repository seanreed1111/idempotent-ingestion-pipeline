"""Embedders that misbehave on purpose, for the failure tests."""

import asyncio
from collections.abc import Sequence

from ingest.embedders import HashEmbedder


class FailOnText:
    """Always raises when asked to embed one particular chunk text (a poisoned chunk)."""

    def __init__(self, inner: HashEmbedder, poisoned_text: str) -> None:
        self.inner = inner
        self.poisoned_text = poisoned_text
        self.model = inner.model
        self.dimensions = inner.dimensions

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if self.poisoned_text in texts:
            raise RuntimeError("the embedder rejects this chunk every time")
        return await self.inner.embed(texts)


class CrashAfterBatches:
    """Embeds `batches` batches, then raises CancelledError, as a worker killed mid-run."""

    def __init__(self, inner: HashEmbedder, batches: int) -> None:
        self.inner = inner
        self.batches = batches
        self.calls = 0
        self.model = inner.model
        self.dimensions = inner.dimensions

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        self.calls += 1
        if self.calls > self.batches:
            raise asyncio.CancelledError
        return await self.inner.embed(texts)


class CountingEmbedder:
    def __init__(self, inner: HashEmbedder) -> None:
        self.inner = inner
        self.texts_embedded = 0
        self.model = inner.model
        self.dimensions = inner.dimensions

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        self.texts_embedded += len(texts)
        return await self.inner.embed(texts)
