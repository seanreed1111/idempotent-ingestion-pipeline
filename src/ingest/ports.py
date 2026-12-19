"""Swappable components, as typing.Protocol classes.

A Protocol goes where there are at least two real implementations today, one of
them a fast fake for tests. Every implementation of a Protocol passes the same
shared contract test suite.
"""

from collections.abc import AsyncIterator, Sequence
from typing import Protocol

from ingest.models import FilingMetadata, ParsedDoc


class BlobStore(Protocol):
    """Raw and intermediate files, addressed by content-derived keys like raw/<sha256>."""

    async def put(self, key: str, data: bytes) -> None:
        """Store data under key. Overwriting is allowed: keys are content hashes."""
        ...

    async def get(self, key: str) -> bytes:
        """Return the bytes stored under key. Raises BlobNotFoundError if missing."""
        ...

    async def size(self, key: str) -> int | None:
        """Size in bytes of the object under key, or None when the key is missing."""
        ...

    async def delete(self, key: str) -> None:
        """Remove key. Deleting a missing key is not an error."""
        ...


class BlobNotFoundError(KeyError):
    """No object is stored under the requested key."""


class SourceFetcher(Protocol):
    """Downloads a source URL as a stream of raw byte blocks."""

    def stream(self, url: str) -> AsyncIterator[bytes]: ...


class Parser(Protocol):
    """Raw bytes to a ParsedDoc. Pure and sync; stages call it via asyncio.to_thread."""

    media_types: frozenset[str]

    def parse(self, data: bytes) -> ParsedDoc: ...


class MetadataExtractor(Protocol):
    """Fills FilingMetadata from a parsed document."""

    name: str  # 'rules' or 'ollama:<model>'; stored with the result

    async def extract(self, doc: ParsedDoc) -> FilingMetadata: ...


class Embedder(Protocol):
    """Text to vectors. `model` goes into the embed lineage."""

    model: str
    dimensions: int

    async def embed(self, texts: Sequence[str]) -> list[list[float]]: ...


class Dispatcher(Protocol):
    """Queues the next stage of one document's generation."""

    async def defer(self, stage: str, sha256: str, generation_id: int) -> None:
        """Queue the stage. Queuing one that is already waiting is a no-op."""
        ...

    async def defer_fetch(self, url: str) -> None:
        """Queue a download of one source URL. Also a no-op when already waiting."""
        ...
