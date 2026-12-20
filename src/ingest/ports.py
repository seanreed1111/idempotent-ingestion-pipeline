"""Swappable components, as typing.Protocol classes.

A Protocol goes where there are at least two real implementations today, one of
them a fast fake for tests. Every implementation of a Protocol passes the same
shared contract test suite. Later phases add SourceFetcher, Parser,
MetadataExtractor, Embedder and Dispatcher here.
"""

from typing import Protocol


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
