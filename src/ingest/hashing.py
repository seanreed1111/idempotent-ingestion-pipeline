"""Document identity: SHA-256 of the raw bytes, and ids derived from it.

The same bytes are the same document, however many times they arrive and
whatever they are called. Every id below is derived from inputs, never random,
so a retried stage writes the same rows again instead of new ones.
"""

import hashlib
import re
from collections.abc import AsyncIterable, Iterable

BLOCK_SIZE = 1024 * 1024
"""Uploads and downloads are read in 1 MiB blocks while they are hashed."""

_SHA256_HEX = re.compile(r"^[0-9a-f]{64}$")


def is_sha256_hex(value: str) -> bool:
    """True when value is 64 lowercase hex characters, the only form this repo stores."""
    return bool(_SHA256_HEX.fullmatch(value))


def sha256_bytes(data: bytes) -> str:
    """SHA-256 of an in-memory byte string, as 64 lowercase hex characters."""
    return hashlib.sha256(data).hexdigest()


def sha256_blocks(blocks: Iterable[bytes]) -> tuple[str, int]:
    """Hash a sequence of byte blocks in one pass. Returns (hex digest, total size)."""
    h, size = hashlib.sha256(), 0
    for block in blocks:
        h.update(block)
        size += len(block)
    return h.hexdigest(), size


async def sha256_stream(blocks: AsyncIterable[bytes]) -> tuple[str, int]:
    """Hash an async stream of byte blocks in one pass. Returns (hex digest, total size)."""
    h, size = hashlib.sha256(), 0
    async for block in blocks:
        h.update(block)
        size += len(block)
    return h.hexdigest(), size


def chunk_id(doc_sha256: str, chunk_lineage: str, chunk_no: int) -> str:
    """Deterministic chunk id: re-running the chunk stage produces the same ids.

    The fields are joined with "|", which cannot appear in a hex digest, a lineage
    string or an integer, so two different inputs never produce the same string.
    """
    return sha256_bytes(f"{doc_sha256}|{chunk_lineage}|{chunk_no}".encode())
