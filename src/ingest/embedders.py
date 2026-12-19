"""Embedder implementations. HashEmbedder is the default: fast, deterministic, no model.

Its vectors carry no meaning, but they are stable (the same text always gives the
same vector) and the right length, which is all the pipeline's guarantees need.
Real embeddings with Ollama are opt-in (phase 6).
"""

import hashlib
import math
import struct
from collections.abc import Sequence

from ingest.pipeline import HASH_EMBED_MODEL


class HashEmbedder:
    """Deterministic fake vectors from a hash of the text, normalized to length 1."""

    def __init__(self, dimensions: int = 1024) -> None:
        self.model = HASH_EMBED_MODEL
        self.dimensions = dimensions

    def _vector(self, text: str) -> list[float]:
        values: list[float] = []
        counter = 0
        seed = text.encode()
        while len(values) < self.dimensions:
            digest = hashlib.sha256(seed + counter.to_bytes(4, "big")).digest()
            # 8 unsigned 32-bit ints per digest, mapped to [-1, 1]
            values.extend(x / 2**31 - 1.0 for x in struct.unpack(">8I", digest))
            counter += 1
        values = values[: self.dimensions]
        norm = math.sqrt(sum(v * v for v in values)) or 1.0
        return [v / norm for v in values]

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._vector(t) for t in texts]
