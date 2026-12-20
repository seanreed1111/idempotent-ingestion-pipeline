"""Embedder implementations. HashEmbedder is the default: fast, deterministic, no model.

Its vectors carry no meaning, but they are stable (the same text always gives the
same vector) and the right length, which is all the pipeline's guarantees need.
OllamaEmbedder gives real embeddings; turn it on with INGEST_EMBEDDER_USES_OLLAMA=true
(compose.ollama.yaml does that).
"""

import hashlib
import math
import struct
from collections.abc import Sequence

import httpx2

from ingest.config import Settings
from ingest.pipeline import HASH_EMBED_MODEL
from ingest.ports import Embedder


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


class EmbedderNotReadyError(Exception):
    """The embedding model answered, but not with vectors of the expected length."""


class OllamaEmbedder:
    """Real embeddings from a local Ollama server (POST /api/embed), no API keys.

    Before its first batch it embeds the word "ping" and fails fast if the vector
    is not the expected length, so a wrong model never writes a single entry.
    Errors are not retried here: the job queue retries the whole stage.
    """

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        dimensions: int = 1024,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        self.model = model
        self.dimensions = dimensions
        self._client = httpx2.AsyncClient(base_url=base_url, timeout=300, transport=transport)
        self._checked = False

    async def _embed(self, texts: Sequence[str]) -> list[list[float]]:
        response = await self._client.post(
            "/api/embed", json={"model": self.model, "input": list(texts)}
        )
        response.raise_for_status()
        return response.json()["embeddings"]

    async def check(self) -> None:
        (vector,) = await self._embed(["ping"])
        if len(vector) != self.dimensions:
            raise EmbedderNotReadyError(
                f"{self.model} returned {len(vector)} dimensions, expected {self.dimensions}"
            )
        self._checked = True

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not self._checked:
            await self.check()
        return await self._embed(texts)

    async def aclose(self) -> None:
        await self._client.aclose()


def build_embedder(settings: Settings) -> Embedder:
    if settings.embedder_uses_ollama:
        return OllamaEmbedder(
            base_url=settings.ollama_url,
            model=settings.embed_model,
            dimensions=settings.embed_dimensions,
        )
    return HashEmbedder(settings.embed_dimensions)
