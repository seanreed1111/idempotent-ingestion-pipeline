"""Both embedders keep the Embedder contract; Ollama is checked before its first batch."""

import json

import httpx2
import pytest

from ingest.config import Settings
from ingest.embedders import (
    EmbedderNotReadyError,
    HashEmbedder,
    OllamaEmbedder,
    build_embedder,
)
from ingest.pipeline import HASH_EMBED_MODEL, PipelineSpec

DB = "postgresql+psycopg://ingest:dev-FAKEFAKEFAKE@localhost:5432/ingest"


def _fake_ollama(dimensions: int, calls: list[dict]) -> httpx2.MockTransport:
    def handler(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        calls.append(body)
        assert request.url.path == "/api/embed"
        return httpx2.Response(
            200,
            json={
                "model": body["model"],
                "embeddings": [[0.5] * dimensions for _ in body["input"]],
            },
        )

    return httpx2.MockTransport(handler)


async def test_hash_embedder_is_stable_and_unit_length() -> None:
    e = HashEmbedder()
    (a, b) = await e.embed(["same text", "same text"])
    assert a == b and len(a) == 1024
    assert abs(sum(v * v for v in a) - 1.0) < 1e-9
    (c,) = await e.embed(["other text"])
    assert c != a


async def test_ollama_checks_then_embeds() -> None:
    calls: list[dict] = []
    e = OllamaEmbedder(
        base_url="http://ollama:11434", model="qwen3-embedding:0.6b",
        transport=_fake_ollama(1024, calls),
    )  # fmt: skip
    vectors = await e.embed(["a", "b"])
    assert [len(v) for v in vectors] == [1024, 1024]
    assert calls[0]["input"] == ["ping"]  # the startup check
    assert calls[1] == {"model": "qwen3-embedding:0.6b", "input": ["a", "b"]}
    await e.embed(["c"])
    assert len(calls) == 3  # checked only once
    await e.aclose()


async def test_ollama_wrong_dimensions_fail_fast() -> None:
    calls: list[dict] = []
    e = OllamaEmbedder(
        base_url="http://ollama:11434", model="tiny-model", transport=_fake_ollama(384, calls)
    )
    with pytest.raises(EmbedderNotReadyError, match="384 dimensions"):
        await e.embed(["a"])
    assert len(calls) == 1  # nothing was embedded for real
    await e.aclose()


def test_settings_pick_the_embedder_and_lineage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INGEST_DATABASE_URL", DB)
    monkeypatch.delenv("INGEST_EMBEDDER_USES_OLLAMA", raising=False)
    off = Settings()
    assert isinstance(build_embedder(off), HashEmbedder)
    assert PipelineSpec.from_settings(off).embed_model == HASH_EMBED_MODEL

    on = Settings(embedder_uses_ollama=True)
    assert isinstance(build_embedder(on), OllamaEmbedder)
    assert PipelineSpec.from_settings(on).generation_lineage().endswith("@qwen3-embedding:0.6b")
