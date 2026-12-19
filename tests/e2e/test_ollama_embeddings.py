"""Phase 6 check (model lane): with compose.ollama.yaml, documents index with real vectors.

  docker compose -f compose.yaml -f compose.ollama.yaml up -d --wait api worker
  INGEST_EMBEDDER_USES_OLLAMA=true uv run pytest -m e2e tests/e2e/test_ollama_embeddings.py

The embed stage checks every vector is 1024 long, and the Ollama embedder checks
the model before its first batch, so "live with the full chunk count" means real
1024-long vectors were written for every chunk.
"""

import asyncio
import os
import time
import uuid

import httpx2
import pytest

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.parsers import HtmlParser

pytestmark = pytest.mark.e2e


@pytest.mark.skipif(
    os.environ.get("INGEST_EMBEDDER_USES_OLLAMA") != "true",
    reason="only for the stack started with compose.ollama.yaml",
)
async def test_fixture_indexes_with_ollama(api_url: str, amendment_15: bytes) -> None:
    data = amendment_15 + f"<!-- ollama run {uuid.uuid4()} -->".encode()
    expected = len(chunk_document(HtmlParser().parse(data), CHUNK_PARAMS[1]))
    async with httpx2.AsyncClient(base_url=api_url, timeout=30) as client:
        sha = (await client.post("/documents", files={"file": ("a.htm", data)})).json()["sha256"]
        deadline = time.monotonic() + 600
        while True:
            doc = (await client.get(f"/documents/{sha}")).json()
            if doc["live_chunks"] or time.monotonic() > deadline:
                break
            await asyncio.sleep(2)
    assert doc["live_chunks"] == expected, doc["stages"]
    (active,) = [g for g in doc["generations"] if g["status"] == "active"]
    assert active["lineage"].endswith("embed:1@qwen3-embedding:0.6b")
