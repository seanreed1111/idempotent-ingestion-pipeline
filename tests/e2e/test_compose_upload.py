"""The Compose stack stores an upload once, then makes it searchable in one step."""

import asyncio
import time

import httpx2
import pytest

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.hashing import sha256_bytes
from ingest.parsers import HtmlParser

pytestmark = pytest.mark.e2e


async def test_upload_twice_then_searchable(api_url: str, amendment_15: bytes) -> None:
    async with httpx2.AsyncClient(base_url=api_url, timeout=30) as client:
        assert (await client.get("/healthz")).status_code == 200

        first = await client.post(
            "/documents", files={"file": ("quantum-amendment-15.htm", amendment_15)}
        )
        second = await client.post(
            "/documents", files={"file": ("quantum-amendment-15.htm", amendment_15)}
        )
        assert first.status_code in (200, 201)  # 200 if an earlier run already stored it
        assert second.status_code == 200
        sha = sha256_bytes(amendment_15)
        assert first.json()["sha256"] == second.json()["sha256"] == sha

        expected = len(chunk_document(HtmlParser().parse(amendment_15), CHUNK_PARAMS[1]))
        deadline = time.monotonic() + 120
        while True:
            doc = (await client.get(f"/documents/{sha}")).json()
            if doc["live_chunks"] or time.monotonic() > deadline:
                break
            await asyncio.sleep(1)
        assert len(doc["arrivals"]) >= 2
        assert doc["live_chunks"] == expected  # all of it at once, never part of it
