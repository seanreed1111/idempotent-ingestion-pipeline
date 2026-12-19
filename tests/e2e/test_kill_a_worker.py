"""Phase 5 done check: SIGKILL the worker that is embedding a document; search never sees
half of it, and the document goes live by itself, complete and without duplicates.

Needs the Compose stack started with a slow embed:
  INGEST_ALLOWS_FAULT_INJECTION=true INGEST_FAULT_EMBED_DELAY_MS=1000 \\
    docker compose up -d --wait api worker
"""

import asyncio
import os
import subprocess
import time
import uuid

import httpx2
import pytest

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.parsers import HtmlParser

pytestmark = pytest.mark.e2e

SIGNATURES = b'<p align="center">[Signature pages follow]</p>'


def _big_document(base: bytes, copies: int) -> bytes:
    """The fixture with its body repeated, so embedding takes several batches."""
    head, _, tail = base.partition(SIGNATURES)
    start = head.index(b"<h2>RECITALS</h2>")
    nonce = f"<!-- e2e run {uuid.uuid4()} -->".encode()
    return head[:start] + head[start:] * copies + SIGNATURES + tail + nonce


def _docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True)  # noqa: S603, S607


def _expected_chunks(data: bytes) -> int:
    return len(chunk_document(HtmlParser().parse(data), CHUNK_PARAMS[1]))


async def _doc(client: httpx2.AsyncClient, sha: str) -> dict:
    return (await client.get(f"/documents/{sha}")).json()


async def _wait_for(predicate, timeout_s: float, what: str):
    deadline = time.monotonic() + timeout_s
    while True:
        if result := await predicate():
            return result
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        await asyncio.sleep(0.2)


@pytest.mark.skipif(
    os.environ.get("INGEST_ALLOWS_FAULT_INJECTION") != "true"
    or int(os.environ.get("INGEST_FAULT_EMBED_DELAY_MS", "0")) < 500,
    reason="start the stack with INGEST_ALLOWS_FAULT_INJECTION=true and an embed delay",
)
async def test_kill_the_embedding_worker(api_url: str, amendment_15: bytes) -> None:
    doc_a = amendment_15 + f"<!-- document A {uuid.uuid4()} -->".encode()
    doc_b = _big_document(amendment_15, copies=8)
    expected_a, expected_b = _expected_chunks(doc_a), _expected_chunks(doc_b)
    assert expected_b > 64  # at least three embed batches of 32

    async with httpx2.AsyncClient(base_url=api_url, timeout=30) as client:
        # 1. Document A is live.
        sha_a = (await client.post("/documents", files={"file": ("a.htm", doc_a)})).json()["sha256"]

        async def a_live() -> dict | None:
            d = await _doc(client, sha_a)
            return d if d["live_chunks"] == expected_a else None

        before_a = await _wait_for(a_live, 120, "document A to go live")

        # 2. Document B is part-way through embedding.
        sha_b = (await client.post("/documents", files={"file": ("b.htm", doc_b)})).json()["sha256"]

        async def b_mid_embed() -> str | None:
            d = await _doc(client, sha_b)
            embed = next((s for s in d["stages"] if s["stage"] == "embed"), None)
            gens = d["generations"]
            if embed and embed["status"] == "running" and gens:
                staged = gens[-1]["staged_entries"]
                if 0 < staged < expected_b:
                    return embed["worker"]
            return None

        worker = await _wait_for(b_mid_embed, 180, "document B to be part-way through embed")

        # 3. SIGKILL exactly that worker: no clean shutdown, no chance to tidy up.
        _docker("kill", worker)
        mid = await _doc(client, sha_b)
        assert mid["live_chunks"] == 0  # B is invisible
        a_now = await _doc(client, sha_a)
        assert a_now["live_chunks"] == before_a["live_chunks"]
        assert a_now["active_generation_id"] == before_a["active_generation_id"]

        # 4. Bring the worker count back; recovery needs no manual step.
        _docker("compose", "up", "-d", "worker")

        async def b_live() -> dict | None:
            d = await _doc(client, sha_b)
            return d if d["live_chunks"] else None

        # 30 s for the stale heartbeat, up to 60 s for the next reconciler run, then the re-run.
        after_b = await _wait_for(b_live, 240, "document B to go live after the kill")
        after_a = await _doc(client, sha_a)

    assert after_b["live_chunks"] == expected_b  # complete, in one step
    live_gen = next(g for g in after_b["generations"] if g["status"] == "active")
    assert live_gen["staged_entries"] == live_gen["expected_chunks"] == expected_b  # no dups
    embed = next(s for s in after_b["stages"] if s["stage"] == "embed")
    assert embed["attempts"] >= 2
    assert after_a["live_chunks"] == before_a["live_chunks"]
    assert after_a["active_generation_id"] == before_a["active_generation_id"]
