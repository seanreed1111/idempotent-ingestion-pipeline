"""Phase 2 done check: kill every worker mid-parse, start them again, end with the same counts.

Needs the Compose stack started with a slow parse so there is time to kill it:
  INGEST_ALLOWS_FAULT_INJECTION=true INGEST_FAULT_PARSE_DELAY_MS=8000 \\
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


def _compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True)  # noqa: S603, S607


async def _stages(client: httpx2.AsyncClient, sha: str) -> tuple[dict[str, dict], dict[str, int]]:
    doc = (await client.get(f"/documents/{sha}")).json()
    return {s["stage"]: s for s in doc["stages"]}, doc["chunks_by_lineage"]


async def _wait_for(predicate, timeout_s: float, what: str):
    deadline = time.monotonic() + timeout_s
    while True:
        result = await predicate()
        if result:
            return result
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        await asyncio.sleep(1)


@pytest.mark.skipif(
    os.environ.get("INGEST_ALLOWS_FAULT_INJECTION") != "true",
    reason="start the stack with INGEST_ALLOWS_FAULT_INJECTION=true and a parse delay",
)
async def test_kill_workers_during_parse(api_url: str, amendment_15: bytes) -> None:
    # A unique copy, so this run starts from a new document.
    data = amendment_15 + f"<!-- e2e run {uuid.uuid4()} -->".encode()
    expected_chunks = len(chunk_document(HtmlParser().parse(data), CHUNK_PARAMS[1]))

    async with httpx2.AsyncClient(base_url=api_url, timeout=30) as client:
        r = await client.post("/documents", files={"file": ("kill-during-parse.htm", data)})
        assert r.status_code == 201
        sha = r.json()["sha256"]

        async def parse_running() -> bool:
            stages, _ = await _stages(client, sha)
            return stages.get("parse", {}).get("status") == "running"

        await _wait_for(parse_running, 60, "parse to start")
        _compose("kill", "worker")  # SIGKILL, no clean shutdown
        _compose("up", "-d", "worker")  # three fresh workers

        async def chunk_done() -> tuple[dict[str, dict], dict[str, int]] | None:
            stages, counts = await _stages(client, sha)
            return (stages, counts) if stages.get("chunk", {}).get("status") == "done" else None

        # 30 s for the stale heartbeat, up to 60 s for the next recovery run, then the re-run.
        stages, counts = await _wait_for(chunk_done, 240, "chunk to finish after the kill")

    assert stages["parse"]["status"] == "done"
    assert stages["parse"]["attempts"] >= 2  # the killed attempt, then the recovered one
    assert counts == {"parse:1>chunk:1": expected_chunks}
