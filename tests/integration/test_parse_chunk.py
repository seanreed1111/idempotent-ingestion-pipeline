"""Phase 2 done check: queued stages parse and chunk a document, and re-running is harmless."""

import pytest
from sqlalchemy import text

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.parsers import HtmlParser
from ingest.stages.chunk import run_chunk

pytestmark = pytest.mark.integration


async def _stage_status(engine, sha: str) -> dict[str, str]:
    async with engine.connect() as conn:
        rows = await conn.execute(
            text("SELECT stage, status FROM stage_runs WHERE sha256 = :s"), {"s": sha}
        )
        return {r.stage: r.status for r in rows}


async def _chunk_ids(engine, sha: str) -> list[str]:
    async with engine.connect() as conn:
        rows = await conn.execute(
            text("SELECT chunk_id FROM chunks WHERE sha256 = :s ORDER BY chunk_no"), {"s": sha}
        )
        return [r.chunk_id for r in rows]


async def test_parse_then_chunk(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()

    assert await _stage_status(pipeline.rt.engine, sha) == {
        "parse": "done",
        "chunk": "done",
        "metadata": "done",
        "embed": "done",
        "publish": "done",
    }
    expected = chunk_document(HtmlParser().parse(amendment_15), CHUNK_PARAMS[1])
    ids = await _chunk_ids(pipeline.rt.engine, sha)
    assert len(ids) == len(expected) >= 10
    assert any(k.startswith(f"parsed/{sha}/") for k in pipeline.rt.blobs.list_keys())


async def test_rerunning_chunk_keeps_ids_and_count(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    before = await _chunk_ids(pipeline.rt.engine, sha)

    # Force the chunk stage to run again from scratch, as a retry would.
    async with pipeline.rt.engine.begin() as conn:
        await conn.execute(
            text("UPDATE stage_runs SET status = 'failed' WHERE sha256 = :s AND stage = 'chunk'"),
            {"s": sha},
        )
        gen = (
            await conn.execute(text("SELECT id FROM generations WHERE sha256 = :s"), {"s": sha})
        ).scalar_one()
    await run_chunk(pipeline.rt, sha, gen, will_retry=lambda exc: False)

    assert await _chunk_ids(pipeline.rt.engine, sha) == before
    assert (await _stage_status(pipeline.rt.engine, sha))["chunk"] == "done"


async def test_done_stage_is_skipped(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    await pipeline.rt.dispatcher.defer("parse", sha, 1)  # a duplicate delivery
    await pipeline.run_until_idle()
    async with pipeline.rt.engine.connect() as conn:
        attempts = (
            await conn.execute(
                text("SELECT attempts FROM stage_runs WHERE sha256 = :s AND stage = 'parse'"),
                {"s": sha},
            )
        ).scalar_one()
    assert attempts == 1  # the second delivery saw "done" and did no work


async def test_corrupted_blob_fails_loudly(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.rt.blobs.put(f"raw/{sha}", b"swapped bytes")
    await pipeline.run_until_idle()
    async with pipeline.rt.engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT status, last_error FROM stage_runs "
                    "WHERE sha256 = :s AND stage = 'parse'"
                ),
                {"s": sha},
            )
        ).one()
        gen_status = (
            await conn.execute(text("SELECT status FROM generations WHERE sha256 = :s"), {"s": sha})
        ).scalar_one()
    assert row.status == "dead"  # after its retries
    assert "HashMismatchError" in row.last_error
    assert gen_status == "failed"
