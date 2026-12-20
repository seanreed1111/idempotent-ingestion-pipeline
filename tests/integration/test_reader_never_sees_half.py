"""Phase 4 done check: a reader polling the whole time only ever sees complete generations.

With a slowed-down embed, a background task reads live_index every 50 ms while a
new generation is built and published. Every poll must show exactly one
generation, with its full chunk count. The negative control moves the pointer
before embedding (a broken publish) and proves this test can fail.
"""

import asyncio

import pytest
from sqlalchemy import text

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.parsers import HtmlParser

pytestmark = pytest.mark.integration


async def _watch(pipeline, sha: str, stop: asyncio.Event) -> list[dict[int, int]]:
    seen: list[dict[int, int]] = []
    while not stop.is_set():
        async with pipeline.rt.engine.connect() as conn:
            rows = await conn.execute(
                text(
                    "SELECT generation_id, count(*) AS n FROM live_index "
                    "WHERE sha256 = :s GROUP BY generation_id"
                ),
                {"s": sha},
            )
            seen.append({r.generation_id: r.n for r in rows})
        await asyncio.sleep(0.05)
    return seen


async def _rebuild_while_watching(pipeline, sha: str, *, broken_publish: bool):
    stop = asyncio.Event()
    watcher = asyncio.create_task(_watch(pipeline, sha, stop))
    await asyncio.sleep(0.1)
    gen2 = await pipeline.ensure_generation(sha)
    if broken_publish:  # what a naive pipeline does: point at the new data, then fill it
        async with pipeline.rt.engine.begin() as conn:
            await conn.execute(
                text("UPDATE documents SET active_generation_id = :g WHERE sha256 = :s"),
                {"g": gen2, "s": sha},
            )
    await pipeline.run_until_idle()
    await asyncio.sleep(0.1)
    stop.set()
    return gen2, await watcher


@pytest.fixture
def slow_embed(pipeline, monkeypatch) -> None:
    monkeypatch.setattr("ingest.stages.embed.EMBED_BATCH_SIZE", 4)
    pipeline.update_settings(allows_fault_injection=True, fault_embed_delay_ms=60)


async def test_reader_never_sees_half(pipeline, amendment_15, slow_embed) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    gen1 = (await pipeline.latest_generation(sha)).id
    parsed = HtmlParser().parse(amendment_15)
    full = {
        gen1: len(chunk_document(parsed, CHUNK_PARAMS[1])),
    }

    pipeline.bump_stage_version("chunk")  # chunk v2: a different chunk count
    gen2, seen = await _rebuild_while_watching(pipeline, sha, broken_publish=False)
    full[gen2] = len(chunk_document(parsed, CHUNK_PARAMS[2]))

    assert len(seen) > 10  # the reader really was watching during the rebuild
    assert all(len(poll) == 1 for poll in seen)  # one generation at a time, never zero
    for poll in seen:
        ((gen, count),) = poll.items()
        assert count == full[gen]  # never half of one
    assert {next(iter(p)) for p in seen} == {gen1, gen2}  # it saw the switch happen


async def test_negative_control_broken_publish_is_caught(
    pipeline, amendment_15, slow_embed
) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    pipeline.bump_stage_version("chunk")
    gen2, seen = await _rebuild_while_watching(pipeline, sha, broken_publish=True)
    full_gen2 = len(chunk_document(HtmlParser().parse(amendment_15), CHUNK_PARAMS[2]))

    partial = [p[gen2] for p in seen if gen2 in p and p[gen2] != full_gen2]
    assert partial, "the reader should have caught the half-built generation"
