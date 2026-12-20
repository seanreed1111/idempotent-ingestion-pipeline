"""Phase 4 done check: a worker that dies mid-embed changes nothing visible, and the retry
resumes where it stopped instead of starting over."""

import asyncio

import pytest

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.dispatchers import InlineDispatcher
from ingest.documents import record_arrival
from ingest.embedders import HashEmbedder
from ingest.generations import Deferral
from ingest.hashing import sha256_bytes
from ingest.parsers import HtmlParser
from ingest.runtime import Runtime
from ingest.stages import STAGE_FUNCTIONS
from ingest.stages.embed import run_embed
from tests.integration.embedder_fakes import CountingEmbedder, CrashAfterBatches

pytestmark = pytest.mark.integration


async def test_crash_mid_embed_then_resume(pipeline, amendment_15, monkeypatch) -> None:
    # Document A is live before the crash; it must stay exactly as it is.
    sha_a = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    live_a = await pipeline.live_rows(sha_a)

    # Document B runs in-process so the test controls exactly where the "crash" happens.
    monkeypatch.setattr("ingest.stages.embed.EMBED_BATCH_SIZE", 2)
    data_b = amendment_15 + b"<!-- document B -->"
    expected = len(chunk_document(HtmlParser().parse(data_b), CHUNK_PARAMS[1]))
    crashing = CrashAfterBatches(HashEmbedder(), batches=5)
    inline = InlineDispatcher()
    rt = Runtime(
        settings=pipeline.rt.settings,
        engine=pipeline.rt.engine,
        blobs=pipeline.rt.blobs,
        dispatcher=inline,
        embedder=crashing,
    )

    async def run(d: Deferral) -> None:
        await STAGE_FUNCTIONS[d.stage](rt, d.sha256, d.generation_id, lambda exc: True)

    sha_b = sha256_bytes(data_b)
    await record_arrival(
        rt.engine, rt.blobs, data=data_b, sha256=sha_b, source="upload",
        spec=rt.spec, dispatcher=inline,
    )  # fmt: skip
    with pytest.raises(asyncio.CancelledError):
        await inline.drain(run)  # parse, chunk, metadata, then embed dies after batch 5

    gen_b = (await pipeline.latest_generation(sha_b)).id
    assert await pipeline.live_rows(sha_b) == {}  # nothing of B is visible
    assert await pipeline.live_rows(sha_a) == live_a  # A is untouched
    assert (await pipeline.stage_row(sha_b, "embed")).status == "running"  # as a crash leaves it
    assert await pipeline.entry_count(gen_b) == (10, 10)  # 5 batches of 2 staged

    # The retry: same stage, new attempt, a healthy embedder.
    counting = CountingEmbedder(HashEmbedder())
    rt.embedder = counting
    inline.pending.clear()
    await run_embed(rt, sha_b, gen_b, lambda exc: True)
    await inline.drain(run)  # publish

    assert counting.texts_embedded == expected - 10  # resumed at batch 6, didn't redo 1-5
    assert len(await pipeline.live_rows(sha_b)) == expected
    assert await pipeline.entry_count(gen_b) == (expected, expected)  # no duplicates
    assert (await pipeline.stage_row(sha_b, "embed")).attempts == 2
    assert await pipeline.live_rows(sha_a) == live_a
