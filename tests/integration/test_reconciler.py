"""Phase 5 done check: the reconciler repairs lost jobs, applies version bumps to every
document (re-running only what changed), cleans up, and never resurrects a failed
generation."""

import pytest
from sqlalchemy import text

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.embedders import HashEmbedder
from ingest.parsers import HtmlParser
from ingest.replay import ReplayError, dead_stages, replay
from tests.integration.embedder_fakes import FailOnText

pytestmark = pytest.mark.integration


async def _scalar(engine, sql: str, **params):
    async with engine.connect() as conn:
        return (await conn.execute(text(sql), params)).scalar_one()


async def test_lost_job_is_requeued_in_one_run(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    # The parse job is lost: as if the process died right after the upload commit.
    async with pipeline.rt.engine.begin() as conn:
        await conn.execute(text("DELETE FROM procrastinate_jobs"))

    report = await pipeline.reconcile()
    assert [d.stage for d in report.lost_jobs_requeued] == ["parse"]
    await pipeline.run_until_idle()
    assert len(await pipeline.live_rows(sha)) > 0

    again = await pipeline.reconcile()  # nothing left to repair
    assert again.lost_jobs_requeued == []


async def test_stuck_chain_is_repaired(pipeline, amendment_15) -> None:
    """chunk finished, but the process died before queueing metadata: no row, no job."""
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    async with pipeline.rt.engine.begin() as conn:  # rewind to "chunk done, rest never ran"
        await conn.execute(text("UPDATE documents SET active_generation_id = NULL"))
        await conn.execute(text("DELETE FROM index_entries"))
        await conn.execute(text("UPDATE generations SET status = 'building'"))
        await conn.execute(
            text("DELETE FROM stage_runs WHERE stage IN ('metadata', 'embed', 'publish')")
        )
    report = await pipeline.reconcile()
    assert [d.stage for d in report.lost_jobs_requeued] == ["metadata"]
    await pipeline.run_until_idle()
    assert len(await pipeline.live_rows(sha)) > 0


async def test_version_bump_reruns_only_later_stages(pipeline, amendment_15) -> None:
    docs = [amendment_15, amendment_15 + b"<!-- a second document -->"]
    shas = [await pipeline.upload(d, filename=f"doc-{i}.htm") for i, d in enumerate(docs)]
    await pipeline.run_until_idle()
    gen1 = {sha: await pipeline.live_rows(sha) for sha in shas}

    pipeline.bump_stage_version("chunk")  # deploy chunker v2
    report = await pipeline.reconcile()
    assert sorted(d.stage for d in report.lost_jobs_requeued) == ["chunk", "chunk"]
    await pipeline.run_until_idle()

    expected_v2 = len(chunk_document(HtmlParser().parse(amendment_15), CHUNK_PARAMS[2]))
    for sha in shas:
        live = await pipeline.live_rows(sha)
        assert len(live) == expected_v2 and live.keys().isdisjoint(gen1[sha].keys())
        assert (await pipeline.stage_row(sha, "parse")).attempts == 1  # parse was reused
        for stage in ("chunk", "metadata", "embed", "publish"):
            assert (await pipeline.stage_row(sha, stage)).status == "done"
    superseded = await _scalar(
        pipeline.rt.engine, "SELECT count(*) FROM generations WHERE status = 'superseded'"
    )
    assert superseded == 2


async def test_cleanup_after_grace_period(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    pipeline.bump_stage_version("chunk")
    await pipeline.reconcile()
    await pipeline.run_until_idle()
    live = await pipeline.live_rows(sha)

    kept = await pipeline.reconcile()  # inside the 24 h grace period: nothing deleted
    assert kept.generations_deleted == 0

    pipeline.update_settings(reconciler_grace_hours=0)
    report = await pipeline.reconcile()
    assert report.generations_deleted == 1  # generation 1, superseded
    assert report.chunks_deleted == len(
        chunk_document(HtmlParser().parse(amendment_15), CHUNK_PARAMS[1])
    )
    assert await pipeline.live_rows(sha) == live  # the live generation is never touched
    old_chunks = await _scalar(
        pipeline.rt.engine, "SELECT count(*) FROM chunks WHERE lineage = 'parse:1>chunk:1'"
    )
    assert old_chunks == 0


async def test_failed_generation_is_not_recreated(pipeline, amendment_15) -> None:
    v1_chunk_7 = chunk_document(HtmlParser().parse(amendment_15), CHUNK_PARAMS[1])[7].text
    pipeline.use_embedder(FailOnText(HashEmbedder(), v1_chunk_7))
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    assert (await pipeline.latest_generation(sha)).status == "failed"

    pipeline.update_settings(reconciler_grace_hours=0)
    for _ in range(2):
        report = await pipeline.reconcile()
        assert report.lost_jobs_requeued == []
    generations = await _scalar(pipeline.rt.engine, "SELECT count(*) FROM generations")
    assert generations == 1  # the failed row is a tombstone, not retried
    jobs = await _scalar(
        pipeline.rt.engine,
        "SELECT count(*) FROM procrastinate_jobs "
        "WHERE status = 'todo' AND task_name <> 'reconcile'",
    )
    assert jobs == 0

    dead = await dead_stages(pipeline.rt.engine)
    assert [(d["sha256"], d["stage"]) for d in dead] == [(sha, "embed")]


async def test_replay_after_fix(pipeline, amendment_15) -> None:
    v1_chunk_7 = chunk_document(HtmlParser().parse(amendment_15), CHUNK_PARAMS[1])[7].text
    pipeline.use_embedder(FailOnText(HashEmbedder(), v1_chunk_7))
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    assert await pipeline.live_rows(sha) == {}

    pipeline.use_embedder(HashEmbedder())  # "deploy the fix"
    with pytest.raises(ReplayError, match="only dead stages"):
        await replay(pipeline.rt, sha, "parse")
    await replay(pipeline.rt, sha, "embed")
    await pipeline.run_until_idle()

    expected = len(chunk_document(HtmlParser().parse(amendment_15), CHUNK_PARAMS[1]))
    assert len(await pipeline.live_rows(sha)) == expected
    assert (await pipeline.latest_generation(sha)).status == "active"
    assert await dead_stages(pipeline.rt.engine) == []
