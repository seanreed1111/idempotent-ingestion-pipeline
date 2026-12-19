"""Publish is safe to repeat, and an older generation that finishes late never wins."""

import pytest
from sqlalchemy import text

from ingest.dispatchers import InlineDispatcher
from ingest.generations import Deferral, ensure_generation
from ingest.index import index_stats
from ingest.pipeline import PipelineSpec, stage_versions
from ingest.runtime import Runtime
from ingest.stages import STAGE_FUNCTIONS
from ingest.stages.publish import run_publish

pytestmark = pytest.mark.integration


async def _pointer(engine, sha: str) -> int | None:
    async with engine.connect() as conn:
        return (
            await conn.execute(
                text("SELECT active_generation_id FROM documents WHERE sha256 = :s"), {"s": sha}
            )
        ).scalar_one()


async def test_publish_twice_changes_nothing(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    gen = (await pipeline.latest_generation(sha)).id
    before = await pipeline.live_rows(sha)

    await run_publish(pipeline.rt, sha, gen, lambda exc: False)

    assert await _pointer(pipeline.rt.engine, sha) == gen
    assert await pipeline.live_rows(sha) == before
    (stats,) = await index_stats(pipeline.rt.engine)
    assert stats.live_chunks == len(before)
    assert stats.active_generation_id == gen


async def test_older_generation_finishing_late_never_replaces_newer(pipeline, amendment_15) -> None:
    """Two generations of one document are building; the newer one publishes first."""
    sha = await pipeline.upload(amendment_15)  # generation 1 (chunk v1) is created...
    # ...but its jobs are never run by the worker: build both by hand, newest first.
    v1 = pipeline.rt.spec
    v2 = PipelineSpec(versions=stage_versions({"chunk": 2}), embed_model=v1.embed_model)
    async with pipeline.rt.engine.begin() as conn:
        d1 = await ensure_generation(conn, sha, v1)
        d2 = await ensure_generation(conn, sha, v2)
    assert d1 and d2 and d2.generation_id > d1.generation_id

    async def build(spec: PipelineSpec, first: Deferral) -> None:
        inline = InlineDispatcher()
        rt = Runtime(
            settings=pipeline.rt.settings.model_copy(
                update={"stage_version_overrides": {"chunk": spec.versions["chunk"]}}
            ),
            engine=pipeline.rt.engine,
            blobs=pipeline.rt.blobs,
            dispatcher=inline,
        )
        await inline.defer(first.stage, first.sha256, first.generation_id)
        await inline.drain(
            lambda d: STAGE_FUNCTIONS[d.stage](rt, d.sha256, d.generation_id, lambda exc: False)
        )

    await build(v2, d2)
    assert await _pointer(pipeline.rt.engine, sha) == d2.generation_id
    live_v2 = await pipeline.live_rows(sha)

    await build(v1, d1)  # finishes late
    assert await _pointer(pipeline.rt.engine, sha) == d2.generation_id  # still the newer one
    assert await pipeline.live_rows(sha) == live_v2
    async with pipeline.rt.engine.connect() as conn:
        status = (
            await conn.execute(
                text("SELECT status FROM generations WHERE id = :g"), {"g": d1.generation_id}
            )
        ).scalar_one()
    assert status == "superseded"


async def test_index_stats_endpoint(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    (row,) = (await pipeline.client.get("/index/stats")).json()
    assert row["sha256"] == sha
    assert row["live_chunks"] == len(await pipeline.live_rows(sha))
    assert row["building_generations"] == 0
