"""Phase 4 done check: a chunk that always fails never changes what search sees."""

import pytest

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.embedders import HashEmbedder
from ingest.parsers import HtmlParser
from tests.integration.embedder_fakes import FailOnText

pytestmark = pytest.mark.integration


def _chunk_text(data: bytes, version: int, chunk_no: int) -> str:
    return chunk_document(HtmlParser().parse(data), CHUNK_PARAMS[version])[chunk_no].text


async def test_poisoned_chunk_keeps_live_index(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()  # generation 1 active
    before = await pipeline.live_rows(sha)
    assert before

    pipeline.bump_stage_version("chunk")  # today's lineage now uses chunk v2
    pipeline.use_embedder(FailOnText(HashEmbedder(), _chunk_text(amendment_15, 2, 7)))
    await pipeline.ensure_generation(sha)  # generation 2
    await pipeline.run_until_idle()

    assert await pipeline.live_rows(sha) == before  # search sees generation 1, exactly
    assert (await pipeline.latest_generation(sha)).status == "failed"
    embed = await pipeline.stage_row(sha, "embed")
    assert embed.status == "dead"
    assert "rejects this chunk" in embed.last_error
    assert await pipeline.stage_row(sha, "publish") is None  # publish never ran


async def test_poisoned_new_document_is_never_visible(pipeline, amendment_15) -> None:
    pipeline.use_embedder(FailOnText(HashEmbedder(), _chunk_text(amendment_15, 1, 7)))
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()

    assert await pipeline.live_rows(sha) == {}
    assert (await pipeline.latest_generation(sha)).status == "failed"
