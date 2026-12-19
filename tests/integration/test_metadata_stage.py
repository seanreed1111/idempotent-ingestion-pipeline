"""The metadata stage stores the rules' facts per lineage, and a re-run overwrites, not adds."""

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration


async def test_metadata_row_per_lineage(pipeline, amendment_15) -> None:
    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    async with pipeline.rt.engine.connect() as conn:
        rows = (
            await conn.execute(
                text("SELECT lineage, fields, extractor FROM document_metadata WHERE sha256 = :s"),
                {"s": sha},
            )
        ).all()
    assert len(rows) == 1
    assert rows[0].lineage == "parse:1>chunk:1>metadata:1"
    assert rows[0].extractor == "rules"
    assert rows[0].fields["amendment_number"] == 15
    assert rows[0].fields["filing_date"] == "2026-03-12"


async def test_switching_the_model_on_reruns_from_metadata(pipeline, amendment_15) -> None:
    """Turning the optional model on gives a new lineage from metadata onward; the parse
    and chunk work is reused, rules still win, and the model-only fact is stored."""
    import json

    import httpx2

    from ingest.metadata import OllamaExtractor, RulesExtractor, RulesThenModelExtractor

    def answer(request: httpx2.Request) -> httpx2.Response:
        content = {
            "borrower": "Wrong",
            "agent": None,
            "facility_size_usd": 100_000_000,
            "confidence": 0.7,
        }
        return httpx2.Response(200, json={"message": {"content": json.dumps(content)}})

    sha = await pipeline.upload(amendment_15)
    await pipeline.run_until_idle()
    parse_before = await pipeline.stage_row(sha, "parse")

    model = OllamaExtractor(
        base_url="http://ollama", model="m", transport=httpx2.MockTransport(answer)
    )
    pipeline.rt.metadata_extractor = RulesThenModelExtractor(RulesExtractor(), model)
    pipeline.rt.refresh_spec()
    await pipeline.ensure_generation(sha)
    await pipeline.run_until_idle()

    async with pipeline.rt.engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT fields, extractor, confidence FROM document_metadata"
                    " WHERE sha256 = :s AND lineage LIKE '%@rules+ollama:m'"
                ),
                {"s": sha},
            )
        ).one()
    assert row.extractor == "rules+ollama:m"
    assert row.fields["borrower"] == "QUANTUM CORPORATION"
    assert row.fields["facility_size_usd"] == 100_000_000
    assert row.confidence == pytest.approx(0.7)
    assert await pipeline.stage_row(sha, "parse") == parse_before  # parse was not redone
    assert (await pipeline.latest_generation(sha)).status == "active"  # the new one is live
    assert await pipeline.live_rows(sha)
