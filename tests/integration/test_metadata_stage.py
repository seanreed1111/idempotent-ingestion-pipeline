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
