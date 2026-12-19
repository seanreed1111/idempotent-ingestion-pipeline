"""Phase 3 done check: rules read trustworthy facts from the EDGAR header and title page."""

import datetime as dt

from ingest.metadata import RulesExtractor, extract_rules
from ingest.models import Block, ParsedDoc
from ingest.parsers import HtmlParser


async def test_amendment_15_fixture(amendment_15: bytes) -> None:
    meta = await RulesExtractor().extract(HtmlParser().parse(amendment_15))
    assert meta.amendment_number == 15
    assert meta.filing_date == dt.date(2026, 3, 12)
    assert meta.agreement_date == dt.date(2026, 3, 10)
    assert meta.exhibit_number == "10.1"
    assert meta.document_type == "EX-10.1"
    assert meta.company_name == "QUANTUM CORP"
    assert meta.borrower == "QUANTUM CORPORATION"
    assert meta.agent == "NORTHWIND CAPITAL AGENCY LLC"


def _doc(title: str, *texts: str) -> ParsedDoc:
    return ParsedDoc(
        media_type="text/html",
        title=title,
        blocks=[Block(text=t) for t in texts],
        text_sha256="0" * 64,
    )


def test_ordinal_amendment_words() -> None:
    assert extract_rules(_doc("Sixteenth Amendment to Credit Agreement")).amendment_number == 16


def test_missing_facts_stay_none() -> None:
    meta = extract_rules(_doc("Board minutes", "Nothing to see here."))
    assert meta.amendment_number is None
    assert meta.filing_date is None
    assert meta.borrower is None


def test_amendment_number_only_from_the_title_page() -> None:
    late = ["filler"] * 10 + ["see Amendment No. 3 to the Existing Credit Agreement"]
    assert extract_rules(_doc("Credit Agreement", *late)).amendment_number is None
