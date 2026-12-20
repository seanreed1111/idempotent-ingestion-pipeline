"""Pydantic models passed between stages."""

import datetime as dt

from pydantic import BaseModel


class Block(BaseModel):
    """One paragraph-like piece of text, with where it came from."""

    text: str
    page: int | None = None  # 1-based page for PDFs; None for HTML
    section: str | None = None  # the heading this block sits under, when known


class ParsedDoc(BaseModel):
    """What the parse stage writes to parsed/<sha256>/<parse lineage>.json."""

    media_type: str
    title: str | None = None
    header: dict[str, str] = {}  # EDGAR submission header fields, when present
    blocks: list[Block]
    text_sha256: str  # SHA-256 of the normalized text, to flag near-duplicates


class FilingMetadata(BaseModel):
    """Facts about a filing that a search filter can trust.

    The rules extractor fills these from the EDGAR header and the title page; a
    field it cannot find stays None rather than being guessed.
    """

    company_name: str | None = None  # EDGAR header: COMPANY CONFORMED NAME
    document_type: str | None = None  # EDGAR header: TYPE, e.g. EX-10.1
    exhibit_number: str | None = None  # e.g. 10.1
    filing_date: dt.date | None = None  # EDGAR header: FILED AS OF DATE
    agreement_date: dt.date | None = None  # "dated as of March 10, 2026"
    amendment_number: int | None = None  # "AMENDMENT NO. 15" or "FIFTEENTH AMENDMENT"
    borrower: str | None = None
    agent: str | None = None
    facility_size_usd: int | None = None  # only the optional model extractor fills this
    model_confidence: float | None = None  # the model's own 0-1 confidence, when one was used
