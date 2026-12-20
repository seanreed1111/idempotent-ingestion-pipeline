"""Pydantic models passed between stages."""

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
