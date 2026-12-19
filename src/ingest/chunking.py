"""The chunker: one pure, deterministic function. Same input, same chunks, same ids.

Chunk sizes belong to the chunk stage's version, not to a setting: changing them
means raising the version, which changes the lineage and re-runs only the chunk
stage and the stages after it.
"""

import re
from dataclasses import dataclass

from ingest.models import Block, ParsedDoc


@dataclass(frozen=True)
class ChunkParams:
    max_chars: int
    overlap_chars: int  # only used when one long block has to be split


CHUNK_PARAMS: dict[int, ChunkParams] = {
    1: ChunkParams(max_chars=800, overlap_chars=100),
    2: ChunkParams(max_chars=500, overlap_chars=80),  # smaller chunks, for the demo's re-index
}


@dataclass(frozen=True)
class ChunkDraft:
    chunk_no: int
    text: str
    page_start: int | None
    page_end: int | None
    section: str | None


_SENTENCE_END = re.compile(r"(?<=[.;:])\s+")


def _split_long(text: str, params: ChunkParams) -> list[str]:
    """Split one oversized block at sentence ends (or words), with a small overlap."""
    pieces: list[str] = []
    rest = text
    while len(rest) > params.max_chars:
        window = rest[: params.max_chars]
        cuts = [m.end() for m in _SENTENCE_END.finditer(window)]
        cut = cuts[-1] if cuts and cuts[-1] > params.max_chars // 2 else window.rfind(" ")
        if cut <= 0:
            cut = params.max_chars
        pieces.append(rest[:cut].strip())
        back = rest.rfind(" ", 0, max(cut - params.overlap_chars, 1))
        rest = rest[(back + 1 if back > 0 else cut) :]
    if rest.strip():
        pieces.append(rest.strip())
    return pieces


def chunk_document(doc: ParsedDoc, params: ChunkParams) -> list[ChunkDraft]:
    """Group blocks into chunks of at most max_chars, never across a section boundary."""
    drafts: list[ChunkDraft] = []
    buf: list[Block] = []

    def flush() -> None:
        if not buf:
            return
        pages = [b.page for b in buf if b.page is not None]
        drafts.append(
            ChunkDraft(
                chunk_no=len(drafts),
                text="\n".join(b.text for b in buf),
                page_start=min(pages) if pages else None,
                page_end=max(pages) if pages else None,
                section=buf[0].section,
            )
        )
        buf.clear()

    for block in doc.blocks:
        if buf and block.section != buf[-1].section:
            flush()
        if len(block.text) > params.max_chars:
            flush()
            for piece in _split_long(block.text, params):
                buf.append(Block(text=piece, page=block.page, section=block.section))
                flush()
            continue
        size = sum(len(b.text) + 1 for b in buf)
        if buf and size + len(block.text) > params.max_chars:
            flush()
        buf.append(block)
    flush()
    return drafts
