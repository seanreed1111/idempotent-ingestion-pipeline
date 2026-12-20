"""The chunker is deterministic, respects the size limit and never crosses a section."""

from hypothesis import given
from hypothesis import strategies as st

from ingest.chunking import CHUNK_PARAMS, ChunkParams, chunk_document
from ingest.models import Block, ParsedDoc
from ingest.parsers import HtmlParser


def _doc(blocks: list[Block]) -> ParsedDoc:
    return ParsedDoc(media_type="text/html", blocks=blocks, text_sha256="0" * 64)


def test_fixture_chunks_are_stable(amendment_15: bytes) -> None:
    doc = HtmlParser().parse(amendment_15)
    first = chunk_document(doc, CHUNK_PARAMS[1])
    second = chunk_document(doc, CHUNK_PARAMS[1])
    assert first == second
    assert len(first) >= 10
    assert all(len(c.text) <= CHUNK_PARAMS[1].max_chars for c in first)
    assert [c.chunk_no for c in first] == list(range(len(first)))


def test_version_two_makes_smaller_chunks(amendment_15: bytes) -> None:
    doc = HtmlParser().parse(amendment_15)
    assert len(chunk_document(doc, CHUNK_PARAMS[2])) > len(chunk_document(doc, CHUNK_PARAMS[1]))


def test_sections_are_never_mixed() -> None:
    doc = _doc([Block(text="a" * 10, section="ONE"), Block(text="b" * 10, section="TWO")])
    chunks = chunk_document(doc, ChunkParams(max_chars=1000, overlap_chars=0))
    assert [c.section for c in chunks] == ["ONE", "TWO"]


def test_pages_are_tracked() -> None:
    doc = _doc([Block(text="p1", page=1), Block(text="p2", page=2)])
    (chunk,) = chunk_document(doc, ChunkParams(max_chars=1000, overlap_chars=0))
    assert (chunk.page_start, chunk.page_end) == (1, 2)


words = st.text(alphabet="abcdefgh", min_size=1, max_size=12)
sentences = st.lists(words, min_size=1, max_size=40).map(lambda ws: " ".join(ws) + ".")


@given(st.lists(st.lists(sentences, min_size=1, max_size=8).map(" ".join), min_size=1, max_size=30))
def test_every_chunk_fits_and_no_text_is_lost(paragraphs: list[str]) -> None:
    params = ChunkParams(max_chars=200, overlap_chars=30)
    chunks = chunk_document(_doc([Block(text=p) for p in paragraphs]), params)
    assert all(0 < len(c.text) <= params.max_chars for c in chunks)
    joined = " ".join(c.text for c in chunks)
    for word in " ".join(paragraphs).replace(".", " ").split():
        assert word in joined
