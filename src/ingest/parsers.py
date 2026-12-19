"""Parsers: raw bytes to a ParsedDoc. Pure and synchronous; stages run them in a thread.

HtmlParser reads EDGAR exhibits (.htm), including the SGML submission header when
the file carries one. PdfParser reads PDFs page by page. The parse stage picks one
by the media type sniffed at upload.
"""

import io
import re
from typing import ClassVar

from pypdf import PdfReader
from selectolax.lexbor import LexborHTMLParser as HTMLParser
from selectolax.lexbor import LexborNode as Node

from ingest.hashing import sha256_bytes
from ingest.models import Block, ParsedDoc

_WS = re.compile(r"\s+")
_HEADER_LINE = re.compile(r"^([A-Z][A-Z0-9 -]+):\s*(.+?)\s*$")
_SGML_TAG_LINE = re.compile(r"^<(TYPE|SEQUENCE|FILENAME|DESCRIPTION)>(.+?)\s*$", re.MULTILINE)
_HEADING_TEXT = re.compile(r"^(SECTION|ARTICLE)\s+[\dIVXLC]+\b", re.IGNORECASE)
_BLOCK_TAGS = ("h1", "h2", "h3", "h4", "h5", "h6", "p", "li", "tr", "div")
_HEADINGS = {"h1", "h2", "h3", "h4", "h5", "h6"}


def _clean(text: str) -> str:
    return _WS.sub(" ", text).strip()


def normalized_text_sha256(blocks: list[Block]) -> str:
    """Hash of the text with whitespace collapsed: equal for copies that differ only in markup."""
    return sha256_bytes(_clean(" ".join(b.text for b in blocks)).encode())


def split_sgml_header(raw: str) -> tuple[dict[str, str], str]:
    """Pull EDGAR submission header fields out of the file; return (fields, the rest)."""
    fields: dict[str, str] = {}
    body = raw
    start, end = raw.find("<SEC-HEADER>"), raw.find("</SEC-HEADER>")
    if start != -1 and end != -1:
        for line in raw[start + len("<SEC-HEADER>") : end].splitlines():
            if m := _HEADER_LINE.match(line.strip()):
                fields[m.group(1).strip()] = m.group(2)
        body = raw[end + len("</SEC-HEADER>") :]
    for m in _SGML_TAG_LINE.finditer(body):
        fields.setdefault(m.group(1), m.group(2).strip())
    return fields, body


def _has_block_child(node: Node) -> bool:
    return any(node.css_first(tag) is not None for tag in _BLOCK_TAGS)


class HtmlParser:
    media_types: ClassVar[frozenset[str]] = frozenset({"text/html"})

    def parse(self, data: bytes) -> ParsedDoc:
        raw = data.decode("utf-8", errors="replace")
        header, body = split_sgml_header(raw)
        tree = HTMLParser(body)
        title_node = tree.css_first("title")
        title = _clean(title_node.text()) if title_node else header.get("DESCRIPTION")

        blocks: list[Block] = []
        section: str | None = None
        root = tree.body or tree.root
        if root is not None:
            for node in root.css(", ".join(_BLOCK_TAGS)):
                if node.tag == "div" and _has_block_child(node):
                    continue  # its children are collected on their own
                text = _clean(node.text(separator=" "))
                if not text:
                    continue
                is_heading = node.tag in _HEADINGS or (
                    len(text) < 120 and bool(_HEADING_TEXT.match(text)) and text.isupper()
                )
                if is_heading:
                    section = text
                blocks.append(Block(text=text, section=section))
        if not blocks:  # markup we don't recognize: fall back to the plain text
            text = _clean(tree.text(separator=" ")) if tree.root else ""
            if text:
                blocks = [Block(text=text)]
        return ParsedDoc(
            media_type="text/html",
            title=title,
            header=header,
            blocks=blocks,
            text_sha256=normalized_text_sha256(blocks),
        )


class PdfParser:
    media_types: ClassVar[frozenset[str]] = frozenset({"application/pdf"})

    def parse(self, data: bytes) -> ParsedDoc:
        reader = PdfReader(io.BytesIO(data))
        blocks: list[Block] = []
        for page_no, page in enumerate(reader.pages, start=1):
            text = page.extract_text() or ""
            for para in re.split(r"\n\s*\n", text):
                if cleaned := _clean(para):
                    blocks.append(Block(text=cleaned, page=page_no))
        title = reader.metadata.title if reader.metadata else None
        return ParsedDoc(
            media_type="application/pdf",
            title=title,
            blocks=blocks,
            text_sha256=normalized_text_sha256(blocks),
        )


PARSERS = {"text/html": HtmlParser(), "application/pdf": PdfParser()}


def parser_for(media_type: str) -> HtmlParser | PdfParser:
    try:
        return PARSERS[media_type]
    except KeyError:
        raise ValueError(f"no parser for media type {media_type!r}") from None
