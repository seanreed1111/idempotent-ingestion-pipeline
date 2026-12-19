"""Media type comes from the bytes, never from the filename."""

from ingest.documents import canonical_json, sniff_media_type


def test_pdf_magic_bytes() -> None:
    assert sniff_media_type(b"%PDF-1.7\n") == "application/pdf"


def test_anything_else_is_html() -> None:
    assert sniff_media_type(b"<html>") == "text/html"
    assert sniff_media_type(b"<SEC-HEADER>") == "text/html"


def test_canonical_json_is_order_independent() -> None:
    assert canonical_json({"b": 1, "a": 2}) == canonical_json({"a": 2, "b": 1}) == b'{"a":2,"b":1}'
