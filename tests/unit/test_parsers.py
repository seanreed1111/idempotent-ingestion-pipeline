"""Parsers turn EDGAR HTML and PDFs into blocks with sections and pages."""

from ingest.models import ParsedDoc
from ingest.parsers import HtmlParser, PdfParser, parser_for


def _tiny_pdf(pages: list[str]) -> bytes:
    """A minimal valid PDF with one line of Helvetica text per page (built for tests)."""
    objects: list[bytes] = [b"<< /Type /Catalog /Pages 2 0 R >>", b""]
    kids = []
    font_ref = 3
    objects.append(b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
    for text in pages:
        stream = f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode()
        objects.append(b"<< /Length %d >>\nstream\n%s\nendstream" % (len(stream), stream))
        content_ref = len(objects)
        objects.append(
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R "
            b"/Resources << /Font << /F1 %d 0 R >> >> >>" % (content_ref, font_ref)
        )
        kids.append(len(objects))
    objects[1] = b"<< /Type /Pages /Kids [%s] /Count %d >>" % (
        b" ".join(b"%d 0 R" % k for k in kids),
        len(kids),
    )
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for i, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out += b"%d 0 obj\n%s\nendobj\n" % (i, body)
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    out += b"".join(b"%010d 00000 n \n" % o for o in offsets)
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (
        len(objects) + 1,
        xref,
    )
    return bytes(out)


def test_html_reads_edgar_header_and_sections(amendment_15: bytes) -> None:
    doc = HtmlParser().parse(amendment_15)
    assert doc.header["TYPE"] == "EX-10.1"
    assert doc.header["FILED AS OF DATE"] == "20260312"
    assert doc.title == "Amendment No. 15 to Term Loan Credit Agreement"
    sections = {b.section for b in doc.blocks if b.section}
    assert "SECTION 2. AMENDMENTS TO THE CREDIT AGREEMENT" in sections


def test_markup_only_changes_keep_the_text_hash(amendment_15: bytes) -> None:
    reformatted = amendment_15.replace(b"<p>", b"<p   >").replace(b"</p>", b"</p>\n\n")
    assert (
        HtmlParser().parse(reformatted).text_sha256 == HtmlParser().parse(amendment_15).text_sha256
    )


def test_pdf_pages_become_blocks() -> None:
    doc = PdfParser().parse(_tiny_pdf(["First page text", "Second page text"]))
    assert [(b.page, b.text) for b in doc.blocks] == [
        (1, "First page text"),
        (2, "Second page text"),
    ]


def test_parsed_doc_round_trips_as_json(amendment_15: bytes) -> None:
    doc = HtmlParser().parse(amendment_15)
    assert ParsedDoc.model_validate_json(doc.model_dump_json()) == doc


def test_parser_is_picked_by_media_type() -> None:
    assert isinstance(parser_for("application/pdf"), PdfParser)
    assert isinstance(parser_for("text/html"), HtmlParser)
