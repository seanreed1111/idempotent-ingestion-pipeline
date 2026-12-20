"""Rules-based metadata: facts read from the EDGAR header and the title page.

Fixed patterns only. A field the rules can't find stays None, because a missing
filter value is safer than a wrong one.
"""

import datetime as dt
import re

from ingest.models import FilingMetadata, ParsedDoc

_ORDINAL_WORDS = (
    "FIRST SECOND THIRD FOURTH FIFTH SIXTH SEVENTH EIGHTH NINTH TENTH ELEVENTH TWELFTH "
    "THIRTEENTH FOURTEENTH FIFTEENTH SIXTEENTH SEVENTEENTH EIGHTEENTH NINETEENTH TWENTIETH"
)
_ORDINALS: dict[str, int] = {word: n for n, word in enumerate(_ORDINAL_WORDS.split(), start=1)}
_AMENDMENT_NO = re.compile(r"\bAMENDMENT\s+NO\.?\s*(\d{1,3})\b", re.IGNORECASE)
_AMENDMENT_ORDINAL = re.compile(r"\b(" + "|".join(_ORDINALS) + r")\s+AMENDMENT\b", re.IGNORECASE)
_EXHIBIT = re.compile(r"\bEX(?:HIBIT)?[-\s]*(\d{1,3}(?:\.\d{1,3})?)\b", re.IGNORECASE)
_DATED_AS_OF = re.compile(r"\bdated\s+as\s+of\s+([A-Z][a-z]+\s+\d{1,2},\s+\d{4})")
_ENTITY = r"([A-Z][A-Z0-9&.,'\- ]{2,80}?)"
_BORROWER = re.compile(_ENTITY + r",\s+an?\s+[A-Za-z ]{3,60}?\(the\s+\"Borrower\"\)")
_AGENT = re.compile(_ENTITY + r",\s+as\s+administrative\s+agent")


def _parse_long_date(text: str) -> dt.date | None:
    try:
        return dt.datetime.strptime(text, "%B %d, %Y").date()
    except ValueError:
        return None


def _parse_header_date(value: str | None) -> dt.date | None:
    if not value:
        return None
    try:
        return dt.datetime.strptime(value.strip(), "%Y%m%d").date()
    except ValueError:
        return None


def extract_rules(doc: ParsedDoc, *, title_blocks: int = 6) -> FilingMetadata:
    """Pure function behind RulesExtractor, easy to test against a fixture."""
    header = doc.header
    title_page = " ".join([doc.title or "", *(b.text for b in doc.blocks[:title_blocks])])

    amendment: int | None = None
    if m := _AMENDMENT_NO.search(title_page):
        amendment = int(m.group(1))
    elif m := _AMENDMENT_ORDINAL.search(title_page):
        amendment = _ORDINALS[m.group(1).upper()]

    document_type = header.get("TYPE")
    exhibit: str | None = None
    if m := _EXHIBIT.search(document_type or "") or _EXHIBIT.search(title_page):
        exhibit = m.group(1)

    agreement_date = None
    if m := _DATED_AS_OF.search(title_page):
        agreement_date = _parse_long_date(m.group(1))

    borrower = m.group(1).strip() if (m := _BORROWER.search(title_page)) else None
    agent = m.group(1).strip() if (m := _AGENT.search(title_page)) else None

    return FilingMetadata(
        company_name=header.get("COMPANY CONFORMED NAME"),
        document_type=document_type,
        exhibit_number=exhibit,
        filing_date=_parse_header_date(header.get("FILED AS OF DATE")),
        agreement_date=agreement_date,
        amendment_number=amendment,
        borrower=borrower,
        agent=agent,
    )


class RulesExtractor:
    name: str = "rules"

    async def extract(self, doc: ParsedDoc) -> FilingMetadata:
        return extract_rules(doc)
