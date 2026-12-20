"""Metadata: facts read from the EDGAR header and the title page.

RulesExtractor uses fixed patterns only: a field the rules can't find stays None,
because a missing filter value is safer than a wrong one. The optional Ollama
extractor (off by default) only fills what the rules left empty.
"""

import datetime as dt
import re

import httpx2
from pydantic import BaseModel, Field

from ingest.config import Settings
from ingest.models import FilingMetadata, ParsedDoc
from ingest.ports import MetadataExtractor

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


class ModelFields(BaseModel):
    """What the model is asked to fill. Unknown means null, never a guess."""

    borrower: str | None = Field(default=None, description="The borrower's legal name")
    agent: str | None = Field(default=None, description="The administrative agent's legal name")
    facility_size_usd: int | None = Field(
        default=None, description="Original principal amount of the term loans, in US dollars"
    )
    confidence: float = Field(ge=0, le=1, description="Your confidence in these answers, 0 to 1")


_PROMPT = (
    "You read the first page of a loan agreement filed with the SEC. Fill the JSON schema "
    "from the text only. Use null for anything the text does not state. Do not guess.\n\n"
    "TEXT:\n{text}"
)


class OllamaExtractor:
    """Asks a local model (Ollama /api/chat with a JSON schema) for a few fields.

    Optional, off by default (INGEST_METADATA_USES_OLLAMA). Its quality is measured
    by the evals in evals/, which never fail CI.
    """

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        transport: httpx2.AsyncBaseTransport | None = None,
        max_chars: int = 4000,
    ) -> None:
        self.model = model
        self.name = f"ollama:{model}"
        self.max_chars = max_chars
        self._client = httpx2.AsyncClient(base_url=base_url, timeout=300, transport=transport)

    async def extract_fields(self, doc: ParsedDoc) -> ModelFields:
        text = " ".join([doc.title or "", *(b.text for b in doc.blocks)])[: self.max_chars]
        response = await self._client.post(
            "/api/chat",
            json={
                "model": self.model,
                "messages": [{"role": "user", "content": _PROMPT.format(text=text)}],
                "format": ModelFields.model_json_schema(),
                "stream": False,
                "options": {"temperature": 0},
            },
        )
        response.raise_for_status()
        return ModelFields.model_validate_json(response.json()["message"]["content"])

    async def extract(self, doc: ParsedDoc) -> FilingMetadata:
        fields = await self.extract_fields(doc)
        return FilingMetadata(
            borrower=fields.borrower,
            agent=fields.agent,
            facility_size_usd=fields.facility_size_usd,
            model_confidence=fields.confidence,
        )


class RulesThenModelExtractor:
    """Rules first; the model only fills fields the rules left empty. Rules always win."""

    def __init__(self, rules: RulesExtractor, model: OllamaExtractor) -> None:
        self.rules = rules
        self.model = model
        self.name = f"rules+{model.name}"

    async def extract(self, doc: ParsedDoc) -> FilingMetadata:
        ruled = await self.rules.extract(doc)
        guessed = await self.model.extract(doc)
        merged = ruled.model_dump()
        for key, value in guessed.model_dump().items():
            if merged.get(key) is None:
                merged[key] = value
        return FilingMetadata.model_validate(merged)


def build_metadata_extractor(settings: Settings) -> MetadataExtractor:
    if settings.metadata_uses_ollama:
        model = OllamaExtractor(base_url=settings.ollama_url, model=settings.metadata_model)
        return RulesThenModelExtractor(RulesExtractor(), model)
    return RulesExtractor()
