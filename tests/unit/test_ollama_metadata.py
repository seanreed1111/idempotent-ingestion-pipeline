"""The optional model extractor: schema-bound answers, and rules always win."""

import json

import httpx2

from ingest.config import Settings
from ingest.metadata import (
    OllamaExtractor,
    RulesExtractor,
    RulesThenModelExtractor,
    build_metadata_extractor,
)
from ingest.parsers import HtmlParser
from ingest.pipeline import PipelineSpec

DB = "postgresql+psycopg://ingest:dev-FAKEFAKEFAKE@localhost:5432/ingest"


def _model_answer(answer: dict, seen: list[dict]) -> httpx2.MockTransport:
    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(json.loads(request.content))
        return httpx2.Response(200, json={"message": {"content": json.dumps(answer)}})

    return httpx2.MockTransport(handler)


async def test_model_answers_are_validated(amendment_15: bytes) -> None:
    seen: list[dict] = []
    answer = {
        "borrower": "Quantum",
        "agent": None,
        "facility_size_usd": 100_000_000,
        "confidence": 0.8,
    }
    ex = OllamaExtractor(
        base_url="http://ollama:11434", model="qwen3.5:4b", transport=_model_answer(answer, seen)
    )
    meta = await ex.extract(HtmlParser().parse(amendment_15))
    assert meta.facility_size_usd == 100_000_000
    assert meta.model_confidence == 0.8
    assert seen[0]["format"]["properties"].keys() >= {"borrower", "agent", "facility_size_usd"}
    assert seen[0]["options"]["temperature"] == 0


async def test_rules_always_win(amendment_15: bytes) -> None:
    seen: list[dict] = []
    answer = {
        "borrower": "Wrong Name Inc",
        "agent": "Wrong Agent",
        "facility_size_usd": 100_000_000,
        "confidence": 0.5,
    }
    model = OllamaExtractor(
        base_url="http://ollama:11434", model="m", transport=_model_answer(answer, seen)
    )
    meta = await RulesThenModelExtractor(RulesExtractor(), model).extract(
        HtmlParser().parse(amendment_15)
    )
    assert meta.borrower == "QUANTUM CORPORATION"  # from the rules
    assert meta.agent == "NORTHWIND CAPITAL AGENCY LLC"  # from the rules
    assert meta.facility_size_usd == 100_000_000  # only the model reads this one
    assert meta.amendment_number == 15


def test_switching_the_model_on_changes_the_metadata_lineage() -> None:
    off = Settings(database_url=DB)
    on = Settings(database_url=DB, metadata_uses_ollama=True)
    assert isinstance(build_metadata_extractor(off), RulesExtractor)
    assert build_metadata_extractor(on).name == "rules+ollama:qwen3.5:4b"
    spec_off, spec_on = PipelineSpec.from_settings(off), PipelineSpec.from_settings(on)
    assert spec_off.lineage("metadata") == "parse:1>chunk:1>metadata:1"
    assert spec_on.lineage("metadata") == "parse:1>chunk:1>metadata:1@rules+ollama:qwen3.5:4b"
    assert spec_off.lineage("chunk") == spec_on.lineage("chunk")  # earlier stages are reused
