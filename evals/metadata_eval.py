"""Scores the optional Ollama metadata extractor against hand-labelled fixtures.

    uv run python evals/metadata_eval.py --ollama-url http://127.0.0.1:11434

Runs on demand and in the non-blocking model lane; it never fails CI. It scores the
model on its own (not merged with the rules), so the report shows what the model
reads correctly. The report is printed and written to evals/metadata-eval-report.txt.
"""

import argparse
import asyncio
import tomllib
from dataclasses import dataclass
from pathlib import Path

from pydantic import BaseModel
from pydantic_evals import Case, Dataset
from pydantic_evals.evaluators import Evaluator, EvaluatorContext

from ingest.metadata import ModelFields, OllamaExtractor
from ingest.parsers import HtmlParser

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "edgar"
LABELS = Path(__file__).with_name("metadata_labels.toml")
REPORT = Path(__file__).with_name("metadata-eval-report.txt")


class Expected(BaseModel):
    borrower: str | None
    agent: str | None
    facility_size_usd: int | None


def _norm(value: object) -> object:
    return " ".join(value.upper().replace(",", " ").split()) if isinstance(value, str) else value


@dataclass
class FieldMatches(Evaluator[str, ModelFields]):
    """1.0 when the model's value equals the label (names compared case-insensitively)."""

    field: str

    def get_default_evaluation_name(self) -> str:
        return self.field

    def evaluate(self, ctx: EvaluatorContext[str, ModelFields]) -> float:
        assert ctx.expected_output is not None
        got = getattr(ctx.output, self.field)
        want = getattr(ctx.expected_output, self.field)
        return 1.0 if _norm(got) == _norm(want) else 0.0


def build_dataset() -> Dataset:
    labels = tomllib.loads(LABELS.read_text())["case"]
    cases = [
        Case(
            name=label["file"],
            inputs=label["file"],
            expected_output=Expected.model_validate(label),
        )
        for label in labels
    ]
    evaluators = [FieldMatches(field=f) for f in ("borrower", "agent", "facility_size_usd")]
    return Dataset(name="metadata", cases=cases, evaluators=evaluators)


async def main(ollama_url: str, model: str) -> None:
    extractor = OllamaExtractor(base_url=ollama_url, model=model)

    async def task(file_name: str) -> ModelFields:
        doc = HtmlParser().parse((FIXTURES / file_name).read_bytes())
        return await extractor.extract_fields(doc)

    report = await build_dataset().evaluate(task, name=f"ollama:{model}", progress=False)
    report.print(include_input=False, include_output=True)
    REPORT.write_text(report.render(include_input=False, include_output=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ollama-url", default="http://127.0.0.1:11434")
    parser.add_argument("--model", default="qwen3.5:4b")
    args = parser.parse_args()
    asyncio.run(main(args.ollama_url, args.model))
