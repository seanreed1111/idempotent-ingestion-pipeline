"""Stages and their versions, in one place.

A lineage is the list of stage versions a result was built with, like
"parse:1>chunk:2". Raise a stage's version and every lineage from that stage on
changes, so exactly that stage and the later ones re-run; earlier results are
reused. Later phases add metadata, embed and publish to STAGES.
"""

from dataclasses import dataclass, field
from typing import Final

from ingest.config import Settings

STAGES: Final = ("parse", "chunk", "metadata")
STAGE_VERSIONS: Final = {"parse": 1, "chunk": 1, "metadata": 1}


def stage_versions(overrides: dict[str, int]) -> dict[str, int]:
    """Code versions, with INGEST_STAGE_VERSION_OVERRIDES applied on top."""
    unknown = set(overrides) - set(STAGE_VERSIONS)
    if unknown:
        raise ValueError(f"unknown stages in version overrides: {sorted(unknown)}")
    return STAGE_VERSIONS | overrides


def lineage_upto(stage: str, versions: dict[str, int]) -> str:
    parts = [f"{s}:{versions[s]}" for s in STAGES[: STAGES.index(stage) + 1]]
    return ">".join(parts)


def next_stage(stage: str) -> str | None:
    i = STAGES.index(stage)
    return STAGES[i + 1] if i + 1 < len(STAGES) else None


@dataclass(frozen=True)
class PipelineSpec:
    """Today's stage versions, as every stage and the reconciler see them."""

    versions: dict[str, int] = field(default_factory=lambda: dict(STAGE_VERSIONS))

    @classmethod
    def from_settings(cls, settings: Settings) -> PipelineSpec:
        return cls(versions=stage_versions(settings.stage_version_overrides))

    def lineage(self, stage: str) -> str:
        return lineage_upto(stage, self.versions)

    def generation_lineage(self) -> str:
        """The lineage a complete index generation is built with (publish excluded)."""
        last = [s for s in STAGES if s != "publish"][-1]
        return self.lineage(last)
