"""Stages and their versions, in one place.

A lineage is the list of stage versions a result was built with, like
"parse:1>chunk:2". Raise a stage's version and every lineage from that stage on
changes, so exactly that stage and the later ones re-run; earlier results are
reused. The embed step also records the embedding model ("embed:1@<model>"), so a
new model is a new lineage too.
"""

from dataclasses import dataclass, field
from typing import Final

from ingest.config import Settings

STAGES: Final = ("parse", "chunk", "metadata", "embed", "publish")
STAGE_VERSIONS: Final = {"parse": 1, "chunk": 1, "metadata": 1, "embed": 1, "publish": 1}

HASH_EMBED_MODEL: Final = "hash-embedder-v1"
"""The fake embedder's model name; the default until real embeddings are switched on."""


def stage_versions(overrides: dict[str, int]) -> dict[str, int]:
    """Code versions, with INGEST_STAGE_VERSION_OVERRIDES applied on top."""
    unknown = set(overrides) - set(STAGE_VERSIONS)
    if unknown:
        raise ValueError(f"unknown stages in version overrides: {sorted(unknown)}")
    return STAGE_VERSIONS | overrides


def lineage_upto(stage: str, versions: dict[str, int], embed_model: str) -> str:
    parts = []
    for s in STAGES[: STAGES.index(stage) + 1]:
        part = f"{s}:{versions[s]}"
        if s == "embed":
            part += f"@{embed_model}"  # a new model is a new lineage
        parts.append(part)
    return ">".join(parts)


def embed_model_for(settings: Settings) -> str:
    """The model name that goes into the embed lineage for these settings."""
    return settings.embed_model if settings.embedder_uses_ollama else HASH_EMBED_MODEL


def next_stage(stage: str) -> str | None:
    i = STAGES.index(stage)
    return STAGES[i + 1] if i + 1 < len(STAGES) else None


@dataclass(frozen=True)
class PipelineSpec:
    """Today's stage versions, as every stage and the reconciler see them."""

    versions: dict[str, int] = field(default_factory=lambda: dict(STAGE_VERSIONS))
    embed_model: str = HASH_EMBED_MODEL

    @classmethod
    def from_settings(cls, settings: Settings, *, embed_model: str | None = None) -> PipelineSpec:
        versions = stage_versions(settings.stage_version_overrides)
        return cls(versions=versions, embed_model=embed_model or embed_model_for(settings))

    def lineage(self, stage: str) -> str:
        return lineage_upto(stage, self.versions, self.embed_model)

    def generation_lineage(self) -> str:
        """The lineage a complete index generation is built with. It stops at embed:
        publish's version never changes the stored data."""
        return self.lineage("embed")
