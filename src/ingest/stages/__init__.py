"""Pipeline stages. Each is its own queued job, and each follows the same shape:
claim the stage_runs row, skip if done, do the work with upserts, mark done,
queue the next stage."""

from collections.abc import Awaitable, Callable

from ingest.runtime import Runtime
from ingest.stages.chunk import run_chunk
from ingest.stages.embed import run_embed
from ingest.stages.metadata import run_metadata
from ingest.stages.parse import run_parse
from ingest.stages.publish import run_publish

StageFn = Callable[..., Awaitable[None]]

STAGE_FUNCTIONS: dict[str, StageFn] = {
    "parse": run_parse,
    "chunk": run_chunk,
    "metadata": run_metadata,
    "embed": run_embed,
    "publish": run_publish,
}

__all__ = ["STAGE_FUNCTIONS", "Runtime", "StageFn"]
