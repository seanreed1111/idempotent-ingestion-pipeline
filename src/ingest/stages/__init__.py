"""Pipeline stages. Each is its own queued job, and each follows the same shape:
claim the stage_runs row, skip if done, do the work with upserts, mark done,
queue the next stage."""

from collections.abc import Awaitable, Callable

from ingest.runtime import Runtime
from ingest.stages.chunk import run_chunk
from ingest.stages.metadata import run_metadata
from ingest.stages.parse import run_parse

StageFn = Callable[..., Awaitable[None]]

STAGE_FUNCTIONS: dict[str, StageFn] = {
    "parse": run_parse,
    "chunk": run_chunk,
    "metadata": run_metadata,
}

__all__ = ["STAGE_FUNCTIONS", "Runtime", "StageFn"]
