"""Index generations: one complete attempt to index a document with one lineage.

ensure_generation is the "outbox" write: the upload calls it inside the same
transaction that records a new document, and the reconciler calls it for every
document. It inserts the generation if missing and a pending stage_runs row for
the first stage that is not done yet, then returns what to queue. The caller
queues it after the commit; if the process dies in between, the pending row is
the promise and the stalled/lost-job recovery delivers it.
"""

from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from ingest.pipeline import STAGES, PipelineSpec


@dataclass(frozen=True)
class Deferral:
    stage: str
    sha256: str
    generation_id: int


async def ensure_generation(
    conn: AsyncConnection, sha256: str, spec: PipelineSpec
) -> Deferral | None:
    """Make sure today's generation exists; return the first stage still to run, if any."""
    lineage = spec.generation_lineage()
    await conn.execute(
        text(
            """
            INSERT INTO generations (sha256, lineage, status)
            VALUES (:sha256, :lineage, 'building')
            ON CONFLICT (sha256, lineage) DO NOTHING
            """
        ),
        {"sha256": sha256, "lineage": lineage},
    )
    gen = (
        await conn.execute(
            text("SELECT id, status FROM generations WHERE sha256 = :sha256 AND lineage = :l"),
            {"sha256": sha256, "l": lineage},
        )
    ).one()
    if gen.status != "building":
        return None  # active, superseded or failed: nothing to queue here

    for stage in STAGES:
        stage_lineage = spec.lineage(stage)
        status = (
            await conn.execute(
                text(
                    "SELECT status FROM stage_runs "
                    "WHERE sha256 = :sha256 AND stage = :stage AND lineage = :lineage"
                ),
                {"sha256": sha256, "stage": stage, "lineage": stage_lineage},
            )
        ).scalar_one_or_none()
        if status == "done":
            continue  # reused, not re-run
        if status == "dead":
            return None  # needs `ingest replay`, never an automatic retry
        await conn.execute(
            text(
                """
                INSERT INTO stage_runs (sha256, stage, lineage, status)
                VALUES (:sha256, :stage, :lineage, 'pending')
                ON CONFLICT DO NOTHING
                """
            ),
            {"sha256": sha256, "stage": stage, "lineage": stage_lineage},
        )
        return Deferral(stage=stage, sha256=sha256, generation_id=gen.id)
    return None
