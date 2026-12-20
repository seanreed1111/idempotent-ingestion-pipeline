"""Dead letters: list the stages that gave up, and replay one after a fix.

A dead stage row is the dead-letter list. Replay resets that row to pending with
attempts = 0, puts its generation back to building and queues the stage. It is
the only way a failed generation comes back; the reconciler never retries one.
"""

from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ingest.generations import Deferral
from ingest.runtime import Runtime


class ReplayError(Exception):
    """The stage can't be replayed (no such row, or it isn't dead or failed)."""


async def dead_stages(engine: AsyncEngine) -> list[dict[str, Any]]:
    async with engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    """
                    SELECT sha256, stage, lineage, attempts, last_error, finished_at
                      FROM stage_runs WHERE status = 'dead'
                     ORDER BY finished_at DESC NULLS LAST
                    """
                )
            )
        ).all()
    return [
        {
            "sha256": r.sha256,
            "stage": r.stage,
            "lineage": r.lineage,
            "attempts": r.attempts,
            "last_error": r.last_error,
            "finished_at": r.finished_at.isoformat() if r.finished_at else None,
        }
        for r in rows
    ]


async def replay(rt: Runtime, sha256: str, stage: str) -> Deferral:
    lineage = rt.spec.lineage(stage)
    key = {"sha": sha256, "stage": stage, "lineage": lineage}
    async with rt.engine.begin() as conn:
        status = (
            await conn.execute(
                text(
                    "SELECT status FROM stage_runs "
                    "WHERE sha256 = :sha AND stage = :stage AND lineage = :lineage FOR UPDATE"
                ),
                key,
            )
        ).scalar_one_or_none()
        if status is None:
            raise ReplayError(f"no {stage} row for {sha256[:12]} at lineage {lineage}")
        if status not in ("dead", "failed"):
            raise ReplayError(f"{stage} for {sha256[:12]} is {status}; only dead stages replay")
        generation_id = (
            await conn.execute(
                text(
                    """
                    SELECT id FROM generations
                     WHERE sha256 = :sha
                       AND (starts_with(lineage, :lineage)
                            OR starts_with(:lineage, lineage || '>publish:'))
                     ORDER BY id DESC LIMIT 1
                    """
                ),
                key,
            )
        ).scalar_one_or_none()
        if generation_id is None:
            raise ReplayError(f"no generation of {sha256[:12]} uses lineage {lineage}")
        await conn.execute(
            text(
                """
                UPDATE stage_runs
                   SET status = 'pending', attempts = 0, last_error = NULL, finished_at = NULL
                 WHERE sha256 = :sha AND stage = :stage AND lineage = :lineage
                """
            ),
            key,
        )
        await conn.execute(
            text(
                """
                UPDATE generations SET status = 'building', finished_at = NULL, last_error = NULL
                 WHERE id = :gen AND status IN ('failed', 'building')
                """
            ),
            {"gen": generation_id},
        )
    await rt.dispatcher.defer(stage, sha256, generation_id)
    return Deferral(stage, sha256, generation_id)
