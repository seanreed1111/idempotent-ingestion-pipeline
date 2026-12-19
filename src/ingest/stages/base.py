"""stage_guard: the bookkeeping every stage shares.

Claim: in its own transaction, insert the stage_runs row as pending (ON CONFLICT
DO NOTHING), lock it with SELECT ... FOR UPDATE, skip if it is done or dead, and
otherwise mark it running with attempts + 1. On an exception, record the error
and ask the queue whether another attempt is coming: if not, the row becomes
dead (the dead-letter list) and the generation failed; otherwise the row becomes
failed and waits for the retry. The exception is re-raised so the queue records
the job outcome too.
"""

import socket
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from ingest.runtime import Runtime

WORKER_ID = socket.gethostname()  # the container id under Docker

WillRetry = Callable[[BaseException], bool]


class HashMismatchError(Exception):
    """A stored blob's bytes do not hash to the key they are stored under."""


@dataclass
class ClaimedRun:
    rt: Runtime
    sha256: str
    stage: str
    lineage: str
    status: str
    attempts: int

    @property
    def skip(self) -> bool:
        return self.status in ("done", "dead")

    async def mark_done(
        self,
        *,
        input_hash: str | None,
        output_hash: str | None,
        output_ref: str | None,
        conn: AsyncConnection | None = None,
    ) -> None:
        """Record success. Pass conn to commit it in the same transaction as the work."""
        query = text(
            """
            UPDATE stage_runs
               SET status = 'done', finished_at = now(), last_error = NULL,
                   input_hash = :input_hash, output_hash = :output_hash, output_ref = :output_ref
             WHERE sha256 = :sha256 AND stage = :stage AND lineage = :lineage
            """
        )
        params = {
            "sha256": self.sha256,
            "stage": self.stage,
            "lineage": self.lineage,
            "input_hash": input_hash,
            "output_hash": output_hash,
            "output_ref": output_ref,
        }
        if conn is not None:
            await conn.execute(query, params)
        else:
            async with self.rt.engine.begin() as own:
                await own.execute(query, params)
        self.status = "done"


async def _claim(rt: Runtime, sha256: str, stage: str, lineage: str) -> ClaimedRun:
    key = {"sha256": sha256, "stage": stage, "lineage": lineage}
    async with rt.engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO stage_runs (sha256, stage, lineage, status)
                VALUES (:sha256, :stage, :lineage, 'pending')
                ON CONFLICT DO NOTHING
                """
            ),
            key,
        )
        row = (
            await conn.execute(
                text(
                    """
                    SELECT status, attempts FROM stage_runs
                     WHERE sha256 = :sha256 AND stage = :stage AND lineage = :lineage
                       FOR UPDATE
                    """
                ),
                key,
            )
        ).one()
        if row.status in ("done", "dead"):
            return ClaimedRun(rt, sha256, stage, lineage, row.status, row.attempts)
        await conn.execute(
            text(
                """
                UPDATE stage_runs
                   SET status = 'running', attempts = attempts + 1, worker = :worker,
                       started_at = now(), finished_at = NULL
                 WHERE sha256 = :sha256 AND stage = :stage AND lineage = :lineage
                """
            ),
            {**key, "worker": WORKER_ID},
        )
    return ClaimedRun(rt, sha256, stage, lineage, "running", row.attempts + 1)


async def _record_failure(
    rt: Runtime,
    run: ClaimedRun,
    generation_id: int,
    exc: BaseException,
    will_retry: bool,
) -> None:
    error = f"{type(exc).__name__}: {exc}"[:2000]
    async with rt.engine.begin() as conn:
        await conn.execute(
            text(
                """
                UPDATE stage_runs SET status = :status, last_error = :error, finished_at = now()
                 WHERE sha256 = :sha256 AND stage = :stage AND lineage = :lineage
                """
            ),
            {
                "status": "failed" if will_retry else "dead",
                "error": error,
                "sha256": run.sha256,
                "stage": run.stage,
                "lineage": run.lineage,
            },
        )
        if not will_retry:
            await conn.execute(
                text(
                    """
                    UPDATE generations
                       SET status = 'failed', finished_at = now(), last_error = :error
                     WHERE id = :gen AND status = 'building'
                    """
                ),
                {"gen": generation_id, "error": f"{run.stage}: {error}"},
            )


@asynccontextmanager
async def stage_guard(
    rt: Runtime,
    *,
    sha256: str,
    stage: str,
    lineage: str,
    generation_id: int,
    will_retry: WillRetry,
) -> AsyncGenerator[ClaimedRun]:
    log = structlog.get_logger("ingest").bind(
        sha256=sha256, stage=stage, generation_id=generation_id
    )
    run = await _claim(rt, sha256, stage, lineage)
    if run.skip:
        log.info("stage skipped", status=run.status)
        yield run
        return
    log.info("stage started", attempt=run.attempts)
    try:
        yield run
    except Exception as exc:  # a cancellation (crash, shutdown) records nothing, like a crash
        retrying = will_retry(exc)
        await _record_failure(rt, run, generation_id, exc, retrying)
        log.warning("stage failed", error=str(exc), will_retry=retrying)
        raise
    log.info("stage done")
