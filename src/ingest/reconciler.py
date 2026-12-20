"""The reconciler: a periodic task that makes the tables true again.

It runs every minute and does four things, each safe to repeat:

1. Missing or stuck generations: for every document whose generation for
   today's lineage is missing or still building, ensure_generation() inserts it
   and a pending row for the first stage that is not done. A failed generation
   counts as existing, so a poisoned document is not retried every day.
2. Lost jobs: every pending or failed stage row (or running row older than ten
   minutes) with no waiting or running job carrying its queueing lock is queued
   again. The row is the promise; the job is the delivery (the outbox pattern).
   EDGAR fetch_requests rows get the same check.
3. Stalled workers: jobs whose worker stopped sending heartbeats for 30 seconds
   are re-queued.
4. Garbage, after the grace period: superseded generations are deleted (their
   index entries go with them), failed generations lose their entries but keep
   their row as a tombstone, and chunks and metadata no remaining generation can
   use are deleted.
"""

from dataclasses import dataclass, field

import structlog
from procrastinate.manager import JobManager
from sqlalchemy import text

from ingest.generations import Deferral, ensure_generation
from ingest.runtime import Runtime

LOST_RUNNING_AFTER_MINUTES = 10


@dataclass
class ReconcileReport:
    generations_ensured: int = 0
    lost_jobs_requeued: list[Deferral] = field(default_factory=list)
    lost_fetches_requeued: list[str] = field(default_factory=list)
    stalled_jobs_retried: int = 0
    generations_deleted: int = 0
    failed_entries_deleted: int = 0
    chunks_deleted: int = 0


async def _ensure_generations(rt: Runtime, report: ReconcileReport) -> None:
    async with rt.engine.connect() as conn:
        shas = (
            (
                await conn.execute(
                    text(
                        """
                    SELECT d.sha256 FROM documents d
                      LEFT JOIN generations g ON g.sha256 = d.sha256 AND g.lineage = :lineage
                     WHERE g.id IS NULL OR g.status = 'building'
                     ORDER BY d.first_seen_at
                    """
                    ),
                    {"lineage": rt.spec.generation_lineage()},
                )
            )
            .scalars()
            .all()
        )
    for sha in shas:
        async with rt.engine.begin() as conn:
            await ensure_generation(conn, sha, rt.spec)
        report.generations_ensured += 1


async def _requeue_lost_jobs(rt: Runtime, report: ReconcileReport) -> None:
    async with rt.engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    """
                    SELECT r.sha256, r.stage, g.id AS generation_id
                      FROM stage_runs r
                      JOIN LATERAL (
                        -- the newest building generation this row belongs to
                        SELECT g.id FROM generations g
                         WHERE g.sha256 = r.sha256 AND g.status = 'building'
                           AND (starts_with(g.lineage, r.lineage)
                                OR starts_with(r.lineage, g.lineage || '>publish:'))
                         ORDER BY g.id DESC LIMIT 1
                      ) g ON true
                     WHERE (r.status IN ('pending', 'failed')
                            OR (r.status = 'running'
                                AND r.started_at < now() - make_interval(mins => :lost_after)))
                       AND NOT EXISTS (
                         SELECT 1 FROM procrastinate_jobs j
                          WHERE j.queueing_lock = r.stage || ':' || g.id
                            AND j.status IN ('todo', 'doing'))
                     ORDER BY r.sha256, r.stage
                    """
                ),
                {"lost_after": LOST_RUNNING_AFTER_MINUTES},
            )
        ).all()
    for r in rows:
        await rt.dispatcher.defer(r.stage, r.sha256, r.generation_id)
        report.lost_jobs_requeued.append(Deferral(r.stage, r.sha256, r.generation_id))

    # The same promise/delivery check for EDGAR downloads.
    async with rt.engine.connect() as conn:
        urls = (
            (
                await conn.execute(
                    text(
                        """
                    SELECT f.url FROM fetch_requests f
                     WHERE (f.status IN ('pending', 'failed')
                            OR (f.status = 'running'
                                AND f.started_at < now() - make_interval(mins => :lost_after)))
                       AND NOT EXISTS (
                         SELECT 1 FROM procrastinate_jobs j
                          WHERE j.queueing_lock = 'fetch:' || f.url
                            AND j.status IN ('todo', 'doing'))
                     ORDER BY f.url
                    """
                    ),
                    {"lost_after": LOST_RUNNING_AFTER_MINUTES},
                )
            )
            .scalars()
            .all()
        )
    for url in urls:
        await rt.dispatcher.defer_fetch(url)
        report.lost_fetches_requeued.append(url)


async def _retry_stalled_jobs(job_manager: JobManager, report: ReconcileReport) -> None:
    for job in await job_manager.get_stalled_jobs():
        if job.task_name == "reconcile":
            continue
        await job_manager.retry_job(job)
        report.stalled_jobs_retried += 1


async def _collect_garbage(rt: Runtime, report: ReconcileReport) -> None:
    grace = {"grace": rt.settings.reconciler_grace_hours}
    async with rt.engine.begin() as conn:
        report.generations_deleted = (
            await conn.execute(
                text(
                    """
                    DELETE FROM generations
                     WHERE status = 'superseded'
                       AND finished_at < now() - make_interval(secs => :grace * 3600)
                    """
                ),
                grace,
            )
        ).rowcount
        report.failed_entries_deleted = (
            await conn.execute(
                text(
                    """
                    DELETE FROM index_entries e USING generations g
                     WHERE e.generation_id = g.id AND g.status = 'failed'
                       AND g.finished_at < now() - make_interval(secs => :grace * 3600)
                    """
                ),
                grace,
            )
        ).rowcount
        # Chunks and metadata whose lineage no remaining generation can use.
        report.chunks_deleted = (
            await conn.execute(
                text(
                    """
                    DELETE FROM chunks c
                     WHERE NOT EXISTS (SELECT 1 FROM generations g
                                        WHERE g.sha256 = c.sha256
                                          AND starts_with(g.lineage, c.lineage || '>'))
                       AND NOT EXISTS (SELECT 1 FROM index_entries e
                                        WHERE e.chunk_id = c.chunk_id)
                    """
                )
            )
        ).rowcount
        await conn.execute(
            text(
                """
                DELETE FROM document_metadata m
                 WHERE NOT EXISTS (SELECT 1 FROM generations g
                                    WHERE g.sha256 = m.sha256
                                      AND starts_with(g.lineage, m.lineage || '>'))
                """
            )
        )


async def reconcile(rt: Runtime, job_manager: JobManager) -> ReconcileReport:
    """One full reconciler run. Every step is safe to repeat."""
    report = ReconcileReport()
    await _ensure_generations(rt, report)
    await _requeue_lost_jobs(rt, report)
    await _retry_stalled_jobs(job_manager, report)
    await _collect_garbage(rt, report)
    structlog.get_logger("ingest").info(
        "reconciled",
        generations_ensured=report.generations_ensured,
        lost_jobs_requeued=len(report.lost_jobs_requeued),
        stalled_jobs_retried=report.stalled_jobs_retried,
        generations_deleted=report.generations_deleted,
        failed_entries_deleted=report.failed_entries_deleted,
        chunks_deleted=report.chunks_deleted,
    )
    return report
