"""Publish stage: switch a document to its new generation in one transaction.

This is the all-or-nothing step. Search reads only the generation that
documents.active_generation_id points at, so going live is one UPDATE of one
pointer, made only after every check below passes. Under READ COMMITTED each
search statement sees one snapshot: entirely before this commit (the previous
complete generation) or entirely after it (the new complete one).
"""

from sqlalchemy import text

from ingest.runtime import Runtime
from ingest.stages.base import WillRetry, stage_guard


class PublishCheckError(Exception):
    """The generation is not complete, so it must not go live."""


async def run_publish(rt: Runtime, sha256: str, generation_id: int, will_retry: WillRetry) -> None:
    spec = rt.spec
    lineage = spec.lineage("publish")
    async with stage_guard(
        rt,
        sha256=sha256,
        stage="publish",
        lineage=lineage,
        generation_id=generation_id,
        will_retry=will_retry,
    ) as run:
        if run.skip:
            return
        key = {"sha": sha256, "gen": generation_id, "chunk_l": spec.lineage("chunk")}
        async with rt.engine.begin() as conn:
            # 1. Lock the document row and the generation row: two publishers can't race.
            pointer = (
                await conn.execute(
                    text(
                        "SELECT active_generation_id FROM documents WHERE sha256 = :sha FOR UPDATE"
                    ),
                    key,
                )
            ).scalar_one()
            gen = (
                await conn.execute(
                    text(
                        "SELECT status, expected_chunks FROM generations "
                        "WHERE id = :gen AND sha256 = :sha FOR UPDATE"
                    ),
                    key,
                )
            ).one()
            done = {"input_hash": None, "output_hash": None, "output_ref": "documents"}
            if gen.status == "active" and pointer == generation_id:
                # Already published: a repeat changes nothing.
                await run.mark_done(**done, conn=conn)
                return
            if pointer is not None and pointer > generation_id:
                # A newer generation is live; an older one that finishes late never replaces it.
                await conn.execute(
                    text(
                        "UPDATE generations SET status = 'superseded', finished_at = now() "
                        "WHERE id = :gen"
                    ),
                    key,
                )
                await run.mark_done(**done, conn=conn)
                return
            if gen.status != "building":
                raise PublishCheckError(f"generation {generation_id} is {gen.status}")

            # 2. Completeness checks. Any failure rolls the whole transaction back.
            earlier_done = (
                await conn.execute(
                    text(
                        """
                        SELECT count(*) FROM stage_runs
                         WHERE sha256 = :sha AND status = 'done'
                           AND (stage, lineage) IN ((:s1, :l1), (:s2, :l2), (:s3, :l3), (:s4, :l4))
                        """
                    ),
                    {
                        **key,
                        **{
                            f"{p}{i}": v
                            for i, stage in enumerate(("parse", "chunk", "metadata", "embed"), 1)
                            for p, v in (("s", stage), ("l", spec.lineage(stage)))
                        },
                    },
                )
            ).scalar_one()
            if earlier_done != 4:
                raise PublishCheckError(f"only {earlier_done} of 4 earlier stages are done")
            entries = (
                await conn.execute(
                    text(
                        """
                        SELECT count(*) FROM index_entries e JOIN chunks c USING (chunk_id)
                         WHERE e.generation_id = :gen AND c.sha256 = :sha AND c.lineage = :chunk_l
                        """
                    ),
                    key,
                )
            ).scalar_one()
            chunks = (
                await conn.execute(
                    text("SELECT count(*) FROM chunks WHERE sha256 = :sha AND lineage = :chunk_l"),
                    key,
                )
            ).scalar_one()
            if not (entries == chunks == gen.expected_chunks):
                missing = (
                    (
                        await conn.execute(
                            text(
                                """
                            SELECT c.chunk_id FROM chunks c
                             WHERE c.sha256 = :sha AND c.lineage = :chunk_l
                               AND NOT EXISTS (SELECT 1 FROM index_entries e
                                                WHERE e.generation_id = :gen
                                                  AND e.chunk_id = c.chunk_id)
                             ORDER BY c.chunk_no
                            """
                            ),
                            key,
                        )
                    )
                    .scalars()
                    .all()
                )
                raise PublishCheckError(
                    f"{entries} entries, {chunks} chunks, expected {gen.expected_chunks}; "
                    f"missing: {[m[:12] for m in missing]}"
                )

            # 3. Flip, and record success in the same transaction.
            await conn.execute(
                text(
                    """
                    UPDATE generations SET status = 'superseded', finished_at = now()
                     WHERE id = (SELECT active_generation_id FROM documents WHERE sha256 = :sha)
                       AND id <> :gen
                    """
                ),
                key,
            )
            await conn.execute(
                text(
                    "UPDATE generations SET status = 'active', finished_at = now() WHERE id = :gen"
                ),
                key,
            )
            await conn.execute(
                text("UPDATE documents SET active_generation_id = :gen WHERE sha256 = :sha"), key
            )
            await run.mark_done(**done, conn=conn)
