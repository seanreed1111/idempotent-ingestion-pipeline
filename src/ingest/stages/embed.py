"""Embed stage: write this generation's vectors into the staging table, batch by batch.

Nothing here is visible to search: index_entries rows are tagged with their
generation, and search only reads the generation a document's pointer names.
A retry first asks which chunks have no entry yet and embeds only those, so a
worker killed after batch 5 of 10 resumes at batch 6.
"""

import asyncio
import json

from sqlalchemy import text

from ingest.hashing import sha256_bytes
from ingest.pipeline import next_stage
from ingest.runtime import Runtime
from ingest.stages.base import WillRetry, stage_guard

EMBED_BATCH_SIZE = 32


class EmbeddingSizeError(Exception):
    """The embedder returned vectors of the wrong length."""


class IncompleteEmbeddingError(Exception):
    """After embedding, the generation still does not have one entry per chunk."""


def _vector_literal(values: list[float]) -> str:
    return "[" + ",".join(repr(float(v)) for v in values) + "]"


async def run_embed(rt: Runtime, sha256: str, generation_id: int, will_retry: WillRetry) -> None:
    lineage = rt.spec.lineage("embed")
    chunk_lineage = rt.spec.lineage("chunk")
    async with stage_guard(
        rt,
        sha256=sha256,
        stage="embed",
        lineage=lineage,
        generation_id=generation_id,
        will_retry=will_retry,
    ) as run:
        if not run.skip:
            key = {"sha256": sha256, "chunk_l": chunk_lineage, "gen": generation_id}
            async with rt.engine.begin() as conn:
                expected = (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM chunks "
                            "WHERE sha256 = :sha256 AND lineage = :chunk_l"
                        ),
                        key,
                    )
                ).scalar_one()
                await conn.execute(
                    text("UPDATE generations SET expected_chunks = :n WHERE id = :gen"),
                    {**key, "n": expected},
                )
                meta = (
                    await conn.execute(
                        text(
                            "SELECT fields FROM document_metadata "
                            "WHERE sha256 = :sha256 AND lineage = :meta_l"
                        ),
                        {"sha256": sha256, "meta_l": rt.spec.lineage("metadata")},
                    )
                ).scalar_one_or_none() or {}

            settings = rt.settings
            embedder = rt.embedder
            while True:
                async with rt.engine.connect() as conn:
                    missing = (
                        await conn.execute(
                            text(
                                """
                                SELECT c.chunk_id, c.chunk_no, c.text, c.section,
                                       c.page_start, c.page_end
                                  FROM chunks c
                                 WHERE c.sha256 = :sha256 AND c.lineage = :chunk_l
                                   AND NOT EXISTS (
                                     SELECT 1 FROM index_entries e
                                      WHERE e.generation_id = :gen AND e.chunk_id = c.chunk_id)
                                 ORDER BY c.chunk_no
                                 LIMIT :batch
                                """
                            ),
                            {**key, "batch": EMBED_BATCH_SIZE},
                        )
                    ).all()
                if not missing:
                    break
                if settings.allows_fault_injection and settings.fault_embed_delay_ms:
                    await asyncio.sleep(settings.fault_embed_delay_ms / 1000)
                vectors = await embedder.embed([m.text for m in missing])
                if len(vectors) != len(missing) or any(
                    len(v) != settings.embed_dimensions for v in vectors
                ):
                    raise EmbeddingSizeError(
                        f"expected {len(missing)} vectors of {settings.embed_dimensions}"
                    )
                rows = [
                    {
                        "gen": generation_id,
                        "chunk_id": m.chunk_id,
                        "embedding": _vector_literal(v),
                        "metadata": json.dumps(
                            {
                                **meta,
                                "chunk_no": m.chunk_no,
                                "section": m.section,
                                "page_start": m.page_start,
                                "page_end": m.page_end,
                            }
                        ),
                    }
                    for m, v in zip(missing, vectors, strict=True)
                ]
                async with rt.engine.begin() as conn:
                    await conn.execute(
                        text(
                            """
                            INSERT INTO index_entries (generation_id, chunk_id, embedding, metadata)
                            VALUES (:gen, :chunk_id, CAST(:embedding AS vector),
                                    CAST(:metadata AS jsonb))
                            ON CONFLICT (generation_id, chunk_id) DO UPDATE
                              SET embedding = EXCLUDED.embedding, metadata = EXCLUDED.metadata
                            """
                        ),
                        rows,
                    )

            # Done only when the generation has exactly one entry per chunk.
            async with rt.engine.begin() as conn:
                have = (
                    await conn.execute(
                        text(
                            """
                            SELECT count(*) FROM index_entries e JOIN chunks c USING (chunk_id)
                             WHERE e.generation_id = :gen AND c.sha256 = :sha256
                               AND c.lineage = :chunk_l
                            """
                        ),
                        key,
                    )
                ).scalar_one()
                if have != expected:
                    raise IncompleteEmbeddingError(f"{have} of {expected} chunks embedded")
                await run.mark_done(
                    input_hash=None,
                    output_hash=sha256_bytes(f"{generation_id}:{have}".encode()),
                    output_ref="index_entries",
                    conn=conn,
                )
    if run.status == "done" and (stage := next_stage("embed")):
        await rt.dispatcher.defer(stage, sha256, generation_id)
