"""Chunk stage: ParsedDoc to chunks rows with deterministic ids, written with upserts."""

from sqlalchemy import text

from ingest.chunking import CHUNK_PARAMS, chunk_document
from ingest.hashing import chunk_id, sha256_bytes
from ingest.models import ParsedDoc
from ingest.pipeline import next_stage
from ingest.runtime import Runtime
from ingest.stages.base import WillRetry, stage_guard
from ingest.stages.parse import parsed_key


async def run_chunk(rt: Runtime, sha256: str, generation_id: int, will_retry: WillRetry) -> None:
    lineage = rt.spec.lineage("chunk")
    async with stage_guard(
        rt,
        sha256=sha256,
        stage="chunk",
        lineage=lineage,
        generation_id=generation_id,
        will_retry=will_retry,
    ) as run:
        if not run.skip:
            key = parsed_key(sha256, rt.spec.lineage("parse"))
            body = await rt.blobs.get(key)
            parsed = ParsedDoc.model_validate_json(body)
            params = CHUNK_PARAMS[rt.spec.versions["chunk"]]
            drafts = chunk_document(parsed, params)
            ids = [chunk_id(sha256, lineage, d.chunk_no) for d in drafts]
            rows = [
                {
                    "chunk_id": cid,
                    "sha256": sha256,
                    "lineage": lineage,
                    "chunk_no": d.chunk_no,
                    "text": d.text,
                    "text_sha256": sha256_bytes(d.text.encode()),
                    "page_start": d.page_start,
                    "page_end": d.page_end,
                    "section": d.section,
                }
                for cid, d in zip(ids, drafts, strict=True)
            ]
            output_hash = sha256_bytes("\n".join(ids).encode())
            # The chunks and the "done" mark commit together.
            async with rt.engine.begin() as conn:
                if rows:
                    await conn.execute(
                        text(
                            """
                            INSERT INTO chunks (chunk_id, sha256, lineage, chunk_no, text,
                                                text_sha256, page_start, page_end, section)
                            VALUES (:chunk_id, :sha256, :lineage, :chunk_no, :text,
                                    :text_sha256, :page_start, :page_end, :section)
                            ON CONFLICT (chunk_id) DO UPDATE
                              SET text = EXCLUDED.text, text_sha256 = EXCLUDED.text_sha256,
                                  page_start = EXCLUDED.page_start, page_end = EXCLUDED.page_end,
                                  section = EXCLUDED.section
                            """
                        ),
                        rows,
                    )
                await run.mark_done(
                    input_hash=sha256_bytes(body),
                    output_hash=output_hash,
                    output_ref="chunks",
                    conn=conn,
                )
    if run.status == "done" and (stage := next_stage("chunk")):
        await rt.dispatcher.defer(stage, sha256, generation_id)
