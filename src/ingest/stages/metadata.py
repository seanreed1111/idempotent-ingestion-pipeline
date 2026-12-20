"""Metadata stage: FilingMetadata from the parsed document, upserted per lineage."""

from sqlalchemy import text

from ingest.hashing import sha256_bytes
from ingest.models import ParsedDoc
from ingest.pipeline import next_stage
from ingest.runtime import Runtime
from ingest.stages.base import WillRetry, stage_guard
from ingest.stages.parse import parsed_key


async def run_metadata(rt: Runtime, sha256: str, generation_id: int, will_retry: WillRetry) -> None:
    lineage = rt.spec.lineage("metadata")
    async with stage_guard(
        rt,
        sha256=sha256,
        stage="metadata",
        lineage=lineage,
        generation_id=generation_id,
        will_retry=will_retry,
    ) as run:
        if not run.skip:
            body = await rt.blobs.get(parsed_key(sha256, rt.spec.lineage("parse")))
            doc = ParsedDoc.model_validate_json(body)
            extractor = rt.metadata_extractor
            meta = await extractor.extract(doc)
            fields = meta.model_dump_json()
            async with rt.engine.begin() as conn:
                await conn.execute(
                    text(
                        """
                        INSERT INTO document_metadata
                               (sha256, lineage, fields, extractor, confidence)
                        VALUES (:sha256, :lineage, CAST(:fields AS jsonb), :extractor, :confidence)
                        ON CONFLICT (sha256, lineage) DO UPDATE
                          SET fields = EXCLUDED.fields, extractor = EXCLUDED.extractor,
                              confidence = EXCLUDED.confidence
                        """
                    ),
                    {
                        "sha256": sha256,
                        "lineage": lineage,
                        "fields": fields,
                        "extractor": extractor.name,
                        "confidence": meta.model_confidence,
                    },
                )
                await run.mark_done(
                    input_hash=sha256_bytes(body),
                    output_hash=sha256_bytes(fields.encode()),
                    output_ref="document_metadata",
                    conn=conn,
                )
    if run.status == "done" and (stage := next_stage("metadata")):
        await rt.dispatcher.defer(stage, sha256, generation_id)
