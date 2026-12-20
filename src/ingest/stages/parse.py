"""Parse stage: raw bytes to a ParsedDoc stored at parsed/<sha256>/<parse lineage>.json."""

import asyncio

from sqlalchemy import text

from ingest.hashing import sha256_bytes
from ingest.parsers import parser_for
from ingest.pipeline import next_stage
from ingest.runtime import Runtime
from ingest.stages.base import HashMismatchError, WillRetry, stage_guard


def parsed_key(sha256: str, parse_lineage: str) -> str:
    return f"parsed/{sha256}/{parse_lineage}.json"


async def run_parse(rt: Runtime, sha256: str, generation_id: int, will_retry: WillRetry) -> None:
    lineage = rt.spec.lineage("parse")
    async with stage_guard(
        rt,
        sha256=sha256,
        stage="parse",
        lineage=lineage,
        generation_id=generation_id,
        will_retry=will_retry,
    ) as run:
        if not run.skip:
            async with rt.engine.connect() as conn:
                doc = (
                    await conn.execute(
                        text("SELECT media_type, blob_key FROM documents WHERE sha256 = :s"),
                        {"s": sha256},
                    )
                ).one()
            data = await rt.blobs.get(doc.blob_key)
            actual = sha256_bytes(data)
            if actual != sha256:  # a corrupted or swapped file: fail loudly
                raise HashMismatchError(f"blob {doc.blob_key} hashes to {actual}")

            settings = rt.settings
            if settings.allows_fault_injection and settings.fault_parse_delay_ms:
                await asyncio.sleep(settings.fault_parse_delay_ms / 1000)

            parsed = await asyncio.to_thread(parser_for(doc.media_type).parse, data)
            body = parsed.model_dump_json().encode()
            key = parsed_key(sha256, lineage)
            await rt.blobs.put(key, body)  # content-keyed: rewriting it is harmless

            async with rt.engine.begin() as conn:
                await conn.execute(
                    text("UPDATE documents SET text_sha256 = :t WHERE sha256 = :s"),
                    {"t": parsed.text_sha256, "s": sha256},
                )
                await run.mark_done(
                    input_hash=actual, output_hash=sha256_bytes(body), output_ref=key, conn=conn
                )
    if run.status == "done" and (stage := next_stage("parse")):
        await rt.dispatcher.defer(stage, sha256, generation_id)
