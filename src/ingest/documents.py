"""Taking in a document: hash, store once, record the arrival.

The order matters and is the whole idempotency story for arrivals:
1. The caller hashes the raw bytes while reading them (ingest.hashing).
2. The bytes go to the blob store under raw/<sha256>. Same bytes, same key, so
   repeating the write is harmless; it is skipped when the object already exists
   with the same size.
3. One transaction records the document (ON CONFLICT DO NOTHING), the arrival
   and, when given, the Idempotency-Key with the response it produced.
"""

import json
from dataclasses import dataclass
from typing import Any, Literal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from ingest.blobstores import raw_key
from ingest.hashing import is_sha256_hex
from ingest.ports import BlobStore

MediaType = Literal["text/html", "application/pdf"]


def sniff_media_type(head: bytes) -> MediaType:
    """Media type from the first bytes, never from the filename."""
    return "application/pdf" if head.startswith(b"%PDF-") else "text/html"


def canonical_json(body: dict[str, Any]) -> bytes:
    """One fixed serialization, so a replayed response is byte-for-byte identical."""
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()


class IdempotencyKeyConflictError(Exception):
    """The Idempotency-Key was already used for different bytes."""


@dataclass(frozen=True)
class StoredResponse:
    status_code: int
    body: dict[str, Any]
    replayed: bool = False


async def _stored_response(conn: AsyncConnection, key: str, sha256: str) -> StoredResponse | None:
    row = (
        await conn.execute(
            text("SELECT request_sha256, response FROM idempotency_keys WHERE key = :key"),
            {"key": key},
        )
    ).one_or_none()
    if row is None:
        return None
    if row.request_sha256 != sha256:
        raise IdempotencyKeyConflictError(key)
    return StoredResponse(row.response["status_code"], row.response["body"], replayed=True)


async def record_arrival(
    engine: AsyncEngine,
    blobs: BlobStore,
    *,
    data: bytes,
    sha256: str,
    source: Literal["upload", "edgar"],
    filename: str | None = None,
    source_url: str | None = None,
    idempotency_key: str | None = None,
) -> StoredResponse:
    """Store the bytes once and record this arrival. Safe to repeat."""
    if not is_sha256_hex(sha256):
        raise ValueError("sha256 must be 64 lowercase hex characters")
    if not data:
        raise ValueError("empty documents are not accepted")

    # A replay with a known key changes nothing: answer from the stored response.
    if idempotency_key is not None:
        async with engine.connect() as conn:
            stored = await _stored_response(conn, idempotency_key, sha256)
        if stored is not None:
            return stored

    key = raw_key(sha256)
    if await blobs.size(key) != len(data):
        await blobs.put(key, data)

    async with engine.begin() as conn:
        if idempotency_key is not None:
            # Serialize concurrent requests carrying the same key, then check again.
            await conn.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": idempotency_key},
            )
            stored = await _stored_response(conn, idempotency_key, sha256)
            if stored is not None:
                return stored

        inserted = (
            await conn.execute(
                text(
                    """
                    INSERT INTO documents (sha256, byte_size, media_type, blob_key)
                    VALUES (:sha256, :byte_size, :media_type, :blob_key)
                    ON CONFLICT (sha256) DO NOTHING
                    RETURNING sha256
                    """
                ),
                {
                    "sha256": sha256,
                    "byte_size": len(data),
                    "media_type": sniff_media_type(data[:8]),
                    "blob_key": key,
                },
            )
        ).one_or_none()
        is_new = inserted is not None

        doc = (
            await conn.execute(
                text("SELECT byte_size, media_type FROM documents WHERE sha256 = :sha256"),
                {"sha256": sha256},
            )
        ).one()

        arrival_id = (
            await conn.execute(
                text(
                    """
                    INSERT INTO arrivals (sha256, source, filename, source_url, idempotency_key)
                    VALUES (:sha256, :source, :filename, :source_url, :idempotency_key)
                    RETURNING id
                    """
                ),
                {
                    "sha256": sha256,
                    "source": source,
                    "filename": filename,
                    "source_url": source_url,
                    "idempotency_key": idempotency_key,
                },
            )
        ).scalar_one()

        response = StoredResponse(
            status_code=201 if is_new else 200,
            body={
                "sha256": sha256,
                "byte_size": doc.byte_size,
                "media_type": doc.media_type,
                "is_new_document": is_new,
                "arrival_id": arrival_id,
            },
        )

        if idempotency_key is not None:
            await conn.execute(
                text(
                    """
                    INSERT INTO idempotency_keys (key, request_sha256, response)
                    VALUES (:key, :sha256, CAST(:response AS jsonb))
                    """
                ),
                {
                    "key": idempotency_key,
                    "sha256": sha256,
                    "response": json.dumps(
                        {"status_code": response.status_code, "body": response.body}
                    ),
                },
            )
    return response


async def get_document(engine: AsyncEngine, sha256: str) -> dict[str, Any] | None:
    """A document and its arrivals, for GET /documents/{sha256}."""
    async with engine.connect() as conn:
        doc = (
            await conn.execute(
                text(
                    """
                    SELECT sha256, byte_size, media_type, first_seen_at, active_generation_id
                    FROM documents WHERE sha256 = :sha256
                    """
                ),
                {"sha256": sha256},
            )
        ).one_or_none()
        if doc is None:
            return None
        arrivals = (
            await conn.execute(
                text(
                    """
                    SELECT id, source, filename, source_url, received_at
                    FROM arrivals WHERE sha256 = :sha256 ORDER BY id
                    """
                ),
                {"sha256": sha256},
            )
        ).all()
    return {
        "sha256": doc.sha256,
        "byte_size": doc.byte_size,
        "media_type": doc.media_type,
        "first_seen_at": doc.first_seen_at.isoformat(),
        "active_generation_id": doc.active_generation_id,
        "arrivals": [
            {
                "id": a.id,
                "source": a.source,
                "filename": a.filename,
                "source_url": a.source_url,
                "received_at": a.received_at.isoformat(),
            }
            for a in arrivals
        ],
    }
