"""Async FastAPI app: upload documents and read their status.

Run in Compose with: uvicorn ingest.api.main:app
Tests build their own app with create_app(engine=..., blobs=...).
"""

from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Request, UploadFile
from fastapi.responses import Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ingest.blobstores import build_blob_store
from ingest.config import get_settings
from ingest.db import create_engine
from ingest.documents import (
    IdempotencyKeyConflictError,
    canonical_json,
    get_document,
    record_arrival,
)
from ingest.hashing import BLOCK_SIZE, is_sha256_hex, sha256_stream
from ingest.logging import configure_logging, log
from ingest.ports import BlobStore


def create_app(*, engine: AsyncEngine | None = None, blobs: BlobStore | None = None) -> FastAPI:
    """Build the app. Tests pass engine and blobs; in Compose both come from settings."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        owns_engine = engine is None
        if engine is None or blobs is None:
            settings = get_settings()
            configure_logging(uses_json=settings.log_uses_json)
            app.state.engine = engine or create_engine(settings.database_url)
            app.state.blobs = blobs or build_blob_store(settings)
        try:
            yield
        finally:
            if owns_engine:
                await app.state.engine.dispose()

    app = FastAPI(title="idempotent-ingestion-pipeline", lifespan=lifespan)
    if engine is not None and blobs is not None:
        # Injected dependencies are ready before any lifespan runs (ASGI test transports).
        app.state.engine = engine
        app.state.blobs = blobs

    @app.get("/healthz")
    async def healthz(request: Request) -> dict[str, str]:
        async with request.app.state.engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return {"status": "ok"}

    @app.post("/documents")
    async def upload_document(
        request: Request,
        file: UploadFile,
        idempotency_key: Annotated[str | None, Header(max_length=255)] = None,
    ) -> Response:
        async def blocks() -> AsyncIterator[bytes]:
            while block := await file.read(BLOCK_SIZE):
                yield block

        # Pass 1: hash while reading the spooled upload. Pass 2: copy it to the blob store.
        sha256, size = await sha256_stream(blocks())
        if size == 0:
            raise HTTPException(status_code=422, detail="the uploaded file is empty")
        await file.seek(0)
        data = await file.read()

        try:
            result = await record_arrival(
                request.app.state.engine,
                request.app.state.blobs,
                data=data,
                sha256=sha256,
                source="upload",
                filename=file.filename,
                idempotency_key=idempotency_key,
            )
        except IdempotencyKeyConflictError:
            raise HTTPException(
                status_code=409,
                detail="this Idempotency-Key was already used for a different file",
            ) from None
        log.info(
            "document received",
            sha256=sha256,
            is_new_document=result.body["is_new_document"],
            replayed=result.replayed,
        )
        return Response(
            content=canonical_json(result.body),
            status_code=result.status_code,
            media_type="application/json",
        )

    @app.get("/documents/{sha256}")
    async def read_document(request: Request, sha256: str) -> dict:
        if not is_sha256_hex(sha256):
            raise HTTPException(status_code=422, detail="expected 64 lowercase hex characters")
        doc = await get_document(request.app.state.engine, sha256)
        if doc is None:
            raise HTTPException(status_code=404, detail="no document with this hash")
        return doc

    return app


app = create_app()
