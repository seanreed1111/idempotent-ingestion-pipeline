"""Async FastAPI app: upload documents and read their status.

Run in Compose with: uvicorn ingest.api.main:app
Tests build their own app with create_app(engine=..., blobs=...).
"""

from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Request, UploadFile
from fastapi.responses import Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ingest.blobstores import build_blob_store
from ingest.config import get_settings
from ingest.db import create_engine
from ingest.dispatchers import ProcrastinateDispatcher
from ingest.documents import (
    IdempotencyKeyConflictError,
    canonical_json,
    get_document,
    record_arrival,
)
from ingest.hashing import BLOCK_SIZE, is_sha256_hex, sha256_stream
from ingest.index import index_stats
from ingest.logging import configure_logging, log
from ingest.pipeline import PipelineSpec
from ingest.ports import BlobStore, Dispatcher
from ingest.queue import app as queue_app
from ingest.replay import dead_stages


def create_app(
    *,
    engine: AsyncEngine | None = None,
    blobs: BlobStore | None = None,
    dispatcher: Dispatcher | None = None,
    spec: PipelineSpec | None = None,
) -> FastAPI:
    """Build the app. Tests inject everything; in Compose it all comes from settings."""
    injected = engine is not None and blobs is not None and dispatcher is not None

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        if injected:
            yield
            return
        settings = get_settings()
        configure_logging(uses_json=settings.log_uses_json)
        app.state.engine = create_engine(settings.database_url)
        app.state.blobs = build_blob_store(settings)
        app.state.spec = PipelineSpec.from_settings(settings)
        app.state.dispatcher = ProcrastinateDispatcher(queue_app)
        try:
            async with queue_app.open_async():
                yield
        finally:
            await app.state.engine.dispose()

    app = FastAPI(title="idempotent-ingestion-pipeline", lifespan=lifespan)
    if injected:
        # Ready before any lifespan runs (ASGI test transports don't run it).
        app.state.engine = engine
        app.state.blobs = blobs
        app.state.dispatcher = dispatcher
        app.state.spec = spec or PipelineSpec()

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
                spec=request.app.state.spec,
                dispatcher=request.app.state.dispatcher,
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

    @app.get("/index/stats")
    async def read_index_stats(request: Request) -> list[dict]:
        """Live chunks per document, read in one statement (one consistent snapshot)."""
        return [asdict(s) for s in await index_stats(request.app.state.engine)]

    @app.get("/dead")
    async def list_dead_stages(request: Request) -> list[dict]:
        """The dead-letter list: stages that gave up after their last retry."""
        return await dead_stages(request.app.state.engine)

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
