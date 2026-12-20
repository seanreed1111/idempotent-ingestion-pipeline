"""Fetch stage: download one EDGAR URL, then take it in exactly like an upload.

fetch_requests is keyed by URL because the hash is unknown until the bytes arrive.
A URL that is already done is never fetched again. The downloaded bytes are hashed
while they stream in, and record_arrival() stores them once and starts the
document's stages, so a file loaded from the inbox and the same file fetched later
are one document.
"""

from collections.abc import AsyncIterator
from pathlib import PurePosixPath
from urllib.parse import urlparse

import structlog
from sqlalchemy import text

from ingest.documents import record_arrival
from ingest.fetchers import MissingUserAgentError, RetryableHTTPError
from ingest.hashing import sha256_stream
from ingest.runtime import Runtime
from ingest.stages.base import WillRetry

# These already had their retries (or can't succeed until the config changes).
_NO_QUEUE_RETRY = (RetryableHTTPError, MissingUserAgentError)


async def run_fetch(rt: Runtime, url: str, will_retry: WillRetry) -> None:
    log = structlog.get_logger("ingest").bind(stage="fetch", url=url)
    async with rt.engine.begin() as conn:
        row = (
            await conn.execute(
                text("SELECT status FROM fetch_requests WHERE url = :url FOR UPDATE"),
                {"url": url},
            )
        ).one_or_none()
        if row is None or row.status in ("done", "dead"):
            log.info("fetch skipped", status=row.status if row else "unknown url")
            return
        await conn.execute(
            text(
                "UPDATE fetch_requests SET status = 'running', attempts = attempts + 1, "
                "started_at = now() WHERE url = :url"
            ),
            {"url": url},
        )

    try:
        blocks: list[bytes] = []

        fetcher = rt.fetcher
        assert fetcher is not None  # Runtime always sets one

        async def tee() -> AsyncIterator[bytes]:
            async for block in fetcher.stream(url):
                blocks.append(block)
                yield block

        sha256, size = await sha256_stream(tee())
        if size == 0:
            raise ValueError(f"{url} returned an empty body")
        await record_arrival(
            rt.engine,
            rt.blobs,
            data=b"".join(blocks),
            sha256=sha256,
            source="edgar",
            filename=PurePosixPath(urlparse(url).path).name or None,
            source_url=url,
            spec=rt.spec,
            dispatcher=rt.dispatcher,
        )
    except Exception as exc:
        retrying = will_retry(exc) and not isinstance(exc, _NO_QUEUE_RETRY)
        async with rt.engine.begin() as conn:
            await conn.execute(
                text(
                    "UPDATE fetch_requests SET status = :status, last_error = :error "
                    "WHERE url = :url"
                ),
                {
                    "status": "failed" if retrying else "dead",
                    "error": f"{type(exc).__name__}: {exc}"[:2000],
                    "url": url,
                },
            )
        log.warning("fetch failed", error=str(exc), will_retry=retrying)
        raise

    async with rt.engine.begin() as conn:
        await conn.execute(
            text(
                "UPDATE fetch_requests SET status = 'done', sha256 = :sha, last_error = NULL "
                "WHERE url = :url"
            ),
            {"sha": sha256, "url": url},
        )
    log.info("fetched", sha256=sha256, bytes=size)
