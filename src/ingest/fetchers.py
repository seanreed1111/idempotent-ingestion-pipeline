"""SourceFetcher implementations: SEC EDGAR over HTTP, and local fixtures for tests.

EdgarFetcher follows SEC's rules for automated access: every request declares a
User-Agent with a project name and contact address, and requests stay under SEC's
limit of 10 per second. HTTP 429 and 5xx are retried with backoff (honoring
Retry-After), at most 5 tries; that is the only retry inside a stage.
"""

import asyncio
import time
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import urlparse

import httpx2
from tenacity import (
    AsyncRetrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from ingest.hashing import BLOCK_SIZE


class MissingUserAgentError(Exception):
    """EDGAR needs a User-Agent with a contact; set INGEST_SEC_USER_AGENT."""


class RetryableHTTPError(Exception):
    """HTTP 429 or 5xx: worth retrying after a wait."""

    def __init__(self, status: int, retry_after: float | None) -> None:
        super().__init__(f"HTTP {status}")
        self.status = status
        self.retry_after = retry_after


def _retry_after_seconds(response: httpx2.Response) -> float | None:
    value = response.headers.get("Retry-After")
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None


class RateLimiter:
    """At most `per_second` request starts per second in this process.

    Fetch jobs also share one procrastinate lock ("edgar"), so only one runs at a
    time across all workers; together that keeps the whole stack under the cap.
    """

    def __init__(self, per_second: float) -> None:
        self.interval = 1.0 / per_second
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            now = time.monotonic()
            if self._next > now:
                await asyncio.sleep(self._next - now)
            self._next = max(now, self._next) + self.interval


class EdgarFetcher:
    def __init__(
        self,
        *,
        user_agent: str | None,
        max_requests_per_second: float = 8,
        max_tries: int = 5,
        transport: httpx2.AsyncBaseTransport | None = None,
        sleep_base_seconds: float = 1.0,
    ) -> None:
        self.user_agent = user_agent
        self.limiter = RateLimiter(max_requests_per_second)
        self.max_tries = max_tries
        self.sleep_base_seconds = sleep_base_seconds
        self._transport = transport

    def _wait(self, retry_state) -> float:
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        if isinstance(exc, RetryableHTTPError) and exc.retry_after is not None:
            return exc.retry_after
        return wait_exponential(multiplier=self.sleep_base_seconds, max=60)(retry_state)

    async def _download(self, url: str) -> list[bytes]:
        await self.limiter.wait()
        headers = {"User-Agent": self.user_agent or "", "Accept-Encoding": "gzip, deflate"}
        async with (
            httpx2.AsyncClient(timeout=60, transport=self._transport) as client,
            client.stream("GET", url, headers=headers, follow_redirects=True) as response,
        ):
            if response.status_code == 429 or response.status_code >= 500:
                raise RetryableHTTPError(response.status_code, _retry_after_seconds(response))
            response.raise_for_status()
            return [block async for block in response.aiter_bytes(BLOCK_SIZE)]

    async def stream(self, url: str) -> AsyncIterator[bytes]:
        if not self.user_agent:
            raise MissingUserAgentError(
                "set INGEST_SEC_USER_AGENT in your .env to a project name and contact "
                'address, e.g. "my-project you@example.com" (SEC requires one)'
            )
        blocks: list[bytes] = []
        async for attempt in AsyncRetrying(
            retry=retry_if_exception(lambda e: isinstance(e, RetryableHTTPError)),
            stop=stop_after_attempt(self.max_tries),
            wait=self._wait,
            reraise=True,
        ):
            with attempt:
                blocks = await self._download(url)
        for block in blocks:
            yield block


class FixtureFetcher:
    """Serves files from a local folder by the URL's file name (tests, offline demos)."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.requests: list[str] = []

    async def stream(self, url: str) -> AsyncIterator[bytes]:
        self.requests.append(url)
        path = self.root / Path(urlparse(url).path).name
        data = await asyncio.to_thread(path.read_bytes)
        for i in range(0, len(data), BLOCK_SIZE):
            yield data[i : i + BLOCK_SIZE]
