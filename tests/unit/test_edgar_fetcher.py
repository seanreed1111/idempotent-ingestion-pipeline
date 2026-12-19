"""EdgarFetcher follows SEC's rules: a declared User-Agent, a rate cap, and backoff on 429/5xx."""

import time

import httpx2
import pytest

from ingest.fetchers import EdgarFetcher, MissingUserAgentError, RateLimiter, RetryableHTTPError

URL = "https://www.sec.gov/Archives/edgar/data/709283/000000000000000000/example.htm"
UA = "test-project test@example.com"


def _transport(
    responses: list[httpx2.Response], seen: list[httpx2.Request]
) -> httpx2.MockTransport:
    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return responses[min(len(seen) - 1, len(responses) - 1)]

    return httpx2.MockTransport(handler)


async def _fetch(fetcher: EdgarFetcher) -> bytes:
    return b"".join([b async for b in fetcher.stream(URL)])


async def test_sends_the_user_agent() -> None:
    seen: list[httpx2.Request] = []
    f = EdgarFetcher(
        user_agent=UA, transport=_transport([httpx2.Response(200, content=b"x")], seen)
    )
    assert await _fetch(f) == b"x"
    assert seen[0].headers["User-Agent"] == UA


async def test_refuses_without_a_user_agent() -> None:
    f = EdgarFetcher(user_agent=None)
    with pytest.raises(MissingUserAgentError, match="INGEST_SEC_USER_AGENT"):
        await _fetch(f)


async def test_retries_429_honoring_retry_after() -> None:
    seen: list[httpx2.Request] = []
    responses = [
        httpx2.Response(429, headers={"Retry-After": "0"}),
        httpx2.Response(200, content=b"filing"),
    ]
    f = EdgarFetcher(user_agent=UA, transport=_transport(responses, seen))
    assert await _fetch(f) == b"filing"
    assert len(seen) == 2


async def test_gives_up_after_five_tries_on_5xx() -> None:
    seen: list[httpx2.Request] = []
    f = EdgarFetcher(
        user_agent=UA,
        transport=_transport([httpx2.Response(503)], seen),
        sleep_base_seconds=0,
    )
    with pytest.raises(RetryableHTTPError, match="503"):
        await _fetch(f)
    assert len(seen) == 5


async def test_404_is_not_retried() -> None:
    seen: list[httpx2.Request] = []
    f = EdgarFetcher(user_agent=UA, transport=_transport([httpx2.Response(404)], seen))
    with pytest.raises(httpx2.HTTPStatusError):
        await _fetch(f)
    assert len(seen) == 1


async def test_rate_limiter_spaces_requests() -> None:
    limiter = RateLimiter(per_second=20)
    start = time.monotonic()
    for _ in range(5):
        await limiter.wait()
    assert time.monotonic() - start >= 4 * 0.05 * 0.9
