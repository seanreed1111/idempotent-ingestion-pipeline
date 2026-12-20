"""Phase 7 done check: loading a manifest twice fetches each file once, with no duplicates."""

from pathlib import Path

import pytest
from sqlalchemy import text

from ingest.corpus import load_corpus
from ingest.fetchers import EdgarFetcher, FixtureFetcher
from tests.conftest import FIXTURES

pytestmark = pytest.mark.integration

BASE = "https://www.sec.gov/Archives/edgar/data/0/0000000000"


@pytest.fixture
def manifest(tmp_path: Path) -> Path:
    path = tmp_path / "test-corpus.toml"
    path.write_text(
        f'''
[[filing]]
id = "a15"
name = "Amendment 15 (synthetic sample)"
url = "{BASE}26000015/amendment-15-sample.htm"

[[filing]]
id = "a16"
name = "Amendment 16 (synthetic sample)"
url = "{BASE}26000016/amendment-16-sample.htm"
'''
    )
    return path


async def _count(engine, sql: str) -> int:
    async with engine.connect() as conn:
        return (await conn.execute(text(sql))).scalar_one()


async def test_manifest_twice_fetches_each_file_once(pipeline, manifest) -> None:
    fetcher = FixtureFetcher(FIXTURES / "edgar")
    pipeline.rt.fetcher = fetcher

    first = await load_corpus(pipeline.rt.engine, pipeline.rt.dispatcher, manifest)
    await pipeline.run_until_idle()
    second = await load_corpus(pipeline.rt.engine, pipeline.rt.dispatcher, manifest)
    await pipeline.run_until_idle()

    assert (first.queued, second.queued, second.already_done) == (2, 0, 2)
    assert sorted(fetcher.requests) == sorted(set(fetcher.requests))  # each URL once
    assert len(fetcher.requests) == 2
    engine = pipeline.rt.engine
    assert await _count(engine, "SELECT count(*) FROM documents") == 2
    assert await _count(engine, "SELECT count(*) FROM arrivals WHERE source = 'edgar'") == 2
    assert await _count(engine, "SELECT count(*) FROM fetch_requests WHERE status = 'done'") == 2
    live = await _count(engine, "SELECT count(DISTINCT sha256) FROM live_index")
    assert live == 2  # both fetched filings went all the way to search


async def test_inbox_file_and_fetched_file_are_one_document(
    pipeline, manifest, amendment_15
) -> None:
    await pipeline.upload(amendment_15)  # the offline path: same bytes, uploaded by hand
    pipeline.rt.fetcher = FixtureFetcher(FIXTURES / "edgar")
    await load_corpus(pipeline.rt.engine, pipeline.rt.dispatcher, manifest)
    await pipeline.run_until_idle()
    assert await _count(pipeline.rt.engine, "SELECT count(*) FROM documents") == 2  # not 3


async def test_missing_user_agent_then_fixed(pipeline, manifest) -> None:
    pipeline.rt.fetcher = EdgarFetcher(user_agent=None)
    await load_corpus(pipeline.rt.engine, pipeline.rt.dispatcher, manifest)
    await pipeline.run_until_idle()
    dead = await _count(
        pipeline.rt.engine, "SELECT count(*) FROM fetch_requests WHERE status = 'dead'"
    )
    assert dead == 2  # no point retrying until the setting is fixed

    pipeline.rt.fetcher = FixtureFetcher(FIXTURES / "edgar")  # "set the User-Agent"
    report = await load_corpus(pipeline.rt.engine, pipeline.rt.dispatcher, manifest)
    await pipeline.run_until_idle()
    assert report.queued == 2  # loading again is the retry
    assert await _count(pipeline.rt.engine, "SELECT count(*) FROM documents") == 2
