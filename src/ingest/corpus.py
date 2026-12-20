"""Loading documents in bulk: a corpus manifest of EDGAR URLs, or a local folder.

`ingest corpus load corpus/quantum.toml` records one fetch_requests row per URL
(ON CONFLICT DO NOTHING) and queues a fetch for every row that isn't done, so
loading the manifest twice fetches each file once. A dead row is reset to pending,
because running the load again is how you retry after fixing the cause (say,
setting INGEST_SEC_USER_AGENT).

`ingest inbox load <dir>` posts each file in a folder to the API: the offline path
when sec.gov can't be reached. Documents are keyed by their bytes, so a file loaded
this way and the same file fetched later are the same document.
"""

import asyncio
import datetime as dt
import tomllib
from dataclasses import dataclass
from pathlib import Path

import httpx2
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ingest.ports import Dispatcher


class Filing(BaseModel):
    id: str
    name: str
    url: str
    date: dt.date | None = None


def load_manifest(path: Path) -> list[Filing]:
    with path.open("rb") as f:
        data = tomllib.load(f)
    return [Filing.model_validate(item) for item in data.get("filing", [])]


@dataclass(frozen=True)
class CorpusLoadReport:
    filings: int
    queued: int
    already_done: int


async def load_corpus(engine: AsyncEngine, dispatcher: Dispatcher, path: Path) -> CorpusLoadReport:
    filings = load_manifest(path)
    async with engine.begin() as conn:
        for filing in filings:
            await conn.execute(
                text(
                    "INSERT INTO fetch_requests (url, status) VALUES (:url, 'pending') "
                    "ON CONFLICT (url) DO NOTHING"
                ),
                {"url": filing.url},
            )
        await conn.execute(
            text(
                "UPDATE fetch_requests SET status = 'pending', attempts = 0 "
                "WHERE url = ANY(:urls) AND status = 'dead'"
            ),
            {"urls": [f.url for f in filings]},
        )
        rows = (
            await conn.execute(
                text("SELECT url, status FROM fetch_requests WHERE url = ANY(:urls)"),
                {"urls": [f.url for f in filings]},
            )
        ).all()
    to_fetch = [r.url for r in rows if r.status in ("pending", "failed")]
    for url in to_fetch:
        await dispatcher.defer_fetch(url)
    return CorpusLoadReport(
        filings=len(filings),
        queued=len(to_fetch),
        already_done=sum(r.status == "done" for r in rows),
    )


def _files_in(folder: Path) -> list[Path]:
    return sorted(p for p in folder.iterdir() if p.is_file() and not p.name.startswith("."))


async def load_inbox(api_url: str, folder: Path) -> list[tuple[str, int, str]]:
    """POST every file in the folder; returns (file name, HTTP status, sha256)."""
    results = []
    files = await asyncio.to_thread(_files_in, folder)
    async with httpx2.AsyncClient(base_url=api_url, timeout=60) as client:
        for path in files:
            data = await asyncio.to_thread(path.read_bytes)
            r = await client.post("/documents", files={"file": (path.name, data)})
            results.append((path.name, r.status_code, r.json().get("sha256", "")))
    return results
