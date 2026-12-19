"""Phase 1 done check: the same bytes are stored once, however often they arrive."""

import asyncio

import httpx2
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ingest.api.main import create_app
from ingest.blobstores import MemoryBlobStore
from ingest.dispatchers import InlineDispatcher
from ingest.hashing import sha256_bytes

pytestmark = pytest.mark.integration


@pytest.fixture
def blobs() -> MemoryBlobStore:
    return MemoryBlobStore()


@pytest.fixture
def dispatcher() -> InlineDispatcher:
    return InlineDispatcher()


@pytest.fixture
async def client(engine: AsyncEngine, blobs: MemoryBlobStore, dispatcher: InlineDispatcher):
    app = create_app(engine=engine, blobs=blobs, dispatcher=dispatcher)
    transport = httpx2.ASGITransport(app=app)
    async with httpx2.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


async def _count(engine: AsyncEngine, table: str) -> int:
    async with engine.connect() as conn:
        return (await conn.execute(text(f"SELECT count(*) FROM {table}"))).scalar_one()  # noqa: S608


async def test_two_uploads_one_document(client, engine, blobs, amendment_15) -> None:
    first = await client.post(
        "/documents", files={"file": ("quantum-amendment-15.htm", amendment_15)}
    )
    second = await client.post("/documents", files={"file": ("renamed-copy.htm", amendment_15)})

    assert first.status_code == 201
    assert second.status_code == 200
    assert first.json()["sha256"] == second.json()["sha256"] == sha256_bytes(amendment_15)
    assert first.json()["is_new_document"] is True
    assert second.json()["is_new_document"] is False
    assert first.json()["media_type"] == "text/html"

    assert await _count(engine, "documents") == 1
    assert await _count(engine, "arrivals") == 2
    assert [k for k in blobs.list_keys() if k.startswith("raw/")] == [
        f"raw/{sha256_bytes(amendment_15)}"
    ]


async def test_same_idempotency_key_replays_identical_body(client, engine, amendment_15) -> None:
    headers = {"Idempotency-Key": "upload-amendment-15-FAKEFAKEFAKE"}
    files = {"file": ("quantum-amendment-15.htm", amendment_15)}

    first = await client.post("/documents", files=files, headers=headers)
    replay = await client.post("/documents", files=files, headers=headers)

    assert first.status_code == replay.status_code == 201
    assert first.content == replay.content  # byte for byte
    assert await _count(engine, "arrivals") == 1  # the replay recorded nothing new


async def test_reused_key_with_other_bytes_is_409(client, amendment_15) -> None:
    headers = {"Idempotency-Key": "reused-key"}
    ok = await client.post("/documents", files={"file": ("a.htm", amendment_15)}, headers=headers)
    clash = await client.post(
        "/documents", files={"file": ("b.htm", amendment_15 + b"\n")}, headers=headers
    )
    assert ok.status_code == 201
    assert clash.status_code == 409


async def test_new_document_queues_parse_once(client, engine, dispatcher, amendment_15) -> None:
    await client.post("/documents", files={"file": ("a.htm", amendment_15)})
    await client.post("/documents", files={"file": ("b.htm", amendment_15)})
    assert [d.stage for d in dispatcher.history] == ["parse"]
    assert await _count(engine, "generations") == 1
    assert await _count(engine, "stage_runs") == 1  # the pending parse row (the outbox)


async def test_concurrent_uploads_of_one_file(client, engine, dispatcher, amendment_15) -> None:
    responses = await asyncio.gather(
        *(
            client.post("/documents", files={"file": (f"copy-{i}.htm", amendment_15)})
            for i in range(20)
        )
    )
    assert all(r.status_code in (200, 201) for r in responses)
    assert sum(r.json()["is_new_document"] for r in responses) == 1
    assert await _count(engine, "documents") == 1
    assert await _count(engine, "arrivals") == 20
    assert [d.stage for d in dispatcher.history] == ["parse"]  # one parse job, not twenty


async def test_pdf_is_sniffed_from_bytes(client) -> None:
    r = await client.post(
        "/documents", files={"file": ("not-really.htm", b"%PDF-1.7\n% tiny test pdf\n")}
    )
    assert r.json()["media_type"] == "application/pdf"


async def test_empty_upload_is_rejected(client) -> None:
    r = await client.post("/documents", files={"file": ("empty.htm", b"")})
    assert r.status_code == 422


async def test_get_document_lists_arrivals(client, amendment_15) -> None:
    sha = (await client.post("/documents", files={"file": ("a.htm", amendment_15)})).json()[
        "sha256"
    ]
    await client.post("/documents", files={"file": ("b.htm", amendment_15)})
    doc = (await client.get(f"/documents/{sha}")).json()
    assert [a["filename"] for a in doc["arrivals"]] == ["a.htm", "b.htm"]
    assert (await client.get(f"/documents/{'0' * 64}")).status_code == 404
    assert (await client.get("/documents/not-a-hash")).status_code == 422
