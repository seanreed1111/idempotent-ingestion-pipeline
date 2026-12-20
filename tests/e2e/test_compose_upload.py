"""Phase 1 by hand, automated: the Compose stack stores an upload once (SeaweedFS + Postgres)."""

import httpx2
import pytest

from ingest.hashing import sha256_bytes

pytestmark = pytest.mark.e2e


async def test_upload_twice_through_the_stack(api_url: str, amendment_15: bytes) -> None:
    async with httpx2.AsyncClient(base_url=api_url, timeout=30) as client:
        assert (await client.get("/healthz")).status_code == 200

        first = await client.post(
            "/documents", files={"file": ("quantum-amendment-15.htm", amendment_15)}
        )
        second = await client.post(
            "/documents", files={"file": ("quantum-amendment-15.htm", amendment_15)}
        )
        assert first.status_code in (200, 201)  # 200 if an earlier run already stored it
        assert second.status_code == 200
        sha = sha256_bytes(amendment_15)
        assert first.json()["sha256"] == second.json()["sha256"] == sha

        doc = (await client.get(f"/documents/{sha}")).json()
        assert len(doc["arrivals"]) >= 2
