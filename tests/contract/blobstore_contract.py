"""The one contract every BlobStore implementation must pass.

Subclass BlobStoreContract and provide a `store` fixture; pytest collects the
inherited tests for each implementation.
"""

import pytest

from ingest.ports import BlobNotFoundError, BlobStore


class BlobStoreContract:
    async def test_put_then_get_round_trips(self, store: BlobStore) -> None:
        await store.put("raw/abc", b"hello")
        assert await store.get("raw/abc") == b"hello"

    async def test_size_of_present_and_missing_keys(self, store: BlobStore) -> None:
        await store.put("raw/sized", b"12345")
        assert await store.size("raw/sized") == 5
        assert await store.size("raw/missing") is None

    async def test_get_missing_key_raises(self, store: BlobStore) -> None:
        with pytest.raises(BlobNotFoundError):
            await store.get("raw/never-written")

    async def test_overwrite_is_allowed(self, store: BlobStore) -> None:
        await store.put("raw/same", b"v1")
        await store.put("raw/same", b"v1")
        assert await store.get("raw/same") == b"v1"

    async def test_delete_removes_and_tolerates_missing(self, store: BlobStore) -> None:
        await store.put("raw/gone", b"x")
        await store.delete("raw/gone")
        assert await store.size("raw/gone") is None
        await store.delete("raw/gone")  # deleting again is not an error

    async def test_nested_keys(self, store: BlobStore) -> None:
        await store.put("parsed/abc/parse:1.json", b"{}")
        assert await store.get("parsed/abc/parse:1.json") == b"{}"

    async def test_rejects_keys_that_escape(self, store: BlobStore) -> None:
        with pytest.raises(ValueError, match="invalid blob key"):
            await store.put("../outside", b"x")
