"""BlobStore contract for the in-process implementations (S3 runs in integration)."""

from pathlib import Path

import pytest

from ingest.blobstores import LocalDiskBlobStore, MemoryBlobStore
from tests.contract.blobstore_contract import BlobStoreContract


class TestMemoryBlobStore(BlobStoreContract):
    @pytest.fixture
    def store(self) -> MemoryBlobStore:
        return MemoryBlobStore()


class TestLocalDiskBlobStore(BlobStoreContract):
    @pytest.fixture
    def store(self, tmp_path: Path) -> LocalDiskBlobStore:
        return LocalDiskBlobStore(tmp_path / "blobs")
