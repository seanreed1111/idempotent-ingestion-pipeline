"""BlobStore contract for S3BlobStore against a real SeaweedFS S3 gateway.

Uses INGEST_TEST_S3_ENDPOINT when set (a running SeaweedFS started with
-s3.config=deploy/seaweedfs/s3.json), otherwise starts the pinned SeaweedFS image
with testcontainers and that same config file, which needs Docker.
"""

import os
import time
import urllib.request
import uuid
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest

from ingest.blobstores import S3BlobStore
from tests.contract.blobstore_contract import BlobStoreContract

pytestmark = pytest.mark.integration

SEAWEEDFS_IMAGE = "chrislusf/seaweedfs:4.58"
S3_CONFIG = Path(__file__).parents[2] / "deploy" / "seaweedfs" / "s3.json"
# The fake development key pair from deploy/seaweedfs/s3.json.
ACCESS_KEY = "ingest-dev"
SECRET_KEY = "dev-secret-FAKEFAKEFAKE"


def _wait_healthy(endpoint: str, timeout_s: float = 90) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            with urllib.request.urlopen(f"{endpoint}/healthz", timeout=2) as resp:  # noqa: S310
                if resp.status == 200:
                    return
        except OSError:
            pass
        if time.monotonic() > deadline:
            raise TimeoutError(f"SeaweedFS at {endpoint} did not become healthy")
        time.sleep(1)


@pytest.fixture(scope="session")
def s3_endpoint() -> Iterator[str]:
    endpoint = os.environ.get("INGEST_TEST_S3_ENDPOINT")
    if endpoint:
        _wait_healthy(endpoint)
        yield endpoint
        return
    from testcontainers.core.container import DockerContainer

    container = (
        DockerContainer(SEAWEEDFS_IMAGE)
        .with_command(
            "server -ip.bind=0.0.0.0 -master.volumeSizeLimitMB=512 -volume.max=100 "
            "-s3 -s3.config=/etc/seaweedfs/s3.json"
        )
        .with_volume_mapping(str(S3_CONFIG), "/etc/seaweedfs/s3.json", "ro")
        .with_exposed_ports(8333)
    )
    with container:
        endpoint = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(8333)}"
        _wait_healthy(endpoint)
        yield endpoint


def _store(endpoint: str, bucket: str) -> S3BlobStore:
    return S3BlobStore(
        endpoint_url=endpoint,
        bucket=bucket,
        access_key_id=ACCESS_KEY,
        secret_access_key=SECRET_KEY,
    )


@pytest.fixture(scope="session")
async def session_bucket(s3_endpoint: str) -> str:
    # One bucket per session: SeaweedFS gives every bucket its own set of volumes.
    bucket = f"test-{uuid.uuid4().hex[:8]}"
    await _store(s3_endpoint, bucket).ensure_bucket()
    return bucket


async def test_ensure_bucket_is_safe_to_repeat(s3_endpoint: str) -> None:
    store = _store(s3_endpoint, f"test-{uuid.uuid4().hex[:8]}")
    assert await store.ensure_bucket() is True
    assert await store.ensure_bucket() is False


class TestS3BlobStore(BlobStoreContract):
    @pytest.fixture
    async def store(self, s3_endpoint: str, session_bucket: str) -> AsyncIterator[S3BlobStore]:
        yield _store(s3_endpoint, session_bucket)
