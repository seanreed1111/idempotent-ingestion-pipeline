"""BlobStore implementations: S3 (SeaweedFS in Compose), local disk, and memory."""

import asyncio
import re
from pathlib import Path

import aioboto3
from aiobotocore.config import AioConfig
from botocore.exceptions import ClientError

from ingest.config import Settings
from ingest.ports import BlobNotFoundError, BlobStore

_SAFE_KEY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-/:>@]*$")


def _check_key(key: str) -> str:
    """Keys are relative, content-derived paths; reject anything that could escape."""
    if not _SAFE_KEY.fullmatch(key) or ".." in key.split("/"):
        raise ValueError(f"invalid blob key: {key!r}")
    return key


class MemoryBlobStore:
    """In-process dict. For unit tests and fast integration tests."""

    def __init__(self) -> None:
        self._objects: dict[str, bytes] = {}

    async def put(self, key: str, data: bytes) -> None:
        self._objects[_check_key(key)] = bytes(data)

    async def get(self, key: str) -> bytes:
        try:
            return self._objects[_check_key(key)]
        except KeyError:
            raise BlobNotFoundError(key) from None

    async def size(self, key: str) -> int | None:
        data = self._objects.get(_check_key(key))
        return None if data is None else len(data)

    async def delete(self, key: str) -> None:
        self._objects.pop(_check_key(key), None)

    def list_keys(self) -> list[str]:
        """All stored keys, sorted (test helper)."""
        return sorted(self._objects)


class LocalDiskBlobStore:
    """Files under a root folder. Writes go to a temp file, then an atomic rename."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def _path(self, key: str) -> Path:
        return self.root / _check_key(key)

    async def put(self, key: str, data: bytes) -> None:
        await asyncio.to_thread(self._put_sync, self._path(key), data)

    @staticmethod
    def _put_sync(path: Path, data: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.tmp")
        tmp.write_bytes(data)
        tmp.replace(path)

    async def get(self, key: str) -> bytes:
        path = self._path(key)
        try:
            return await asyncio.to_thread(path.read_bytes)
        except FileNotFoundError:
            raise BlobNotFoundError(key) from None

    async def size(self, key: str) -> int | None:
        path = self._path(key)
        try:
            return (await asyncio.to_thread(path.stat)).st_size
        except FileNotFoundError:
            return None

    async def delete(self, key: str) -> None:
        await asyncio.to_thread(self._path(key).unlink, missing_ok=True)


class S3BlobStore:
    """Any S3-compatible store through aioboto3. Compose points it at SeaweedFS."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        bucket: str,
        access_key_id: str,
        secret_access_key: str,
        region: str = "us-east-1",
    ) -> None:
        self.bucket = bucket
        self._session = aioboto3.Session()
        self._client_kwargs = {
            "endpoint_url": endpoint_url,
            "aws_access_key_id": access_key_id,
            "aws_secret_access_key": secret_access_key,
            "region_name": region,
            # Path-style URLs (http://host:8333/bucket/key): no wildcard DNS needed.
            "config": AioConfig(s3={"addressing_style": "path"}, retries={"max_attempts": 3}),
        }

    def _client(self):
        return self._session.client("s3", **self._client_kwargs)

    async def ensure_bucket(self) -> bool:
        """Create the bucket if it is missing. Returns True when it was created."""
        async with self._client() as s3:
            try:
                await s3.head_bucket(Bucket=self.bucket)
                return False
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") not in ("404", "NoSuchBucket"):
                    raise
            await s3.create_bucket(Bucket=self.bucket)
            return True

    async def put(self, key: str, data: bytes) -> None:
        async with self._client() as s3:
            await s3.put_object(Bucket=self.bucket, Key=_check_key(key), Body=data)

    async def get(self, key: str) -> bytes:
        async with self._client() as s3:
            try:
                obj = await s3.get_object(Bucket=self.bucket, Key=_check_key(key))
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey"):
                    raise BlobNotFoundError(key) from None
                raise
            async with obj["Body"] as body:
                return await body.read()

    async def size(self, key: str) -> int | None:
        async with self._client() as s3:
            try:
                head = await s3.head_object(Bucket=self.bucket, Key=_check_key(key))
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                    return None
                raise
            return int(head["ContentLength"])

    async def delete(self, key: str) -> None:
        async with self._client() as s3:
            await s3.delete_object(Bucket=self.bucket, Key=_check_key(key))


def build_blob_store(settings: Settings) -> BlobStore:
    """The configured BlobStore: S3 when INGEST_BLOB_STORE_USES_S3 is true, else local disk."""
    if settings.blob_store_uses_s3:
        assert settings.s3_access_key_id and settings.s3_secret_access_key  # checked by Settings
        return S3BlobStore(
            endpoint_url=settings.s3_endpoint_url,
            bucket=settings.s3_bucket,
            access_key_id=settings.s3_access_key_id.get_secret_value(),
            secret_access_key=settings.s3_secret_access_key.get_secret_value(),
            region=settings.s3_region,
        )
    return LocalDiskBlobStore(settings.blob_dir)


def raw_key(sha256: str) -> str:
    """Blob key for a document's raw bytes."""
    return f"raw/{sha256}"
