"""All runtime settings, read from INGEST_* environment variables.

One Settings class holds every setting the app reads. Two-choice settings are
booleans named so that true reads naturally (INGEST_BLOB_STORE_USES_S3), and false
is always the safe default. Each build phase adds the settings it needs.
"""

from functools import lru_cache
from pathlib import Path

from pydantic import SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="INGEST_",
        # An empty Compose interpolation (VAR: ${VAR:-}) means "use the default".
        env_ignore_empty=True,
        extra="ignore",
    )

    database_url: str
    """SQLAlchemy URL, e.g. postgresql+psycopg://ingest:...@postgres:5432/ingest."""

    blob_store_uses_s3: bool = False
    """true: raw files go to SeaweedFS over S3; false: a local disk folder (blob_dir)."""

    s3_endpoint_url: str = "http://seaweedfs:8333"
    s3_bucket: str = "ingest"
    s3_access_key_id: SecretStr | None = None
    s3_secret_access_key: SecretStr | None = None
    s3_region: str = "us-east-1"

    blob_dir: Path = Path("var/blobs")
    """Where raw files go when blob_store_uses_s3 is false."""

    log_uses_json: bool = False
    """true: one JSON object per log line (containers); false: readable logs (laptop)."""

    @model_validator(mode="after")
    def _s3_needs_credentials(self) -> Settings:
        if self.blob_store_uses_s3 and not (self.s3_access_key_id and self.s3_secret_access_key):
            raise ValueError(
                "INGEST_BLOB_STORE_USES_S3 is true, so INGEST_S3_ACCESS_KEY_ID and "
                "INGEST_S3_SECRET_ACCESS_KEY must be set"
            )
        return self

    @property
    def database_conninfo(self) -> str:
        """The same database as a plain libpq URL (no +psycopg), for psycopg itself."""
        return self.database_url.replace("postgresql+psycopg://", "postgresql://", 1)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """The process-wide settings, read once from the environment."""
    return Settings()
