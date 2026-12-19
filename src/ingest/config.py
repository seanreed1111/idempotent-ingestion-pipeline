"""All runtime settings, read from INGEST_* environment variables.

One Settings class holds every setting the app reads. Two-choice settings are
booleans named so that true reads naturally (INGEST_BLOB_STORE_USES_S3), and false
is always the safe default. Each build phase adds the settings it needs.
"""

from functools import lru_cache
from pathlib import Path

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_CONFIG = SettingsConfigDict(
    env_prefix="INGEST_",
    # An empty Compose interpolation (VAR: ${VAR:-}) means "use the default".
    env_ignore_empty=True,
    extra="ignore",
)


class StageRetrySettings(BaseSettings):
    """The retry policy for stage jobs. Read when the task module is imported."""

    model_config = _CONFIG

    stage_max_attempts: int = Field(default=5, ge=0)
    """procrastinate retries per stage job: a job runs at most this many times plus one."""

    stage_retry_exponential_wait: int = Field(default=2, ge=0)
    """Base of the retry backoff in seconds (2, 4, 8, ...). Tests set 0."""


class Settings(StageRetrySettings):
    model_config = _CONFIG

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

    stage_version_overrides: dict[str, int] = Field(default_factory=dict)
    """Raise stage versions without a code change, e.g. {"chunk": 2} (demo and tests)."""

    allows_fault_injection: bool = False
    """Must be true for any INGEST_FAULT_* setting to take effect."""

    fault_parse_delay_ms: int = Field(default=0, ge=0)
    """Sleep this long inside the parse stage, so a test can kill a worker mid-parse."""

    fault_embed_delay_ms: int = Field(default=0, ge=0)
    """Sleep this long before each embed batch, for the kill demo and the reader test."""

    reconciler_grace_hours: float = Field(default=24, ge=0)
    """How long failed and superseded generations are kept before cleanup."""

    embedder_uses_ollama: bool = False
    """true: real embeddings from Ollama (compose.ollama.yaml); false: the fast HashEmbedder."""

    ollama_url: str = "http://ollama:11434"
    embed_model: str = "qwen3-embedding:0.6b"
    """The Ollama embedding model; part of the embed lineage when Ollama is on."""

    metadata_uses_ollama: bool = False
    """true: after the rules, ask a local model for borrower, agent and facility size."""

    metadata_model: str = "qwen3.5:4b"
    """The Ollama model for metadata extraction; part of the metadata lineage when on."""

    embed_dimensions: int = Field(default=1024, gt=0)
    """Vector length; checked on every batch (the index column is vector(1024))."""

    sec_user_agent: str | None = None
    """Required to fetch from EDGAR: your project name and a contact address, as SEC asks.
    Keep it in your local .env; nothing personal is committed."""

    sec_max_requests_per_second: float = Field(default=8, gt=0, le=10)
    """Cap for EDGAR requests across all workers; SEC's limit is 10."""

    api_url: str = "http://localhost:8000"
    """Where `ingest inbox load` posts files (inside the api container: itself)."""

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
