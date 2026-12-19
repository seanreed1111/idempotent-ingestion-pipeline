"""Settings read INGEST_* variables; empty values fall back to the default."""

import pytest

from ingest.config import Settings

DB = "postgresql+psycopg://ingest:dev-FAKEFAKEFAKE@localhost:5432/ingest"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("INGEST_LOG_USES_JSON", "INGEST_BLOB_STORE_USES_S3"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("INGEST_DATABASE_URL", DB)


def test_defaults_are_safe() -> None:
    s = Settings()
    assert s.log_uses_json is False
    assert s.blob_store_uses_s3 is False


def test_empty_value_means_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INGEST_LOG_USES_JSON", "")
    assert Settings().log_uses_json is False


def test_reads_prefixed_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INGEST_LOG_USES_JSON", "true")
    assert Settings().log_uses_json is True


def test_conninfo_drops_the_driver_suffix() -> None:
    assert Settings().database_conninfo.startswith("postgresql://ingest:")


def test_s3_requires_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INGEST_BLOB_STORE_USES_S3", "true")
    monkeypatch.delenv("INGEST_S3_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("INGEST_S3_SECRET_ACCESS_KEY", raising=False)
    with pytest.raises(ValueError, match="INGEST_S3_ACCESS_KEY_ID"):
        Settings()
