"""Settings read INGEST_* variables; empty values fall back to the default."""

import pytest

from ingest.config import Settings


def test_defaults_are_safe(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("INGEST_LOG_USES_JSON", raising=False)
    assert Settings().log_uses_json is False


def test_empty_value_means_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INGEST_LOG_USES_JSON", "")
    assert Settings().log_uses_json is False


def test_reads_prefixed_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INGEST_LOG_USES_JSON", "true")
    assert Settings().log_uses_json is True
