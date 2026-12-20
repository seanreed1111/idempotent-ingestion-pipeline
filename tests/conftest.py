"""Shared test helpers."""

import os
from pathlib import Path

# Retries are due at once in tests, and a poisoned stage gives up quickly.
# Read when ingest.tasks is imported, so set them before anything imports it.
os.environ.setdefault("INGEST_STAGE_RETRY_EXPONENTIAL_WAIT", "0")
os.environ.setdefault("INGEST_STAGE_MAX_ATTEMPTS", "2")

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def amendment_15() -> bytes:
    """A synthetic, EDGAR-shaped exhibit written for these tests (not an SEC filing)."""
    return (FIXTURES / "edgar" / "amendment-15-sample.htm").read_bytes()
