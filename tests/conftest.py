"""Shared test helpers."""

from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def amendment_15() -> bytes:
    """A synthetic, EDGAR-shaped exhibit written for these tests (not an SEC filing)."""
    return (FIXTURES / "edgar" / "amendment-15-sample.htm").read_bytes()
