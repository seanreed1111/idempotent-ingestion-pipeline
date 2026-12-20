"""End-to-end tests talk to the running Compose stack (docker compose up -d --wait api)."""

import os

import pytest

API_URL = os.environ.get("INGEST_E2E_API_URL", "http://127.0.0.1:8000")


@pytest.fixture(scope="session")
def api_url() -> str:
    return API_URL
