"""The demo's wait conditions read the index stats the way the README says."""

from ingest.demo import all_live


def _row(live: int, building: int) -> dict:
    return {"sha256": "a" * 64, "active_generation_id": 1, "live_chunks": live,
            "building_generations": building}  # fmt: skip


def test_all_live_needs_every_document_live_and_idle() -> None:
    assert all_live([_row(16, 0), _row(28, 0)])
    assert not all_live([_row(16, 0), _row(0, 1)])  # one still building its first generation
    assert not all_live([_row(16, 1)])  # a re-index is still running
    assert not all_live([])
