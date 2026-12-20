"""Lineage strings: a version bump changes that stage's lineage and every later one."""

import pytest

from ingest.pipeline import PipelineSpec, lineage_upto, next_stage, stage_versions


def test_lineage_lists_versions_in_stage_order() -> None:
    assert lineage_upto("chunk", {"parse": 1, "chunk": 2}) == "parse:1>chunk:2"


def test_bumping_chunk_keeps_parse_lineage() -> None:
    v1 = PipelineSpec()
    v2 = PipelineSpec(versions=stage_versions({"chunk": 2}))
    assert v1.lineage("parse") == v2.lineage("parse")
    assert v1.lineage("chunk") != v2.lineage("chunk")
    assert v1.generation_lineage() != v2.generation_lineage()


def test_unknown_override_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown stages"):
        stage_versions({"chunker": 2})


def test_next_stage_chain_ends() -> None:
    assert next_stage("parse") == "chunk"
    assert next_stage("chunk") == "metadata"
    assert next_stage("metadata") is None
