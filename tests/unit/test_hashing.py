"""Document identity must be stable and collision-free for distinct inputs."""

import hashlib

from hypothesis import given
from hypothesis import strategies as st

from ingest.hashing import (
    chunk_id,
    is_sha256_hex,
    sha256_blocks,
    sha256_bytes,
    sha256_stream,
)

hex_digests = st.binary(min_size=1, max_size=64).map(lambda b: hashlib.sha256(b).hexdigest())
lineages = st.lists(
    st.sampled_from(["parse:1", "chunk:1", "chunk:2", "metadata:1"]), min_size=1, max_size=3
).map(">".join)


async def _agen(blocks: list[bytes]):
    for block in blocks:
        yield block


def test_known_vector() -> None:
    assert sha256_bytes(b"abc") == (
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )


@given(st.lists(st.binary(max_size=512), max_size=20))
def test_blocks_hash_equals_whole_hash(blocks: list[bytes]) -> None:
    digest, size = sha256_blocks(blocks)
    assert digest == sha256_bytes(b"".join(blocks))
    assert size == sum(len(b) for b in blocks)


@given(st.lists(st.binary(max_size=512), max_size=20))
async def test_stream_hash_equals_whole_hash(blocks: list[bytes]) -> None:
    digest, size = await sha256_stream(_agen(blocks))
    assert digest == sha256_bytes(b"".join(blocks))
    assert size == sum(len(b) for b in blocks)


@given(st.binary(max_size=256))
def test_digest_is_lowercase_hex(data: bytes) -> None:
    assert is_sha256_hex(sha256_bytes(data))


def test_rejects_non_canonical_hex() -> None:
    assert not is_sha256_hex("A" * 64)
    assert not is_sha256_hex("a" * 63)
    assert not is_sha256_hex("g" * 64)


@given(hex_digests, lineages, st.integers(min_value=0, max_value=100_000))
def test_chunk_id_is_stable(doc: str, lineage: str, n: int) -> None:
    assert chunk_id(doc, lineage, n) == chunk_id(doc, lineage, n)
    assert is_sha256_hex(chunk_id(doc, lineage, n))


@given(
    st.lists(
        st.tuples(hex_digests, lineages, st.integers(min_value=0, max_value=50)),
        min_size=2,
        max_size=200,
        unique=True,
    )
)
def test_chunk_ids_never_collide_for_distinct_inputs(inputs: list[tuple[str, str, int]]) -> None:
    ids = {chunk_id(*args) for args in inputs}
    assert len(ids) == len(inputs)
