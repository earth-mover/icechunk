"""Tests for IcechunkStore.array_chunk_iterator — the parser-facing batched
columnar iterator consumed by VirtualiZarr's IcechunkParser.

Per-array async generator. Each batch is a 6-tuple:

    (coords, kinds, paths, offsets, lengths, inlined)

where:
    coords:   np.ndarray[uint32, (n, ndim)]  — chunk grid coordinates
    kinds:    np.ndarray[uint8]              — values match `icechunk.ChunkType`
    paths:    list[str]                      — URL (virtual) | chunk_id (native) | "" (inline)
    offsets:  np.ndarray[uint64]
    lengths:  np.ndarray[uint64]
    inlined:  dict[int, bytes]               — keyed by index within this batch

With ``include_checksums=True`` the batch is an 8-tuple, adding
``etag_checksum: list[str | None]`` and
``last_updated_at_checksum: np.ndarray[uint32]``.
"""

from __future__ import annotations

import asyncio
import datetime
from collections.abc import AsyncIterator
from typing import Any

import numpy as np

import icechunk
from icechunk import ChunkType


def _drain(async_iter: AsyncIterator[Any]) -> list[Any]:
    """Synchronously drain an async generator into a list of batches."""

    async def _collect() -> list[Any]:
        return [b async for b in async_iter]

    return asyncio.run(_collect())


def _mixed_repo(spec_version: int | None) -> icechunk.Repository:
    """A repo with virtual, inline, and (forced) native chunks on /a (shape=2x2x2)."""
    config = icechunk.RepositoryConfig.default()
    repo = icechunk.Repository.create(
        storage=icechunk.in_memory_storage(),
        config=config,
        spec_version=spec_version,
    )
    session = repo.writable_session("main")
    store = session.store
    import zarr

    group = zarr.group(store=store, overwrite=True)
    arr = group.create_array(
        "a", shape=(2, 2, 2), chunks=(1, 1, 1), dtype="i4", compressors=None
    )

    # inline (small)
    arr[0, 0, 0] = 1

    # virtual
    store.set_virtual_ref(
        "a/c/0/0/1",
        "s3://bucket/data.nc",
        offset=100,
        length=50,
        validate_container=False,
    )
    # (0,1,0) — missing (won't appear in iterator)
    # other slots — missing

    session.commit("init")
    return repo


def test_iterator_yields_columnar_batch_for_mixed_payloads(
    spec_version: int | None,
) -> None:
    """Shape/dtype contract + per-row values for a virtual+inline mix."""
    repo = _mixed_repo(spec_version)
    session = repo.readonly_session(branch="main")
    (batch,) = _drain(session.store.array_chunk_iterator("a", batch_size=100))
    coords, kinds, paths, offsets, lengths, inlined = batch

    # Columnar contract: aligned uint{32,8,64} numpy arrays + list[str] + dict.
    n = coords.shape[0]
    assert n == 2
    assert coords.shape == (2, 3) and coords.dtype == np.uint32
    assert kinds.shape == (2,) and kinds.dtype == np.uint8
    assert offsets.shape == (2,) and offsets.dtype == np.uint64
    assert lengths.shape == (2,) and lengths.dtype == np.uint64
    assert isinstance(paths, list) and len(paths) == 2
    assert isinstance(inlined, dict)

    # Coord-keyed lookup so the test isn't sensitive to iteration order.
    by_coord = {tuple(c.tolist()): i for i, c in enumerate(coords)}
    assert set(by_coord) == {(0, 0, 0), (0, 0, 1)}

    inline_i = by_coord[(0, 0, 0)]
    assert kinds[inline_i] == ChunkType.inline
    assert paths[inline_i] == ""
    assert offsets[inline_i] == 0
    assert lengths[inline_i] == 4
    assert len(inlined[inline_i]) == 4

    virt_i = by_coord[(0, 0, 1)]
    assert kinds[virt_i] == ChunkType.virtual
    assert paths[virt_i] == "s3://bucket/data.nc"
    assert offsets[virt_i] == 100
    assert lengths[virt_i] == 50
    assert virt_i not in inlined


def test_iterator_native_chunk_returns_bare_id(spec_version: int | None) -> None:
    """Native (managed) chunk paths come back as bare chunk_ids — no prefix."""
    config = icechunk.RepositoryConfig.default()
    config.inline_chunk_threshold_bytes = 0  # force native
    repo = icechunk.Repository.create(
        storage=icechunk.in_memory_storage(),
        config=config,
        spec_version=spec_version,
    )
    session = repo.writable_session("main")
    import zarr

    group = zarr.group(store=session.store, overwrite=True)
    arr = group.create_array("v", shape=(2,), chunks=(1,), dtype="i4", compressors=None)
    arr[0] = 9
    arr[1] = 10
    session.commit("c")

    session = repo.readonly_session(branch="main")
    batches = _drain(session.store.array_chunk_iterator("v", batch_size=100))
    assert len(batches) == 1
    _coords, kinds, paths, _offsets, lengths, inlined = batches[0]
    assert kinds.tolist() == [ChunkType.native, ChunkType.native]
    # Bare chunk_id strings — no URL scheme, no '/' separator
    for p in paths:
        assert "://" not in p
        assert "/" not in p
    assert lengths.tolist() == [4, 4]
    assert inlined == {}


def test_iterator_batches_split_at_batch_size(spec_version: int | None) -> None:
    """Many chunks crossing batch_size boundary are split across yields."""
    config = icechunk.RepositoryConfig.default()
    repo = icechunk.Repository.create(
        storage=icechunk.in_memory_storage(),
        config=config,
        spec_version=spec_version,
    )
    session = repo.writable_session("main")
    import zarr

    group = zarr.group(store=session.store, overwrite=True)
    arr = group.create_array("b", shape=(7,), chunks=(1,), dtype="i4", compressors=None)
    # Start from 1 — writing 0 (the default fill value) into an int chunk
    # is treated as a fill-value write and won't materialize a chunk.
    for i in range(7):
        arr[i] = i + 1
    session.commit("c")

    session = repo.readonly_session(branch="main")
    batches = _drain(session.store.array_chunk_iterator("b", batch_size=3))
    # 7 chunks at batch_size 3 = 3 + 3 + 1
    total = sum(b[0].shape[0] for b in batches)
    assert total == 7
    assert len(batches) == 3


_LAST_UPDATED = datetime.datetime(2026, 12, 1, tzinfo=datetime.UTC)


def _checksum_repo(spec_version: int | None) -> icechunk.Repository:
    """Two arrays: /c (shape=5) with virtual refs carrying an ETag, a
    last-modified time and no checksum, interleaved with inline chunks; and
    /d with one native chunk."""
    import zarr

    repo = icechunk.Repository.create(
        storage=icechunk.in_memory_storage(),
        config=icechunk.RepositoryConfig.default(),
        spec_version=spec_version,
    )
    session = repo.writable_session("main")
    store = session.store
    group = zarr.group(store=store, overwrite=True)
    arr = group.create_array("c", shape=(5,), chunks=(1,), dtype="i4", compressors=None)
    arr[1] = 7  # inline
    arr[3] = 8  # inline
    store.set_virtual_ref(
        "c/c/0",
        "s3://bucket/a.nc",
        offset=0,
        length=10,
        checksum="0xETAG",
        validate_container=False,
    )
    store.set_virtual_ref(
        "c/c/2",
        "s3://bucket/b.nc",
        offset=10,
        length=20,
        checksum=_LAST_UPDATED,
        validate_container=False,
    )
    store.set_virtual_ref(
        "c/c/4",
        "s3://bucket/c.nc",
        offset=30,
        length=40,
        validate_container=False,
    )
    # larger than the inline threshold, so stored as a native chunk
    native = group.create_array(
        "d", shape=(1024,), chunks=(1024,), dtype="i4", compressors=None
    )
    native[:] = 1
    session.commit("checksums")
    return repo


def _checksum_rows(batches: list[Any]) -> dict[int, tuple[Any, ...]]:
    """Rows of 8-tuple batches keyed by first chunk coordinate."""
    rows = {}
    for coords, kinds, paths, _o, _l, _i, etags, last_updated in batches:
        assert len(etags) == coords.shape[0] == last_updated.shape[0]
        assert last_updated.dtype == np.uint32
        for i, c in enumerate(coords):
            rows[int(c[0])] = (int(kinds[i]), paths[i], etags[i], int(last_updated[i]))
    return rows


def test_iterator_checksums_are_opt_in(spec_version: int | None) -> None:
    """The default batch stays a 6-tuple even when refs carry checksums."""
    session = _checksum_repo(spec_version).readonly_session(branch="main")
    (batch,) = _drain(session.store.array_chunk_iterator("c", batch_size=100))
    assert len(batch) == 6


def test_iterator_include_checksums(spec_version: int | None) -> None:
    """ETag and last-modified checksums come back in their own columns,
    aligned with the other columns across batch boundaries."""
    session = _checksum_repo(spec_version).readonly_session(branch="main")
    secs = int(_LAST_UPDATED.timestamp())
    want = {
        0: (ChunkType.virtual, "s3://bucket/a.nc", "0xETAG", 0),
        1: (ChunkType.inline, "", None, 0),
        2: (ChunkType.virtual, "s3://bucket/b.nc", None, secs),
        3: (ChunkType.inline, "", None, 0),
        4: (ChunkType.virtual, "s3://bucket/c.nc", None, 0),
    }
    for batch_size in (100, 2, 1):
        batches = _drain(
            session.store.array_chunk_iterator(
                "c", batch_size=batch_size, include_checksums=True
            )
        )
        assert all(len(b) == 8 for b in batches)
        assert _checksum_rows(batches) == want


def test_iterator_include_checksums_native(spec_version: int | None) -> None:
    """A native chunk has neither checksum."""
    session = _checksum_repo(spec_version).readonly_session(branch="main")
    batches = _drain(
        session.store.array_chunk_iterator("d", batch_size=100, include_checksums=True)
    )
    ((kind, _path, etag, secs),) = _checksum_rows(batches).values()
    assert kind == ChunkType.native
    assert etag is None and secs == 0
