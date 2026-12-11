"""`Diff` members that don't read every chunk coordinate."""

import pytest

import icechunk as ic
import zarr


def two_snapshots(spec_version: int) -> tuple[ic.Repository, str, str]:
    """`/x` with chunks 0..3 written, then `/x` chunk 1 and `/y` metadata changed."""
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=spec_version)
    session = repo.writable_session("main")
    root = zarr.group(session.store)
    x = root.create_array("x", shape=(4,), chunks=(1,), dtype="i4")
    x[:] = 1
    root.create_array("y", shape=(4,), chunks=(1,), dtype="i4")
    first = session.commit("first")

    session = repo.writable_session("main")
    root = zarr.open_group(session.store)
    changed = root["x"]
    assert isinstance(changed, zarr.Array)
    changed[1] = 2
    root["y"].attrs["new"] = True
    second = session.commit("second")
    return repo, first, second


@pytest.mark.parametrize("spec_version", [2, 3])
def test_chunks_per_array(spec_version: int) -> None:
    repo, first, second = two_snapshots(spec_version)
    diff = repo.diff(from_snapshot_id=first, to_snapshot_id=second)
    assert diff.arrays_with_updated_metadata == {"/y"}
    assert diff.arrays_with_updated_chunks == {"/x"}
    assert list(diff.updated_chunks_of("/x")) == [[1]]
    assert list(diff.updated_chunks_of("/y")) == []
    with pytest.raises(ValueError):
        diff.updated_chunks_of("x")
    assert not diff.is_empty()

    with pytest.warns(DeprecationWarning, match="arrays_with_updated_metadata"):
        assert diff.updated_arrays == {"/y"}
    with pytest.warns(DeprecationWarning, match="updated_chunks_of"):
        assert diff.updated_chunks == {"/x": [[1]]}
    # read once, then served from memory
    assert list(diff.updated_chunks_of("/x")) == [[1]]


@pytest.mark.parametrize("spec_version", [2, 3])
async def test_chunks_per_array_async(spec_version: int) -> None:
    repo, first, second = two_snapshots(spec_version)
    diff = await repo.diff_async(from_snapshot_id=first, to_snapshot_id=second)
    assert [c async for c in diff.updated_chunks_of("/x")] == [[1]]


def test_new_array_lists_all_its_chunks() -> None:
    repo, first, _ = two_snapshots(3)
    initial = list(repo.ancestry(snapshot_id=first))[-1].id
    diff = repo.diff(from_snapshot_id=initial, to_snapshot_id=first)
    assert diff.new_arrays == {"/x", "/y"}
    assert diff.arrays_with_updated_chunks == {"/x"}
    assert list(diff.updated_chunks_of("/x")) == [[0], [1], [2], [3]]


def test_equality_reads_the_chunks() -> None:
    repo, first, second = two_snapshots(3)
    diff = repo.diff(from_snapshot_id=first, to_snapshot_id=second)
    same = repo.diff(from_snapshot_id=first, to_snapshot_id=second)
    initial = list(repo.ancestry(snapshot_id=first))[-1].id
    other = repo.diff(from_snapshot_id=initial, to_snapshot_id=second)
    assert diff == same
    assert diff != other
    assert repo.diff(from_snapshot_id=first, to_snapshot_id=first).is_empty()
