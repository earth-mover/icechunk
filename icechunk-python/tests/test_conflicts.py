import pickle
from pathlib import Path
from typing import Any, cast

import numpy as np
import pytest

import icechunk
import zarr
from tests.conftest import fs_storage


def is_ic3(repo: icechunk.Repository) -> bool:
    return repo.spec_version == icechunk.SpecVersion.v3


def ic2_conflicts(error: icechunk.RebaseFailedError) -> list[icechunk.Conflict]:
    assert all(isinstance(c, icechunk.Conflict) for c in error.conflicts)
    return cast(list[icechunk.Conflict], error.conflicts)


def ic3_conflicts(
    error: icechunk.RebaseFailedError,
) -> list[icechunk.UnresolvedMergeConflict]:
    assert all(isinstance(c, icechunk.UnresolvedMergeConflict) for c in error.conflicts)
    return cast(list[icechunk.UnresolvedMergeConflict], error.conflicts)


@pytest.fixture
def repo(
    tmpdir: Path, any_spec_version: int | None, fs_backend: str
) -> icechunk.Repository:
    repo = icechunk.Repository.create(
        storage=fs_storage(fs_backend, str(tmpdir), any_spec_version),
        spec_version=any_spec_version,
    )

    session = repo.writable_session("main")
    store = session.store
    root = zarr.group(store=store)
    root.create_group("foo/bar")
    root.create_array("foo/bar/some-array", shape=(10, 10), chunks=(1, 1), dtype="i4")
    session.commit("commit 1")

    return repo


def test_detect_conflicts(repo: icechunk.Repository) -> None:
    if is_ic3(repo):
        pytest.skip("IC2 conflict types; IC3 rebase is tested in test_ic3_rebase.py")
    session_a = repo.writable_session("main")
    session_b = repo.writable_session("main")
    store_a = session_a.store
    store_b = session_b.store

    root_a = zarr.group(store=store_a)
    array_a = cast("zarr.Array[Any]", root_a["foo/bar/some-array"])
    array_a[:, :] = 1
    array_a.attrs["repo"] = 1
    session_a.commit("update array")

    root_b = zarr.group(store=store_b)
    array_b = cast("zarr.Array[Any]", root_b["foo/bar/some-array"])
    array_b[:, :] = 2
    array_b.attrs["repo"] = 2

    with pytest.raises(icechunk.ConflictError):
        session_b.commit("update array")

    with pytest.raises(icechunk.RebaseFailedError):
        try:
            session_b.rebase(icechunk.ConflictDetector())
        except icechunk.RebaseFailedError as e:
            conflicts = ic2_conflicts(e)
            assert len(conflicts) == 3
            assert conflicts[0].path == "/foo/bar/some-array"
            assert conflicts[0].path == "/foo/bar/some-array"
            assert (
                conflicts[0].conflict_type
                == icechunk.ConflictType.ZarrMetadataDoubleUpdate
            )
            assert conflicts[1].path == "/foo/bar/some-array"
            assert (
                conflicts[1].conflict_type
                == icechunk.ConflictType.ChunksUpdatedInUpdatedArray
            )
            assert conflicts[2].path == "/foo/bar/some-array"
            assert conflicts[2].conflict_type == icechunk.ConflictType.ChunkDoubleUpdate
            assert conflicts[2].conflicted_chunks
            assert len(conflicts[2].conflicted_chunks) == 100

            raise


def test_rebase_no_conflicts(repo: icechunk.Repository) -> None:
    session_a = repo.writable_session("main")
    session_b = repo.writable_session("main")
    store_a = session_a.store
    store_b = session_b.store

    root_a = zarr.group(store=store_a)
    array_a = cast("zarr.Array[Any]", root_a["foo/bar/some-array"])
    array_a[:] = 1
    session_a.commit("update array")

    root_b = zarr.group(store=store_b)
    array_b = cast("zarr.Array[Any]", root_b["foo/bar/some-array"])
    array_b.attrs["repo"] = 2

    # IC3: metadata vs chunks; only an attributes change, which merge_attributes takes
    solver: icechunk.ConflictSolver | icechunk.MergeConflictResolver = (
        icechunk.BasicMergeConflictResolver(merge_attributes=True)
        if is_ic3(repo)
        else icechunk.ConflictDetector()
    )
    session_b.commit("update array", rebase_with=solver)

    session_c = repo.readonly_session(branch="main")
    store_c = session_c.store
    root_c = zarr.open_group(store=store_c, mode="r")
    array_c = cast("zarr.Array[Any]", root_c["foo/bar/some-array"])
    np.testing.assert_array_equal(array_c[:], 1)
    assert array_c.attrs["repo"] == 2

    info = next(iter(repo.ancestry(branch="main")))
    assert info.metadata["__icechunk"] == {"rebase_attempts": 1}


def test_rebase_fails_on_user_atts_double_edit(repo: icechunk.Repository) -> None:
    session_a = repo.writable_session("main")
    session_b = repo.writable_session("main")
    store_a = session_a.store
    store_b = session_b.store

    root_a = zarr.group(store=store_a)
    array_a = cast("zarr.Array[Any]", root_a["foo/bar/some-array"])
    array_a.attrs["repo"] = 1
    session_a.commit("update array")

    root_b = zarr.group(store=store_b)
    array_b = cast("zarr.Array[Any]", root_b["foo/bar/some-array"])
    array_b.attrs["repo"] = 2

    with pytest.raises(icechunk.ConflictError):
        session_b.commit("update array")

    # Make sure it fails if the resolver is not set
    solver: icechunk.ConflictSolver | icechunk.MergeConflictResolver = (
        icechunk.BasicMergeConflictResolver(merge_attributes=True)
        if is_ic3(repo)
        else icechunk.BasicConflictSolver()
    )
    with pytest.raises(icechunk.RebaseFailedError):
        session_b.commit("update array", rebase_with=solver)


@pytest.mark.parametrize(
    "on_chunk_conflict",
    [icechunk.VersionSelection.UseOurs, icechunk.VersionSelection.UseTheirs],
)
@pytest.mark.parametrize("pickled", [False, True])
def test_rebase_chunks_with_ours(
    repo: icechunk.Repository,
    on_chunk_conflict: icechunk.VersionSelection,
    pickled: bool,
) -> None:
    session_a = repo.writable_session("main")
    session_b = repo.writable_session("main")
    store_a = session_a.store
    store_b = session_b.store

    root_a = zarr.group(store=store_a)
    array_a = cast("zarr.Array[Any]", root_a["foo/bar/some-array"])
    array_a[:] = 1
    session_a.commit("update array")

    root_b = zarr.group(store=store_b)
    array_b = cast("zarr.Array[Any]", root_b["foo/bar/some-array"])
    array_b[:, 0] = 2

    with pytest.raises(icechunk.ConflictError):
        session_b.commit("update first column of array")

    solver: icechunk.ConflictSolver | icechunk.MergeConflictResolver
    if is_ic3(repo):
        # Make sure it fails if the resolver is not set
        with pytest.raises(icechunk.RebaseFailedError):
            try:
                session_b.commit(
                    "update first column of array",
                    rebase_with=icechunk.BasicMergeConflictResolver(),
                )
            except icechunk.RebaseFailedError as e:
                [conflict] = ic3_conflicts(e)
                assert conflict.path == "/foo/bar/some-array"
                assert conflict.cause == icechunk.Cause.SameChunks
                assert conflict.chunk_count == 10
                assert sorted(conflict.chunks) == [(i, 0) for i in range(10)]
                raise

        side = (
            icechunk.Side.Source
            if on_chunk_conflict == icechunk.VersionSelection.UseOurs
            else icechunk.Side.Target
        )
        solver = icechunk.BasicMergeConflictResolver(on_chunk_conflict=side)
    else:
        # Make sure it fails if the resolver is not set
        with pytest.raises(icechunk.RebaseFailedError):
            try:
                session_b.commit(
                    "update first column of array",
                    rebase_with=icechunk.BasicConflictSolver(
                        on_chunk_conflict=icechunk.VersionSelection.Fail
                    ),
                )
            except icechunk.RebaseFailedError as e:
                conflicts = ic2_conflicts(e)
                assert conflicts[0].path == "/foo/bar/some-array"
                assert (
                    conflicts[0].conflict_type == icechunk.ConflictType.ChunkDoubleUpdate
                )
                assert len(conflicts) == 1

                np.testing.assert_array_equal(
                    np.array(conflicts[0].conflicted_chunks),
                    np.array(
                        [
                            [0, 0],
                            [1, 0],
                            [2, 0],
                            [3, 0],
                            [4, 0],
                            [5, 0],
                            [6, 0],
                            [7, 0],
                            [8, 0],
                            [9, 0],
                        ]
                    ),
                )

                raise

        solver = icechunk.BasicConflictSolver(
            on_chunk_conflict=on_chunk_conflict,
        )
    if pickled:
        solver = pickle.loads(pickle.dumps(solver))

    session_b.commit("after conflict", rebase_with=solver)

    session_c = repo.readonly_session(branch="main")
    store_c = session_c.store
    root_c = zarr.open_group(store=store_c, mode="r")
    array_c = cast("zarr.Array[Any]", root_c["foo/bar/some-array"])
    ours = on_chunk_conflict == icechunk.VersionSelection.UseOurs
    assert array_c[0, 0] == (2 if ours else 1)
    assert array_c[0, 1] == 1


async def test_rebase_async(any_spec_version: int | None) -> None:
    """Test async rebase functionality with conflict detection and resolution."""
    repo = await icechunk.Repository.create_async(
        storage=icechunk.in_memory_storage(),
        spec_version=any_spec_version,
    )

    # Set up initial state
    session_a = await repo.writable_session_async("main")
    root_a = zarr.group(store=session_a.store, overwrite=True)
    group_a = root_a.create_group("foo/bar")
    array_a = group_a.create_array(
        "some-array", shape=(100, 100), chunks=(10, 10), dtype="i4"
    )
    array_a[:, :] = 1
    array_a.attrs["repo"] = 1
    await session_a.commit_async("create array")

    # Create conflicting sessions
    session_b = await repo.writable_session_async("main")
    root_b = zarr.open_group(store=session_b.store)
    array_b = cast("zarr.Array[Any]", root_b["foo/bar/some-array"])

    session_c = await repo.writable_session_async("main")
    root_c = zarr.open_group(store=session_c.store)
    array_c = cast("zarr.Array[Any]", root_c["foo/bar/some-array"])

    # Make changes in session_c and commit first
    array_c[:, :] = 3
    await session_c.commit_async("update array from c")

    # Make conflicting changes in session_b
    array_b[:, :] = 2

    # This should fail due to conflicts
    with pytest.raises(icechunk.ConflictError):
        await session_b.commit_async("update array")

    if is_ic3(repo):
        # A rebasing commit with the strict resolver (should fail)
        with pytest.raises(icechunk.RebaseFailedError):
            try:
                await session_b.commit_async(
                    "update array", rebase_with=icechunk.MergeConflictResolver()
                )
            except icechunk.RebaseFailedError as e:
                [conflict] = ic3_conflicts(e)
                assert conflict.path == "/foo/bar/some-array"
                assert conflict.cause == icechunk.Cause.SameChunks
                assert conflict.chunk_count == 100
                raise

        await session_b.commit_async(
            "after conflict resolution",
            rebase_with=icechunk.BasicMergeConflictResolver(
                on_chunk_conflict=icechunk.Side.Source
            ),
        )
    else:
        # Test rebase_async with ConflictDetector (should fail)
        with pytest.raises(icechunk.RebaseFailedError):
            try:
                await session_b.rebase_async(icechunk.ConflictDetector())
            except icechunk.RebaseFailedError as e:
                conflicts = ic2_conflicts(e)
                assert len(conflicts) == 1
                assert conflicts[0].path == "/foo/bar/some-array"
                assert (
                    conflicts[0].conflict_type == icechunk.ConflictType.ChunkDoubleUpdate
                )
                assert conflicts[0].conflicted_chunks
                assert len(conflicts[0].conflicted_chunks) == 100
                raise

        # Test successful rebase_async with BasicConflictSolver
        solver = icechunk.BasicConflictSolver(
            on_chunk_conflict=icechunk.VersionSelection.UseOurs,
        )

        await session_b.rebase_async(solver)
        await session_b.commit_async("after conflict resolution")

    # Verify the result
    session_final = await repo.readonly_session_async(branch="main")
    store_final = session_final.store
    root_final = zarr.open_group(store=store_final, mode="r")
    array_final = cast("zarr.Array[Any]", root_final["foo/bar/some-array"])

    # Should have session_b's values due to UseOurs selection
    assert array_final[0, 0] == 2
    assert array_final.attrs["repo"] == 1


def test_conflict_repr_and_str() -> None:
    """Test that Conflict types have correct string representations."""
    conflict = icechunk.Conflict(
        icechunk.ConflictType.ChunkDoubleUpdate,
        "/my/array",
        [[0, 0]],
    )

    # Test __repr__
    repr_str = repr(conflict)
    assert "ChunkDoubleUpdate" in repr_str
    assert "/my/array" in repr_str

    # Test __str__
    str_str = str(conflict)
    assert "/my/array" in str_str

    # Test ConflictType repr and str
    conflict_type = icechunk.ConflictType.ZarrMetadataDoubleUpdate
    assert "ZarrMetadataDoubleUpdate" in repr(conflict_type)
    assert "metadata" in str(conflict_type).lower()
