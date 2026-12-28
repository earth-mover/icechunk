"""Rebasing commits in spec version 3 repositories (design doc 021, "Rebase")."""

from __future__ import annotations

import pickle
from typing import Any

import numpy as np
import pytest

import icechunk as ic
import zarr


def make_repo(spec_version: int = 3) -> ic.Repository:
    """`main` with root attributes x=0, y=0 and array `a` of 4 one-element chunks."""
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=spec_version)
    session = repo.writable_session("main")
    root = zarr.group(store=session.store)
    root.attrs.update({"x": 0, "y": 0})
    array = root.create_array("a", shape=(4,), chunks=(1,), dtype="i4", fill_value=0)
    array[:] = 0
    session.commit("init")
    return repo


def behind(repo: ic.Repository, index: int, value: int) -> tuple[ic.Session, str]:
    """A session opened at the tip, then the tip moved by writing `a[index]`."""
    session = repo.writable_session("main")
    other = repo.writable_session("main")
    zarr.open_array(other.store, path="a", mode="r+")[index] = value
    tip = other.commit("theirs")
    return session, tip


def array(session: ic.Session) -> zarr.Array[Any]:
    return zarr.open_array(session.store, path="a", mode="r+")


def main_values(repo: ic.Repository) -> list[int]:
    store = repo.readonly_session("main").store
    values = zarr.open_array(store, path="a", mode="r")[:]
    return [int(value) for value in np.asarray(values)]


def test_disjoint_changes_rebase_onto_the_tip() -> None:
    repo = make_repo()
    session, tip = behind(repo, 0, 10)
    array(session)[3] = 13
    snap = session.commit("mine", rebase_with=ic.MergeConflictResolver())
    assert main_values(repo) == [10, 0, 0, 13]
    info = next(repo.ancestry(branch="main"))
    assert info.id == snap
    assert info.parent_id == tip
    assert info.merge_source is None


def test_unresolved_conflicts_leave_the_session_untouched() -> None:
    repo = make_repo()
    session, tip = behind(repo, 0, 10)
    array(session)[0] = 20
    base = session.snapshot_id
    with pytest.raises(ic.RebaseFailedError) as excinfo:
        session.commit("mine", rebase_with=ic.MergeConflictResolver())
    err = excinfo.value
    assert isinstance(err, ic.ConflictError)
    assert err.snapshot == tip
    [conflict] = err.conflicts
    assert isinstance(conflict, ic.UnresolvedMergeConflict)
    assert conflict.path == "/a"
    assert conflict.cause == ic.Cause.SameChunks
    assert err.kind == ic.ErrorKind.REBASE_FAILED
    assert session.snapshot_id == base
    assert array(session)[0] == 20
    assert repo.lookup_branch("main") == tip

    resolver = ic.BasicMergeConflictResolver(on_chunk_conflict=ic.Side.Source)
    session.commit("mine", rebase_with=resolver)
    assert main_values(repo) == [20, 0, 0, 0]


def test_target_side_wins() -> None:
    repo = make_repo()
    session, _ = behind(repo, 0, 10)
    array(session)[0] = 20
    array(session)[3] = 23
    resolver = ic.BasicMergeConflictResolver(on_chunk_conflict=ic.Side.Target)
    session.commit("mine", rebase_with=resolver)
    assert main_values(repo) == [10, 0, 0, 23]


def test_python_resolver_sees_tip_and_session() -> None:
    repo = make_repo()
    session, tip = behind(repo, 0, 10)
    array(session)[0] = 20
    seen: list[tuple[str, str]] = []

    class SessionChunksWin(ic.MergeConflictResolver):
        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            seen.append((ctx.target.snapshot_id, conflict.path))
            return ic.ChunksResolution.TakeSource

    session.commit("mine", rebase_with=SessionChunksWin())
    assert seen == [(tip, "/a")]
    assert main_values(repo) == [20, 0, 0, 0]


async def test_commit_async_rebases() -> None:
    repo = make_repo()
    session, _ = behind(repo, 0, 10)
    array(session)[3] = 13
    await session.commit_async("mine", rebase_with=ic.MergeConflictResolver())
    assert main_values(repo) == [10, 0, 0, 13]


def test_transaction_rebases() -> None:
    repo = make_repo()
    with repo.transaction(
        "main", message="mine", rebase_with=ic.MergeConflictResolver()
    ) as store:
        other = repo.writable_session("main")
        array(other)[0] = 10
        other.commit("theirs")
        zarr.open_array(store, path="a", mode="r+")[3] = 13
    assert main_values(repo) == [10, 0, 0, 13]


def test_ic2_solvers_are_refused_in_ic3() -> None:
    repo = make_repo()
    session, _ = behind(repo, 0, 10)
    array(session)[3] = 13
    with pytest.raises(ic.IcechunkError, match="rebase with a merge conflict resolver"):
        session.commit("mine", rebase_with=ic.ConflictDetector())


def test_merge_resolvers_are_refused_in_ic2() -> None:
    repo = make_repo(spec_version=2)
    session, _ = behind(repo, 0, 10)
    array(session)[3] = 13
    with pytest.raises(ic.IcechunkError, match="only in Icechunk 3"):
        session.commit("mine", rebase_with=ic.MergeConflictResolver())


def test_standalone_rebase_is_not_available() -> None:
    repo = make_repo()
    session, _ = behind(repo, 0, 10)
    with pytest.raises(ic.IcechunkError, match="not available in Icechunk 3") as excinfo:
        session.rebase(ic.ConflictDetector())
    assert not isinstance(excinfo.value, ic.ConflictError)
    assert excinfo.value.kind == ic.ErrorKind.REBASE_NOT_AVAILABLE


async def test_standalone_rebase_async_is_not_available() -> None:
    repo = make_repo()
    session, _ = behind(repo, 0, 10)
    with pytest.raises(ic.IcechunkError, match="not available in Icechunk 3") as excinfo:
        await session.rebase_async(ic.ConflictDetector())
    assert not isinstance(excinfo.value, ic.ConflictError)
    assert excinfo.value.kind == ic.ErrorKind.REBASE_NOT_AVAILABLE


def test_rebase_failed_error_pickles() -> None:
    repo = make_repo()
    session, _ = behind(repo, 0, 10)
    array(session)[0] = 20
    with pytest.raises(ic.RebaseFailedError) as excinfo:
        session.commit("mine", rebase_with=ic.MergeConflictResolver())
    again = pickle.loads(pickle.dumps(excinfo.value))
    assert type(again) is ic.RebaseFailedError
    assert again.kind == ic.ErrorKind.REBASE_FAILED
    assert isinstance(again.conflicts[0], ic.UnresolvedMergeConflict)
    assert again.snapshot == excinfo.value.snapshot
    assert [c.path for c in again.conflicts] == ["/a"]


def test_rebase_over_a_move() -> None:
    repo = make_repo()
    session = repo.writable_session("main")
    array(session)[0] = 20
    base = session.snapshot_id
    rearrange = repo.rearrange_session("main")
    rearrange.move("/a", "/b")
    tip = rearrange.commit("move a to b")

    with pytest.raises(ic.RebaseFailedError) as excinfo:
        session.commit("mine", rebase_with=ic.MergeConflictResolver())

    err = excinfo.value
    assert err.snapshot == tip
    [conflict] = err.conflicts
    assert isinstance(conflict, ic.UnresolvedMergeConflict)
    assert conflict.path == "/a"
    assert conflict.cause == ic.Cause.MovedVsChanged
    assert conflict.side == ic.Side.Target
    assert conflict.target_moved_to == "/b"
    assert conflict.source_moved_to is None
    assert "/a (Cause.MovedVsChanged: moved to /b by the target)" in err.message
    assert repo.lookup_branch("main") == tip
    assert session.snapshot_id == base
    assert array(session)[0] == 20
    again = pickle.loads(pickle.dumps(err))
    assert again.conflicts == err.conflicts
    assert again.message == err.message
