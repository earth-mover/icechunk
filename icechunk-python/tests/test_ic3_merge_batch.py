"""Detached sessions and batch merges in spec version 3 repositories."""

import asyncio
import pickle
from collections.abc import Callable

import numpy as np
import pytest

import icechunk as ic
import zarr


def make_repo() -> ic.Repository:
    """A repository whose `main` has a root group with attribute `v` and array `a`."""
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    root = zarr.group(store=session.store)
    root.attrs["v"] = 0
    array = root.create_array("a", shape=(4,), chunks=(1,), dtype="i4", fill_value=0)
    array[:] = 0
    session.commit("init")
    return repo


@pytest.fixture
def repo() -> ic.Repository:
    return make_repo()


Change = Callable[[zarr.Group], None]


def set_chunk(index: int, value: int) -> Change:
    def change(root: zarr.Group) -> None:
        array = root["a"]
        assert isinstance(array, zarr.Array)
        array[index] = value

    return change


def set_attrs(**attrs: int) -> Change:
    def change(root: zarr.Group) -> None:
        root.attrs.update(attrs)

    return change


def add_group(name: str) -> Change:
    def change(root: zarr.Group) -> None:
        root.create_group(name)

    return change


def detached(repo: ic.Repository, base: str, change: Change, message: str) -> str:
    session = repo.detached_session(base)
    change(zarr.open_group(session.store, mode="r+"))
    return session.write_detached(message)


def chunk_values(repo: ic.Repository) -> list[int]:
    array = zarr.open_group(repo.readonly_session("main").store, mode="r")["a"]
    assert isinstance(array, zarr.Array)
    return [int(value) for value in np.asarray(array[:])]


def attrs(repo: ic.Repository) -> dict[str, object]:
    return dict(zarr.open_group(repo.readonly_session("main").store, mode="r").attrs)


def test_merge_batch(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    sources = [detached(repo, base, set_chunk(i, i + 10), f"task {i}") for i in range(4)]
    # detached snapshots are in no branch's history
    assert repo.lookup_branch("main") == base

    result = repo.merge_batch("main", base, sources, policy=ic.BatchConflictPolicy.Abort)

    assert result.tip is not None
    assert result.tip == repo.lookup_branch("main")
    assert result.merged == sources
    assert result.skipped == []
    assert chunk_values(repo) == [10, 11, 12, 13]
    info = next(iter(repo.ancestry(branch="main")))
    assert info.message == "Merge 4 snapshots into main"
    assert info.parent_id == base


def test_merge_batch_sources_in_another_order(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    s1 = detached(repo, base, add_group("g1"), "g1")
    s2 = detached(repo, base, add_group("g2"), "g2")
    result = repo.merge_batch("main", base, (s2, s1), policy=ic.BatchConflictPolicy.Abort)
    assert result.merged == [s2, s1]
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert {name for name, _ in root.groups()} == {"g1", "g2"}


def test_merge_batch_message_and_metadata(repo: ic.Repository) -> None:
    repo.set_default_commit_metadata({"author": "default", "team": "ingest"})
    base = repo.lookup_branch("main")
    session = repo.detached_session(base)
    set_chunk(0, 1)(zarr.open_group(session.store, mode="r+"))
    source = session.write_detached("task", {"task": 0})

    repo.merge_batch(
        "main",
        base,
        [source],
        policy=ic.BatchConflictPolicy.Abort,
        message="ingest",
        metadata={"author": "me"},
    )
    info = next(iter(repo.ancestry(branch="main")))
    assert info.message == "ingest"
    assert info.metadata == {"author": "me", "team": "ingest"}


def test_merge_batch_into_a_moved_branch(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    source = detached(repo, base, set_chunk(0, 1), "task")
    session = repo.writable_session("main")
    set_chunk(3, 3)(zarr.open_group(session.store, mode="r+"))
    moved = session.commit("meanwhile")

    result = repo.merge_batch("main", base, [source], policy=ic.BatchConflictPolicy.Abort)
    assert chunk_values(repo) == [1, 0, 0, 3]
    info = next(iter(repo.ancestry(branch="main")))
    assert info.id == result.tip
    assert info.parent_id == moved


def test_merge_batch_without_sources(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    result = repo.merge_batch("main", base, [], policy=ic.BatchConflictPolicy.Abort)
    assert result == ic.MergeBatchResult(tip=None, merged=[], skipped=[])
    assert repo.lookup_branch("main") == base


def conflicting_sources(repo: ic.Repository) -> tuple[str, str, str]:
    """The base and two detached snapshots that set attribute `v` differently."""
    base = repo.lookup_branch("main")
    s1 = detached(repo, base, set_attrs(v=1), "v=1")
    s2 = detached(repo, base, set_attrs(v=2), "v=2")
    return base, s1, s2


def test_skip_policy(repo: ic.Repository) -> None:
    base, s1, s2 = conflicting_sources(repo)
    s3 = detached(repo, base, set_chunk(0, 5), "chunk")

    result = repo.merge_batch(
        "main", base, [s1, s2, s3], policy=ic.BatchConflictPolicy.Skip
    )

    assert result.merged == [s1, s3]
    assert result.skipped == [
        (
            s2,
            [
                ic.UnresolvedMergeConflict(
                    path="/",
                    cause=ic.Cause.MetadataChangedOnBoth,
                    side=None,
                    chunk_count=None,
                    chunks=[],
                )
            ],
        )
    ]
    assert attrs(repo) == {"v": 1}
    assert chunk_values(repo) == [5, 0, 0, 0]


def test_skip_every_source_commits_nothing(repo: ic.Repository) -> None:
    base, s1, s2 = conflicting_sources(repo)
    session = repo.writable_session("main")
    set_attrs(v=9)(zarr.open_group(session.store, mode="r+"))
    tip = session.commit("main changes v")

    result = repo.merge_batch("main", base, [s1, s2], policy=ic.BatchConflictPolicy.Skip)
    assert result.tip is None
    assert result.merged == []
    assert [source for source, _ in result.skipped] == [s1, s2]
    assert repo.lookup_branch("main") == tip


def test_abort_policy(repo: ic.Repository) -> None:
    base, s1, s2 = conflicting_sources(repo)

    with pytest.raises(ic.MergeFailedError) as excinfo:
        repo.merge_batch("main", base, [s1, s2], policy=ic.BatchConflictPolicy.Abort)

    err = excinfo.value
    assert err.kind == ic.ErrorKind.MERGE_BATCH_ABORTED
    assert err.source_snapshot == s2
    assert err.target_snapshot == base
    assert [c.cause for c in err.conflicts] == [ic.Cause.MetadataChangedOnBoth]
    assert s2 in err.message
    assert repo.lookup_branch("main") == base
    unpickled = pickle.loads(pickle.dumps(err))
    assert unpickled.kind == err.kind
    assert unpickled.conflicts == err.conflicts


def test_solver_resolves_before_the_policy(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    s1 = detached(repo, base, set_attrs(x=1), "x")
    s2 = detached(repo, base, set_attrs(y=2), "y")
    result = repo.merge_batch(
        "main",
        base,
        [s1, s2],
        policy=ic.BatchConflictPolicy.Abort,
        solver=ic.BasicMergeConflictResolver(merge_attributes=True),
    )
    assert result.merged == [s1, s2]
    assert attrs(repo) == {"v": 0, "x": 1, "y": 2}


class TakeSource(ic.MergeConflictResolver):
    def resolve_node(
        self, ctx: ic.SolverContext, conflict: ic.NodeConflict
    ) -> ic.NodeResolution:
        return ic.NodeResolution.TakeSource


def test_custom_solver(repo: ic.Repository) -> None:
    base, s1, s2 = conflicting_sources(repo)
    result = repo.merge_batch(
        "main", base, [s1, s2], policy=ic.BatchConflictPolicy.Abort, solver=TakeSource()
    )
    assert result.merged == [s1, s2]
    assert attrs(repo) == {"v": 2}


def test_async(repo: ic.Repository) -> None:
    async def run() -> ic.MergeBatchResult:
        base = repo.lookup_branch("main")

        async def task(i: int) -> str:
            session = await repo.detached_session_async(base)
            group = await zarr.api.asynchronous.open_group(session.store, mode="r+")
            array = await group.getitem("a")
            assert isinstance(array, zarr.AsyncArray)
            await array.setitem(i, i + 1)
            return await session.write_detached_async(f"task {i}", {"i": i})

        sources = await asyncio.gather(*(task(i) for i in range(4)))
        return await repo.merge_batch_async(
            "main", base, sources, policy=ic.BatchConflictPolicy.Abort
        )

    result = asyncio.run(run())
    assert len(result.merged) == 4
    assert chunk_values(repo) == [1, 2, 3, 4]


def test_detached_session_writes_once(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    session = repo.detached_session(base)
    assert session.branch is None
    set_chunk(0, 1)(zarr.open_group(session.store, mode="r+"))
    source = session.write_detached("task")
    assert session.read_only
    assert session.snapshot_id == source
    with pytest.raises(ic.ReadOnlyError):
        session.write_detached("again")


def test_writable_session_cant_write_detached(repo: ic.Repository) -> None:
    session = repo.writable_session("main")
    with pytest.raises(ic.SessionStateError) as excinfo:
        session.write_detached("nope")
    assert excinfo.value.kind == ic.ErrorKind.NOT_A_DETACHED_SESSION


def test_detached_session_of_a_missing_snapshot(repo: ic.Repository) -> None:
    other = make_repo().lookup_branch("main")
    with pytest.raises(ic.SnapshotNotFoundError):
        repo.detached_session(other)
    with pytest.raises(ic.InvalidInputError) as excinfo:
        repo.detached_session("not-an-id")
    assert excinfo.value.kind == ic.ErrorKind.INVALID_SNAPSHOT_ID


def test_wrong_base(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    session = repo.writable_session("main")
    set_attrs(v=1)(zarr.open_group(session.store, mode="r+"))
    later = session.commit("later")
    source = detached(repo, later, set_chunk(0, 1), "task")

    with pytest.raises(ic.InvalidInputError) as excinfo:
        repo.merge_batch("main", base, [source], policy=ic.BatchConflictPolicy.Abort)
    assert excinfo.value.kind == ic.ErrorKind.MERGE_BATCH_WRONG_BASE
    assert repo.lookup_branch("main") == later


def test_base_not_in_branch(repo: ic.Repository) -> None:
    repo.create_branch("dev", repo.lookup_branch("main"))
    session = repo.writable_session("dev")
    set_attrs(v=1)(zarr.open_group(session.store, mode="r+"))
    dev_tip = session.commit("dev")
    source = detached(repo, dev_tip, set_chunk(0, 1), "task")

    with pytest.raises(ic.InvalidInputError) as excinfo:
        repo.merge_batch("main", dev_tip, [source], policy=ic.BatchConflictPolicy.Abort)
    assert excinfo.value.kind == ic.ErrorKind.MERGE_BATCH_BASE_NOT_IN_BRANCH


def test_duplicate_source(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    source = detached(repo, base, set_chunk(0, 1), "task")
    with pytest.raises(ic.InvalidInputError) as excinfo:
        repo.merge_batch(
            "main", base, [source, source], policy=ic.BatchConflictPolicy.Abort
        )
    assert excinfo.value.kind == ic.ErrorKind.MERGE_BATCH_DUPLICATE_SOURCE


def test_missing_source(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    missing = make_repo().lookup_branch("main")
    with pytest.raises(ic.SnapshotNotFoundError) as excinfo:
        repo.merge_batch("main", base, [missing], policy=ic.BatchConflictPolicy.Abort)
    assert missing in excinfo.value.message


def test_tries_must_be_in_range(repo: ic.Repository) -> None:
    base = repo.lookup_branch("main")
    with pytest.raises(ValueError, match="tries"):
        repo.merge_batch("main", base, [], policy=ic.BatchConflictPolicy.Abort, tries=0)


def test_policy_pickles() -> None:
    for policy in (ic.BatchConflictPolicy.Skip, ic.BatchConflictPolicy.Abort):
        assert pickle.loads(pickle.dumps(policy)) is policy


def test_needs_spec_version_3() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=2)
    base = repo.lookup_branch("main")
    with pytest.raises(ic.FormatError, match="spec version 2") as excinfo:
        repo.detached_session(base)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION
    with pytest.raises(ic.FormatError, match="spec version 2") as excinfo:
        repo.merge_batch("main", base, [], policy=ic.BatchConflictPolicy.Abort)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION
