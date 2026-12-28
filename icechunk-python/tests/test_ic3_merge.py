"""Branch merges in spec version 3 repositories (design doc 021)."""

import asyncio
import datetime
import gc
import pickle
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest

import icechunk as ic
import zarr


def make_repo(storage: ic.Storage | None = None) -> ic.Repository:
    """A repository whose `main` has a root group with attribute `v` and array `a`."""
    repo = ic.Repository.create(storage or ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    root = zarr.group(store=session.store)
    root.attrs["v"] = 0
    array = root.create_array("a", shape=(4,), chunks=(1,), dtype="i4", fill_value=0)
    array[:] = 0
    session.commit("init")
    return repo


def write(
    repo: ic.Repository, branch: str, change: Callable[[zarr.Group], None], message: str
) -> str:
    session = repo.writable_session(branch)
    change(zarr.open_group(session.store, mode="r+"))
    return session.commit(message)


def set_chunk(index: int, value: int) -> Callable[[zarr.Group], None]:
    def change(root: zarr.Group) -> None:
        array = root["a"]
        assert isinstance(array, zarr.Array)
        array[index] = value

    return change


def set_attrs(**attrs: int) -> Callable[[zarr.Group], None]:
    def change(root: zarr.Group) -> None:
        root.attrs.update(attrs)

    return change


def read_root(repo: ic.Repository, branch: str = "main") -> zarr.Group:
    return zarr.open_group(repo.readonly_session(branch).store, mode="r")


def chunk_values(repo: ic.Repository, branch: str = "main") -> list[int]:
    array = read_root(repo, branch)["a"]
    assert isinstance(array, zarr.Array)
    return [int(value) for value in np.asarray(array[:])]


@pytest.fixture
def repo() -> ic.Repository:
    return make_repo()


def branch_off_main(repo: ic.Repository, branch: str = "dev") -> str:
    tip = repo.lookup_branch("main")
    repo.create_branch(branch, tip)
    return tip


def test_fast_path_merge_and_merge_source(repo: ic.Repository) -> None:
    init = branch_off_main(repo)
    s1 = write(repo, "dev", set_chunk(0, 1), "dev 1")
    s2 = write(repo, "dev", set_attrs(v=2), "dev 2")

    merged = repo.merge("dev", into="main")

    assert merged is not None
    assert repo.lookup_branch("main") == merged
    info = repo.lookup_snapshot(merged)
    assert info.merge_source == s2
    assert info.parent_id == init
    assert info.message == "Merge dev into main"
    ancestry = [snap.id for snap in repo.ancestry(branch="main")]
    assert ancestry[:2] == [merged, init]
    assert s1 not in ancestry
    assert s2 not in ancestry
    assert read_root(repo).attrs["v"] == 2
    assert chunk_values(repo) == [1, 0, 0, 0]

    # the source is already behind the target: nothing to merge, no commit
    assert repo.merge("dev", into="main") is None
    assert repo.lookup_branch("main") == merged


def test_merge_and_merge_source(repo: ic.Repository) -> None:
    init = branch_off_main(repo)
    dev_tip = write(repo, "dev", set_chunk(0, 1), "dev 1")
    main_tip = write(repo, "main", set_attrs(w=4), "main 1")

    merged = repo.merge("dev", into="main")

    assert merged is not None
    info = repo.lookup_snapshot(merged)
    assert info.merge_source == dev_tip
    assert info.parent_id == main_tip
    ancestry = [snap.id for snap in repo.ancestry(branch="main")]
    assert ancestry[:3] == [merged, main_tip, init]
    assert dev_tip not in ancestry
    assert dict(read_root(repo).attrs) == {"v": 0, "w": 4}
    assert chunk_values(repo) == [1, 0, 0, 0]
    assert repo.merge("dev", into="main") is None
    assert repo.lookup_branch("main") == merged


def test_merge_disjoint_chunks_of_an_array(repo: ic.Repository) -> None:
    branch_off_main(repo)
    write(repo, "dev", set_chunk(0, 1), "dev 1")
    write(repo, "main", set_chunk(3, 4), "main 1")

    assert repo.merge("dev", into="main") is not None
    assert chunk_values(repo) == [1, 0, 0, 4]


def test_merge_by_tag_and_snapshot_id(repo: ic.Repository) -> None:
    branch_off_main(repo)
    s1 = write(repo, "dev", set_chunk(0, 1), "dev 1")
    s2 = write(repo, "dev", set_chunk(1, 2), "dev 2")
    repo.create_tag("v1", s1)
    repo.create_branch("other", repo.lookup_branch("main"))

    by_tag = repo.merge("v1", into="main")
    assert by_tag is not None
    info = repo.lookup_snapshot(by_tag)
    assert info.merge_source == s1
    assert info.message == "Merge v1 into main"
    assert chunk_values(repo) == [1, 0, 0, 0]

    by_id = repo.merge(s2, into="other")
    assert by_id is not None
    info = repo.lookup_snapshot(by_id)
    assert info.merge_source == s2
    assert info.message == f"Merge {s2} into other"
    assert chunk_values(repo, "other") == [1, 2, 0, 0]


def test_source_is_a_branch_before_a_tag(repo: ic.Repository) -> None:
    init = branch_off_main(repo, "x")
    repo.create_tag("x", init)
    tip = write(repo, "x", set_chunk(0, 1), "x 1")

    merged = repo.merge("x", into="main")

    assert merged is not None
    assert repo.lookup_snapshot(merged).merge_source == tip


def test_unknown_source(repo: ic.Repository) -> None:
    with pytest.raises(ic.RefNotFoundError):
        repo.merge("nope", into="main")


def test_merge_message_and_metadata(repo: ic.Repository) -> None:
    repo.set_default_commit_metadata({"author": "default", "team": "data"})
    branch_off_main(repo)
    write(repo, "dev", set_chunk(0, 1), "dev 1")

    merged = repo.merge(
        "dev", into="main", message="merging dev", metadata={"author": "merger"}
    )

    assert merged is not None
    info = repo.lookup_snapshot(merged)
    assert info.message == "merging dev"
    assert info.metadata == {"author": "merger", "team": "data"}


def test_merge_default_commit_metadata(repo: ic.Repository) -> None:
    repo.set_default_commit_metadata({"author": "default"})
    branch_off_main(repo)
    write(repo, "dev", set_chunk(0, 1), "dev 1")

    merged = repo.merge("dev", into="main")

    assert merged is not None
    assert repo.lookup_snapshot(merged).metadata == {"author": "default"}


@pytest.mark.parametrize("tries", [0, -1, 65_536])
def test_tries_must_be_in_range(repo: ic.Repository, tries: int) -> None:
    branch_off_main(repo)
    write(repo, "dev", set_chunk(0, 1), "dev 1")
    main_tip = repo.lookup_branch("main")
    with pytest.raises(ValueError, match="tries"):
        repo.merge("dev", into="main", tries=tries)
    with pytest.raises(ValueError, match="tries"):
        asyncio.run(repo.merge_async("dev", into="main", tries=tries))
    assert repo.lookup_branch("main") == main_tip


def test_basic_resolver_cant_be_subclassed() -> None:
    with pytest.raises(TypeError, match="can't be subclassed"):

        class Sub(ic.BasicMergeConflictResolver):  # type: ignore[misc]
            pass


MODES = pytest.mark.parametrize("mode", ["sync", "async"])


def merge_dev(repo: ic.Repository, mode: str, **kwargs: Any) -> str | None:
    """`repo.merge("dev", into="main")` through the sync or the async API."""
    if mode == "sync":
        return repo.merge("dev", into="main", **kwargs)
    return asyncio.run(repo.merge_async("dev", into="main", **kwargs))


def set_all(value: int) -> Callable[[zarr.Group], None]:
    def change(root: zarr.Group) -> None:
        array = root["a"]
        assert isinstance(array, zarr.Array)
        array[:] = value

    return change


def set_each(values: list[int]) -> Callable[[zarr.Group], None]:
    def change(root: zarr.Group) -> None:
        array = root["a"]
        assert isinstance(array, zarr.Array)
        array[:] = values

    return change


def diverge_attrs(repo: ic.Repository) -> str:
    """`v` is 0 in the base, 1 on dev and 2 on main; returns main's tip."""
    branch_off_main(repo)
    write(repo, "dev", set_attrs(v=1), "dev 1")
    return write(repo, "main", set_attrs(v=2), "main 1")


def diverge_chunks(repo: ic.Repository) -> str:
    """Every chunk of `/a` is 5 in the base, 10 + i on dev and 20 + i on main."""
    write(repo, "main", set_all(5), "fill")
    branch_off_main(repo)
    write(repo, "dev", set_each([10, 11, 12, 13]), "dev 1")
    return write(repo, "main", set_each([20, 21, 22, 23]), "main 1")


@MODES
def test_custom_resolver_node(repo: ic.Repository, mode: str) -> None:
    diverge_attrs(repo)
    seen: list[ic.NodeConflict] = []

    class SourceWins(ic.MergeConflictResolver):
        def resolve_node(
            self, ctx: ic.SolverContext, conflict: ic.NodeConflict
        ) -> ic.NodeResolution:
            seen.append(conflict)
            return ic.NodeResolution.TakeSource

    assert merge_dev(repo, mode, solver=SourceWins()) is not None
    assert seen == [
        ic.NodeConflict(
            path="/",
            cause=ic.Cause.MetadataChangedOnBoth,
            side=None,
            base="group",
            target="group",
            source="group",
        )
    ]
    assert dict(read_root(repo).attrs) == {"v": 1}


@MODES
def test_custom_resolver_metadata(repo: ic.Repository, mode: str) -> None:
    diverge_attrs(repo)
    seen: list[ic.MetadataConflict] = []

    class Replace(ic.MergeConflictResolver):
        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            seen.append(conflict)
            assert conflict.target is not None
            doc = {**conflict.target, "attributes": {"v": 3, "chosen": True}}
            return ic.MetadataResolution.replace(doc)

    assert merge_dev(repo, mode, solver=Replace()) is not None
    [conflict] = seen
    assert conflict.path == "/"
    assert conflict.cause == ic.Cause.MetadataChangedOnBoth
    assert conflict.side is None
    assert conflict.base is not None
    assert conflict.target is not None
    assert conflict.source is not None
    assert conflict.base["node_type"] == "group"
    assert conflict.base["attributes"] == {"v": 0}
    assert conflict.target["attributes"] == {"v": 2}
    assert conflict.source["attributes"] == {"v": 1}
    assert dict(read_root(repo).attrs) == {"v": 3, "chosen": True}


def set_array_attrs(**attrs: int) -> Callable[[zarr.Group], None]:
    def change(root: zarr.Group) -> None:
        root["a"].attrs.update(attrs)

    return change


def test_replaced_array_metadata_takes_its_shape(repo: ic.Repository) -> None:
    branch_off_main(repo)
    write(repo, "dev", set_array_attrs(s=1), "dev 1")
    write(repo, "main", set_array_attrs(t=1), "main 1")

    class Grow(ic.MergeConflictResolver):
        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            assert conflict.target is not None
            return ic.MetadataResolution.replace(
                {
                    **conflict.target,
                    "shape": [6],
                    "dimension_names": ["x"],
                    "attributes": {"s": 1, "t": 1},
                }
            )

    assert repo.merge("dev", into="main", solver=Grow()) is not None
    array = read_root(repo)["a"]
    assert isinstance(array, zarr.Array)
    assert array.shape == (6,)
    assert array.metadata.dimension_names == ("x",)  # type: ignore[union-attr]
    assert dict(array.attrs) == {"s": 1, "t": 1}


@pytest.mark.parametrize(
    ("doc", "kind", "match"),
    [
        ({"node_type": "nope"}, ic.ErrorKind.INVALID_MERGE_RESOLUTION, "zarr.json"),
        (
            {"zarr_format": 3, "node_type": "array"},
            ic.ErrorKind.INVALID_MERGE_RESOLUTION,
            "zarr.json",
        ),
        (
            {
                "zarr_format": 3,
                "node_type": "array",
                "shape": [1],
                "data_type": "int32",
                "chunk_grid": {
                    "name": "regular",
                    "configuration": {"chunk_shape": [1]},
                },
                "chunk_key_encoding": {"name": "default"},
                "fill_value": 0,
                "codecs": [{"name": "bytes"}],
            },
            ic.ErrorKind.INVALID_MERGE_RESOLUTION,
            "invalid merge resolution for /",
        ),
        # not a JSON document at all: the resolver fails
        (
            {"zarr_format": 3, "node_type": "group", "attributes": {"s": {1}}},
            ic.ErrorKind.MERGE_RESOLVER_FAILED,
            "not JSON serializable",
        ),
    ],
)
def test_invalid_replacement(
    repo: ic.Repository, doc: dict[str, Any], kind: ic.ErrorKind, match: str
) -> None:
    main_tip = diverge_attrs(repo)

    class Replace(ic.MergeConflictResolver):
        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            return ic.MetadataResolution.replace(doc)

    with pytest.raises(ic.IcechunkError, match=match) as excinfo:
        repo.merge("dev", into="main", solver=Replace())
    assert excinfo.value.kind == kind
    assert repo.lookup_branch("main") == main_tip


@MODES
def test_custom_resolver_chunks(repo: ic.Repository, mode: str) -> None:
    diverge_chunks(repo)
    drained: list[tuple[str, list[ic.ChunkCollision]]] = []
    asked: list[tuple[ic.ArrayRef, tuple[int, ...]]] = []

    class Alternate(ic.MergeConflictResolver):
        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            collisions = list(conflict.collisions)
            drained.append((conflict.path, collisions))
            for c in collisions:
                for side, session in [
                    (c.base, ctx.base),
                    (c.target, ctx.target),
                    (c.source, ctx.source),
                ]:
                    assert side is not None
                    assert side == session.resolve_chunk_refs("/a", [c.coords])[0]
            return ic.ChunksResolution.PerChunk

        def resolve_chunk(
            self,
            ctx: ic.SolverContext,
            array: ic.ArrayRef,
            collision: ic.ChunkCollision,
        ) -> ic.ChunkResolution:
            asked.append((array, collision.coords))
            if collision.coords[0] % 2 == 0:
                return ic.ChunkResolution.TakeSource
            return ic.ChunkResolution.TakeTarget

    assert merge_dev(repo, mode, solver=Alternate()) is not None
    [(path, collisions)] = drained
    assert path == "/a"
    assert [c.coords for c in collisions] == [(0,), (1,), (2,), (3,)]
    assert [coords for _, coords in asked] == [(0,), (1,), (2,), (3,)]
    assert {array.path for array, _ in asked} == {"/a"}
    [node_id] = {array.node_id for array, _ in asked}
    assert node_id
    assert chunk_values(repo) == [10, 21, 12, 23]


def test_collisions_read_in_part_or_after_the_call(repo: ic.Repository) -> None:
    diverge_chunks(repo)
    kept: list[Iterator[ic.ChunkCollision]] = []

    class FirstOnly(ic.MergeConflictResolver):
        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            assert next(conflict.collisions).coords == (0,)
            kept.append(conflict.collisions)
            return ic.ChunksResolution.TakeSource

    assert repo.merge("dev", into="main", solver=FirstOnly()) is not None
    assert chunk_values(repo) == [10, 11, 12, 13]
    with pytest.raises(RuntimeError, match="resolve_chunks"):
        next(kept[0])


@MODES
def test_resolver_reads_sessions(repo: ic.Repository, mode: str) -> None:
    diverge_attrs(repo)
    read: list[object] = []

    class Reader(ic.MergeConflictResolver):
        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            for session in (ctx.base, ctx.target, ctx.source):
                assert session.read_only
                read.append(zarr.open_group(session.store, mode="r").attrs["v"])
            return ic.MetadataResolution.TakeTarget

    assert merge_dev(repo, mode, solver=Reader()) is not None
    assert read == [0, 2, 1]
    assert dict(read_root(repo).attrs) == {"v": 2}


def run_with_timeout(f: Callable[[], object], timeout: float = 60) -> None:
    """Runs `f` on another thread; fails instead of hanging if it doesn't finish."""
    errors: list[Exception] = []

    def run() -> None:
        try:
            f()
        except Exception as e:  # noqa: BLE001 (re-raised below)
            errors.append(e)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout)
    assert not thread.is_alive(), "timed out"
    if errors:
        raise errors[0]


def resolver_changes_the_repository_being_merged() -> None:
    """Run in a subprocess by the test below, which a deadlock can't hang."""
    repo = make_repo()
    main_tip = diverge_attrs(repo)
    seen: list[str] = []

    class ChangesTheRepository(ic.MergeConflictResolver):
        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            # reads are allowed
            seen.append(repo.lookup_branch("main"))
            repo.set_default_commit_metadata({"by": "resolver"})
            return ic.MetadataResolution.TakeSource

    with pytest.raises(ic.IcechunkError, match="set_default_commit_metadata") as e:
        repo.merge("dev", into="main", solver=ChangesTheRepository())
    assert e.value.kind == ic.ErrorKind.MERGE_RESOLVER_FAILED
    assert seen == [main_tip]
    assert repo.lookup_branch("main") == main_tip
    assert repo.default_commit_metadata() == {}
    # outside a resolver it works
    repo.set_default_commit_metadata({"by": "user"})
    assert repo.default_commit_metadata() == {"by": "user"}


def test_resolver_cant_change_the_repository_being_merged() -> None:
    # a deadlock also blocks every later use of the repository, pytest's included
    code = "import test_ic3_merge as t; t.resolver_changes_the_repository_being_merged()"
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=Path(__file__).parent,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_resolver_can_change_another_repository(repo: ic.Repository) -> None:
    diverge_attrs(repo)
    other = make_repo()

    class ChangesAnother(ic.MergeConflictResolver):
        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            other.set_default_commit_metadata({"by": "resolver"})
            return ic.MetadataResolution.TakeSource

    run_with_timeout(lambda: repo.merge("dev", into="main", solver=ChangesAnother()))
    assert other.default_commit_metadata() == {"by": "resolver"}
    assert dict(read_root(repo).attrs) == {"v": 1}


def test_collisions_read_from_another_thread(repo: ic.Repository) -> None:
    diverge_chunks(repo)
    coords: list[tuple[int, ...]] = []

    class OtherThread(ic.MergeConflictResolver):
        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            reader = threading.Thread(
                target=lambda: coords.extend(c.coords for c in conflict.collisions)
            )
            reader.start()
            reader.join(timeout=30)
            assert not reader.is_alive()
            return ic.ChunksResolution.TakeSource

    run_with_timeout(lambda: repo.merge("dev", into="main", solver=OtherThread()))
    assert coords == [(0,), (1,), (2,), (3,)]
    assert chunk_values(repo) == [10, 11, 12, 13]


def test_collisions_dropped_part_way(repo: ic.Repository) -> None:
    diverge_chunks(repo)

    class DropsThem(ic.MergeConflictResolver):
        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            collisions = conflict.collisions
            assert next(collisions).coords == (0,)
            del collisions, conflict
            gc.collect()
            return ic.ChunksResolution.TakeTarget

    run_with_timeout(lambda: repo.merge("dev", into="main", solver=DropsThem()))
    assert chunk_values(repo) == [20, 21, 22, 23]


class Boom(Exception):
    pass


@MODES
def test_resolver_exception(repo: ic.Repository, mode: str) -> None:
    main_tip = diverge_attrs(repo)

    class Raises(ic.MergeConflictResolver):
        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            raise Boom("the resolver gave up")

    with pytest.raises(ic.IcechunkError, match="Boom: the resolver gave up") as excinfo:
        merge_dev(repo, mode, solver=Raises())
    assert excinfo.value.kind == ic.ErrorKind.MERGE_RESOLVER_FAILED
    # the traceback shows where the resolver failed
    assert "Traceback (most recent call last)" in excinfo.value.message
    assert 'raise Boom("the resolver gave up")' in excinfo.value.message
    assert repo.lookup_branch("main") == main_tip


def test_resolver_exception_per_chunk(repo: ic.Repository) -> None:
    main_tip = diverge_chunks(repo)

    class Raises(ic.MergeConflictResolver):
        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            return ic.ChunksResolution.PerChunk

        def resolve_chunk(
            self,
            ctx: ic.SolverContext,
            array: ic.ArrayRef,
            collision: ic.ChunkCollision,
        ) -> ic.ChunkResolution:
            raise Boom(f"chunk {collision.coords}")

    with pytest.raises(ic.IcechunkError, match=r"Boom: chunk \(0,\)"):
        repo.merge("dev", into="main", solver=Raises())
    assert repo.lookup_branch("main") == main_tip


def test_resolver_answer_of_the_wrong_type(repo: ic.Repository) -> None:
    main_tip = diverge_attrs(repo)

    class Wrong(ic.MergeConflictResolver):
        def resolve_node(
            self, ctx: ic.SolverContext, conflict: ic.NodeConflict
        ) -> ic.NodeResolution:
            return ic.ChunkResolution.TakeSource  # type: ignore[return-value]

    with pytest.raises(ic.IcechunkError, match="NodeResolution") as excinfo:
        repo.merge("dev", into="main", solver=Wrong())
    assert excinfo.value.kind == ic.ErrorKind.MERGE_RESOLVER_FAILED
    assert repo.lookup_branch("main") == main_tip


def test_unoverridden_methods_are_not_called(
    repo: ic.Repository, monkeypatch: pytest.MonkeyPatch
) -> None:
    main_tip = diverge_attrs(repo)
    with pytest.raises(ic.MergeFailedError) as strict:
        repo.merge("dev", into="main")

    def never(*args: object) -> None:
        raise AssertionError("a method the resolver doesn't override was called")

    for method in ("resolve_node", "resolve_metadata", "resolve_chunk"):
        monkeypatch.setattr(ic.MergeConflictResolver, method, never)
    calls = 0

    class ChunksOnly(ic.MergeConflictResolver):
        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            nonlocal calls
            calls += 1
            return ic.ChunksResolution.TakeSource

    for solver in (ChunksOnly(), ic.MergeConflictResolver()):
        with pytest.raises(ic.MergeFailedError) as excinfo:
            repo.merge("dev", into="main", solver=solver)
        assert excinfo.value.conflicts == strict.value.conflicts
    assert calls == 0
    assert repo.lookup_branch("main") == main_tip


def test_solver_must_be_a_merge_conflict_resolver(repo: ic.Repository) -> None:
    branch_off_main(repo)
    write(repo, "dev", set_chunk(0, 1), "dev 1")
    with pytest.raises(TypeError):
        repo.merge("dev", into="main", solver=ic.BasicConflictSolver())  # type: ignore[arg-type]


def test_basic_resolver_on_the_fast_path(repo: ic.Repository) -> None:
    branch_off_main(repo)
    tip = write(repo, "dev", set_chunk(0, 1), "dev 1")
    solver = ic.BasicMergeConflictResolver(
        merge_attributes=True, on_chunk_conflict=ic.Side.Source
    )

    merged = repo.merge("dev", into="main", solver=solver)

    assert merged is not None
    assert repo.lookup_snapshot(merged).merge_source == tip
    assert chunk_values(repo) == [1, 0, 0, 0]


def test_strict_merge_fails(repo: ic.Repository) -> None:
    branch_off_main(repo)
    dev_tip = write(repo, "dev", set_attrs(v=1), "dev 1")
    main_tip = write(repo, "main", set_attrs(v=2), "main 1")

    with pytest.raises(ic.MergeFailedError) as excinfo:
        repo.merge("dev", into="main")

    err = excinfo.value
    assert err.kind == ic.ErrorKind.MERGE_CONFLICTS_UNRESOLVED
    assert err.source_snapshot == dev_tip
    assert err.target_snapshot == main_tip
    assert err.conflicts == [
        ic.UnresolvedMergeConflict(
            path="/",
            cause=ic.Cause.MetadataChangedOnBoth,
            side=None,
            chunk_count=None,
            chunks=[],
        )
    ]
    assert "/ (Cause.MetadataChangedOnBoth)" in err.message
    assert repo.lookup_branch("main") == main_tip
    assert pickle.loads(pickle.dumps(err)).conflicts == err.conflicts


def delete_array(root: zarr.Group) -> None:
    del root["a"]


def test_deleted_vs_changed_names_the_deleting_side(repo: ic.Repository) -> None:
    branch_off_main(repo)
    write(repo, "dev", delete_array, "dev deletes a")
    main_tip = write(repo, "main", set_chunk(0, 1), "main writes a")

    with pytest.raises(ic.MergeFailedError) as excinfo:
        asyncio.run(repo.merge_async("dev", into="main"))

    [conflict] = excinfo.value.conflicts
    assert conflict.path == "/a"
    assert conflict.cause == ic.Cause.DeletedVsChanged
    assert conflict.side == ic.Side.Source
    assert repo.lookup_branch("main") == main_tip


def test_basic_resolver_merges_attributes(repo: ic.Repository) -> None:
    branch_off_main(repo)
    write(repo, "dev", set_attrs(source=1), "dev attrs")
    write(repo, "main", set_attrs(target=2), "main attrs")
    merged = repo.merge(
        "dev", into="main", solver=ic.BasicMergeConflictResolver(merge_attributes=True)
    )
    assert merged is not None
    assert dict(read_root(repo).attrs) == {"v": 0, "source": 1, "target": 2}


def test_basic_resolver_chunk_conflict(repo: ic.Repository) -> None:
    branch_off_main(repo)
    write(repo, "dev", set_chunk(0, 10), "dev chunk")
    write(repo, "main", set_chunk(0, 20), "main chunk")
    with pytest.raises(ic.MergeFailedError) as excinfo:
        repo.merge("dev", into="main")
    [conflict] = excinfo.value.conflicts
    assert conflict.path == "/a"
    assert conflict.cause == ic.Cause.SameChunks
    assert conflict.chunk_count == 1
    assert conflict.chunks == [(0,)]
    merged = repo.merge(
        "dev",
        into="main",
        solver=ic.BasicMergeConflictResolver(on_chunk_conflict=ic.Side.Source),
    )
    assert merged is not None
    assert chunk_values(repo) == [10, 0, 0, 0]


def test_ancestry_graph_draws_merge_edges(repo: ic.Repository) -> None:
    branch_off_main(repo)
    write(repo, "dev", set_chunk(0, 1), "dev 1")
    write(repo, "main", set_attrs(w=1), "main 1")
    assert repo.merge("dev", into="main") is not None
    assert "⇠" in str(repo.ancestry_graph(plain=True))
    assert "stroke-dasharray" in repo.ancestry_graph()._repr_svg_()


def test_merge_async(repo: ic.Repository) -> None:
    branch_off_main(repo)
    tip = write(repo, "dev", set_chunk(2, 3), "dev 1")

    merged = asyncio.run(repo.merge_async("dev", into="main"))

    assert merged is not None
    assert repo.lookup_snapshot(merged).merge_source == tip
    assert chunk_values(repo) == [0, 0, 3, 0]
    assert asyncio.run(repo.merge_async("dev", into="main")) is None


def test_merge_async_runs_the_resolver_beside_the_event_loop(
    repo: ic.Repository,
) -> None:
    diverge_attrs(repo)
    called, loop_ran = threading.Event(), threading.Event()

    class WaitsForTheLoop(ic.MergeConflictResolver):
        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            called.set()
            assert loop_ran.wait(timeout=30)
            return ic.MetadataResolution.TakeSource

    async def run_the_loop() -> None:
        while not called.is_set():
            await asyncio.sleep(0.001)
        loop_ran.set()

    async def main() -> str | None:
        merged, _ = await asyncio.gather(
            repo.merge_async("dev", into="main", solver=WaitsForTheLoop()),
            run_the_loop(),
        )
        return merged

    assert asyncio.run(main()) is not None
    assert dict(read_root(repo).attrs) == {"v": 1}


def test_merge_needs_spec_version_3() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=2)
    session = repo.writable_session("main")
    zarr.group(store=session.store).attrs["v"] = 0
    session.commit("init")
    repo.create_branch("dev", repo.lookup_branch("main"))

    with pytest.raises(ic.IcechunkError, match="spec version 2"):
        repo.merge("dev", into="main")
    # the refusal comes before the source is looked up
    with pytest.raises(
        ic.FormatError, match="needs a spec version 3 repository"
    ) as excinfo:
        repo.merge("nope", into="main")
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION


def test_merge_on_local_filesystem_storage(tmp_path: Path) -> None:
    repo = make_repo(ic.local_filesystem_storage(str(tmp_path)))
    branch_off_main(repo)
    tip = write(repo, "dev", set_chunk(1, 7), "dev 1")

    merged = repo.merge("dev", into="main")

    assert merged is not None
    reopened = ic.Repository.open(ic.local_filesystem_storage(str(tmp_path)))
    assert reopened.lookup_branch("main") == merged
    assert reopened.lookup_snapshot(merged).merge_source == tip
    assert chunk_values(reopened) == [0, 7, 0, 0]


def test_resolution_values() -> None:
    assert ic.MetadataResolution.TakeTarget == ic.MetadataResolution.TakeTarget
    assert ic.MetadataResolution.TakeTarget != ic.MetadataResolution.TakeSource
    assert ic.MetadataResolution.Fail.document is None
    doc = {"zarr_format": 3, "node_type": "group", "attributes": {"a": 1}}
    replaced = ic.MetadataResolution.replace(doc)
    assert replaced.document == doc
    assert replaced == ic.MetadataResolution.replace(dict(doc))
    assert replaced != ic.MetadataResolution.Fail
    # a copy is kept
    doc["node_type"] = "array"
    assert replaced.document is not None
    assert replaced.document["node_type"] == "group"
    # other types defer to their own comparison
    assert ic.MetadataResolution.Fail.__eq__("Fail") is NotImplemented
    assert ic.MetadataResolution.Fail != "Fail"  # type: ignore[comparison-overlap]


def test_resolver_defaults() -> None:
    resolver = ic.MergeConflictResolver()
    ctx = ic.SolverContext(base=None, target=None, source=None)  # type: ignore[arg-type]
    node = ic.NodeConflict(
        path="/a",
        cause=ic.Cause.DeletedVsChanged,
        side=ic.Side.Source,
        base="array",
        target="array",
        source=None,
    )
    metadata = ic.MetadataConflict(
        path="/a",
        cause=ic.Cause.MetadataChangedOnBoth,
        side=None,
        base={},
        target={},
        source={},
    )
    collision = ic.ChunkCollision(coords=(0,), base=None, target=None, source=None)
    chunks = ic.ChunksConflict(path="/a", collisions=iter([collision]))
    array = ic.ArrayRef(path="/a", node_id="node")
    assert resolver.resolve_node(ctx, node) == ic.NodeResolution.Inspect
    assert resolver.resolve_metadata(ctx, metadata) == ic.MetadataResolution.Fail
    assert resolver.resolve_chunks(ctx, chunks) == ic.ChunksResolution.Fail
    assert resolver.resolve_chunk(ctx, array, collision) == ic.ChunkResolution.Fail

    basic = ic.BasicMergeConflictResolver()
    assert basic.merge_attributes is False
    assert basic.on_chunk_conflict is None
    assert isinstance(basic, ic.MergeConflictResolver)


def test_merge_failed_error_pickles() -> None:
    conflicts = [
        ic.UnresolvedMergeConflict(
            path="/a",
            cause=ic.Cause.SameChunks,
            side=None,
            chunk_count=2,
            chunks=[(0,), (3,)],
        ),
        ic.UnresolvedMergeConflict(
            path="/b",
            cause=ic.Cause.DeletedVsChanged,
            side=ic.Side.Target,
            chunk_count=None,
            chunks=[],
        ),
    ]
    err = ic.MergeFailedError("SOURCE", "TARGET", conflicts)
    assert isinstance(err, ic.IcechunkError)
    assert err.kind == ic.ErrorKind.MERGE_CONFLICTS_UNRESOLVED
    assert "2 conflict(s)" in err.message

    unpickled = pickle.loads(pickle.dumps(err))
    assert type(unpickled) is ic.MergeFailedError
    assert unpickled.source_snapshot == "SOURCE"
    assert unpickled.target_snapshot == "TARGET"
    assert unpickled.conflicts == conflicts
    assert unpickled.message == err.message
    assert unpickled.kind == err.kind


def test_merge_attempts_exhausted_is_a_conflict_error() -> None:
    err = ic.ConflictError(
        None,
        None,
        "the target branch moved during each of the 10 merge attempt(s)",
        ic.ErrorKind.MERGE_ATTEMPTS_EXHAUSTED,
    )
    assert isinstance(err, ic.IcechunkError)
    assert err.kind == "merge-attempts-exhausted"
    unpickled = pickle.loads(pickle.dumps(err))
    assert type(unpickled) is ic.ConflictError
    assert unpickled.kind == err.kind


# ---- review 1, F13: chunk refs in collisions tell different chunks apart ----


def collisions_of(repo: ic.Repository) -> list[ic.ChunkCollision]:
    """The chunk collisions of merging `dev` into `main`; the merge fails."""
    seen: list[ic.ChunkCollision] = []

    class Drain(ic.MergeConflictResolver):
        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            seen.extend(conflict.collisions)
            return ic.ChunksResolution.Fail

    with pytest.raises(ic.MergeFailedError):
        repo.merge("dev", into="main", solver=Drain())
    return seen


def test_inline_collision_refs_carry_the_bytes(repo: ic.Repository) -> None:
    branch_off_main(repo)
    write(repo, "dev", set_chunk(1, 1), "dev")
    write(repo, "main", set_chunk(1, 2), "main")
    [c] = collisions_of(repo)
    assert c.target is not None and c.source is not None
    assert c.target["kind"] == c.source["kind"] == "inline"
    assert c.target["length"] == c.source["length"]
    assert isinstance(c.target["data"], bytes)
    assert len(c.target["data"]) == c.target["length"]
    assert c.target != c.source


def test_virtual_collision_refs_carry_the_checksum() -> None:
    repo = ic.Repository.create(
        ic.in_memory_storage(),
        spec_version=3,
        config=ic.RepositoryConfig(
            virtual_chunk_containers={
                "s3://example/": ic.VirtualChunkContainer(
                    "s3://example/", ic.s3_store(region="us-east-1")
                )
            }
        ),
    )
    session = repo.writable_session("main")
    zarr.create_array(
        session.store, name="a", shape=(4,), chunks=(1,), dtype="f8", fill_value=0
    )
    session.commit("init")
    branch_off_main(repo)
    checksums: list[dict[str, Any]] = [
        {"etag_checksum": "one"},
        {"last_updated_at_checksum": datetime.datetime(2026, 1, 2, tzinfo=datetime.UTC)},
    ]
    for branch, checksum in zip(["dev", "main"], checksums, strict=True):
        session = repo.writable_session(branch)
        session.store.set_virtual_refs(
            "a",
            [
                ic.VirtualChunkSpec(
                    index=[1],
                    location="s3://example/f.nc",
                    offset=5,
                    length=8,
                    **checksum,
                )
            ],
            validate_containers=False,
        )
        session.commit(branch)
    [c] = collisions_of(repo)
    assert c.source == {
        "kind": "virtual",
        "url": "s3://example/f.nc",
        "offset": 5,
        "length": 8,
        "etag_checksum": "one",
    }
    assert c.target == {
        "kind": "virtual",
        "url": "s3://example/f.nc",
        "offset": 5,
        "length": 8,
        "last_updated_at_checksum": datetime.datetime(2026, 1, 2, tzinfo=datetime.UTC),
    }


# Review 1, F6: a metadata answer doesn't decide chunks


def test_metadata_answer_doesnt_decide_chunks_of_arrays_created_on_both(
    repo: ic.Repository,
) -> None:
    branch_off_main(repo)

    def create_n(v: int) -> Callable[[zarr.Group], None]:
        def change(root: zarr.Group) -> None:
            array = root.create_array(
                "n", shape=(4,), chunks=(1,), dtype="i4", fill_value=0
            )
            array.attrs["v"] = v
            array[v] = v

        return change

    write(repo, "dev", create_n(1), "dev creates n")
    main_tip = write(repo, "main", create_n(2), "main creates n")
    calls: list[str] = []

    class MetadataFromSourceChunksFromTarget(ic.MergeConflictResolver):
        def resolve_node(
            self, ctx: ic.SolverContext, conflict: ic.NodeConflict
        ) -> ic.NodeResolution:
            calls.append("node")
            return ic.NodeResolution.Inspect

        def resolve_metadata(
            self, ctx: ic.SolverContext, conflict: ic.MetadataConflict
        ) -> ic.MetadataResolution:
            calls.append("metadata")
            return ic.MetadataResolution.TakeSource

        def resolve_chunks(
            self, ctx: ic.SolverContext, conflict: ic.ChunksConflict
        ) -> ic.ChunksResolution:
            calls.append("chunks")
            return ic.ChunksResolution.TakeTarget

    with pytest.raises(ic.MergeFailedError) as excinfo:
        repo.merge("dev", into="main", solver=MetadataFromSourceChunksFromTarget())
    assert excinfo.value.conflicts == [
        ic.UnresolvedMergeConflict(
            path="/n",
            cause=ic.Cause.CreatedOnBoth,
            side=None,
            chunk_count=None,
            chunks=[],
        )
    ]
    assert calls == ["node"]
    assert repo.lookup_branch("main") == main_tip


# Review 1, test coverage: subtree-scoped conflicts resolved at the node layer


def nodes(repo: ic.Repository, branch: str) -> dict[str, Any]:
    """Every node under the root: a group's attributes, an array's values."""
    out: dict[str, Any] = {}
    for name, node in read_root(repo, branch).members(max_depth=None):
        if isinstance(node, zarr.Array):
            out[name] = np.asarray(node[:]).tolist()
        else:
            out[name] = dict(node.attrs)
    return out


def new_array(parent: zarr.Group, name: str, value: int) -> None:
    array = parent.create_array(name, shape=(2,), chunks=(1,), dtype="i4", fill_value=0)
    array[:] = value


def group_deleted_vs_changed_under_it(repo: ic.Repository) -> None:
    """dev deletes group `g`; main writes a chunk of `g/x`."""
    write(repo, "main", lambda root: new_array(root.create_group("g"), "x", 1), "g")
    branch_off_main(repo)

    def delete_g(root: zarr.Group) -> None:
        del root["g"]

    def write_x(root: zarr.Group) -> None:
        x = root["g/x"]
        assert isinstance(x, zarr.Array)
        x[0] = 5

    write(repo, "dev", delete_g, "dev deletes g")
    write(repo, "main", write_x, "main writes g/x")


def group_vs_array(repo: ic.Repository) -> None:
    """dev creates group `n` with array `n/c`; main creates array `n`."""
    branch_off_main(repo)
    write(repo, "dev", lambda root: new_array(root.create_group("n"), "c", 2), "dev")
    write(repo, "main", lambda root: new_array(root, "n", 3), "main")


@pytest.mark.parametrize("side", [ic.Side.Source, ic.Side.Target])
@pytest.mark.parametrize(
    ("scenario", "path", "cause", "conflict_side"),
    [
        (
            group_deleted_vs_changed_under_it,
            "/g",
            ic.Cause.DeletedVsChanged,
            ic.Side.Source,
        ),
        (group_vs_array, "/n", ic.Cause.CreatedOnBoth, None),
    ],
)
def test_subtree_conflict_resolved_at_the_node_layer(
    side: ic.Side,
    scenario: Callable[[ic.Repository], None],
    path: str,
    cause: ic.Cause,
    conflict_side: ic.Side | None,
) -> None:
    repo = make_repo()
    scenario(repo)
    with pytest.raises(ic.MergeFailedError) as excinfo:
        repo.merge("dev", into="main")
    [conflict] = excinfo.value.conflicts
    assert (conflict.path, conflict.cause, conflict.side) == (path, cause, conflict_side)

    want = nodes(repo, "dev" if side == ic.Side.Source else "main")
    seen: list[ic.NodeConflict] = []

    class TakeSide(ic.MergeConflictResolver):
        def resolve_node(
            self, ctx: ic.SolverContext, conflict: ic.NodeConflict
        ) -> ic.NodeResolution:
            seen.append(conflict)
            if side == ic.Side.Source:
                return ic.NodeResolution.TakeSource
            return ic.NodeResolution.TakeTarget

    assert repo.merge("dev", into="main", solver=TakeSide()) is not None
    assert [(c.path, c.cause, c.side) for c in seen] == [(path, cause, conflict_side)]
    assert nodes(repo, "main") == want


# ---- moves (design doc 022) ----


def with_group_g(repo: ic.Repository) -> None:
    """Adds group `g` with array `g/x` to `main`, then branches `dev` off it."""
    write(repo, "main", lambda root: new_array(root.create_group("g"), "x", 1), "g")
    branch_off_main(repo)


def move_on(repo: ic.Repository, branch: str, source: str, dest: str) -> str:
    session = repo.rearrange_session(branch)
    session.move(source, dest)
    return session.commit(f"move {source} to {dest}")


def write_g_x(root: zarr.Group) -> None:
    x = root["g/x"]
    assert isinstance(x, zarr.Array)
    x[0] = 5


def test_merge_move(repo: ic.Repository) -> None:
    with_group_g(repo)
    move_on(repo, "dev", "/g", "/b")
    main_tip = write(repo, "main", set_attrs(v=1), "main attrs")

    merged = repo.merge("dev", into="main")

    assert merged is not None
    assert repo.lookup_branch("main") == merged
    assert nodes(repo, "main") == {"a": [0, 0, 0, 0], "b": {}, "b/x": [1, 1]}
    assert dict(read_root(repo).attrs) == {"v": 1}
    diff = repo.diff(from_snapshot_id=main_tip, to_snapshot_id=merged)
    assert diff.moved_nodes == [("/g", "/b")]


def test_merge_move_conflict(repo: ic.Repository) -> None:
    with_group_g(repo)
    move_on(repo, "dev", "/g", "/b")
    main_tip = write(repo, "main", write_g_x, "main writes g/x")

    with pytest.raises(ic.MergeFailedError) as excinfo:
        repo.merge("dev", into="main")

    err = excinfo.value
    [conflict] = err.conflicts
    assert conflict.path == "/g"
    assert conflict.cause == ic.Cause.MovedVsChanged
    assert conflict.side == ic.Side.Source
    assert conflict.source_moved_to == "/b"
    assert conflict.target_moved_to is None
    assert "/g (Cause.MovedVsChanged: moved to /b by the source)" in err.message
    assert "source_moved_to='/b'" in repr(conflict)
    assert repo.lookup_branch("main") == main_tip
    assert pickle.loads(pickle.dumps(err)).conflicts == err.conflicts


def test_merge_moved_on_both(repo: ic.Repository) -> None:
    with_group_g(repo)
    move_on(repo, "dev", "/g", "/b")
    move_on(repo, "main", "/g", "/c")

    with pytest.raises(ic.MergeFailedError) as excinfo:
        repo.merge("dev", into="main")

    err = excinfo.value
    assert err.conflicts == [
        ic.UnresolvedMergeConflict(
            path="/g",
            cause=ic.Cause.MovedOnBoth,
            side=None,
            chunk_count=None,
            chunks=[],
            target_moved_to="/c",
            source_moved_to="/b",
        )
    ]
    assert (
        "/g (Cause.MovedOnBoth: moved to /c by the target and to /b by the source)"
        in err.message
    )
    assert pickle.loads(pickle.dumps(err)).conflicts == err.conflicts
