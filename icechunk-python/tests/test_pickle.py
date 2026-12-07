import datetime
import pickle
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import zarr
from icechunk import (
    BasicConflictSolver,
    CleanupProgress,
    Conflict,
    ConflictDetector,
    ConflictError,
    ConflictType,
    IcechunkError,
    NativeChunkSpec,
    RebaseFailedError,
    Repository,
    RepositoryConfig,
    S3StaticCredentials,
    UpgradeProgress,
    VersionSelection,
    VirtualChunkSpec,
    _icechunk_python,
    delete_icechunk_2_files,
    in_memory_storage,
    s3_storage,
    upgrade_icechunk_repository,
)
from tests.conftest import Permission, fs_storage


def create_local_repo(backend: str, path: str, spec_version: int | None) -> Repository:
    repo = Repository.create(
        storage=fs_storage(backend, path, spec_version), spec_version=spec_version
    )
    repo.set_default_commit_metadata({"author": "test"})
    return repo


@pytest.fixture(scope="function")
def tmp_repo(tmpdir: Path, any_spec_version: int | None, fs_backend: str) -> Repository:
    store_path = f"{tmpdir}"
    repo = create_local_repo(
        fs_backend,
        store_path,
        spec_version=any_spec_version,
    )
    return repo


def test_pickle_repository(tmpdir: Path, tmp_repo: Repository, fs_backend: str) -> None:
    pickled = pickle.dumps(tmp_repo)
    roundtripped = pickle.loads(pickled)
    assert tmp_repo.list_branches() == roundtripped.list_branches()
    assert tmp_repo.default_commit_metadata() == roundtripped.default_commit_metadata()
    assert tmp_repo.default_commit_metadata() == {"author": "test"}

    storage = tmp_repo.storage
    storage_type = {"local_filesystem": "local filesystem", "filesystem": "filesystem"}[
        fs_backend
    ]
    assert repr(storage) == f"<icechunk.Storage>\ntype: {storage_type}\npath: {tmpdir}\n"


def test_pickle_read_only(tmp_repo: Repository) -> None:
    tmp_session = tmp_repo.writable_session(branch="main")
    tmp_store = tmp_session.store

    assert tmp_store._read_only is False
    assert tmp_session.read_only is False

    with pytest.raises(ValueError):
        pickle.loads(pickle.dumps(tmp_store))

    roundtripped = pickle.loads(pickle.dumps(tmp_session.fork().store))
    assert roundtripped._read_only is False

    roundtripped = pickle.loads(pickle.dumps(tmp_session.fork()))
    assert roundtripped.store._read_only is False

    with pytest.raises(ValueError):
        pickle.loads(pickle.dumps(tmp_session))
    # assert roundtripped.store._read_only is False


def get_credentials() -> S3StaticCredentials:
    return S3StaticCredentials(*Permission.MODIFY.keys())


def test_pickle(any_spec_version: int | None) -> None:
    # we test with refreshable credentials because that gave us problems in the past

    def mk_repo() -> tuple[str, Repository]:
        prefix = "test-repo__" + str(time.time())
        repo = Repository.create(
            storage=s3_storage(
                endpoint_url="http://localhost:4200",
                allow_http=True,
                force_path_style=True,
                region="us-east-1",
                bucket="testbucket",
                prefix=prefix,
                get_credentials=get_credentials,
            ),
            config=RepositoryConfig(inline_chunk_threshold_bytes=0),
            spec_version=any_spec_version,
        )
        return (prefix, repo)

    (_, tmp_repo) = mk_repo()
    tmp_session = tmp_repo.writable_session(branch="main")
    tmp_store = tmp_session.store

    root = zarr.group(store=tmp_store)
    array = root.ones(name="ones", shape=(10, 10), chunks=(5, 5), dtype="float32")
    array[:] = 20
    tmp_session.commit("firsttt")

    pickled_store = pickle.dumps(tmp_store)
    store_loaded = pickle.loads(pickled_store)

    root_loaded = zarr.open_group(store_loaded, mode="r")
    array_loaded = root_loaded["ones"]

    assert type(array_loaded) is zarr.Array
    # pickled stores dont point to the same session instance, so they are not equal
    assert array_loaded != array
    assert array_loaded[0, 5] == 20

    pickled_session = pickle.dumps(tmp_session)
    session_loaded = pickle.loads(pickled_session)
    assert tmp_session.snapshot_id == session_loaded.snapshot_id
    assert tmp_session.branch == session_loaded.branch


def test_pickle_error() -> None:
    error = IcechunkError("test")
    pickled = pickle.dumps(error)
    roundtripped = pickle.loads(pickled)
    assert error.message == roundtripped.message


def test_pickle_conflict_types() -> None:
    """Test that Conflict types can be constructed and pickled correctly."""
    # Test Conflict with conflicted_chunks
    conflict = Conflict(
        ConflictType.ChunkDoubleUpdate,
        "/some/array",
        [[0, 0], [1, 1]],
    )
    assert conflict.conflict_type == ConflictType.ChunkDoubleUpdate
    assert conflict.path == "/some/array"
    assert conflict.conflicted_chunks == [[0, 0], [1, 1]]

    # Test pickle roundtrip
    roundtripped = pickle.loads(pickle.dumps(conflict))
    assert roundtripped.conflict_type == conflict.conflict_type
    assert roundtripped.path == conflict.path
    assert roundtripped.conflicted_chunks == conflict.conflicted_chunks

    # Test Conflict without conflicted_chunks
    conflict_no_chunks = Conflict(
        ConflictType.ZarrMetadataDoubleUpdate,
        "/another/array",
    )
    assert conflict_no_chunks.conflicted_chunks is None

    roundtripped_no_chunks = pickle.loads(pickle.dumps(conflict_no_chunks))
    assert roundtripped_no_chunks.conflict_type == conflict_no_chunks.conflict_type
    assert roundtripped_no_chunks.path == conflict_no_chunks.path
    assert roundtripped_no_chunks.conflicted_chunks is None

    # Test RebaseFailedError construction and pickle
    error = RebaseFailedError("snapshot_123", [conflict, conflict_no_chunks])
    assert error.snapshot == "snapshot_123"
    assert len(error.conflicts) == 2
    assert error.conflicts[0].path == "/some/array"
    assert error.conflicts[1].path == "/another/array"

    roundtripped_error = pickle.loads(pickle.dumps(error))
    assert roundtripped_error.snapshot == error.snapshot
    assert len(roundtripped_error.conflicts) == len(error.conflicts)
    assert roundtripped_error.conflicts[0].path == error.conflicts[0].path

    # Test ConflictError construction and pickle
    conflict_error = ConflictError("expected_snap", "actual_snap")
    assert conflict_error.expected_parent == "expected_snap"
    assert conflict_error.actual_parent == "actual_snap"

    roundtripped_conflict_error = pickle.loads(pickle.dumps(conflict_error))
    assert roundtripped_conflict_error.expected_parent == conflict_error.expected_parent
    assert roundtripped_conflict_error.actual_parent == conflict_error.actual_parent


def pickle_samples() -> dict[str, tuple[Any, Callable[[Any], Any]]]:
    """One instance of every class pickled through `_from_pickle`, by class name,
    with what a round trip must keep."""
    repo = Repository.create(in_memory_storage(), spec_version=2)
    session = repo.writable_session("main")
    array = zarr.create_array(
        session.store, name="a", shape=(2,), chunks=(1,), dtype="i4", fill_value=0
    )
    array[:] = 1
    snapshot = session.commit("write")
    initial = list(repo.ancestry(snapshot_id=snapshot))[-1].id
    info = next(iter(repo.ancestry(snapshot_id=snapshot)))
    gc = repo.garbage_collect(datetime.datetime.now(datetime.UTC))
    spec = VirtualChunkSpec(
        index=[0], location="s3://bucket/key", offset=1, length=2, etag_checksum="e"
    )
    upgrade_progress: list[UpgradeProgress] = []
    upgraded = upgrade_icechunk_repository(
        Repository.create(in_memory_storage(), spec_version=2),
        dry_run=False,
        progress=upgrade_progress.append,
    )
    cleanup_progress: list[CleanupProgress] = []
    cleanup = delete_icechunk_2_files(
        upgraded, dry_run=True, progress=cleanup_progress.append
    )

    def same(x: Any) -> Any:
        return x

    return {
        "ConflictType": (ConflictType.ChunkDoubleUpdate, same),
        "Conflict": (
            Conflict(ConflictType.ChunkDoubleUpdate, "/a", [[0], [1]]),
            lambda c: (c.conflict_type, c.path, c.conflicted_chunks),
        ),
        "VersionSelection": (VersionSelection.UseTheirs, same),
        "BasicConflictSolver": (BasicConflictSolver(), type),
        "ConflictDetector": (ConflictDetector(), type),
        "VirtualChunkSpec": (
            spec,
            lambda s: (s.index, s.location, s.offset, s.length, s.etag_checksum),
        ),
        "NativeChunkSpec": (
            NativeChunkSpec(
                index=[0], writer=bytes(range(16)), seq=1, offset=2, length=3
            ),
            lambda s: (s.index, s.writer, s.seq, s.offset, s.length),
        ),
        "SnapshotInfo": (info, same),
        "ManifestFileInfo": (repo.list_manifest_files(snapshot)[0], same),
        "Diff": (repo.diff(from_snapshot_id=initial, to_snapshot_id=snapshot), same),
        "GCSummary": (gc, same),
        "UpgradeProgress": (upgrade_progress[-1], same),
        "CleanupProgress": (cleanup_progress[-1], same),
        "CleanupReport": (cleanup, same),
        "CleanupDirectory": (cleanup.directories[0], same),
    }


def test_every_picklable_class_has_a_sample() -> None:
    generated = {
        name
        for name, cls in vars(_icechunk_python).items()
        if isinstance(cls, type) and "_from_pickle" in vars(cls)
    }
    assert generated == set(pickle_samples())


@pytest.mark.parametrize("name", sorted(pickle_samples()))
def test_pickle_round_trip(name: str) -> None:
    obj, kept = pickle_samples()[name]
    assert type(obj).__module__ == "icechunk"
    roundtripped = pickle.loads(pickle.dumps(obj))
    assert type(roundtripped) is type(obj)
    assert kept(roundtripped) == kept(obj)
