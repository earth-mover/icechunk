import pickle
import shutil
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pytest

import zarr
from icechunk import (
    ErrorKind,
    FilesystemStorage,
    FormatError,
    IcechunkError,
    ReadOnlyError,
    RepoAvailability,
    Repository,
    RepoStatus,
    Storage,
    filesystem_storage,
    in_memory_storage,
    local_filesystem_storage,
    upgrade_icechunk_repository,
)

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="FilesystemStorage is Unix-only"
)


def commit_one_array(repo: Repository) -> None:
    session = repo.writable_session("main")
    group = zarr.group(session.store)
    array = group.create_array("arr", shape=(4,), chunks=(2,), dtype="i4")
    array[:] = np.arange(4)
    session.commit("one array")


def overwrite_array(repo: Repository, value: int) -> None:
    session = repo.writable_session("main")
    array = zarr.open_array(session.store, path="arr", mode="a")
    array[:] = value
    session.commit(f"write {value}")


def read_array(repo: Repository) -> np.ndarray:
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    array = group["arr"]
    assert isinstance(array, zarr.Array)
    return np.asarray(array[:])


def run_concurrent_writers(path: Path, n: int) -> None:
    """`n` threads, each with its own `Repository`, start together and commit
    to a branch of their own."""
    start = threading.Barrier(n, timeout=60)

    def write(i: int) -> None:
        repo = Repository.open(filesystem_storage(str(path)))
        start.wait()
        branch = f"writer-{i}"
        repo.create_branch(branch, repo.lookup_branch("main"))
        session = repo.writable_session(branch)
        array = zarr.create_array(
            session.store, name=branch, shape=(2,), chunks=(1,), dtype="i4"
        )
        array[:] = i
        session.commit(f"writer {i}")

    with ThreadPoolExecutor(max_workers=n) as pool:
        list(pool.map(write, range(n)))


def test_create_commit_reopen(tmp_path: Path) -> None:
    repo = Repository.create(filesystem_storage(str(tmp_path)))
    commit_one_array(repo)

    reopened = Repository.open(filesystem_storage(str(tmp_path)))
    np.testing.assert_array_equal(read_array(reopened), np.arange(4))


def test_settings(tmp_path: Path) -> None:
    storage = Storage.new_filesystem(str(tmp_path), fsync=False)
    assert isinstance(storage, FilesystemStorage)
    repo = Repository.create(storage)
    commit_one_array(repo)
    np.testing.assert_array_equal(read_array(repo), np.arange(4))


def test_returns_filesystem_storage(tmp_path: Path) -> None:
    storage = filesystem_storage(str(tmp_path))
    assert isinstance(storage, FilesystemStorage)
    assert isinstance(storage, Storage)


def test_repr(tmp_path: Path) -> None:
    text = repr(filesystem_storage(str(tmp_path)))
    assert "type: filesystem" in text
    assert str(tmp_path) in text


@pytest.mark.parametrize("spec_version", [1, 2])
def test_refuses_to_create_spec_version_below_3(
    tmp_path: Path, spec_version: int
) -> None:
    storage = filesystem_storage(str(tmp_path))
    with pytest.raises(FormatError, match="local_filesystem_storage") as exc_info:
        Repository.create(storage, spec_version=spec_version)
    assert exc_info.value.kind == ErrorKind.SPEC_VERSION_BELOW_STORAGE_MINIMUM
    assert f"this repository is spec version {spec_version}" in str(exc_info.value)
    assert not Repository.exists(storage)


def test_filesystem_storage_refuses_spec_version_2(tmp_path: Path) -> None:
    Repository.create(local_filesystem_storage(str(tmp_path)), spec_version=2)
    with pytest.raises(IcechunkError, match="spec version 3 or later") as exc_info:
        Repository.open(filesystem_storage(str(tmp_path)))
    assert isinstance(exc_info.value, FormatError)
    assert exc_info.value.kind == ErrorKind.SPEC_VERSION_BELOW_STORAGE_MINIMUM


def test_upgrade_with_local_then_open_with_filesystem(tmp_path: Path) -> None:
    repo = Repository.create(local_filesystem_storage(str(tmp_path)), spec_version=2)
    commit_one_array(repo)
    upgrade_icechunk_repository(repo, dry_run=False, no_other_writers=True)

    reopened = Repository.open(filesystem_storage(str(tmp_path)))
    assert next(reopened.ancestry(branch="main")).message == "one array"
    np.testing.assert_array_equal(read_array(reopened), np.arange(4))


def test_concurrent_commits_all_land(tmp_path: Path) -> None:
    Repository.create(filesystem_storage(str(tmp_path)))
    n = 8
    run_concurrent_writers(tmp_path, n=n)

    repo = Repository.open(filesystem_storage(str(tmp_path)))
    assert repo.list_branches() == {f"writer-{i}" for i in range(n)} | {"main"}
    initial = [s.message for s in repo.ancestry(branch="main")]
    assert initial == ["Repository initialized"]
    for i in range(n):
        history = [s.message for s in repo.ancestry(branch=f"writer-{i}")]
        assert history == [f"writer {i}", *initial]


@pytest.mark.parametrize("created_with", ["filesystem", "local_filesystem"])
def test_both_backends_open_spec_version_3(tmp_path: Path, created_with: str) -> None:
    storages = {
        "filesystem": filesystem_storage,
        "local_filesystem": local_filesystem_storage,
    }
    commit_one_array(Repository.create(storages[created_with](str(tmp_path))))
    for make_storage in storages.values():
        repo = Repository.open(make_storage(str(tmp_path)))
        np.testing.assert_array_equal(read_array(repo), np.arange(4))


def set_status(repo: Repository, availability: RepoAvailability) -> None:
    repo.set_status(RepoStatus(availability))


def test_a_consistent_copy(tmp_path: Path) -> None:
    """`ReadOnly`, copy the directory, check the copy, then `Online` again."""
    root = tmp_path / "repo-root"
    repo = Repository.create(filesystem_storage(str(root)))
    commit_one_array(repo)
    set_status(repo, RepoAvailability.read_only)
    with pytest.raises(ReadOnlyError) as exc_info:
        repo.writable_session("main")
    assert exc_info.value.kind == ErrorKind.READ_ONLY_REPOSITORY

    copy = tmp_path / "copy"
    shutil.copytree(root, copy)
    copied = Repository.open(filesystem_storage(str(copy)))
    assert copied.get_status().availability == RepoAvailability.read_only
    np.testing.assert_array_equal(read_array(copied), np.arange(4))

    set_status(repo, RepoAvailability.online)
    repo.create_branch("dev", repo.lookup_branch("main"))
    set_status(copied, RepoAvailability.online)
    overwrite_array(copied, 7)
    np.testing.assert_array_equal(read_array(copied), np.full(4, 7))
    np.testing.assert_array_equal(read_array(repo), np.arange(4))
    assert "dev" not in copied.list_branches()


def test_garbage_collect(tmp_path: Path) -> None:
    repo = Repository.create(filesystem_storage(str(tmp_path)))
    commit_one_array(repo)
    overwrite_array(repo, 7)
    summary = repo.garbage_collect(datetime.now(UTC))
    assert summary.storage_leftovers_deleted == 0
    np.testing.assert_array_equal(read_array(repo), np.full(4, 7))


def test_gc_in_memory_has_no_leftovers() -> None:
    repo = Repository.create(in_memory_storage())
    commit_one_array(repo)
    summary = repo.garbage_collect(datetime.now(UTC))
    assert summary.storage_leftovers_deleted == 0


def test_pickle_repository(tmp_path: Path) -> None:
    repo = Repository.create(filesystem_storage(str(tmp_path)))
    commit_one_array(repo)

    roundtripped = pickle.loads(pickle.dumps(repo))
    assert roundtripped.list_branches() == repo.list_branches()
    np.testing.assert_array_equal(read_array(roundtripped), np.arange(4))
