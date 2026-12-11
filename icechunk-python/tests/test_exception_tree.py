"""Tests for the Icechunk exception tree.

Covers the class hierarchy, the classification of Rust errors into it, the
ErrorKind sync contract, and pickling (tblib compatibility).
"""

import asyncio
import pickle
import struct
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import zstandard

import icechunk as ic
import zarr
from icechunk._icechunk_python import _all_error_kinds
from tests.conftest import fs_storage


def test_tree_shape() -> None:
    # everything derives from IcechunkError
    for cls in (
        ic.ConflictError,
        ic.RebaseFailedError,
        ic.NotFoundError,
        ic.NodeNotFoundError,
        ic.SnapshotNotFoundError,
        ic.RefNotFoundError,
        ic.RepositoryNotFoundError,
        ic.AlreadyExistsError,
        ic.ReadOnlyError,
        ic.InvalidInputError,
        ic.SessionStateError,
        ic.StorageError,
        ic.FormatError,
        ic.InternalError,
    ):
        assert issubclass(cls, ic.IcechunkError)

    # a rebase failure is a kind of conflict
    assert issubclass(ic.RebaseFailedError, ic.ConflictError)

    # builtin compatibility contracts
    assert issubclass(ic.NotFoundError, KeyError)
    assert issubclass(ic.NodeNotFoundError, KeyError)
    assert issubclass(ic.SnapshotNotFoundError, ic.NotFoundError)
    assert issubclass(ic.RefNotFoundError, ic.NotFoundError)
    assert issubclass(ic.RepositoryNotFoundError, ic.NotFoundError)
    assert issubclass(ic.InvalidInputError, ValueError)


def test_error_kind_enum_in_sync_with_rust() -> None:
    rust_kinds = set(_all_error_kinds())
    python_kinds = {kind.value for kind in ic.ErrorKind}
    assert rust_kinds == python_kinds


@pytest.fixture
def repo(spec_version: int | None) -> ic.Repository:
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=spec_version)
    session = repo.writable_session("main")
    root = zarr.group(store=session.store)
    root.create_array("some-array", shape=(10, 10), chunks=(1, 1), dtype="i4")
    session.commit("commit 1")
    return repo


@pytest.fixture
def conflicted_session(repo: ic.Repository) -> ic.Session:
    """A session whose commit will conflict: main advanced after it forked."""
    session_a = repo.writable_session("main")
    session_b = repo.writable_session("main")
    zarr.group(store=session_a.store).attrs["who"] = "a"
    zarr.group(store=session_b.store).attrs["who"] = "b"
    session_a.commit("a")
    return session_b


def test_commit_conflict(conflicted_session: ic.Session) -> None:
    with pytest.raises(ic.IcechunkError) as excinfo:
        conflicted_session.commit("b")
    err = excinfo.value
    assert isinstance(err, ic.ConflictError)
    assert err.kind == ic.ErrorKind.COMMIT_CONFLICT
    assert err.expected_parent is not None
    assert err.actual_parent is not None


@pytest.mark.parametrize("spec_version", [2, 3])
def test_rebase_failed(repo: ic.Repository, conflicted_session: ic.Session) -> None:
    ic3 = repo.spec_version == ic.SpecVersion.v3
    solver = ic.MergeConflictResolver() if ic3 else ic.ConflictDetector()
    with pytest.raises(ic.ConflictError) as excinfo:
        conflicted_session.commit("b", rebase_with=solver)
    err = excinfo.value
    assert isinstance(err, ic.RebaseFailedError)
    assert err.kind == ic.ErrorKind.REBASE_FAILED
    assert err.snapshot
    assert len(err.conflicts) > 0
    if ic3:
        assert isinstance(err.conflicts[0], ic.UnresolvedMergeConflict)


def test_branch_update_conflict(repo: ic.Repository) -> None:
    snapshot = repo.lookup_branch("main")
    with pytest.raises(ic.ConflictError) as excinfo:
        repo.reset_branch("main", snapshot, from_snapshot_id="1CECHNKREP0F1RSTCMT0")
    err = excinfo.value
    assert err.kind == ic.ErrorKind.BRANCH_UPDATE_CONFLICT
    assert "branch update conflict" in str(err)


@pytest.mark.parametrize("spec_version", [2, 3])
def test_node_not_found(repo: ic.Repository) -> None:
    session = repo.rearrange_session("main")
    with pytest.raises(KeyError) as excinfo:
        session.move("/definitely/not/here", "/elsewhere")
    err = excinfo.value
    assert isinstance(err, ic.NotFoundError)
    assert isinstance(err, ic.IcechunkError)
    assert err.kind in (
        ic.ErrorKind.NODE_NOT_FOUND,
        ic.ErrorKind.ANCESTOR_NODE_NOT_FOUND,
    )


def test_store_get_missing_key_still_returns_none(repo: ic.Repository) -> None:
    # zarr's store contract: missing keys surface as None, implemented by an
    # `except KeyError` in IcechunkStore.get, which NotFoundError must satisfy
    from zarr.core.buffer import default_buffer_prototype

    store = repo.readonly_session("main").store
    result = asyncio.run(store.get("nope/zarr.json", default_buffer_prototype()))
    assert result is None


def test_read_only(repo: ic.Repository) -> None:
    # write through the Rust store directly: zarr's own read_only pre-check
    # would otherwise raise before Icechunk ever sees the write
    store = repo.readonly_session("main").store

    async def write() -> None:
        await store._store.set("zarr.json", b"{}")

    with pytest.raises(ic.ReadOnlyError) as excinfo:
        asyncio.run(write())
    assert excinfo.value.kind in (
        ic.ErrorKind.READ_ONLY_SESSION,
        ic.ErrorKind.READ_ONLY_STORE,
    )


def test_tag_already_exists(repo: ic.Repository) -> None:
    snapshot = repo.lookup_branch("main")
    repo.create_tag("v1", snapshot)
    with pytest.raises(ic.AlreadyExistsError) as excinfo:
        repo.create_tag("v1", snapshot)
    assert excinfo.value.kind == ic.ErrorKind.TAG_ALREADY_EXISTS


def test_ref_not_found(repo: ic.Repository) -> None:
    with pytest.raises(ic.NotFoundError) as excinfo:
        repo.lookup_branch("does-not-exist")
    err = excinfo.value
    assert isinstance(err, ic.RefNotFoundError | ic.NotFoundError)
    assert isinstance(err, KeyError)


@pytest.mark.parametrize("spec_version", [1, ic.SpecVersion.v2], ids=["v1", "v2"])
def test_readonly_session_ref_not_found(spec_version: ic.SpecVersion | int) -> None:
    # v1 and v2 resolve refs through different Rust paths; both must classify
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=spec_version)

    with pytest.raises(ic.RefNotFoundError) as excinfo:
        repo.readonly_session(branch="does-not-exist")
    err = excinfo.value
    assert isinstance(err, KeyError)
    assert err.kind in (ic.ErrorKind.REF_NOT_FOUND, ic.ErrorKind.BRANCH_NOT_FOUND)

    with pytest.raises(ic.RefNotFoundError) as excinfo:
        repo.readonly_session(tag="does-not-exist")
    err = excinfo.value
    assert err.kind in (ic.ErrorKind.REF_NOT_FOUND, ic.ErrorKind.TAG_NOT_FOUND)


def test_repository_not_found(tmpdir: Any, fs_backend: str) -> None:
    with pytest.raises(ic.RepositoryNotFoundError) as excinfo:
        ic.Repository.open(storage=fs_storage(fs_backend, str(tmpdir / "nope")))
    err = excinfo.value
    assert err.kind == ic.ErrorKind.REPOSITORY_NOT_FOUND
    assert isinstance(err, KeyError)
    # the full diagnostic report rides along as a PEP 678 note
    assert getattr(err, "__notes__", None)


def test_repr_reports_runtime_class_and_kind(repo: ic.Repository) -> None:
    with pytest.raises(ic.RefNotFoundError) as excinfo:
        repo.lookup_branch("does-not-exist")
    assert repr(excinfo.value).startswith('icechunk.RefNotFoundError(message="')
    assert 'kind="ref-not-found"' in repr(excinfo.value)

    assert repr(ic.IcechunkError("boom")) == (
        'icechunk.IcechunkError(message="boom", kind="unknown")'
    )


def test_no_changes_to_commit(repo: ic.Repository) -> None:
    session = repo.writable_session("main")
    with pytest.raises(ic.SessionStateError) as excinfo:
        session.commit("nothing")
    assert excinfo.value.kind == ic.ErrorKind.NO_CHANGES_TO_COMMIT


def test_invalid_snapshot_id(repo: ic.Repository) -> None:
    with pytest.raises(ic.InvalidInputError) as excinfo:
        repo.readonly_session(snapshot_id="not a snapshot id")
    err = excinfo.value
    assert isinstance(err, ValueError)
    assert err.kind == ic.ErrorKind.INVALID_SNAPSHOT_ID


# The binary file header: magic, implementation name, spec version, file
# type, compression.
HEADER_SIZE = 39


def edit_repo_info(path: Path, edit: Callable[[bytearray], None]) -> None:
    """Applies `edit` to the flatbuffer of the repo info file at `path`."""
    data = path.read_bytes()
    payload = bytearray(
        zstandard.ZstdDecompressor().decompress(
            data[HEADER_SIZE:], max_output_size=64 * 1024 * 1024
        )
    )
    edit(payload)
    path.write_bytes(data[:HEADER_SIZE] + zstandard.ZstdCompressor().compress(payload))


def uoffset(buf: bytearray, pos: int) -> int:
    """The position the flatbuffer offset at `pos` points to."""
    (offset,) = struct.unpack_from("<I", buf, pos)
    return int(pos + offset)


def field_position(buf: bytearray, table: int, field_index: int) -> int:
    """The position of field `field_index` of the flatbuffer table at `table`."""
    (vtable_back,) = struct.unpack_from("<i", buf, table)
    (field_offset,) = struct.unpack_from(
        "<H", buf, table - vtable_back + 4 + 2 * field_index
    )
    assert field_offset, "the field is absent"
    return int(table + field_offset)


# Field indexes in repo.fbs.
REPO_SPEC_VERSION = 0
REPO_SNAPSHOTS = 4
SNAPSHOT_INFO_PARENT_OFFSET = 1


def set_spec_version(buf: bytearray, version: int) -> None:
    buf[field_position(buf, uoffset(buf, 0), REPO_SPEC_VERSION)] = version


def set_first_parent_offset(buf: bytearray, parent_offset: int) -> None:
    snapshots = uoffset(buf, field_position(buf, uoffset(buf, 0), REPO_SNAPSHOTS))
    first = uoffset(buf, snapshots + 4)
    pos = field_position(buf, first, SNAPSHOT_INFO_PARENT_OFFSET)
    struct.pack_into("<i", buf, pos, parent_offset)


def test_repo_info_with_an_old_spec_version_is_a_format_error(tmp_path: Path) -> None:
    # IC2 only: edits the spec 2 `repo` object
    ic.Repository.create(ic.local_filesystem_storage(str(tmp_path)), spec_version=2)
    edit_repo_info(tmp_path / "repo", lambda buf: set_spec_version(buf, 1))
    with pytest.raises(ic.FormatError) as excinfo:
        ic.Repository.open(ic.local_filesystem_storage(str(tmp_path)))
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_SPEC_VERSION


def test_malformed_repo_info_is_a_format_error(tmp_path: Path) -> None:
    # IC2 only: edits the spec 2 `repo` object
    ic.Repository.create(ic.local_filesystem_storage(str(tmp_path)), spec_version=2)
    # the only snapshot's parent is out of range
    edit_repo_info(tmp_path / "repo", lambda buf: set_first_parent_offset(buf, 7))
    with pytest.raises(ic.FormatError, match="malformed repo info") as excinfo:
        ic.Repository.open(ic.local_filesystem_storage(str(tmp_path)))
    assert excinfo.value.kind == ic.ErrorKind.INVALID_FILE_FORMAT


def v3_repo_info_objects(root: Path) -> list[Path]:
    """Every stored version of an Icechunk 3 repo info: the catalog roots and `recent`."""
    roots = [p for p in (root / "catalog" / "roots").rglob("*") if p.is_file()]
    assert roots
    return [*roots, root / "recent"]


SPEC_VERSION_OFFSET = 36


@pytest.mark.parametrize(
    "corrupt",
    [lambda data: b"garbage", lambda data: data[: len(data) // 2]],
    ids=["garbage", "truncated"],
)
def test_malformed_v3_repo_info_is_a_format_error(
    tmp_path: Path, corrupt: Callable[[bytes], bytes]
) -> None:
    ic.Repository.create(ic.local_filesystem_storage(str(tmp_path)), spec_version=3)
    for path in v3_repo_info_objects(tmp_path):
        path.write_bytes(corrupt(path.read_bytes()))
    with pytest.raises(ic.FormatError, match="malformed ic3 object") as excinfo:
        ic.Repository.open(ic.local_filesystem_storage(str(tmp_path)))
    assert excinfo.value.kind == ic.ErrorKind.INVALID_FILE_FORMAT


@pytest.mark.parametrize("version", [2, 9])
def test_v3_repo_info_with_another_spec_version_is_a_format_error(
    tmp_path: Path, version: int
) -> None:
    ic.Repository.create(ic.local_filesystem_storage(str(tmp_path)), spec_version=3)
    for path in v3_repo_info_objects(tmp_path):
        data = bytearray(path.read_bytes())
        data[SPEC_VERSION_OFFSET] = version
        path.write_bytes(data)
    with pytest.raises(ic.FormatError) as excinfo:
        ic.Repository.open(ic.local_filesystem_storage(str(tmp_path)))
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_SPEC_VERSION


@pytest.mark.parametrize(
    "err",
    [
        ic.IcechunkError("some message"),
        ic.IcechunkError("some message", "io"),
        ic.ConflictError("abc", "def"),
        ic.ConflictError(None, None, "custom message", "branch-update-conflict"),
        ic.RebaseFailedError("SNAP1", []),
        ic.NotFoundError("missing", "key-not-found"),
        ic.NodeNotFoundError("missing node", "node-not-found"),
        ic.SnapshotNotFoundError("missing snapshot", "snapshot-not-found"),
        ic.RefNotFoundError("missing ref", "ref-not-found"),
        ic.RepositoryNotFoundError("missing repo", "repository-not-found"),
        ic.AlreadyExistsError("already there", "tag-already-exists"),
        ic.ReadOnlyError("read only", "read-only-session"),
        ic.InvalidInputError("bad input", "invalid-key"),
        ic.SessionStateError("bad state", "no-changes-to-commit"),
        ic.StorageError("storage failed", "object-store"),
        ic.FormatError("bad bytes", "deserialization"),
        ic.InternalError("bug", "unknown"),
    ],
    ids=lambda err: f"{type(err).__name__}-{err.kind}",
)
def test_pickle_roundtrip(err: ic.IcechunkError) -> None:
    unpickled = pickle.loads(pickle.dumps(err))
    assert type(unpickled) is type(err)
    assert unpickled.message == err.message
    assert unpickled.kind == err.kind
    if isinstance(err, ic.ConflictError):
        assert isinstance(unpickled, ic.ConflictError)
        assert unpickled.expected_parent == err.expected_parent
        assert unpickled.actual_parent == err.actual_parent
    if isinstance(err, ic.RebaseFailedError):
        assert isinstance(unpickled, ic.RebaseFailedError)
        assert unpickled.snapshot == err.snapshot
        assert len(unpickled.conflicts) == len(err.conflicts)


def test_pickle_roundtrip_of_raised_error(conflicted_session: ic.Session) -> None:
    with pytest.raises(ic.ConflictError) as excinfo:
        conflicted_session.commit("b")
    err = excinfo.value
    unpickled = pickle.loads(pickle.dumps(err))
    assert type(unpickled) is ic.ConflictError
    assert unpickled.expected_parent == err.expected_parent
    assert unpickled.actual_parent == err.actual_parent
    assert unpickled.kind == err.kind


def test_default_messages_preserved() -> None:
    c = ic.ConflictError("abc", "def")
    assert str(c) == (
        'Failed to commit, expected parent: Some("abc"), actual parent: Some("def")'
    )
    r = ic.RebaseFailedError("SNAP1", [])
    assert str(r) == "Rebase failed on snapshot SNAP1: 0 conflicts found"


async def test_zarr_json_v3_cannot_store_is_invalid_input() -> None:
    # valid JSON that ic3 can't store: a lone surrogate in an attribute
    doc = b'{"node_type":"group","zarr_format":3,"attributes":{"a":"\\ud800"}}'
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    buffer = zarr.core.buffer.default_buffer_prototype().buffer.from_bytes(doc)
    with pytest.raises(ic.InvalidInputError, match="invalid metadata of /") as excinfo:
        await session.store.set("zarr.json", buffer)
    assert excinfo.value.kind == ic.ErrorKind.BAD_METADATA
