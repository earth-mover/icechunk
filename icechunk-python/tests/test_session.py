import asyncio
import pickle
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pytest

import zarr
import zarr.core.array
from icechunk import (
    ChunkRef,
    ChunkType,
    ForkSession,
    IcechunkError,
    RepoAvailability,
    Repository,
    RepositoryConfig,
    RepoStatus,
    Session,
    SessionMode,
    UpdateType,
    VirtualChunkContainer,
    VirtualChunkRef,
    VirtualChunkSpec,
    in_memory_storage,
    local_filesystem_store,
    s3_storage,
    s3_store,
    upgrade_icechunk_repository,
)
from icechunk.distributed import merge_sessions
from tests.conftest import Permission, fs_storage


@pytest.mark.parametrize("use_async", [True, False])
async def test_session_fork(
    use_async: bool, any_spec_version: int | None, fs_backend: str
) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        repo = Repository.create(
            fs_storage(fs_backend, tmpdir, any_spec_version),
            spec_version=any_spec_version,
        )
        session = repo.writable_session("main")
        zarr.group(session.store)
        assert session.has_uncommitted_changes

        # test that useless fork doesn't break anything
        fork = session.fork()
        # forks dont allow commits
        with pytest.raises(IcechunkError, match="commits are not allowed"):
            fork.commit("foo")

        if use_async:
            await session.commit_async("init")
        else:
            session.commit("init")

        # forking a read-only session
        with pytest.raises(IcechunkError, match="cannot fork a read-only session"):
            session.fork()
        pickle.loads(pickle.dumps(session))

        session = repo.writable_session("main")
        fork = pickle.loads(pickle.dumps(session.fork()))
        zarr.create_group(fork.store, path="/foo")
        assert not session.has_uncommitted_changes
        assert fork.has_uncommitted_changes
        with pytest.raises(IcechunkError, match="cannot commit"):
            session.commit("foo")
        # forks dont allow flushes either, their snapshot is not part of the repo
        with pytest.raises(IcechunkError, match="cannot flush a forked session"):
            fork.flush("foo")
        if use_async:
            await session.merge_async(fork)
            await session.commit_async("foo")
        else:
            session.merge(fork)
            session.commit("foo")

        session = repo.writable_session("main")
        fork1 = pickle.loads(pickle.dumps(session.fork()))
        fork2 = pickle.loads(pickle.dumps(session.fork()))
        zarr.create_group(fork1.store, path="/foo1")
        zarr.create_group(fork2.store, path="/foo2")

        with pytest.raises(IcechunkError, match="commits are not allowed"):
            fork1.commit("foo")

        fork1 = pickle.loads(pickle.dumps(fork1))
        fork2 = pickle.loads(pickle.dumps(fork2))

        # this is wrong
        with pytest.raises(TypeError, match="Received 'Session'"):
            merge_sessions(cast(ForkSession, session), fork1, fork2)
        # this is right
        if use_async:
            await session.merge_async(fork1, fork2)
            await session.commit_async("all done")
        else:
            session.merge(fork1, fork2)
            session.commit("all done")

        groups = set(
            name for name, _ in zarr.open_group(session.store, mode="r").groups()
        )
        assert groups == {"foo", "foo1", "foo2"}

        # forking a forked session may be useful
        session = repo.writable_session("main")
        fork1 = pickle.loads(pickle.dumps(session.fork()))
        fork2 = pickle.loads(pickle.dumps(fork1.fork()))
        zarr.create_group(fork1.store, path="/foo3")
        zarr.create_group(fork2.store, path="/foo4")

        fork1 = pickle.loads(pickle.dumps(fork1))
        fork2 = pickle.loads(pickle.dumps(fork2))
        session.merge(fork1, fork2)

        groups = set(
            name for name, _ in zarr.open_group(session.store, mode="r").groups()
        )
        assert groups == {"foo", "foo1", "foo2", "foo3", "foo4"}


async def test_fork_chain(any_spec_version: int | None, fs_backend: str) -> None:
    # a starter process dirties a session and forks it to a coordinator, which
    # writes and forks again, once per worker
    with tempfile.TemporaryDirectory() as tmpdir:
        repo = Repository.create(
            fs_storage(fs_backend, tmpdir, any_spec_version),
            spec_version=any_spec_version,
        )
        session = repo.writable_session("main")
        zarr.create_group(session.store)
        session.commit("init")

        session = repo.writable_session("main")
        zarr.create_group(session.store, path="/starter")

        coordinator = pickle.loads(pickle.dumps(session.fork()))
        zarr.create_group(coordinator.store, path="/coordinator")

        workers = [pickle.loads(pickle.dumps(coordinator.fork())) for _ in range(2)]
        for i, worker in enumerate(workers):
            zarr.create_group(worker.store, path=f"/worker{i}")

        coordinator.merge(*(pickle.loads(pickle.dumps(w)) for w in workers))
        session.merge(pickle.loads(pickle.dumps(coordinator)))
        session.commit("all done")

        groups = set(
            name
            for name, _ in zarr.open_group(
                repo.readonly_session("main").store, mode="r"
            ).groups()
        )
        assert groups == {"starter", "coordinator", "worker0", "worker1"}


@pytest.mark.parametrize("use_async", [True, False])
async def test_merge_reads_other_before_locking_self(use_async: bool) -> None:
    # A session merged into itself shares one lock with other, so a merge that locks
    # self before it reads other never returns. No workflow merges a session into itself.
    repo = Repository.create(in_memory_storage())
    session = repo.writable_session("main")
    zarr.create_group(session.store)
    session.commit("init")
    fork = repo.writable_session("main").fork()
    zarr.create_group(fork.store, path="/foo")

    if use_async:
        await asyncio.wait_for(fork.merge_async(fork), timeout=10)
    else:
        fork.merge(fork)
    assert "foo" in dict(zarr.open_group(fork.store, mode="r").groups())


@pytest.mark.parametrize(
    ("checksum", "checksum_repr"),
    [
        (None, "None"),
        ("some-etag", '"some-etag"'),
        (datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC), "2024-01-02T03:04:05+00:00"),
    ],
    ids=["none", "etag", "last-modified"],
)
async def test_virtual_chunk_roundtrip(
    checksum: str | datetime | None, checksum_repr: str
) -> None:
    """Ensure that a virtual ref round-trips via get_chunk_payload,
    and survives pickling."""
    config = RepositoryConfig.default()
    config.set_virtual_chunk_container(
        VirtualChunkContainer("s3://bucket/", s3_store(region="us-east-1"))
    )
    repo = Repository.create(storage=in_memory_storage(), config=config)
    session = repo.writable_session("main")
    zarr.create_array(session.store, name="a", shape=(1,), chunks=(1,), dtype="i4")

    location = "s3://bucket/data.nc"
    session.store.set_virtual_ref(
        "a/c/0",
        location,
        offset=8,
        length=16,
        checksum=checksum,
        validate_container=False,
    )

    payload = session.get_chunk_payload("/a", [0])
    assert payload == await session.get_chunk_payload_async("/a", [0])
    assert isinstance(payload, VirtualChunkRef)
    assert payload.location == location
    assert payload.offset == 8
    assert payload.length == 16
    assert payload.checksum == checksum
    assert repr(payload) == (
        "<icechunk.VirtualChunkRef>\n"
        f'location: "{location}"\n'
        "offset: 8\n"
        "length: 16\n"
        f"checksum: {checksum_repr}\n"
    )
    assert str(payload) == repr(payload)

    unpickled = pickle.loads(pickle.dumps(payload))
    assert unpickled == payload
    assert hash(unpickled) == hash(payload)


@pytest.mark.parametrize(
    "inline_threshold,chunk_type",
    [(10_000, ChunkType.inline), (1, ChunkType.native)],
    ids=["inline", "native"],
)
async def test_chunk_type(
    inline_threshold: int, chunk_type: ChunkType, any_spec_version: int | None
) -> None:
    config = RepositoryConfig.default()
    config.inline_chunk_threshold_bytes = inline_threshold
    store_config = local_filesystem_store("/foo")
    container = VirtualChunkContainer("file:///foo/", store_config)
    config.set_virtual_chunk_container(container)

    repo = Repository.create(
        storage=in_memory_storage(),
        config=config,
        spec_version=any_spec_version,
    )

    session = repo.writable_session("main")
    store = session.store
    group = zarr.group(store=store, overwrite=True)

    # No bytes-bytes codecs (via compressors = ()) so we can predict encoded size of each chunk
    # to be exactly 4 bytes
    air_temp = group.create_array(
        "air_temp", shape=(1, 4), chunks=(1, 1), dtype="i4", compressors=()
    )

    # set index [0, 0] to be a virtual chunk
    # note: we can't ACCESS it, since the file `foo` is never instantiated
    virtual_chunk_spec = VirtualChunkSpec(
        index=[0, 0],
        location="file:///foo",
        offset=0,
        length=1_000,
    )
    store.set_virtual_refs(
        array_path="/air_temp", validate_containers=False, chunks=[virtual_chunk_spec]
    )

    # This forces the chunk to be initialized, either to inline or native chunks
    air_temp[0, 2] = 42
    assert air_temp[0, 2] == 42

    assert session.chunk_type("/air_temp", [0, 0]) == ChunkType.virtual
    # ensure that the virtual chunk is observed as a VirtualChunkRef
    virtual_chunk_payload = session.get_chunk_payload("/air_temp", [0, 0])
    assert virtual_chunk_payload == await session.get_chunk_payload_async(
        "/air_temp", [0, 0]
    )

    assert isinstance(virtual_chunk_payload, VirtualChunkRef)
    assert (
        virtual_chunk_payload.checksum
        is virtual_chunk_spec.last_updated_at_checksum
        is None
    )
    assert virtual_chunk_payload.length == virtual_chunk_spec.length == 1_000
    assert virtual_chunk_payload.offset == virtual_chunk_spec.offset == 0

    pickled_virtual_chunk_payload = pickle.loads(pickle.dumps(virtual_chunk_payload))
    assert pickled_virtual_chunk_payload == virtual_chunk_payload
    assert hash(pickled_virtual_chunk_payload) == hash(virtual_chunk_payload)

    assert session.chunk_type("/air_temp", [0, 2]) == chunk_type

    inline_or_native_payload = session.get_chunk_payload("/air_temp", [0, 2])
    assert inline_or_native_payload == await session.get_chunk_payload_async(
        "/air_temp", [0, 2]
    )

    match chunk_type:
        case ChunkType.inline:
            assert isinstance(inline_or_native_payload, bytes)
            assert len(inline_or_native_payload) == 4
        case ChunkType.native:
            assert isinstance(inline_or_native_payload, ChunkRef)
            reference_chunk_pickled = pickle.loads(pickle.dumps(inline_or_native_payload))
            assert reference_chunk_pickled == inline_or_native_payload
            assert hash(reference_chunk_pickled) == hash(inline_or_native_payload)
            assert inline_or_native_payload.length == 4
            assert inline_or_native_payload.offset == 0
            id_length = 44 if repo.spec_version == 3 else 20
            assert len(inline_or_native_payload.id) == id_length
            assert repr(inline_or_native_payload) == (
                "<icechunk.ChunkRef>\n"
                f'id: "{inline_or_native_payload.id}"\n'
                "offset: 0\n"
                "length: 4\n"
            )
            assert str(inline_or_native_payload) == repr(inline_or_native_payload)
        case _:
            raise ValueError(f"Invalid chunk type: {inline_or_native_payload!r}")

    assert session.chunk_type("/air_temp", [0, 3]) == ChunkType.uninitialized
    assert await session.chunk_type_async("/air_temp", [0, 0]) == ChunkType.virtual
    assert await session.chunk_type_async("/air_temp", [0, 2]) == chunk_type
    assert await session.chunk_type_async("/air_temp", [0, 3]) == ChunkType.uninitialized

    # unwritten chunks, and chunks outside the chunk grid, have no payload
    for coords in ([0, 3], [0, 4]):
        assert session.get_chunk_payload("/air_temp", coords) is None
        assert await session.get_chunk_payload_async("/air_temp", coords) is None


async def _get_chunk_payload(
    session: Session, use_async: bool, array_path: str, coords: list[int]
) -> object:
    if use_async:
        return await session.get_chunk_payload_async(array_path, coords)
    return session.get_chunk_payload(array_path, coords)


@pytest.fixture
def chunk_payload_session(spec_version: int | None) -> Session:
    """A writable session with a group at /group and a 1-D array at /group/array."""
    session = Repository.create(
        storage=in_memory_storage(), spec_version=spec_version
    ).writable_session("main")
    group = zarr.group(session.store)
    group.create_group("group").create_array("array", shape=(4,), chunks=(2,), dtype="i4")
    return session


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_get_chunk_payload_missing_array(
    chunk_payload_session: Session, use_async: bool
) -> None:
    with pytest.raises(KeyError, match="/missing"):
        await _get_chunk_payload(chunk_payload_session, use_async, "/missing", [0])


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_get_chunk_payload_group_path(
    chunk_payload_session: Session, use_async: bool
) -> None:
    with pytest.raises(IcechunkError, match="not an array"):
        await _get_chunk_payload(chunk_payload_session, use_async, "/group", [0])


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_get_chunk_payload_relative_path(
    chunk_payload_session: Session, use_async: bool
) -> None:
    with pytest.raises(IcechunkError, match="could not create path"):
        await _get_chunk_payload(chunk_payload_session, use_async, "group/array", [0])


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_get_chunk_payload_negative_coordinate(
    chunk_payload_session: Session, use_async: bool
) -> None:
    with pytest.raises(OverflowError, match="coords"):
        await _get_chunk_payload(chunk_payload_session, use_async, "/group/array", [-1])


def test_session_mode(spec_version: int | None) -> None:
    repo = Repository.create(storage=in_memory_storage(), spec_version=spec_version)

    # writable session
    writable = repo.writable_session("main")
    assert writable.mode == SessionMode.writable
    assert not writable.read_only

    # readonly session from branch
    readonly = repo.readonly_session(branch="main")
    assert readonly.mode == SessionMode.readonly
    assert readonly.read_only

    # readonly session from snapshot
    readonly_snap = repo.readonly_session(snapshot_id=writable.snapshot_id)
    assert readonly_snap.mode == SessionMode.readonly
    assert readonly_snap.read_only

    # rearrange session (requires spec_version >= 2)
    repo_v2 = Repository.create(storage=in_memory_storage(), spec_version=2)
    rearrange = repo_v2.rearrange_session("main")
    assert rearrange.mode == SessionMode.rearrange
    assert not rearrange.read_only

    # after commit, session becomes readonly
    writable = repo.writable_session("main")
    assert writable.mode == SessionMode.writable
    writable.commit("test", allow_empty=True)
    assert writable.mode == SessionMode.readonly  # type: ignore[comparison-overlap]


def test_repository_open_no_list_bucket(any_spec_version: int | None) -> None:
    prefix = "test-repo__" + str(time.time())
    (access_key_id, secret_access_key) = Permission.MODIFY.keys()
    write_storage = s3_storage(
        endpoint_url="http://localhost:4200",
        allow_http=True,
        force_path_style=True,
        region="us-east-1",
        bucket="testbucket",
        prefix=prefix,
        access_key_id=access_key_id,
        secret_access_key=secret_access_key,
    )
    (access_key_id, secret_access_key) = Permission.READONLY.keys()
    readonly_storage = s3_storage(
        endpoint_url="http://localhost:4200",
        allow_http=True,
        force_path_style=True,
        region="us-east-1",
        bucket="testbucket",
        prefix=prefix,
        access_key_id=access_key_id,
        secret_access_key=secret_access_key,
    )

    config = RepositoryConfig.default()

    # Create a repo with one array, with modify permissions
    repo = Repository.create(
        storage=write_storage, config=config, spec_version=any_spec_version
    )
    session = repo.writable_session("main")
    store = session.store
    group = zarr.group(store=store, overwrite=True)
    air_temp = group.create_array("air_temp", shape=(1, 4), chunks=(1, 1), dtype="i4")
    air_temp[0, 2] = 42
    snapshot_id = session.commit("init")
    repo.create_tag("new_tag", snapshot_id)
    repo.create_branch("new_branch", snapshot_id)

    session = repo.writable_session("main")
    store = session.store
    group = zarr.open_group(store=store, mode="a")
    air_temp = cast("zarr.core.array.Array[Any]", group["air_temp"])
    air_temp[0, 3] = 41
    session.commit("tag and branch")

    # Without ListBucket permissions, S3 answers 403 instead of 404 for the
    # objects a V1 repo doesn't have, so V1 repos can't be opened
    if any_spec_version == 1:
        with pytest.raises(IcechunkError) as e:
            Repository.open(storage=readonly_storage, config=config)
        assert "Access Denied" in e.value.message
        return

    repo = Repository.open(storage=readonly_storage, config=config)
    if any_spec_version:
        assert repo.spec_version == any_spec_version
    readonly = repo.readonly_session(branch="main")
    group = zarr.open_group(store=readonly.store, mode="r")
    air_temp = cast("zarr.core.array.Array[Any]", group["air_temp"])
    assert air_temp[0, 2] == 42
    assert air_temp[0, 3] == 41
    assert air_temp.chunks == (1, 1)
    assert air_temp.size == 4

    assert len(list(repo.ancestry(branch="main"))) == 3
    assert len(list(repo.ancestry(branch="new_branch"))) == 2
    assert repo.list_branches() == set(["main", "new_branch"])
    assert list(repo.list_tags()) == ["new_tag"]
    assert len(list(repo.ops_log())) == 5


def test_repo_status_readonly_blocks_writable_session() -> None:
    repo = Repository.create(
        storage=in_memory_storage(),
        spec_version=2,
    )

    session = repo.writable_session("main")
    session.commit("initial commit", allow_empty=True)

    # Writable session works before setting read_only
    session = repo.writable_session("main")
    assert not session.read_only

    repo.set_status(RepoStatus(availability=RepoAvailability.read_only))
    assert repo.status.availability == RepoAvailability.read_only

    # Writable session should fail when repo is read_only
    with pytest.raises(IcechunkError):
        repo.writable_session("main")

    # Read-only sessions should still work
    session = repo.readonly_session("main")
    assert session.read_only

    # Set back to online and verify writable session works again
    repo.set_status(RepoStatus(availability=RepoAvailability.online))
    assert repo.status.availability == RepoAvailability.online  # type: ignore[comparison-overlap]


def test_repo_status_readonly_change_during_writable_session() -> None:
    repo = Repository.create(
        storage=in_memory_storage(),
        spec_version=2,
    )

    session = repo.writable_session("main")
    snapshot_id = session.commit("initial commit", allow_empty=True)

    # start a writable session, change status before committing. Should fail.
    session = repo.writable_session("main")

    repo.set_status(RepoStatus(availability=RepoAvailability.read_only))

    with pytest.raises(IcechunkError) as e:
        repo.create_branch("oops_read_only", snapshot_id=snapshot_id)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        repo.create_tag("oops_read_only", snapshot_id=snapshot_id)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        session.commit("commit after repo changed to read only", allow_empty=True)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        repo.garbage_collect(datetime.now(UTC))
    assert "repository status is read-only" in e.value.message

    # revert back to online. Operations should work now.
    repo.set_status(RepoStatus(availability=RepoAvailability.online))
    new_snapshot_id = session.commit("we can commit again", allow_empty=True)

    repo.create_branch("not read-only anymore!", snapshot_id=new_snapshot_id)
    repo.create_tag("an online tag", snapshot_id=new_snapshot_id)
    repo.garbage_collect(datetime.now(UTC))


@pytest.mark.parametrize("spec_version", [2, 3])
def test_repo_status_readonly_blocks_rearrange_session(spec_version: int) -> None:
    repo = Repository.create(
        storage=in_memory_storage(),
        spec_version=spec_version,
    )

    session = repo.writable_session("main")
    session.commit("initial commit", allow_empty=True)

    # Rearrange session works before setting read_only
    session = repo.rearrange_session("main")
    assert not session.read_only

    repo.set_status(RepoStatus(availability=RepoAvailability.read_only))
    # Check ops log to see if status was updated
    last_op = next(repo.ops_log())
    assert isinstance(last_op.kind, UpdateType.RepoStatusChanged)
    assert repo.status.availability == RepoAvailability.read_only

    # Rearrange session should fail when repo is read_only
    with pytest.raises(IcechunkError):
        repo.rearrange_session("main")

    # Read-only sessions should still work
    session = repo.readonly_session("main")
    assert session.read_only

    # Set back to online and verify rearrange session works again
    repo.set_status(RepoStatus(availability=RepoAvailability.online))
    # Check ops log to see if status was updated
    last_op = next(repo.ops_log())
    assert isinstance(last_op.kind, UpdateType.RepoStatusChanged)
    assert repo.status.availability == RepoAvailability.online  # type: ignore[comparison-overlap]


def test_repo_status_change_migration() -> None:
    repo = Repository.create(
        storage=in_memory_storage(),
        spec_version=1,
    )

    session = repo.writable_session("main")
    session.commit("initial commit", allow_empty=True)

    repo = upgrade_icechunk_repository(repo, dry_run=False)

    # After repo migration the status should be online,
    # with set_at matching the repo creation time
    init_op = list(repo.ops_log())[-1]

    assert isinstance(init_op.kind, UpdateType.RepoInitialized)
    assert repo.status.set_at == init_op.updated_at


@pytest.mark.parametrize("spec_version", [2, 3])
def test_repo_status_readonly_change_during_rearrange_session(spec_version: int) -> None:
    repo = Repository.create(
        storage=in_memory_storage(),
        spec_version=spec_version,
    )

    session = repo.writable_session("main")
    snapshot_id = session.commit("initial commit", allow_empty=True)

    # start a rearrange session, change status before committing. Should fail.
    session = repo.rearrange_session("main")

    repo.set_status(RepoStatus(availability=RepoAvailability.read_only))
    # Check ops log to see if status was updated
    last_op = next(repo.ops_log())
    assert isinstance(last_op.kind, UpdateType.RepoStatusChanged)

    with pytest.raises(IcechunkError) as e:
        repo.create_branch("oops_read_only", snapshot_id=snapshot_id)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        repo.create_tag("oops_read_only", snapshot_id=snapshot_id)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        session.commit("commit after repo changed to read only", allow_empty=True)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        repo.garbage_collect(datetime.now(UTC))
    assert "repository status is read-only" in e.value.message

    # revert back to online. Operations should work now.
    repo.set_status(RepoStatus(availability=RepoAvailability.online))
    # Check ops log to see if status was updated
    last_op = next(repo.ops_log())
    assert isinstance(last_op.kind, UpdateType.RepoStatusChanged)

    new_snapshot_id = session.commit("we can commit again", allow_empty=True)

    repo.create_branch("not read-only anymore!", snapshot_id=new_snapshot_id)
    repo.create_tag("an online tag", snapshot_id=new_snapshot_id)
    repo.garbage_collect(datetime.now(UTC))


@pytest.mark.parametrize("spec_version", [2, 3])
async def test_repo_status_readonly_blocks_rearrange_session_async(
    spec_version: int,
) -> None:
    repo = await Repository.create_async(
        storage=in_memory_storage(),
        spec_version=spec_version,
    )

    session = await repo.writable_session_async("main")
    snapshot_id = await session.commit_async("initial commit", allow_empty=True)

    await repo.set_status_async(RepoStatus(availability=RepoAvailability.read_only))
    status = await repo.get_status_async()
    assert status.availability == RepoAvailability.read_only

    with pytest.raises(IcechunkError):
        await repo.rearrange_session_async("main")

    session = await repo.readonly_session_async("main")
    assert session.read_only

    await repo.set_status_async(RepoStatus(availability=RepoAvailability.online))
    status = await repo.get_status_async()
    assert status.availability == RepoAvailability.online

    session = await repo.rearrange_session_async("main")
    assert not session.read_only

    # start a rearrange session, change status before committing. Should fail.
    session = await repo.rearrange_session_async("main")

    await repo.set_status_async(RepoStatus(availability=RepoAvailability.read_only))

    with pytest.raises(IcechunkError) as e:
        await repo.create_branch_async("oops_read_only", snapshot_id=snapshot_id)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        await repo.create_tag_async("oops_read_only", snapshot_id=snapshot_id)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        await session.commit_async(
            "commit after repo changed to read only", allow_empty=True
        )
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        await repo.garbage_collect_async(datetime.now(UTC))
    assert "repository status is read-only" in e.value.message

    # revert back to online. Operations should work now.
    await repo.set_status_async(RepoStatus(availability=RepoAvailability.online))
    new_snapshot_id = await session.commit_async("we can commit again", allow_empty=True)

    await repo.create_branch_async("not read-only anymore!", snapshot_id=new_snapshot_id)
    await repo.create_tag_async("an online tag", snapshot_id=new_snapshot_id)
    await repo.garbage_collect_async(datetime.now(UTC))


def test_open_doesnt_create_dir(fs_backend: str, spec_version: int | None) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        missing = Path(tmpdir) / "should_not_exist"
        present = Path(tmpdir) / "present"

        with pytest.raises(IcechunkError, match=r"the repository doesn.t exist"):
            Repository.open(fs_storage(fs_backend, str(missing)))
        assert not missing.exists()

        Repository.create(
            fs_storage(fs_backend, str(present), spec_version), spec_version=spec_version
        )
        assert present.exists()


async def test_repo_status_readonly_blocks_writable_session_async() -> None:
    repo = await Repository.create_async(
        storage=in_memory_storage(),
        spec_version=2,
    )

    session = await repo.writable_session_async("main")
    snapshot_id = await session.commit_async("initial commit", allow_empty=True)

    await repo.set_status_async(RepoStatus(availability=RepoAvailability.read_only))
    status = await repo.get_status_async()
    assert status.availability == RepoAvailability.read_only

    with pytest.raises(IcechunkError):
        await repo.writable_session_async("main")

    await repo.set_status_async(RepoStatus(availability=RepoAvailability.online))

    # start a writable session, change status before committing. Should fail.
    session = await repo.writable_session_async("main")

    await repo.set_status_async(RepoStatus(availability=RepoAvailability.read_only))

    with pytest.raises(IcechunkError) as e:
        await repo.create_branch_async("oops_read_only", snapshot_id=snapshot_id)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        await repo.create_tag_async("oops_read_only", snapshot_id=snapshot_id)
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        await session.commit_async(
            "commit after repo changed to read only", allow_empty=True
        )
    assert "repository status is read-only" in e.value.message

    with pytest.raises(IcechunkError) as e:
        await repo.garbage_collect_async(datetime.now(UTC))
    assert "repository status is read-only" in e.value.message

    # revert back to online. Operations should work now.
    await repo.set_status_async(RepoStatus(availability=RepoAvailability.online))
    new_snapshot_id = await session.commit_async("we can commit again", allow_empty=True)

    await repo.create_branch_async("not read-only anymore!", snapshot_id=new_snapshot_id)
    await repo.create_tag_async("an online tag", snapshot_id=new_snapshot_id)
    await repo.garbage_collect_async(datetime.now(UTC))
