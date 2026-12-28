import pickle
import uuid
import warnings
from collections.abc import Sized
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pytest

import zarr
import zarr.core
import zarr.core.buffer
from icechunk import (
    IcechunkError,
    ObjectStoreConfig,
    RepositoryConfig,
    S3Options,
    VirtualChunkContainer,
    VirtualChunkSpec,
    containers_credentials,
    gcs_credentials,
    gcs_storage,
    gcs_store,
    http_store,
    in_memory_storage,
    local_filesystem_storage,
    local_filesystem_store,
    s3_credentials,
    s3_storage,
    s3_store,
)
from icechunk.credentials import (
    AnyCredential,
    Credentials,
    GcsCredentials,
    HttpAccess,
    LocalFileSystemAccess,
    S3Credentials,
    s3_anonymous_credentials,
)
from icechunk.repository import Repository
from tests.conftest import Permission, fs_storage, write_chunks_to_minio


@pytest.mark.filterwarnings("ignore:datetime.datetime.utcnow")
@pytest.mark.parametrize("use_async", [True, False])
async def test_write_minio_virtual_refs(
    use_async: bool, any_spec_version: int | None
) -> None:
    prefix = str(uuid.uuid4())
    etags = write_chunks_to_minio(
        [
            (f"{prefix}/chunk-1", b"first"),
            (f"{prefix}/chunk-2", b"second"),
        ],
    )

    config = RepositoryConfig.default()
    store_config = s3_store(
        region="us-east-1",
        endpoint_url="http://localhost:4200",
        allow_http=True,
        s3_compatible=True,
        force_path_style=True,
    )
    container = VirtualChunkContainer("s3://testbucket/", store_config)
    config.set_virtual_chunk_container(container)
    access_key_id, secret_access_key = Permission.MODIFY.keys()
    credentials = containers_credentials(
        {
            "s3://testbucket": s3_credentials(
                access_key_id=access_key_id, secret_access_key=secret_access_key
            )
        }
    )

    # Open the store
    repo = Repository.open_or_create(
        storage=in_memory_storage(),
        config=config,
        authorize_virtual_chunk_access=credentials,
        create_version=any_spec_version,
    )
    session = repo.writable_session("main")
    store = session.store

    array = zarr.create_array(
        store, shape=(5, 1, 3), chunks=(1, 1, 1), dtype="i4", compressors=None
    )

    # We add the virtual chunk refs without checksum, with the right etag, and with the wrong wrong etag and datetime.
    # This way we can check retrieval operations that should fail
    old = datetime.now(UTC) - timedelta(weeks=1)
    new = datetime.now(UTC) + timedelta(minutes=1)

    chunks = [
        VirtualChunkSpec(
            index=[0, 0, 0],
            location=f"s3://testbucket/{prefix}/chunk-1",
            offset=0,
            length=4,
        ),
        VirtualChunkSpec(
            index=[1, 0, 0],
            location=f"s3://testbucket/{prefix}/chunk-1",
            offset=0,
            length=4,
            etag_checksum=etags[0],
        ),
        VirtualChunkSpec(
            index=[2, 0, 0],
            location=f"s3://testbucket/{prefix}/chunk-1",
            offset=0,
            length=4,
            etag_checksum="00000000000000000000000000000000",
        ),
        VirtualChunkSpec(
            index=[3, 0, 0],
            location=f"s3://testbucket/{prefix}/chunk-1",
            offset=0,
            length=4,
            last_updated_at_checksum=old,
        ),
        VirtualChunkSpec(
            index=[4, 0, 0],
            location=f"s3://testbucket/{prefix}/chunk-1",
            offset=0,
            length=4,
            last_updated_at_checksum=new,
        ),
        VirtualChunkSpec(
            index=[0, 0, 1],
            location=f"s3://testbucket/{prefix}/chunk-2",
            offset=1,
            length=4,
        ),
        VirtualChunkSpec(
            index=[1, 0, 1],
            location=f"s3://testbucket/{prefix}/chunk-2",
            offset=1,
            length=4,
            etag_checksum=etags[1],
        ),
        VirtualChunkSpec(
            index=[2, 0, 1],
            location=f"s3://testbucket/{prefix}/chunk-2",
            offset=1,
            length=4,
            etag_checksum="00000000000000000000000000000000",
        ),
        VirtualChunkSpec(
            index=[3, 0, 1],
            location=f"s3://testbucket/{prefix}/chunk-2",
            offset=1,
            length=4,
            last_updated_at_checksum=old,
        ),
        VirtualChunkSpec(
            index=[4, 0, 1],
            location=f"s3://testbucket/{prefix}/chunk-2",
            offset=1,
            length=4,
            last_updated_at_checksum=new,
        ),
        # we write a ref that simulates a lost chunk
        VirtualChunkSpec(
            index=[0, 0, 2],
            location=f"s3://testbucket/{prefix}/non-existing",
            offset=1,
            length=4,
        ),
        # we write one that doesn't pass container validation
        VirtualChunkSpec(
            index=[0, 0, 2],
            location=f"bad://testbucket/{prefix}/non-existing",
            offset=1,
            length=4,
        ),
    ]

    if use_async:
        res = await store.set_virtual_refs_async(
            array_path="/", validate_containers=True, chunks=chunks
        )
    else:
        res = store.set_virtual_refs(
            array_path="/", validate_containers=True, chunks=chunks
        )

    # we got the failed ref index
    assert res == [(0, 0, 2)]

    # can validate virtual chunk containers
    with pytest.raises(IcechunkError, match="invalid chunk location"):
        store.set_virtual_ref(
            "c/0/0/2",
            f"bad://testbucket/{prefix}/non-existing",
            offset=1,
            length=4,
            validate_container=True,
        )

    buffer_prototype = zarr.core.buffer.default_buffer_prototype()

    first = await store.get("c/0/0/0", prototype=buffer_prototype)
    assert first is not None
    assert first.to_bytes() == b"firs"  # codespell:ignore firs
    assert await store.get("c/1/0/0", prototype=buffer_prototype) == first
    assert await store.get("c/4/0/0", prototype=buffer_prototype) == first

    second = await store.get("c/0/0/1", prototype=buffer_prototype)
    assert second is not None
    assert second.to_bytes() == b"econ"
    assert await store.get("c/1/0/1", prototype=buffer_prototype) == second
    assert await store.get("c/4/0/1", prototype=buffer_prototype) == second

    assert array[0, 0, 0] == 1936877926
    assert array[0, 0, 1] == 1852793701

    # fetch uninitialized chunk should be None
    assert await store.get("c/0/0/3", prototype=buffer_prototype) is None

    # fetching a virtual ref that disappeared should be an exception
    with pytest.raises(IcechunkError):
        # TODO: we should include the key and other info in the exception
        await store.get("c/0/0/2", prototype=buffer_prototype)

    all_locations = set(session.all_virtual_chunk_locations())
    assert f"s3://testbucket/{prefix}/non-existing" in all_locations
    assert f"s3://testbucket/{prefix}/chunk-1" in all_locations
    assert f"s3://testbucket/{prefix}/chunk-2" in all_locations

    # check we cannot get refs with bad etag o that were modified

    with pytest.raises(IcechunkError, match="chunk has changed"):
        await store.get("c/2/0/0", prototype=buffer_prototype)
    with pytest.raises(IcechunkError, match="chunk has changed"):
        await store.get("c/3/0/0", prototype=buffer_prototype)
    with pytest.raises(IcechunkError, match="chunk has changed"):
        await store.get("c/2/0/1", prototype=buffer_prototype)
    with pytest.raises(IcechunkError, match="chunk has changed"):
        await store.get("c/3/0/1", prototype=buffer_prototype)

    _snapshot_id = session.commit("Add virtual refs")


@pytest.mark.parametrize(
    "container_type,url_prefix,store_config,explicit_credentials",
    [
        (
            "s3",
            "s3://earthmover-sample-data/",
            ObjectStoreConfig.S3(S3Options(region="us-east-1", anonymous=True)),
            Credentials.S3(s3_anonymous_credentials()),
        ),
        (
            "http",
            "https://earthmover-sample-data.s3.amazonaws.com/",
            http_store(),
            HttpAccess,
        ),
    ],
)
# `None` is the deprecated way to authorize; the explicit sentinel/credential is the
# replacement. Both must keep working during the deprecation cycle (icechunk#2194).
@pytest.mark.parametrize("authorize_with_none", [True, False])
@pytest.mark.parametrize("use_async", [True, False])
async def test_public_virtual_refs(
    tmpdir: Path,
    container_type: str,
    url_prefix: str,
    store_config: ObjectStoreConfig.S3 | ObjectStoreConfig.Http,
    explicit_credentials: AnyCredential,
    authorize_with_none: bool,
    use_async: bool,
    any_spec_version: int | None,
    fs_backend: str,
) -> None:
    config = RepositoryConfig.default()
    container = VirtualChunkContainer(url_prefix, store_config)
    config.set_virtual_chunk_container(container)

    credentials = None if authorize_with_none else explicit_credentials

    def open_repo() -> Repository:
        return Repository.open_or_create(
            storage=fs_storage(
                fs_backend, f"{tmpdir}/virtual-{container_type}", any_spec_version
            ),
            config=config,
            authorize_virtual_chunk_access={url_prefix: credentials},
            create_version=any_spec_version,
        )

    if authorize_with_none:
        # Deprecated: passing `None` must warn, pointing at the explicit replacement.
        with pytest.warns(DeprecationWarning, match="authorize_virtual_chunk_access"):
            repo = open_repo()
    else:
        # Explicit sentinel/credential: must not warn.
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            repo = open_repo()
    session = repo.writable_session("main")
    store = session.store

    root = zarr.Group.from_store(store=store, zarr_format=3)
    year = root.require_array(
        name="year", shape=((72,)), chunks=((72,)), dtype="float32", compressors=None
    )

    file_path = f"{url_prefix}netcdf/oscar_vel2018.nc"
    if use_async:
        await store.set_virtual_ref_async(
            "year/c/0",
            file_path,
            offset=22306,
            length=288,
        )
    else:
        store.set_virtual_ref(
            "year/c/0",
            file_path,
            offset=22306,
            length=288,
        )

    nodes = [n async for n in store.list()]
    assert "year/c/0" in nodes

    year_values = year[:]
    assert isinstance(year_values, Sized)
    assert len(year_values) == 72
    actual_values = np.array(
        [
            2018.0,
            2018.0139,
            2018.0278,
            2018.0416,
            2018.0555,
            2018.0695,
            2018.0834,
            2018.0972,
            2018.1111,
            2018.125,
            2018.1389,
            2018.1528,
            2018.1666,
            2018.1805,
            2018.1945,
            2018.2084,
            2018.2222,
            2018.2361,
            2018.25,
            2018.2639,
            2018.2778,
            2018.2916,
            2018.3055,
            2018.3195,
            2018.3334,
            2018.3472,
            2018.3611,
            2018.375,
            2018.3889,
            2018.4028,
            2018.4166,
            2018.4305,
            2018.4445,
            2018.4584,
            2018.4722,
            2018.4861,
            2018.5,
            2018.5139,
            2018.5278,
            2018.5416,
            2018.5555,
            2018.5695,
            2018.5834,
            2018.5972,
            2018.6111,
            2018.625,
            2018.6389,
            2018.6528,
            2018.6666,
            2018.6805,
            2018.6945,
            2018.7084,
            2018.7222,
            2018.7361,
            2018.75,
            2018.7639,
            2018.7778,
            2018.7916,
            2018.8055,
            2018.8195,
            2018.8334,
            2018.8472,
            2018.8611,
            2018.875,
            2018.8889,
            2018.9028,
            2018.9166,
            2018.9305,
            2018.9445,
            2018.9584,
            2018.9722,
            2018.9861,
        ],
        dtype="float32",
    )
    assert np.allclose(year_values, actual_values)


def test_error_on_nonexisting_virtual_chunk_container(
    any_spec_version: int | None,
) -> None:
    repo = Repository.open_or_create(
        storage=in_memory_storage(),
        create_version=any_spec_version,
    )
    session = repo.writable_session("main")
    store = session.store

    array = zarr.create_array(
        store, shape=(1,), chunks=(1,), dtype="i4", compressors=None
    )

    store.set_virtual_refs(
        array_path="/",
        validate_containers=False,
        chunks=[
            VirtualChunkSpec(
                index=[0],
                location="file:///foo",
                offset=0,
                length=4,
            ),
        ],
    )

    with pytest.raises(
        IcechunkError, match=r"file:///foo.* edit the repository configuration"
    ):
        array[0]


def test_error_on_non_authorized_virtual_chunk_container(
    any_spec_version: int | None,
) -> None:
    store_config = local_filesystem_store("/foo")
    container = VirtualChunkContainer("file:///foo/", store_config)
    config = RepositoryConfig.default()
    config.set_virtual_chunk_container(container)
    repo = Repository.open_or_create(
        storage=in_memory_storage(),
        config=config,
        create_version=any_spec_version,
    )

    session = repo.writable_session("main")
    store = session.store

    array = zarr.create_array(
        store, shape=(1,), chunks=(1,), dtype="i4", compressors=None
    )

    store.set_virtual_refs(
        array_path="/",
        validate_containers=False,
        chunks=[
            VirtualChunkSpec(
                index=[0],
                location="file:///foo/bar",
                offset=0,
                length=4,
            ),
        ],
    )

    with pytest.raises(IcechunkError, match=r"file:///foo.*authorize"):
        array[0]


def test_no_auth_sentinels_authorize_local_filesystem(
    any_spec_version: int | None,
) -> None:
    # icechunk#2194: the explicit `LocalFileSystemAccess` sentinel replaces `None` for
    # file:// containers. `None` still works but warns; the sentinel works silently.
    store_config = local_filesystem_store("/foo")
    container = VirtualChunkContainer("file:///foo/", store_config)
    config = RepositoryConfig.default()
    config.set_virtual_chunk_container(container)

    def open_repo(creds: AnyCredential | None) -> Repository:
        return Repository.open_or_create(
            storage=in_memory_storage(),
            config=config,
            authorize_virtual_chunk_access={"file:///foo/": creds},
            create_version=any_spec_version,
        )

    # Deprecated `None` warns at open.
    with pytest.warns(DeprecationWarning, match="authorize_virtual_chunk_access"):
        open_repo(None)

    # Explicit sentinel is accepted and does not warn.
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        open_repo(LocalFileSystemAccess)


def test_containers_credentials_passes_through_no_auth_sentinels() -> None:
    result = containers_credentials(
        {"file:///foo/": LocalFileSystemAccess, "http://example.com/": HttpAccess}
    )
    assert result == {
        "file:///foo/": LocalFileSystemAccess,
        "http://example.com/": HttpAccess,
    }


def test_requester_pays_is_the_readers_opt_in() -> None:
    s3 = s3_credentials(from_env=True, requester_pays=True)
    gcs = gcs_credentials(from_env=True, billing_project="reader-project")
    assert isinstance(s3, Credentials.S3RequesterPays)
    assert isinstance(gcs, Credentials.GcsRequesterPays)
    result = containers_credentials({"s3://rp/": s3, "gs://rp/": gcs})
    assert result == {"s3://rp/": s3, "gs://rp/": gcs}

    # without the opt-in, the plain credentials
    assert isinstance(s3_credentials(from_env=True), S3Credentials.FromEnv)
    assert isinstance(gcs_credentials(from_env=True), GcsCredentials.FromEnv)

    with pytest.raises(ValueError, match="anonymous"):
        s3_credentials(anonymous=True, requester_pays=True)
    with pytest.raises(ValueError, match="anonymous"):
        s3_storage(bucket="b", prefix="p", anonymous=True, requester_pays=True)
    with pytest.raises(ValueError, match="needs credentials"):
        gcs_credentials(anonymous=True, billing_project="reader-project")
    with pytest.raises(ValueError, match="needs credentials"):
        gcs_storage(
            bucket="b", prefix="p", anonymous=True, billing_project="reader-project"
        )
    with pytest.raises(ValueError, match="empty"):
        gcs_credentials(from_env=True, billing_project="")
    with pytest.raises(ValueError, match="empty"):
        gcs_storage(bucket="b", prefix="p", from_env=True, billing_project="")
    # the header can't also be set by hand, in any case
    with pytest.raises(ValueError, match="not both"):
        gcs_storage(
            bucket="b",
            prefix="p",
            from_env=True,
            read_headers={"X-Goog-User-Project": "other-project"},
            billing_project="reader-project",
        )


def test_requester_pays_needs_the_container_and_the_reader() -> None:
    def create(requester_pays: bool, credentials: dict[str, Any]) -> Repository:
        config = RepositoryConfig.default()
        config.set_virtual_chunk_container(
            VirtualChunkContainer(
                "s3://rp/", s3_store(region="us-east-1", requester_pays=requester_pays)
            )
        )
        config.set_virtual_chunk_container(
            VirtualChunkContainer("gs://rp/", gcs_store(requester_pays=requester_pays))
        )
        return Repository.create(
            storage=in_memory_storage(),
            config=config,
            authorize_virtual_chunk_access=containers_credentials(credentials),
        )

    plain_s3 = s3_credentials(from_env=True)
    paying_s3 = s3_credentials(from_env=True, requester_pays=True)
    plain_gcs = gcs_credentials(from_env=True)
    paying_gcs = gcs_credentials(from_env=True, billing_project="reader-project")

    create(False, {"s3://rp/": plain_s3, "gs://rp/": plain_gcs})
    create(True, {"s3://rp/": paying_s3, "gs://rp/": paying_gcs})

    # the container declares it, and the reader didn't agree to pay
    for prefix, plain in [("s3://rp/", plain_s3), ("gs://rp/", plain_gcs)]:
        with pytest.raises(IcechunkError, match="To agree to pay"):
            create(True, {prefix: plain})
    # the reader agreed to pay for a container that doesn't declare it
    for prefix, paying in [("s3://rp/", paying_s3), ("gs://rp/", paying_gcs)]:
        with pytest.raises(IcechunkError, match="isn't a requester-pays"):
            create(False, {prefix: paying})


def test_requester_pays_credentials_survive_pickle(tmp_path: Path) -> None:
    config = RepositoryConfig.default()
    config.set_virtual_chunk_container(
        VirtualChunkContainer(
            "s3://rp/", s3_store(region="us-east-1", requester_pays=True)
        )
    )
    config.set_virtual_chunk_container(
        VirtualChunkContainer("gs://rp/", gcs_store(requester_pays=True))
    )
    credentials = containers_credentials(
        {
            "s3://rp/": s3_credentials(from_env=True, requester_pays=True),
            "gs://rp/": gcs_credentials(from_env=True, billing_project="reader-project"),
        }
    )
    repo = Repository.create(
        storage=local_filesystem_storage(str(tmp_path)),
        config=config,
        authorize_virtual_chunk_access=credentials,
    )

    # the Dask / multiprocessing path: repos and sessions travel pickled
    repo = pickle.loads(pickle.dumps(repo))
    session = pickle.loads(pickle.dumps(repo.readonly_session("main")))
    assert session.snapshot_id == repo.lookup_branch("main")


def test_cannot_write_invalid_urls(any_spec_version: int | None) -> None:
    repo = Repository.create(
        storage=in_memory_storage(),
        spec_version=any_spec_version,
    )
    session = repo.writable_session("main")
    store = session.store

    zarr.create_array(store, shape=(5,), chunks=(1,), dtype="i4", compressors=None)

    with pytest.raises(IcechunkError, match="error parsing"):
        store.set_virtual_ref(
            "c/0",
            "",
            offset=1,
            length=4,
        )

    with pytest.raises(IcechunkError, match="error parsing"):
        store.set_virtual_ref(
            "c/0",
            "some/relative/url",
            offset=1,
            length=4,
        )

    with pytest.raises(IcechunkError, match="error parsing"):
        store.set_virtual_ref(
            "c/0",
            "/some/url/without/protocol",
            offset=1,
            length=4,
        )

    with pytest.raises(IcechunkError, match="error parsing"):
        store.set_virtual_refs(
            array_path="/",
            chunks=[
                VirtualChunkSpec(
                    index=[0],
                    location="relative",
                    offset=0,
                    length=4,
                ),
            ],
        )


def test_set_virtual_refs_arr_skips_empty_paths(spec_version: int | None) -> None:
    """Empty paths represent missing chunks and should be silently skipped."""
    repo = Repository.create(storage=in_memory_storage(), spec_version=spec_version)
    session = repo.writable_session("main")
    store = session.store

    zarr.create_array(store, shape=(3,), chunks=(1,), dtype="i4", compressors=None)
    session.commit("init")

    session = repo.writable_session("main")
    store = session.store

    # locations[1] is empty — should be skipped, not raise an error
    store.set_virtual_refs_arr(
        array_path="/",
        chunk_grid_shape=(3,),
        locations=["s3://bucket/a.nc", "", "s3://bucket/c.nc"],
        offsets=np.array([0, 0, 0], dtype=np.uint64),
        lengths=np.array([4, 0, 4], dtype=np.uint64),
        validate_containers=False,
    )

    # Only the two non-empty chunks should have been written
    locations = session.all_virtual_chunk_locations()
    assert sorted(locations) == ["s3://bucket/a.nc", "s3://bucket/c.nc"]


def test_set_virtual_refs_preserves_url_parts(spec_version: int | None) -> None:
    """Regression test for https://github.com/earth-mover/icechunk/issues/2218

    Virtual chunk locations used to drop userinfo, port, query and fragment from
    the URL, and to normalize the path (collapsing ``/../`` and decoding
    ``%2e%2e``), which corrupts opaque object keys. For object-store schemes the
    location is now stored verbatim: every part, including repeated ``//`` and
    literal ``..``, is preserved exactly.
    """
    location = "https://user:pass@host.com:8443/a//b/../c.bin?versionId=42#frag"
    expected = location

    repo = Repository.create(storage=in_memory_storage(), spec_version=spec_version)
    session = repo.writable_session("main")
    store = session.store

    array = zarr.create_array(
        store, shape=(10,), chunks=(10,), dtype="float32", compressors=None
    )
    store.set_virtual_refs(
        array_path=array.path,
        chunks=[VirtualChunkSpec(index=[0], location=location, offset=0, length=40)],
        validate_containers=False,
    )

    assert next(iter(session.all_virtual_chunk_locations())) == expected


@pytest.mark.filterwarnings("ignore:datetime.datetime.utcnow")
async def test_write_minio_virtual_refs_with_vcc_urls(
    any_spec_version: int | None,
) -> None:
    """Write virtual refs using vcc:// relative URLs and verify they resolve correctly."""
    path = str(uuid.uuid4())
    write_chunks_to_minio(
        [
            (f"{path}/chunk-1", b"first"),
            (f"{path}/chunk-2", b"second"),
        ],
    )

    config = RepositoryConfig.default()
    store_config = s3_store(
        region="us-east-1",
        endpoint_url="http://localhost:4200",
        allow_http=True,
        s3_compatible=True,
        force_path_style=True,
    )
    container = VirtualChunkContainer("s3://testbucket/", store_config, name="minio-data")
    config.set_virtual_chunk_container(container)
    access_key_id, secret_access_key = Permission.MODIFY.keys()
    credentials = containers_credentials(
        {
            "s3://testbucket": s3_credentials(
                access_key_id=access_key_id, secret_access_key=secret_access_key
            )
        }
    )

    repo = Repository.open_or_create(
        storage=in_memory_storage(),
        config=config,
        authorize_virtual_chunk_access=credentials,
        create_version=any_spec_version,
    )
    session = repo.writable_session("main")
    store = session.store

    zarr.create_array(
        store, shape=(3, 1, 1), chunks=(1, 1, 1), dtype="i4", compressors=None
    )

    # Write refs using vcc:// relative URLs
    store.set_virtual_ref(
        "c/0/0/0",
        f"vcc://minio-data/{path}/chunk-1",
        offset=0,
        length=4,
    )
    store.set_virtual_ref(
        "c/1/0/0",
        f"vcc://minio-data/{path}/chunk-2",
        offset=1,
        length=4,
    )

    # Read back and verify bytes
    buffer_prototype = zarr.core.buffer.default_buffer_prototype()
    first = await store.get("c/0/0/0", prototype=buffer_prototype)
    assert first is not None
    assert first.to_bytes() == b"firs"  # codespell:ignore firs

    second = await store.get("c/1/0/0", prototype=buffer_prototype)
    assert second is not None
    assert second.to_bytes() == b"econ"

    # all_virtual_chunk_locations should return expanded absolute URLs
    all_locations = set(session.all_virtual_chunk_locations())
    assert f"s3://testbucket/{path}/chunk-1" in all_locations
    assert f"s3://testbucket/{path}/chunk-2" in all_locations
    # Should not contain vcc:// URLs
    assert not any(loc.startswith("vcc://") for loc in all_locations)

    # Batch set with a mix of vcc:// and absolute URLs
    store.set_virtual_refs(
        array_path="/",
        validate_containers=True,
        chunks=[
            VirtualChunkSpec(
                index=[0, 0, 0],
                location=f"vcc://minio-data/{path}/chunk-1",
                offset=0,
                length=4,
            ),
            VirtualChunkSpec(
                index=[1, 0, 0],
                location=f"vcc://minio-data/{path}/chunk-2",
                offset=0,
                length=4,
            ),
            VirtualChunkSpec(
                index=[2, 0, 0],
                location=f"s3://testbucket/{path}/chunk-1",
                offset=1,
                length=4,
            ),
        ],
    )

    first = await store.get("c/0/0/0", prototype=buffer_prototype)
    assert first is not None
    assert first.to_bytes() == b"firs"  # codespell:ignore firs

    second = await store.get("c/1/0/0", prototype=buffer_prototype)
    assert second is not None
    assert second.to_bytes() == b"seco"

    third = await store.get("c/2/0/0", prototype=buffer_prototype)
    assert third is not None
    assert third.to_bytes() == b"irst"

    session.commit("vcc test")
