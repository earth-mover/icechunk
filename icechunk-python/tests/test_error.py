import glob
import re
from pathlib import Path
from shutil import rmtree
from typing import Any, cast

import pytest

import icechunk as ic
import zarr
from tests.conftest import fs_storage


def test_error_message_when_snapshot_deleted(
    tmpdir: Path, any_spec_version: int | None, fs_backend: str
) -> None:
    tmpdir = Path(tmpdir)
    storage = fs_storage(fs_backend, str(tmpdir), any_spec_version)
    repo = ic.Repository.create(
        storage=storage,
        spec_version=any_spec_version,
    )

    rmtree(tmpdir / "snapshots")

    repo = ic.Repository.open(storage=storage)
    session = repo.writable_session(branch="main")
    # we check error includes the spans for fetch_snapshot and missing object
    with pytest.raises(
        ic.IcechunkError,
        match=re.compile("object not found.*1CECHNKREP0F1RSTCMT0.*", re.DOTALL),
    ):
        zarr.group(store=session.store, overwrite=True)


def test_error_message_when_manifest_file_altered(
    tmpdir: Path, any_spec_version: int | None, fs_backend: str
) -> None:
    if any_spec_version is None:
        pytest.skip("IC2 only: ic3 has no manifest files")
    tmpdir = Path(tmpdir)
    storage = fs_storage(fs_backend, str(tmpdir), any_spec_version)
    repo = ic.Repository.create(
        storage=storage,
        spec_version=any_spec_version,
    )

    session = repo.writable_session("main")
    store = session.store

    group = zarr.group(store=store, overwrite=True)
    array = group.create_array("array", shape=(100, 100), chunks=(10, 10), dtype="i4")

    array[:, :] = 42
    session.commit("commit 1")

    manifest_path = glob.glob(f"{tmpdir}/manifests/*")[0]
    with open(manifest_path, "w") as file:
        file.write("invalid msgpack")

    repo = ic.Repository.open(storage=storage)

    session = repo.readonly_session(branch="main")
    store = session.store
    group = zarr.Group.open(store=store)
    fetched_array = cast("zarr.Array[Any]", group["array"])

    ## we check error includes the spans for ancestry and fetch_snapshot
    with pytest.raises(
        ic.IcechunkError, match=re.compile("fetch_manifest.*get", re.DOTALL)
    ):
        fetched_array[0]


def test_error_message_when_ic3_snapshot_altered(tmp_path: Path) -> None:
    storage = ic.local_filesystem_storage(str(tmp_path))
    repo = ic.Repository.create(storage=storage, spec_version=3)
    session = repo.writable_session("main")
    group = zarr.group(store=session.store, overwrite=True)
    array = group.create_array("array", shape=(100, 100), chunks=(10, 10), dtype="i4")
    array[:, :] = 42
    snap = session.commit("commit 1")

    (snapshot_path,) = tmp_path.glob(f"snapshots/*/*/{snap}")
    snapshot_path.write_text("invalid flatbuffer")

    session = ic.Repository.open(storage=storage).readonly_session(branch="main")
    with pytest.raises(
        ic.IcechunkError,
        match=re.compile(f"malformed ic3 object.*fetch_snapshot_v3.*{snap}", re.DOTALL),
    ):
        zarr.Group.open(store=session.store)


def test_error_message_when_ic3_chunk_refs_page_altered(tmp_path: Path) -> None:
    storage = ic.local_filesystem_storage(str(tmp_path))
    repo = ic.Repository.create(
        storage=storage,
        config=ic.RepositoryConfig(inline_chunk_threshold_bytes=5000),
        spec_version=3,
    )
    session = repo.writable_session("main")
    group = zarr.group(store=session.store, overwrite=True)
    # 1024 inline chunks of 4 KiB: the chunk refs outgrow the snapshot into pages
    array = group.create_array(
        "array", shape=(1024, 1024), chunks=(32, 32), dtype="i4", compressors=None
    )
    array[:, :] = 42
    session.commit("commit 1")

    pages = [p for p in (tmp_path / "chunk-refs").rglob("*") if p.is_file()]
    assert pages
    for page in pages:
        page.write_text("invalid page")

    session = ic.Repository.open(storage=storage).readonly_session(branch="main")
    fetched_array = cast("zarr.Array[Any]", zarr.Group.open(store=session.store)["array"])
    with pytest.raises(
        ic.IcechunkError,
        match=re.compile(
            "malformed ic3 object.*fetch_ic3_page_sized.*ChunkRefs", re.DOTALL
        ),
    ):
        fetched_array[0, 0]
