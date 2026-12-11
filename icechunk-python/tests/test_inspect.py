from pathlib import Path
from typing import Any

import pytest
from packaging.version import Version

import icechunk as ic
import zarr
from tests.conftest import fs_storage, readable_path


@pytest.fixture
def split_repo(fs_backend: str, tmp_path: Path) -> str:
    return readable_path("./tests/data/split-repo-v2", fs_backend, tmp_path)


def check_header(header: dict[str, Any], file_type: str) -> None:
    assert header["file_type"] == file_type
    assert header["app_name"] == "ic"
    assert header["written_by"] == f"ic-{header['app_version']}"
    assert header["spec_version"] == "2.0"
    assert header["compression"] in ("none", "zstd")


async def test_inspect_snapshot(fs_backend: str, split_repo: str) -> None:
    repo = await ic.Repository.open_async(storage=fs_storage(fs_backend, split_repo))
    snap = next(repo.ancestry(branch="main")).id
    sync_result = repo.inspect_snapshot(snap)
    async_result = await repo.inspect_snapshot_async(snap)

    assert sync_result == async_result
    assert sync_result["id"] == snap
    check_header(sync_result["header"], "snapshot")


async def test_inspect_repo_info(fs_backend: str, split_repo: str) -> None:
    repo = await ic.Repository.open_async(storage=fs_storage(fs_backend, split_repo))
    sync_result = repo.inspect_repo_info()
    async_result = await repo.inspect_repo_info_async()

    assert sync_result == async_result
    assert "main" in sync_result["branches"]
    assert len(sync_result["snapshots"]) > 0
    check_header(sync_result["header"], "repo-info")


async def test_inspect_manifest(fs_backend: str, split_repo: str) -> None:
    repo = await ic.Repository.open_async(storage=fs_storage(fs_backend, split_repo))
    snap = next(repo.ancestry(branch="main")).id
    manifests = repo.list_manifest_files(snap)
    assert len(manifests) > 0

    manifest_id = manifests[0].id
    sync_result = repo.inspect_manifest(manifest_id)
    async_result = await repo.inspect_manifest_async(manifest_id)

    assert sync_result == async_result
    assert sync_result["id"] == manifest_id
    assert sync_result["num_arrays"] > 0
    assert sync_result["total_chunk_refs"] > 0
    assert (
        sync_result["total_chunk_refs"]
        == sync_result["total_inline"]
        + sync_result["total_native"]
        + sync_result["total_virtual"]
    )
    assert len(sync_result["arrays"]) == sync_result["num_arrays"]
    for arr in sync_result["arrays"]:
        assert (
            arr["num_chunk_refs"]
            == arr["num_inline"] + arr["num_native"] + arr["num_virtual"]
        )
    check_header(sync_result["header"], "manifest")


async def test_inspect_transaction_log(fs_backend: str, split_repo: str) -> None:
    repo = await ic.Repository.open_async(storage=fs_storage(fs_backend, split_repo))
    snap = next(repo.ancestry(branch="main")).id
    sync_result = repo.inspect_transaction_log(snap)
    async_result = await repo.inspect_transaction_log_async(snap)

    assert sync_result == async_result
    assert "new_groups" in sync_result
    assert "new_arrays" in sync_result
    assert "moved_nodes" in sync_result
    check_header(sync_result["header"], "transaction-log")


async def test_inspect_reports_writing_library_version() -> None:
    """Files this build writes are stamped with this build's version."""
    # FIXME(ic3): pinned to spec version 2: inspect is not supported in ic3
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=2)
    session = repo.writable_session("main")
    zarr.group(store=session.store, overwrite=True)
    snap = session.commit("commit")

    # The header carries the Cargo spelling, `ic.__version__` the PEP 440 one.
    # They differ for a prerelease, so compare parsed versions.
    version = Version(ic.__version__)

    def stamped(header: dict[str, Any]) -> Version:
        written_by = header["written_by"]
        assert written_by.startswith("ic-"), (
            f"written_by doesn't start with 'ic-': {written_by!r}"
        )
        return Version(written_by.removeprefix("ic-"))

    assert stamped(repo.inspect_repo_info()["header"]) == version
    assert stamped(repo.inspect_snapshot(snap)["header"]) == version
    assert stamped(repo.inspect_transaction_log(snap)["header"]) == version


# FIXME(ic3): replace with real tests once inspect supports spec version 3
def test_inspect_unsupported_in_ic3() -> None:
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=3)
    snap = repo.lookup_branch("main")
    with pytest.raises(
        ic.IcechunkError, match="inspecting the repo info is not supported in ic3"
    ) as excinfo:
        repo.inspect_repo_info()
    assert isinstance(excinfo.value, ic.FormatError)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION
    with pytest.raises(
        ic.IcechunkError, match="inspecting snapshots is not supported in ic3"
    ) as excinfo:
        repo.inspect_snapshot(snap)
    assert isinstance(excinfo.value, ic.FormatError)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION
