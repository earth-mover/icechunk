from typing import Any

import pytest
from packaging.version import Version

import icechunk as ic
import zarr

SPLIT_REPO = "./tests/data/split-repo-v2"


def check_header(
    header: dict[str, Any], file_type: str, spec_version: str = "2.0"
) -> None:
    assert header["file_type"] == file_type
    assert header["app_name"] == "ic"
    assert header["written_by"] == f"ic-{header['app_version']}"
    assert header["spec_version"] == spec_version
    assert header["compression"] in ("none", "zstd")


def v3_repo() -> tuple[ic.Repository, str]:
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    root = zarr.group(store=session.store, overwrite=True)
    for i in range(30):
        root.create_group(f"g{i}", attributes={"a": i})
    snap = session.commit("groups")
    return repo, snap


async def test_inspect_snapshot() -> None:
    repo = await ic.Repository.open_async(storage=ic.local_filesystem_storage(SPLIT_REPO))
    snap = next(repo.ancestry(branch="main")).id
    sync_result = repo.inspect_snapshot(snap)
    async_result = await repo.inspect_snapshot_async(snap)

    assert sync_result == async_result
    assert sync_result["id"] == snap
    check_header(sync_result["header"], "snapshot")


async def test_inspect_repo_info() -> None:
    repo = await ic.Repository.open_async(storage=ic.local_filesystem_storage(SPLIT_REPO))
    sync_result = repo.inspect_repo_info()
    async_result = await repo.inspect_repo_info_async()

    assert sync_result == async_result
    assert "main" in sync_result["branches"]
    assert len(sync_result["snapshots"]) > 0
    check_header(sync_result["header"], "repo-info")


async def test_inspect_manifest() -> None:
    repo = await ic.Repository.open_async(storage=ic.local_filesystem_storage(SPLIT_REPO))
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


async def test_inspect_transaction_log() -> None:
    repo = await ic.Repository.open_async(storage=ic.local_filesystem_storage(SPLIT_REPO))
    snap = next(repo.ancestry(branch="main")).id
    sync_result = repo.inspect_transaction_log(snap)
    async_result = await repo.inspect_transaction_log_async(snap)

    assert sync_result == async_result
    assert "new_groups" in sync_result
    assert "new_arrays" in sync_result
    assert "moved_nodes" in sync_result
    check_header(sync_result["header"], "transaction-log")


@pytest.mark.parametrize("spec_version", [2, 3])
async def test_inspect_reports_writing_library_version(spec_version: int) -> None:
    """Files this build writes are stamped with this build's version."""
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=spec_version)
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
    if spec_version == 2:
        assert stamped(repo.inspect_transaction_log(snap)["header"]) == version


async def test_inspect_v3_repo_info() -> None:
    repo, snap = v3_repo()
    repo.create_tag("t", snap)
    repo.delete_tag("t")
    info = repo.inspect_repo_info()
    assert info == await repo.inspect_repo_info_async()
    check_header(info["header"], "repo-info", "3.0")
    assert info["branches"]["main"] == snap
    assert info["deleted_tags"] == ["t"]
    assert info["path"].startswith("catalog/roots/")
    older = repo.inspect_repo_info(version=info["version"] - 1)
    assert older == await repo.inspect_repo_info_async(version=info["version"] - 1)
    assert older["version"] == info["version"] - 1
    assert "deleted_tags" not in older


async def test_inspect_v3_snapshot() -> None:
    repo, snap = v3_repo()
    info = repo.inspect_snapshot(snap)
    assert info == await repo.inspect_snapshot_async(snap)
    check_header(info["header"], "snapshot", "3.0")
    assert info["id"] == snap
    leaf = info["nodes_tree"]["embedded_leaf"]
    assert leaf["num_entries"] == 31
    assert len(leaf["entries"]) == 20
    assert leaf["entries_truncated"] is True
    full = repo.inspect_snapshot(snap, full=True)
    assert full == await repo.inspect_snapshot_async(snap, full=True)
    full_leaf = full["nodes_tree"]["embedded_leaf"]
    assert len(full_leaf["entries"]) == 31
    assert full_leaf["entries_truncated"] is False
    assert "nodes" not in info


async def test_inspect_v3_recent_and_created() -> None:
    repo, snap = v3_repo()
    recent = repo.inspect_recent()
    assert recent == await repo.inspect_recent_async()
    assert recent["path"] == "recent"
    assert recent["branches"]["main"] == snap
    created = repo.inspect_catalog_created()
    assert created == await repo.inspect_catalog_created_async()
    assert isinstance(created["first_version"], int)


PAGE_METHODS = [
    "inspect_node_page",
    "inspect_chunk_refs_page",
    "inspect_index_page",
    "inspect_index_delta_page",
    "inspect_catalog_snapshots_page",
    "inspect_catalog_ops_page",
]


@pytest.mark.parametrize("method", PAGE_METHODS)
async def test_inspect_v3_page_not_found(method: str) -> None:
    repo, snap = v3_repo()
    missing = snap  # a well-formed id that no page has
    with pytest.raises(ic.IcechunkError) as excinfo:
        getattr(repo, method)(missing)
    assert excinfo.value.kind == ic.ErrorKind.OBJECT_NOT_FOUND
    with pytest.raises(ic.IcechunkError) as excinfo:
        await getattr(repo, f"{method}_async")(missing)
    assert excinfo.value.kind == ic.ErrorKind.OBJECT_NOT_FOUND


@pytest.mark.parametrize("method", ["inspect_index_page", "inspect_index_delta_page"])
async def test_inspect_index_context_needs_both(method: str) -> None:
    repo, snap = v3_repo()
    with pytest.raises(ValueError, match="snapshot_id and index_name"):
        getattr(repo, method)(snap, snapshot_id=snap)
    with pytest.raises(ValueError, match="snapshot_id and index_name"):
        await getattr(repo, f"{method}_async")(snap, index_name="i")


@pytest.mark.parametrize(
    "method", [*PAGE_METHODS, "inspect_recent", "inspect_catalog_created"]
)
async def test_inspect_v3_only_methods_on_v2(method: str) -> None:
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=2)
    snap = repo.lookup_branch("main")
    args = [] if method in ("inspect_recent", "inspect_catalog_created") else [snap]
    with pytest.raises(ic.IcechunkError) as excinfo:
        getattr(repo, method)(*args)
    assert isinstance(excinfo.value, ic.FormatError)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION
    with pytest.raises(ic.IcechunkError) as excinfo:
        await getattr(repo, f"{method}_async")(*args)
    assert isinstance(excinfo.value, ic.FormatError)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION


async def test_inspect_repo_info_version_on_v2() -> None:
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=2)
    with pytest.raises(ic.IcechunkError) as excinfo:
        repo.inspect_repo_info(version=1)
    assert isinstance(excinfo.value, ic.FormatError)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION
    with pytest.raises(ic.IcechunkError) as excinfo:
        await repo.inspect_repo_info_async(version=1)
    assert isinstance(excinfo.value, ic.FormatError)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION


def test_inspect_manifest_and_tx_log_unsupported_in_ic3() -> None:
    repo, snap = v3_repo()
    with pytest.raises(ic.FormatError):
        repo.inspect_manifest(snap)
    with pytest.raises(ic.FormatError):
        repo.inspect_transaction_log(snap)
