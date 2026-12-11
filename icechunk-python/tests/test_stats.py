from pathlib import Path

import pytest

import icechunk as ic
import zarr
from tests.conftest import fs_storage, readable_path


@pytest.mark.filterwarnings("ignore:datetime.datetime.utcnow")
def test_total_chunks_storage(any_spec_version: int | None) -> None:
    """We only test the interface, more detailed test is done in Rust"""
    if any_spec_version is None:
        pytest.skip("FIXME(ic3): chunk storage stats are not supported in ic3")

    repo = ic.Repository.create(
        storage=ic.in_memory_storage(),
        config=ic.RepositoryConfig(inline_chunk_threshold_bytes=0),
        spec_version=any_spec_version,
    )
    session = repo.writable_session("main")
    store = session.store

    group = zarr.group(store=store, overwrite=True)
    array = group.create_array(
        "array",
        shape=(100),
        chunks=(1,),
        dtype="i4",
        compressors=None,
    )

    array[:] = 42
    session.commit("commit 1")

    with pytest.warns(DeprecationWarning, match="total_chunks_storage"):
        assert repo.total_chunks_storage() == 100 * 4


@pytest.mark.filterwarnings("ignore:datetime.datetime.utcnow")
async def test_total_chunks_storage_async(any_spec_version: int | None) -> None:
    """Test the async version of total_chunks_storage"""
    if any_spec_version is None:
        pytest.skip("FIXME(ic3): chunk storage stats are not supported in ic3")

    repo = await ic.Repository.create_async(
        storage=ic.in_memory_storage(),
        config=ic.RepositoryConfig(inline_chunk_threshold_bytes=0),
        spec_version=any_spec_version,
    )
    session = await repo.writable_session_async("main")
    store = session.store

    group = zarr.group(store=store, overwrite=True)
    array = group.create_array(
        "array",
        shape=(100),
        chunks=(1,),
        dtype="i4",
        compressors=None,
    )

    array[:] = 42
    await session.commit_async("commit 1")

    with pytest.warns(DeprecationWarning, match="total_chunks_storage_async"):
        assert await repo.total_chunks_storage_async() == 100 * 4


# FIXME(ic3): replace with real tests once chunk_storage_stats supports spec version 3
def test_chunk_storage_stats_unsupported_in_ic3() -> None:
    repo = ic.Repository.create(storage=ic.in_memory_storage(), spec_version=3)
    with pytest.raises(
        ic.IcechunkError, match="chunk storage stats is not supported in ic3"
    ) as excinfo:
        repo.chunk_storage_stats()
    assert isinstance(excinfo.value, ic.FormatError)
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION


@pytest.mark.parametrize(
    "dir, spec_version",
    [("./tests/data/test-repo-v2", 2), ("./tests/data/test-repo-v1", 1)],
)
def test_chunk_storage_on_filesystem(
    dir: str, spec_version: int, fs_backend: str, tmp_path: Path
) -> None:
    # fs_storage skips IC1 on the filesystem backend, which can't migrate it
    path = readable_path(dir, fs_backend, tmp_path) if spec_version == 2 else dir
    repo = ic.Repository.open(storage=fs_storage(fs_backend, path, spec_version))
    with pytest.warns(DeprecationWarning, match="total_chunks_storage"):
        actual = repo.total_chunks_storage()
    expected = sum(
        f.stat().st_size for f in (Path(dir) / "chunks").glob("*") if f.is_file()
    )
    assert actual == expected
