import pickle
from pathlib import Path
from typing import Literal

import pytest

import icechunk
import zarr


def test_open_recent_mode_reads_a_committed_version(tmp_path: Path) -> None:
    storage = icechunk.local_filesystem_storage(str(tmp_path))
    repo = icechunk.Repository.create(storage)
    session = repo.writable_session("main")
    zarr.group(session.store).attrs["x"] = 1
    snap = session.commit("one")
    reopened = icechunk.Repository.open(storage, freshness="recent")
    assert reopened.lookup_branch("main") == snap


def test_open_rejects_unknown_freshness(tmp_path: Path) -> None:
    storage = icechunk.local_filesystem_storage(str(tmp_path))
    icechunk.Repository.create(storage)
    with pytest.raises(ValueError, match="freshness"):
        icechunk.Repository.open(storage, freshness="newest")  # type: ignore[arg-type]


# each freshness and whether it sees the version `recent` misses
FRESHNESS_CASES: list[tuple[Literal["current", "recent"], bool]] = [
    ("recent", False),
    ("current", True),
]


def stale_recent_repo(path: Path) -> icechunk.Storage:
    """A repository whose `recent` misses its newest version, which created the tag
    `later`."""
    storage = icechunk.local_filesystem_storage(str(path))
    repo = icechunk.Repository.create(storage)
    session = repo.writable_session("main")
    zarr.group(session.store).attrs["x"] = 1
    tip = session.commit("one")
    stale = (path / "recent").read_bytes()
    repo.create_tag("later", tip)
    (path / "recent").write_bytes(stale)
    return storage


async def test_open_variants_honor_freshness(tmp_path: Path) -> None:
    storage = stale_recent_repo(tmp_path)
    for freshness, sees_later in FRESHNESS_CASES:
        repos = [
            icechunk.Repository.open(storage, freshness=freshness),
            await icechunk.Repository.open_async(storage, freshness=freshness),
            icechunk.Repository.open_or_create(storage, freshness=freshness),
            await icechunk.Repository.open_or_create_async(storage, freshness=freshness),
        ]
        for repo in repos:
            assert ("later" in repo.list_tags()) == sees_later, freshness


def test_freshness_survives_pickle(tmp_path: Path) -> None:
    storage = stale_recent_repo(tmp_path)
    for freshness, sees_later in FRESHNESS_CASES:
        repo = icechunk.Repository.open(storage, freshness=freshness)
        repo = pickle.loads(pickle.dumps(repo))
        assert ("later" in repo.list_tags()) == sees_later, freshness
