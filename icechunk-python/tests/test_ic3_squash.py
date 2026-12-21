"""Squash of the last commits of a branch in spec version 3 repositories (design doc 023)."""

import pytest

import icechunk as ic
import zarr


def make_repo() -> ic.Repository:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    root = zarr.group(store=session.store)
    root.create_array("a", shape=(4,), chunks=(1,), dtype="i4", fill_value=0)
    session.commit("init")
    return repo


def commit_chunk(repo: ic.Repository, index: int) -> str:
    session = repo.writable_session("main")
    array = zarr.open_group(session.store, mode="r+")["a"]
    assert isinstance(array, zarr.Array)
    array[index] = index + 1
    return session.commit(f"chunk {index}")


def test_squash_joins_the_last_commits() -> None:
    # ic[verify squash.result.parent]
    # ic[verify squash.result.message]
    # ic[verify squash.ops-log.update]
    repo = make_repo()
    before = repo.lookup_branch("main")
    for index in range(3):
        commit_chunk(repo, index)

    q = repo.squash("main", onto=before, message="Ingest 2026-12")

    assert repo.lookup_branch("main") == q
    first, second = list(repo.ancestry(branch="main"))[:2]
    assert (first.id, second.id) == (q, before)
    assert first.message == "Ingest 2026-12"
    update = next(iter(repo.ops_log())).kind
    assert isinstance(update, ic.UpdateType.CommitsSquashed)
    assert update.branch == "main"
    assert update.new_snap_id == q
    assert update.onto_snap_id == before
    array = zarr.open_group(repo.readonly_session("main").store, mode="r")["a"]
    assert isinstance(array, zarr.Array)
    assert array[:3].tolist() == [1, 2, 3]  # type: ignore[union-attr]


def test_squash_onto_a_tag_and_a_branch() -> None:
    # ic[verify squash.onto.ancestor]
    repo = make_repo()
    tagged = repo.lookup_branch("main")
    commit_chunk(repo, 0)
    repo.create_tag("base", tagged)
    mid = commit_chunk(repo, 1)
    repo.create_branch("mid", mid)
    commit_chunk(repo, 2)

    by_branch = repo.squash("main", onto="mid", message="by branch")
    assert [i.id for i in list(repo.ancestry(branch="main"))[:2]] == [by_branch, mid]

    by_tag = repo.squash("main", onto="base", message="by tag")
    assert [i.id for i in list(repo.ancestry(branch="main"))[:2]] == [by_tag, tagged]


def test_squash_metadata() -> None:
    # ic[verify squash.result.message]
    repo = make_repo()
    before = repo.lookup_branch("main")
    commit_chunk(repo, 0)

    q = repo.squash("main", before, message="m", metadata={"run": 2})

    assert repo.lookup_snapshot(q).metadata["run"] == 2


def test_squash_requires_a_message() -> None:
    # ic[verify squash.result.message]
    repo = make_repo()
    before = repo.lookup_branch("main")
    commit_chunk(repo, 0)

    with pytest.raises(TypeError):
        repo.squash("main", before)  # type: ignore[call-arg]


def test_squash_refuses_a_bad_onto() -> None:
    # ic[verify squash.errors.onto-invalid]
    # ic[verify squash.errors.onto-not-found]
    repo = make_repo()
    commit_chunk(repo, 0)

    with pytest.raises(ic.InvalidInputError) as invalid:
        repo.squash("main", onto="main", message="m")
    assert invalid.value.kind == ic.ErrorKind.INVALID_SQUASH_ONTO

    with pytest.raises(ic.IcechunkError) as expected:
        repo.merge("no-such", "main")
    with pytest.raises(type(expected.value)):
        repo.squash("main", onto="no-such", message="m")


def test_squash_needs_spec_version_3() -> None:
    # ic[verify squash.version.v3-only]
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=2)
    session = repo.writable_session("main")
    zarr.group(store=session.store).attrs["v"] = 0
    session.commit("init")
    repo.create_branch("dev", repo.lookup_branch("main"))

    with pytest.raises(ic.IcechunkError) as merge:
        repo.merge("dev", into="main")
    # the refusal comes before `onto` is looked up
    with pytest.raises(type(merge.value)) as squash:
        repo.squash("main", onto="no-such", message="m")
    assert squash.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION
    assert squash.value.kind == merge.value.kind


async def test_squash_async() -> None:
    # ic[verify squash.result.one-commit]
    repo = make_repo()
    before = repo.lookup_branch("main")
    commit_chunk(repo, 0)
    commit_chunk(repo, 1)

    q = await repo.squash_async("main", before, message="m")

    assert q == repo.lookup_branch("main")
