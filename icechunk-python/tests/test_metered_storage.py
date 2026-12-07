import icechunk as ic
import zarr


def gets(counters: dict[tuple[str, str], tuple[int, int]]) -> int:
    return sum(requests for (_, op), (requests, _) in counters.items() if op == "get")


def test_metered_storage_counts_a_commit_and_a_cold_read() -> None:
    storage = ic.MeteredStorage(ic.in_memory_storage())
    assert isinstance(storage, ic.Storage)
    repo = ic.Repository.create(storage)
    session = repo.writable_session("main")
    zarr.group(store=session.store).create_group("g", attributes={"a": 1})
    session.commit("one")
    after_commit = storage.counters()
    assert after_commit[("snapshots", "put")][0] >= 1
    assert after_commit[("catalog", "put")][1] > 0
    repo_d_puts, repo_d_put_bytes = after_commit[("repo.d", "put")]
    assert repo_d_puts >= 1
    assert repo_d_put_bytes == 0

    # A fresh Repository has empty caches: reading goes back to storage.
    cold = ic.Repository.open(storage).readonly_session("main")
    group = zarr.open_group(store=cold.store, mode="r")
    assert dict(group["g"].attrs) == {"a": 1}
    after_read = storage.counters()
    assert gets(after_read) >= gets(after_commit) + 2  # repo info + snapshot at least
    assert (
        after_read[("catalog", "get")][1]
        > after_commit.get(("catalog", "get"), (0, 0))[1]
    )
    assert all(r > 0 or b > 0 for r, b in after_read.values())
