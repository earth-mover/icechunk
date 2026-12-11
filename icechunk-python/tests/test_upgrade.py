"""Upgrade of Icechunk 2 repositories to Icechunk 3."""

import datetime
import json
import logging
import os
import pathlib
import re
import shutil
import signal
import subprocess
import sys
from collections.abc import Iterator
from itertools import pairwise
from typing import Any, Literal

import numpy as np
import pytest

import icechunk as ic
import zarr
from icechunk._icechunk_python import _flush_python_logs
from zarr.core.buffer import default_buffer_prototype

Contents = dict[str, tuple[dict[str, Any], Any]]


def make_v2_repo(
    storage: ic.Storage | None = None, *, inline_chunk_threshold_bytes: int = 0
) -> ic.Repository:
    """An Icechunk 2 repository: three commits on main, a tag, a branch with one more.

    With a threshold of 0 every chunk is an object under `chunks/`.
    """
    repo = ic.Repository.create(
        storage if storage is not None else ic.in_memory_storage(),
        config=ic.RepositoryConfig(
            inline_chunk_threshold_bytes=inline_chunk_threshold_bytes
        ),
        spec_version=2,
    )
    session = repo.writable_session("main")
    root = zarr.group(store=session.store)
    root.attrs["title"] = "upgrade test"
    temperature = root.create_array(
        "temperature", shape=(4, 6), chunks=(2, 3), dtype="f4"
    )
    temperature[:] = np.arange(24, dtype="f4").reshape(4, 6)
    session.commit("add temperature")

    session = repo.writable_session("main")
    root = zarr.open_group(store=session.store)
    pressure = root.create_group("surface").create_array(
        "pressure", shape=(5,), chunks=(2,), dtype="i8"
    )
    pressure[:] = np.arange(5)
    tagged = session.commit("add surface/pressure")
    repo.create_tag("v1", tagged)

    session = repo.writable_session("main")
    zarr.open_array(store=session.store, path="temperature")[0, :] = -1.0
    session.commit("overwrite a row")

    repo.create_branch("dev", tagged)
    session = repo.writable_session("dev")
    root = zarr.open_group(store=session.store)
    del root["temperature"]
    session.commit("delete temperature on dev")
    return repo


def read_snapshot(repo: ic.Repository, snapshot_id: str) -> Contents:
    """Every group and array of a snapshot: its attributes, and the data of arrays."""
    session = repo.readonly_session(snapshot_id=snapshot_id)
    root = zarr.open_group(store=session.store, mode="r")
    contents: Contents = {"": (root.attrs.asdict(), None)}
    for path, node in root.members(max_depth=None):
        data = node[...] if isinstance(node, zarr.Array) else None
        contents[path] = (node.attrs.asdict(), data)
    return contents


def read_history(repo: ic.Repository) -> dict[str, Contents]:
    """The contents of every snapshot a branch or a tag reaches, but the empty first one."""
    snapshots = [
        snapshot
        for branch in sorted(repo.list_branches())
        for snapshot in repo.ancestry(branch=branch)
    ] + [
        snapshot
        for tag in sorted(repo.list_tags())
        for snapshot in repo.ancestry(tag=tag)
    ]
    return {
        snapshot.id: read_snapshot(repo, snapshot.id)
        for snapshot in snapshots
        if snapshot.parent_id is not None
    }


def assert_same_history(before: dict[str, Contents], after: dict[str, Contents]) -> None:
    assert before.keys() == after.keys()
    for snapshot_id, nodes in before.items():
        assert nodes.keys() == after[snapshot_id].keys(), snapshot_id
        for path, (attrs, data) in nodes.items():
            other_attrs, other_data = after[snapshot_id][path]
            assert attrs == other_attrs, (snapshot_id, path)
            if data is None:
                assert other_data is None, (snapshot_id, path)
            else:
                np.testing.assert_array_equal(data, other_data)


def storage_keys(storage: ic.Storage) -> set[str]:
    return {obj.key for obj in storage.list_objects_metadata()}


def test_upgrade_returns_an_icechunk_3_repository() -> None:
    repo = make_v2_repo()
    before = read_history(repo)

    upgraded = ic.upgrade_icechunk_repository(repo, dry_run=False)

    assert upgraded.spec_version == 3
    assert_same_history(before, read_history(upgraded))


def test_upgrade_invalidates_the_repository_object() -> None:
    repo = make_v2_repo()
    ic.upgrade_icechunk_repository(repo, dry_run=False)
    with pytest.raises(RuntimeError, match="invalidated by upgrade_icechunk_repository"):
        repo.writable_session("main")


def test_dry_run_returns_the_icechunk_2_repository() -> None:
    repo = make_v2_repo()
    same = ic.upgrade_icechunk_repository(repo, dry_run=True)
    assert same.spec_version == 2
    # a dry run doesn't invalidate the object passed in
    assert repo.spec_version == 2


def test_upgrade_accepts_a_storage() -> None:
    storage = ic.in_memory_storage()
    repo = make_v2_repo(storage)
    before = read_history(repo)

    upgraded = ic.upgrade_icechunk_repository(storage, dry_run=False)

    assert upgraded.spec_version == 3
    assert_same_history(before, read_history(upgraded))


def test_upgrade_rejects_other_objects() -> None:
    with pytest.raises(TypeError, match="a Repository or a Storage"):
        ic.upgrade_icechunk_repository("s3://bucket/repo", dry_run=True)  # type: ignore[arg-type]


def test_invalid_check_value() -> None:
    repo = make_v2_repo()
    with pytest.raises(ValueError, match='check must be "tips", "all" or "none"'):
        ic.upgrade_icechunk_repository(repo, dry_run=False, check="some")  # type: ignore[arg-type]
    # nothing ran: the object is still usable
    assert repo.spec_version == 2


def test_upgrade_takes_read_ahead_and_concurrency() -> None:
    repo = make_v2_repo()
    before = read_history(repo)

    upgraded = ic.upgrade_icechunk_repository(
        repo, dry_run=False, check="all", read_ahead_bytes=1, concurrency=1
    )

    assert upgraded.spec_version == 3
    assert_same_history(before, read_history(upgraded))


@pytest.mark.parametrize(
    ("option", "message"),
    [
        ("read_ahead_bytes", "read_ahead_bytes must be positive"),
        ("concurrency", "concurrency must be positive"),
    ],
)
def test_zero_read_ahead_or_concurrency_is_rejected(option: str, message: str) -> None:
    repo = make_v2_repo()
    with pytest.raises(ValueError, match=message):
        ic.upgrade_icechunk_repository(repo, dry_run=False, **{option: 0})  # type: ignore[arg-type]
    assert repo.spec_version == 2


def test_progress_callback_receives_upgrade_progress() -> None:
    repo = make_v2_repo()
    seen: list[ic.UpgradeProgress] = []

    upgraded = ic.upgrade_icechunk_repository(repo, dry_run=False, progress=seen.append)

    assert upgraded.spec_version == 3
    assert seen
    assert all(isinstance(value, ic.UpgradeProgress) for value in seen)
    assert {value.phase for value in seen} <= {"plan", "convert", "check", "switch"}
    assert isinstance(seen[-1].total_elapsed, datetime.timedelta)
    assert "UpgradeProgress" in repr(seen[-1])


def test_progress_callback_exception_does_not_stop_the_upgrade() -> None:
    repo = make_v2_repo()
    calls = 0

    def failing(progress: ic.UpgradeProgress) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("the callback is broken")

    upgraded = ic.upgrade_icechunk_repository(repo, dry_run=False, progress=failing)

    assert upgraded.spec_version == 3
    assert calls >= 1


def test_delete_icechunk_2_files_returns_a_report() -> None:
    repo = ic.upgrade_icechunk_repository(make_v2_repo(), dry_run=False)

    report = ic.delete_icechunk_2_files(repo, dry_run=True)

    assert isinstance(report, ic.CleanupReport)
    assert report.dry_run
    assert report.objects > 0
    assert report.objects == sum(d.objects for d in report.directories)
    assert report.bytes == sum(d.bytes for d in report.directories)
    assert all(isinstance(d, ic.CleanupDirectory) for d in report.directories)
    assert isinstance(report.elapsed, datetime.timedelta)
    assert "CleanupReport" in repr(report)


def test_delete_icechunk_2_files_refuses_a_native_icechunk_3_repository() -> None:
    repo = ic.Repository.create(ic.in_memory_storage())
    with pytest.raises(ic.IcechunkError, match="was not upgraded") as excinfo:
        ic.delete_icechunk_2_files(repo, dry_run=True)
    assert excinfo.value.kind == ic.ErrorKind.NOT_UPGRADED


INTERRUPTED_UPGRADE = """
import threading
import time

import icechunk as ic
import zarr
from icechunk.testing import LatencyStorage

storage = LatencyStorage(ic.in_memory_storage())
repo = ic.Repository.create(storage, spec_version=2)
session = repo.writable_session("main")
zarr.group(store=session.store).create_array("a", shape=(8,), chunks=(2,), dtype="i4")
session.commit("create")
for i in range(5):
    session = repo.writable_session("main")
    zarr.open_array(store=session.store, path="a")[:] = i
    session.commit(f"write {i}")
storage.write_latency_ms = 1000


def keys():
    return {obj.key for obj in storage.list_objects_metadata()}


def announce_the_first_write():
    while not keys() - initial:
        time.sleep(0.05)
    print("written", flush=True)


initial = keys()
print("upgrading", flush=True)
threading.Thread(target=announce_the_first_write, daemon=True).start()
try:
    ic.upgrade_icechunk_repository(repo, dry_run=False)
except KeyboardInterrupt:
    interrupted = keys()
    time.sleep(3)
    print(f"written before the interrupt: {len(interrupted - initial)}", flush=True)
    print(f"written after the interrupt: {sorted(keys() - interrupted)}", flush=True)
    raise
print("finished", flush=True)
"""


@pytest.mark.skipif(sys.platform == "win32", reason="SIGINT is not delivered this way")
def test_ctrl_c_stops_the_upgrade() -> None:
    child = subprocess.Popen(
        [sys.executable, "-c", INTERRUPTED_UPGRADE],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert child.stdout is not None
    if child.stdout.readline().strip() != "upgrading":
        _, stderr = child.communicate(timeout=30)
        pytest.fail(f"the child did not start the upgrade: {stderr}")
    # every write takes a second: the upgrade has written some objects, not all
    if child.stdout.readline().strip() != "written":
        _, stderr = child.communicate(timeout=30)
        pytest.fail(f"the child wrote nothing: {stderr}")
    child.send_signal(signal.SIGINT)
    stdout, stderr = child.communicate(timeout=30)

    assert child.returncode != 0
    assert "KeyboardInterrupt" in stderr
    assert "finished" not in stdout
    written = re.search(r"written before the interrupt: (\d+)", stdout)
    assert written is not None, stdout
    assert int(written.group(1)) > 0
    # the work stopped when the call returned, not when the process exited
    assert "written after the interrupt: []" in stdout


def migration_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    _flush_python_logs()
    return [r for r in caplog.records if r.name.startswith("icechunk.migrations")]


def no_terminal() -> None:
    # with a terminal the upgrade shows its display and logs go to a file
    if os.isatty(2):
        pytest.skip("stderr is a terminal")


@pytest.fixture
def python_logs(caplog: pytest.LogCaptureFixture) -> Iterator[pytest.LogCaptureFixture]:
    caplog.set_level(logging.INFO, logger="icechunk")
    ic.set_logs_destination("python")
    yield caplog
    ic.set_logs_destination("console")
    ic.set_logs_filter(None)
    _flush_python_logs()


def assert_filter_restored(caplog: pytest.LogCaptureFixture) -> None:
    """A 1 → 2 upgrade logs at info in `icechunk::migrations`: nothing may arrive."""
    # the records of the earlier call reach Python on the forwarder thread
    _flush_python_logs()
    caplog.clear()
    v1 = ic.Repository.create(ic.in_memory_storage(), spec_version=1)
    ic.upgrade_icechunk_repository(v1, dry_run=False)
    assert migration_records(caplog) == []


@pytest.mark.parametrize(
    ("directive", "expected"),
    [("icechunk=warn", True), ("warn,icechunk::migrations=off", False)],
)
def test_python_logging_receives_the_upgrade_messages(
    python_logs: pytest.LogCaptureFixture, directive: str, expected: bool
) -> None:
    no_terminal()
    ic.set_logs_filter(directive)
    ic.upgrade_icechunk_repository(make_v2_repo(), dry_run=False)
    records = migration_records(python_logs)
    assert bool(records) == expected
    assert all(r.levelno >= logging.INFO for r in records)
    assert_filter_restored(python_logs)


def test_python_logging_is_restored_after_a_failing_call(
    python_logs: pytest.LogCaptureFixture,
) -> None:
    no_terminal()
    ic.set_logs_filter("icechunk=warn")
    with pytest.raises(ic.IcechunkError) as excinfo:
        ic.upgrade_icechunk_repository(
            ic.Repository.create(ic.in_memory_storage()), dry_run=False
        )
    assert excinfo.value.kind == ic.ErrorKind.UPGRADE_ALREADY_UPGRADED
    assert_filter_restored(python_logs)

    with pytest.raises(ic.IcechunkError) as excinfo:
        ic.delete_icechunk_2_files(
            ic.Repository.create(ic.in_memory_storage()), dry_run=True
        )
    assert excinfo.value.kind == ic.ErrorKind.NOT_UPGRADED
    assert_filter_restored(python_logs)


def test_python_logging_is_unchanged_with_a_callback_or_a_log_file(
    python_logs: pytest.LogCaptureFixture, tmp_path: pathlib.Path
) -> None:
    ic.set_logs_filter("icechunk=warn")
    ic.upgrade_icechunk_repository(
        make_v2_repo(), dry_run=False, progress=lambda progress: None
    )
    assert migration_records(python_logs) == []

    log_file = tmp_path / "upgrade.log"
    ic.upgrade_icechunk_repository(make_v2_repo(), dry_run=False, log_file=log_file)
    assert migration_records(python_logs) == []
    assert "upgrade" in log_file.read_text()


def test_cli_restores_default_ctrl_c() -> None:
    script = (
        "import signal, sys\n"
        "from icechunk._icechunk_python import cli_entrypoint\n"
        "sys.argv = ['icechunk', '--help']\n"
        "cli_entrypoint()\n"
        "print(signal.getsignal(signal.SIGINT) is signal.SIG_DFL)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip().endswith("True")


def icechunk_2_keys(keys: set[str]) -> set[str]:
    """The keys `delete_icechunk_2_files` deletes."""
    return {
        key
        for key in keys
        if key.startswith(("manifests/", "transactions/", "overwritten/", "refs/"))
        or key == "config.yaml"
        or (key.startswith("snapshots/") and key.count("/") == 1)
    }


def flag_settings(repo: ic.Repository) -> dict[str, bool]:
    """The two flags the upgrade disables until the switch."""
    return {
        flag.name: flag.enabled
        for flag in repo.feature_flags()
        if flag.name in ("garbage_collection", "expiration")
    }


async def read_docs(repo: ic.Repository, snapshot_id: str) -> dict[str, Any]:
    """Every key of a snapshot; the parsed document of each `zarr.json`."""
    store = repo.readonly_session(snapshot_id=snapshot_id).store
    keys = sorted([key async for key in store.list()])
    docs: dict[str, Any] = {}
    for key in keys:
        if key.endswith("zarr.json"):
            doc = await store.get(key, prototype=default_buffer_prototype())
            assert doc is not None
            docs[key] = json.loads(doc.to_bytes())
        else:
            docs[key] = None
    return docs


def test_dry_run_writes_nothing() -> None:
    storage = ic.in_memory_storage()
    repo = make_v2_repo(storage)
    before = storage_keys(storage)
    seen: list[ic.UpgradeProgress] = []

    same = ic.upgrade_icechunk_repository(repo, dry_run=True, progress=seen.append)

    assert same.spec_version == 2
    assert storage_keys(storage) == before
    assert {value.phase for value in seen} == {"plan"}


# threshold 0 is test_upgrade_returns_an_icechunk_3_repository
@pytest.mark.parametrize("inline_chunk_threshold_bytes", [512])
def test_upgrade_keeps_inline_and_native_chunks(
    inline_chunk_threshold_bytes: int,
) -> None:
    repo = make_v2_repo(inline_chunk_threshold_bytes=inline_chunk_threshold_bytes)
    before = read_history(repo)
    upgraded = ic.upgrade_icechunk_repository(repo, dry_run=False)
    assert_same_history(before, read_history(upgraded))


def test_convert_then_commit_then_switch() -> None:
    storage = ic.in_memory_storage()
    repo = make_v2_repo(storage)
    metadata = repo.get_metadata()
    flags = flag_settings(repo)

    repo = ic.upgrade_icechunk_repository(repo, dry_run=False, switch=False)

    assert repo.spec_version == 2
    disabled = {flag.name for flag in repo.disabled_feature_flags()}
    assert {"garbage_collection", "expiration"} <= disabled
    assert "icechunk_upgrade" in repo.get_metadata()
    converted = {
        key for key in storage_keys(storage) if key.startswith("snapshots/")
    } - icechunk_2_keys(storage_keys(storage))
    assert converted

    # the repository is still in use
    session = repo.writable_session("main")
    zarr.open_array(store=session.store, path="temperature")[3, :] = 9.0
    session.commit("written between the conversion and the switch")
    before = read_history(repo)

    upgraded = ic.upgrade_icechunk_repository(repo, dry_run=False)

    assert upgraded.spec_version == 3
    assert_same_history(before, read_history(upgraded))
    assert upgraded.get_metadata() == metadata
    assert flag_settings(upgraded) == flags


def test_progress_values_rise() -> None:
    seen: list[ic.UpgradeProgress] = []
    ic.upgrade_icechunk_repository(make_v2_repo(), dry_run=False, progress=seen.append)

    assert {"plan", "convert", "switch"} <= {value.phase for value in seen}
    numbers = [value.phase_number for value in seen]
    assert numbers == sorted(numbers)
    fractions = [v.total_fraction for v in seen if v.total_fraction is not None]
    assert fractions == sorted(fractions)
    assert all(0.0 <= fraction <= 1.0 for fraction in fractions)
    for earlier, later in pairwise(seen):
        assert later.total_elapsed >= earlier.total_elapsed
        if later.phase == earlier.phase:
            assert later.snapshots_done >= earlier.snapshots_done
            assert later.refs_done >= earlier.refs_done
            assert later.phase_elapsed >= earlier.phase_elapsed
    switch = [value for value in seen if value.phase == "switch"]
    assert all(value.switch_attempt >= 1 for value in switch[1:])


def checked_snapshots(check: Literal["tips", "all", "none"]) -> int:
    seen: list[ic.UpgradeProgress] = []
    ic.upgrade_icechunk_repository(
        make_v2_repo(), dry_run=False, check=check, progress=seen.append
    )
    return max(
        (value.snapshots_total for value in seen if value.phase == "check"), default=0
    )


def test_check_scopes() -> None:
    # main, dev and the tag v1 point at three different snapshots
    assert checked_snapshots("tips") == 3
    # five snapshots, the empty first one included
    assert checked_snapshots("all") == 5
    assert checked_snapshots("none") == 0


def test_delete_icechunk_2_files() -> None:
    storage = ic.in_memory_storage()
    repo = ic.upgrade_icechunk_repository(make_v2_repo(storage), dry_run=False)
    before_history = read_history(repo)
    before = storage_keys(storage)
    icechunk_2 = icechunk_2_keys(before)
    assert icechunk_2

    dry = ic.delete_icechunk_2_files(repo, dry_run=True)

    assert dry.dry_run
    assert dry.objects == len(icechunk_2)
    assert dry.failed == 0
    assert storage_keys(storage) == before

    report = ic.delete_icechunk_2_files(repo, dry_run=False)

    assert not report.dry_run
    assert report.objects == len(icechunk_2)
    assert report.failed == 0
    assert storage_keys(storage) == before - icechunk_2
    assert any(key.startswith("chunks/") for key in storage_keys(storage))
    reopened = ic.Repository.open(storage)
    assert_same_history(before_history, read_history(reopened))

    # running it again finds nothing left
    again = ic.delete_icechunk_2_files(reopened, dry_run=False)
    assert again.objects == 0


async def test_upgrade_the_test_repository_on_local_filesystem(
    tmp_path: pathlib.Path,
) -> None:
    shutil.copytree("tests/data/test-repo-v2", tmp_path, dirs_exist_ok=True)
    storage = ic.local_filesystem_storage(str(tmp_path))
    repo = ic.Repository.open(storage)
    assert repo.spec_version == 2
    branches = repo.list_branches()
    snapshot_ids = {
        snapshot.id for branch in branches for snapshot in repo.ancestry(branch=branch)
    }
    before = {
        snapshot_id: await read_docs(repo, snapshot_id) for snapshot_id in snapshot_ids
    }

    # local filesystem storage has no conditional writes
    with pytest.raises(ic.IcechunkError, match="without conditional writes") as excinfo:
        ic.upgrade_icechunk_repository(repo, dry_run=False)
    assert excinfo.value.kind == ic.ErrorKind.UPGRADE_CONDITIONAL_WRITES_DISABLED
    # a failed call leaves `repo` usable; the repository is still Icechunk 2
    assert ic.Repository.open(storage).spec_version == 2

    upgraded = ic.upgrade_icechunk_repository(repo, dry_run=False, no_other_writers=True)

    assert upgraded.spec_version == 3
    assert upgraded.list_branches() == branches
    after = {
        snapshot_id: await read_docs(upgraded, snapshot_id)
        for snapshot_id in snapshot_ids
    }
    assert after == before


def remove_icechunk_3_roots(root: pathlib.Path) -> None:
    shutil.rmtree(root / "catalog" / "roots")
    (root / "recent").unlink()


def test_finish_a_half_done_switch_from_the_storage(tmp_path: pathlib.Path) -> None:
    storage = ic.local_filesystem_storage(str(tmp_path))
    repo = make_v2_repo(storage)
    before = read_history(repo)
    ic.upgrade_icechunk_repository(repo, dry_run=False, no_other_writers=True)

    # the state of a crash after `repo` was replaced and before the first root
    remove_icechunk_3_roots(tmp_path)
    with pytest.raises(ic.IcechunkError, match="stopped half way") as excinfo:
        ic.Repository.open(storage)
    assert excinfo.value.kind == ic.ErrorKind.UPGRADE_UNFINISHED
    # a dry run has no repository to return
    with pytest.raises(ic.IcechunkError, match="stopped half way"):
        ic.upgrade_icechunk_repository(storage, dry_run=True)

    upgraded = ic.upgrade_icechunk_repository(
        storage, dry_run=False, no_other_writers=True
    )

    assert upgraded.spec_version == 3
    assert_same_history(before, read_history(upgraded))


def test_running_the_upgrade_again_finishes_a_half_done_switch(
    tmp_path: pathlib.Path,
) -> None:
    storage = ic.local_filesystem_storage(str(tmp_path))
    repo = make_v2_repo(storage)
    before = read_history(repo)
    again = ic.Repository.open(storage)
    ic.upgrade_icechunk_repository(repo, dry_run=False, no_other_writers=True)
    # the state of a crash after `repo` was replaced and before the first root
    remove_icechunk_3_roots(tmp_path)

    # the same call, with a Repository object opened before the switch
    upgraded = ic.upgrade_icechunk_repository(again, dry_run=False, no_other_writers=True)

    assert upgraded.spec_version == 3
    assert_same_history(before, read_history(upgraded))


def test_the_storage_form_takes_a_config() -> None:
    storage = ic.in_memory_storage()
    make_v2_repo(storage)
    config = ic.RepositoryConfig(
        storage=ic.StorageSettings(unsafe_use_conditional_update=False)
    )

    # the config's settings are used: without conditional writes the switch needs
    # no_other_writers
    with pytest.raises(ic.IcechunkError, match="without conditional writes") as excinfo:
        ic.upgrade_icechunk_repository(storage, dry_run=False, config=config)
    assert excinfo.value.kind == ic.ErrorKind.UPGRADE_CONDITIONAL_WRITES_DISABLED

    upgraded = ic.upgrade_icechunk_repository(
        storage, dry_run=False, config=config, no_other_writers=True
    )
    assert upgraded.spec_version == 3
    settings = upgraded.config.storage
    assert settings is not None
    assert settings.unsafe_use_conditional_update is False


def test_a_repository_brings_its_own_config() -> None:
    repo = make_v2_repo()
    with pytest.raises(ValueError, match="config only with a Storage"):
        ic.upgrade_icechunk_repository(repo, dry_run=False, config=ic.RepositoryConfig())
    assert repo.spec_version == 2


@pytest.mark.skipif(sys.platform == "win32", reason="filesystem storage needs hard links")
def test_filesystem_storage_is_refused(tmp_path: pathlib.Path) -> None:
    storage = ic.filesystem_storage(str(tmp_path))
    repo = make_v2_repo(storage)
    before = storage_keys(storage)

    with pytest.raises(
        ic.IcechunkError, match="can't be upgraded to Icechunk 3"
    ) as excinfo:
        ic.upgrade_icechunk_repository(repo, dry_run=False)

    assert excinfo.value.kind == ic.ErrorKind.UPGRADE_UNSUPPORTED_STORAGE
    assert storage_keys(storage) == before
    assert ic.Repository.open(storage).spec_version == 2


def test_a_second_upgrade_is_refused() -> None:
    storage = ic.in_memory_storage()
    upgraded = ic.upgrade_icechunk_repository(make_v2_repo(storage), dry_run=False)
    with pytest.raises(ic.IcechunkError, match="already Icechunk 3") as excinfo:
        ic.upgrade_icechunk_repository(upgraded, dry_run=False)
    assert excinfo.value.kind == ic.ErrorKind.UPGRADE_ALREADY_UPGRADED
    with pytest.raises(ic.IcechunkError, match="already Icechunk 3") as excinfo:
        ic.upgrade_icechunk_repository(storage, dry_run=False)
    assert excinfo.value.kind == ic.ErrorKind.UPGRADE_ALREADY_UPGRADED


def test_expiration_then_gc_deletes_icechunk_2_chunks() -> None:
    repo = make_v2_repo(inline_chunk_threshold_bytes=0)
    # oldest first: the empty first snapshot, the one that adds temperature, the
    # one that adds pressure (tag v1), the one that overwrites row 0. The two
    # chunks of row 0 written by the last one are its own.
    first, tagged, overwritten = [
        snapshot.id for snapshot in reversed(list(repo.ancestry(branch="main")))
    ][1:4]
    repo = ic.upgrade_icechunk_repository(repo, dry_run=False)

    session = repo.writable_session("main")
    zarr.open_array(store=session.store, path="temperature")[:] = 5.0
    tip = session.commit("overwrite every chunk")
    older_than = repo.lookup_snapshot(tip).written_at

    released = repo.expire_snapshots(older_than)
    # main's tip, dev's tip and v1 stay, and v1 is their merge base
    assert released == {first, overwritten}
    assert tagged not in released

    summary = repo.garbage_collect(older_than + datetime.timedelta(days=1))

    assert summary.chunks_deleted == 2
    np.testing.assert_array_equal(
        zarr.open_array(
            store=repo.readonly_session("main").store, path="temperature", mode="r"
        )[:],
        np.full((4, 6), 5.0, dtype="f4"),
    )
    np.testing.assert_array_equal(
        zarr.open_array(
            store=repo.readonly_session(tag="v1").store, path="temperature", mode="r"
        )[:],
        np.arange(24, dtype="f4").reshape(4, 6),
    )
