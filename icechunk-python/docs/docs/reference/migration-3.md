# Migrate to 3.0

Icechunk 3.0 uses a new storage format (spec version 3). An Icechunk 2 repository is upgraded in place with [`upgrade_icechunk_repository()`](./index.md#icechunk.upgrade_icechunk_repository). The upgrade keeps the whole history: every snapshot, branch, tag and entry of the operations log. Snapshot ids don't change. Chunks are not copied or moved.

!!! warning "Upgrade your pipelines first"
    After the upgrade, Icechunk 2.x can't open the repository. Upgrade every pipeline that reads or writes it to Icechunk 3 before you upgrade the repository.

A version 1 repository is upgraded in two calls: the first one upgrades it to version 2 (see [Migrate to 2.0](./migration-2.md)), the second one to version 3.

## The three steps

| Step | What happens | What clients see |
|---|---|---|
| Convert | The Icechunk 3 form of every snapshot is written next to the Icechunk 2 files | Nothing. The repository keeps working as Icechunk 2, writers included |
| Switch | The repository is switched to Icechunk 3. This takes seconds | Icechunk 2.x clients can't open it any more. Icechunk 3 clients open it |
| Clean up | A separate call deletes the Icechunk 2 files | Icechunk 2.x sessions opened before the switch stop working |

`upgrade_icechunk_repository` converts, then switches. `delete_icechunk_2_files` cleans up, when you choose.

## What clients see

| When | Icechunk 2.x | Icechunk 3 |
|---|---|---|
| During the conversion | Reads and writes as usual | Opens the repository as Icechunk 2 |
| After the switch | Can't open the repository. A session opened before the switch keeps reading, but its commits fail | Opens the repository as Icechunk 3 |
| After the cleanup | Sessions opened before the switch fail | As before |

While the upgrade is in progress, the `garbage_collection` and `expiration` feature flags are disabled: garbage collection and expiration would delete what the conversion reads. The switch restores the settings they had before. Icechunk before 2.4.0 ignores these flags. Don't run garbage collection or expiration with those versions during the upgrade. If one runs anyway, the upgrade detects it and stops (see [Errors](#errors-and-what-to-do)).

A write made with Icechunk 2.x after the switch can't reach Icechunk 3 clients. Stop every Icechunk 2.x writer before the switch.

## Running it

```python
import icechunk as ic

storage = ic.s3_storage(bucket="my-bucket", prefix="my-repo", region="us-east-1")
repo = ic.Repository.open(storage)

# Optional: report what would be converted, write nothing
ic.upgrade_icechunk_repository(repo, dry_run=True)

# Convert, check and switch
repo = ic.upgrade_icechunk_repository(repo, dry_run=False)
assert repo.spec_version == 3
```

The original `repo` object can't be used after a real run: use the one the function returns. It has the configuration of the old object but no credentials for virtual chunks: if you need them, open the repository again with [`Repository.open`](./index.md#icechunk.Repository.open).

From the command line, for a repository in the `icechunk` configuration file:

```bash
icechunk repo upgrade my-repo --dry-run
icechunk repo upgrade my-repo
```

The command line upgrades only from version 2 to version 3. It prints one result line. On an error it prints the whole message and exits with status 1.

The call can be interrupted, with Ctrl-C or by a crash, and run again. It converts only what is not converted yet. The repository works at every point, or the next run completes the upgrade.

Run one upgrade of a repository at a time. Two runs at once are not supported: a run with `discard_converted=True` (`--discard-converted`) can delete objects of the Icechunk 3 repository that another run just switched to.

On the command line, Ctrl-C stops the command without printing anything. If it stopped during the switch, the repository can't be opened until you run `icechunk repo upgrade <alias>` again (in Python, pass the storage: `ic.upgrade_icechunk_repository(storage, dry_run=False)`).

### Parameters

| Parameter | Command line | Default | Description |
|---|---|---|---|
| `repo` | `<alias>` | *(required)* | The repository, or its storage when the repository can't be opened because the switch stopped half way (see [Errors](#errors-and-what-to-do)) |
| `dry_run` | `--dry-run` | *(required)* in Python. On the command line, without `--dry-run` the run is real | Report what would be converted and write nothing |
| `switch` | `--no-switch` | `True` | `False`: convert and stop. The repository stays Icechunk 2 |
| `check` | `--check` | `"tips"` | Which converted snapshots are compared with their Icechunk 2 form: `"tips"`, `"all"` or `"none"` |
| `discard_converted` | `--discard-converted` | `False` | Delete the snapshots an earlier run converted and convert them again. Never while another upgrade of the repository runs |
| `no_other_writers` | `--no-other-writers` | `False` | No other process writes to the repository. Needed to switch on storage without conditional writes |
| `progress` | | `None` | A function called with an [`UpgradeProgress`](./ops.md#icechunk.ops.UpgradeProgress) every few seconds, when each phase starts and ends, and once before the call returns. With it, no progress display is shown |
| `log_file` | `--log-file` | `None` | Where logs go during the call, in every case. Not given: `icechunk-upgrade-<time>.log`, only while the progress display is shown |
| `delete_unused_v1_files`, `prefetch_concurrency` | | | Used only by the upgrade from version 1 to version 2 |

## Large repositories: convert first

The conversion reads every snapshot, and the manifests of every array that changed. On a repository with thousands of snapshots and large manifests it can take hours. The dry run reports how many snapshots and chunk references it must read. Memory grows with the size of the history: about 1–2 GB at a million snapshots.

Convert first, while the repository is in use, then switch later:

```python
repo = ic.upgrade_icechunk_repository(repo, dry_run=False, switch=False)
# ... days later, after upgrading the pipelines:
repo = ic.upgrade_icechunk_repository(repo, dry_run=False)
```

On the command line: `icechunk repo upgrade my-repo --no-switch`, later `icechunk repo upgrade my-repo`.

The second call converts only the snapshots written since the first one, so the switch comes soon after it starts.

Until the switch, garbage collection and expiration stay disabled. To give up the upgrade, set the `garbage_collection` and `expiration` feature flags again with [`Repository.set_feature_flag`](./index.md#icechunk.Repository.set_feature_flag) (their earlier settings are in the `icechunk_upgrade` key of the repository metadata), then remove that key from the repository metadata.

## Progress and logs

On a terminal, without a `progress` callback, the upgrade shows a progress display: the list of phases (plan, convert, check, switch) with the results of the finished ones, a bar for the running phase with its estimated time left, a few lines on what the phase does and whether it is safe to interrupt, and a total bar with the estimated total time left. Both estimates are labelled. The display also shows the latest warning and a count of warnings.

Where logs go during the call:

| Call | Logs |
|---|---|
| Progress display shown | To a file: `log_file`, or `icechunk-upgrade-<time>.log` in the working directory |
| No terminal (scripts, notebooks, CI), no `progress` callback | Where they go now (the console or Python `logging`), with a progress line every few seconds. With `log_file`, to that file instead |
| With a `progress` callback | Unchanged. With `log_file`, to that file instead |

A log file gets the upgrade's messages at the `info` level, whatever your log filter is. So do the console and Python `logging` in the second row without `log_file`. When the call ends, logging goes back to where it was. See also [Logs during an upgrade](../guides/observability.md#logs-during-an-upgrade).

Pass `progress` to receive the progress values yourself:

```python
def show(p: ic.UpgradeProgress) -> None:
    print(p.phase, p.refs_done, p.refs_total, p.total_remaining)

ic.upgrade_icechunk_repository(repo, dry_run=False, progress=show)
```

The call ends with a summary: what happened, how long it took, the state of the repository, the next step, and the log file.

On the command line, `--log-file` names the file. With `--log-file`, an `icechunk` binary built without the `logs` feature warns that it writes no log file.

## The check

Before the switch, the upgrade reads converted snapshots through both formats and compares them: the groups and arrays, their metadata, shapes and dimension names, and every chunk reference. Chunk data is not read.

- `check="tips"` (the default) compares the tip of every branch and tag.
- `check="all"` compares every snapshot. It takes about as long as the conversion.
- `check="none"` skips it.

A difference stops the upgrade before the switch.

## Storage without conditional writes

The switch replaces the repository's `repo` object with a conditional write, so it can't miss a commit made at the same time. Some storage has no conditional writes: [`local_filesystem_storage`](./storage.md), and stores configured with `unsafe_use_conditional_update=False` in their [`StorageSettings`](./storage.md).

There, the conversion works as usual, but the switch requires `no_other_writers=True` (`--no-other-writers`): you state that no other process writes to the repository. The upgrade reads `repo` just before the switch and again a few seconds after it, and starts over if it changed.

[`filesystem_storage`](./storage.md) repositories can't be upgraded yet: Icechunk 3 doesn't run on that storage.

## Errors and what to do

Every error says what happened, what state the repository is in, and what to do. Its `kind` is one of the codes of [`ErrorKind`](./index.md#icechunk.ErrorKind).

| Error | `kind` | Repository | What to do |
|---|---|---|---|
| The repository is on `filesystem_storage` | `upgrade-unsupported-storage` | Unchanged | Not supported yet |
| The repository is version 1 (command line only: in Python the call upgrades it to version 2) | `invalid-repository-migration` | Unchanged | Upgrade it to version 2 first with `upgrade_icechunk_repository` in Python (see [Migrate to 2.0](./migration-2.md)): the command line can't. Then run the upgrade again |
| The repository is already Icechunk 3 | `upgrade-already-upgraded` | Icechunk 3 | Nothing to do |
| The storage is read-only | `read-only-storage` | Unchanged | Open the repository with writable storage, run the upgrade again |
| The `update_repository_metadata` feature flag is disabled | `upgrade-metadata-updates-disabled` | Unchanged | Enable it with `set_feature_flag("update_repository_metadata", None)`, run the upgrade again |
| The `icechunk_upgrade` key of the repository metadata holds a value the upgrade didn't write | `upgrade-invalid-metadata` | Icechunk 2, working | Remove that key from the repository metadata, run the upgrade again |
| A node's metadata isn't valid JSON | `upgrade-invalid-node-metadata` | Icechunk 2, working | Fix the node, run the upgrade again |
| An object that holds older entries of the operations log is missing | `upgrade-missing-ops-log` | Icechunk 2, working | Restore that object, run the upgrade again |
| Converted snapshots no longer match the history | `upgrade-stale-conversion` | Icechunk 2, working | Expiration or garbage collection ran during the upgrade. Stop them everywhere, then run again with `discard_converted=True` (`--discard-converted`) |
| An object of a snapshot is missing, and the snapshot is gone from the history | `upgrade-missing-object` | Icechunk 2, working | Run the upgrade again |
| An object of a snapshot is missing, and the history still lists it | `upgrade-missing-object` | Icechunk 2, damaged before the upgrade | Remove the snapshot from the history (reset or delete the branches and tags that reach it, then expire), run the upgrade again |
| An Icechunk 2 snapshot is damaged | `upgrade-damaged-snapshot` | Icechunk 2, working | Remove the snapshot from the history (or [report an issue](https://github.com/earth-mover/icechunk/issues)), run the upgrade again |
| The check found a difference | `upgrade-check-mismatch` | Icechunk 2, working | [Report an issue](https://github.com/earth-mover/icechunk/issues) |
| `discard_converted=True` could not delete every converted object | `upgrade-discard-failed` | Icechunk 2, working | Run the upgrade again with `discard_converted=True` (`--discard-converted`) |
| The storage has no conditional writes | `upgrade-conditional-writes-disabled` | Icechunk 2, working, snapshots converted | Make sure no other process writes, run again with `no_other_writers=True` (`--no-other-writers`) |
| Another process keeps writing although `no_other_writers=True` | `upgrade-other-writer` | Icechunk 2, working | Stop the other writers, run the upgrade again |
| Another run of the upgrade switched the repository while this call, with `discard_converted=True`, was starting | `upgrade-already-switched` | Switched to Icechunk 3, possibly only half way. Nothing was deleted | Run the upgrade again without `discard_converted=True` (without `--discard-converted`) to finish the switch |
| The upgrade stopped during the switch | `upgrade-unfinished`, when the repository is opened | No version can open the repository: "an upgrade of this repository to Icechunk 3 stopped half way" | Run the upgrade again with the storage: `ic.upgrade_icechunk_repository(storage, dry_run=False)`, or `icechunk repo upgrade <alias>` |

An error after the `repo` object was replaced says that the switch stopped half way. Finish it as in the last row, after fixing the cause the error names, or report an issue when the error says so.

## Cleanup

The Icechunk 2 files stay after the switch, so that Icechunk 2.x sessions opened before it keep reading. Delete them when no Icechunk 2 client uses the repository:

```python
report = ic.delete_icechunk_2_files(repo, dry_run=True)
print(report.objects, report.bytes)

report = ic.delete_icechunk_2_files(repo, dry_run=False)
assert report.failed == 0
```

or `icechunk repo delete-icechunk-2-files my-repo [--dry-run]`. It takes `progress` and `log_file` (`--log-file`) as the upgrade does. Its `progress` gets a `CleanupProgress` every few seconds, when the listing ends, and once before the call returns. The default log file is `icechunk-cleanup-<time>.log`.

| Deleted | Kept |
|---|---|
| Icechunk 2 snapshot files, directly under `snapshots/` | The Icechunk 3 snapshots, under `snapshots/<xx>/<yy>/` |
| `manifests/`, `transactions/`, `overwritten/` | `chunks/` |
| Version 1 leftovers: `refs/`, `config.yaml` | `repo` |

The cleanup can be interrupted and run again. If some deletes fail, the report's `failed` counts them and the next run deletes them (if the store keeps failing, the cleanup stops with an error, below): the command line prints its report and exits with status 1. There is no way back after the cleanup.

| Error | `kind` | What to do |
|---|---|---|
| An Icechunk 2.x client changed the repository after the switch. The error lists the snapshots that exist only on the Icechunk 2 side. Nothing is deleted. The Icechunk 3 repository works, but those changes exist only on the Icechunk 2 side | `upgrade-write-after-switch` | Redo the wanted changes with an Icechunk 3 client and stop every Icechunk 2.x client. The cleanup keeps refusing, and the Icechunk 2 files stay, while `repo` holds that Icechunk 2 repo info: there is no way out yet. [Report an issue](https://github.com/earth-mover/icechunk/issues) |
| The repository was not upgraded from Icechunk 2 | `not-upgraded` | Nothing to do |
| The storage is read-only | `read-only-storage` | Open the repository with writable storage, run the cleanup again |
| The store keeps failing the deletes (50 failed batches in a row). Some Icechunk 2 files may remain; the Icechunk 3 repository is not affected | `cleanup-deletes-failing` | Run the cleanup again |

## Garbage collection afterwards

The upgraded repository keeps its chunks in the Icechunk 2 places. Expiration and [garbage collection](../understanding/expiration.md) work as on any Icechunk 3 repository, and garbage collection deletes Icechunk 2 chunks that no snapshot uses any more.

## Not supported

- Repositories on `filesystem_storage`.
- Upgrading a version 1 repository in one call.
- Moving the chunks to the places Icechunk 3 gives new chunks.
- Undoing the upgrade.
- Repairing a repository that was damaged before the upgrade.
