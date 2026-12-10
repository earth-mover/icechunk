# Python API Reference

The `icechunk` package provides `Repository` — the main entry point — and a few commonly-used exceptions and utilities directly in the top-level namespace. Everything else is organized into submodules.

```python
import icechunk as ic

# Top-level: Repository, storage factories, exceptions, utilities
repo = ic.Repository.create(ic.s3_storage(bucket="my-bucket", prefix="my-prefix", from_env=True))

# Submodules for everything else
config = ic.config.RepositoryConfig(...)
solver = ic.conflicts.BasicConflictSolver(...)
```

## Submodules

| Module | Description |
|--------|-------------|
| [`icechunk.config`](config.md) | Repository configuration, manifest settings, compression, caching |
| [`icechunk.conflicts`](conflicts.md) | Conflict detection and resolution |
| [`icechunk.credentials`](credentials.md) | Credential types and factories for S3, GCS, Azure |
| [`icechunk.ops`](ops.md) | Operation types: updates, garbage collection summaries |
| [`icechunk.session`](session.md) | Sessions for reading and writing data |
| [`icechunk.snapshots`](snapshots.md) | Snapshot metadata, diffs, manifest file info |
| [`icechunk.storage`](storage.md) | Storage backends and configuration |
| [`icechunk.virtual`](virtual.md) | Virtual chunk containers |
| [`icechunk.xarray`](xarray.md) | Xarray integration |
| [`icechunk.dask`](dask.md) | Dask integration |

## Top-level API

The following classes, exceptions, and utilities are available directly in the `icechunk` namespace and are not part of any submodule.

| Name | Kind | Description |
|------|------|-------------|
| [`Repository`](#icechunkrepository) | class | Main entry point for creating and opening repositories |
| [`IcechunkStore`](#icechunkicechunkstore) | class | Zarr-compatible store backed by an Icechunk session |
| [`IcechunkError`](#icechunkerror) | exception | Base exception for Icechunk errors |
| [Exception subclasses](#exceptions) | exception | The full tree: `ConflictError`, `NotFoundError`, `StorageError`, ... — see the [error handling guide](../guides/error-handling.md) |
| [`ErrorKind`](#icechunkerrorkind) | enum | Stable machine-readable codes carried by every error |
| [`print_debug_info`](#print_debug_info) | function | Print versions of icechunk and related packages |
| [`upgrade_icechunk_repository`](#icechunk.upgrade_icechunk_repository) | function | Upgrade a repository to the next spec version: see [Migrate to 3.0](migration-3.md) |
| [`delete_icechunk_2_files`](#icechunk.delete_icechunk_2_files) | function | Delete the Icechunk 2 files of an upgraded repository |
| [`UpgradeProgress`](ops.md#icechunk.ops.UpgradeProgress), [`CleanupProgress`](ops.md#icechunk.ops.CleanupProgress) | class | Progress values the two functions pass to a `progress` callback |
| [`CleanupReport`](ops.md#icechunk.ops.CleanupReport), [`CleanupDirectory`](ops.md#icechunk.ops.CleanupDirectory) | class | What `delete_icechunk_2_files` deleted |
| [`supported_spec_versions`](#supported_spec_versions) | function | List supported spec versions |

---

## `icechunk.Repository`

::: icechunk.Repository

## `icechunk.IcechunkStore`

::: icechunk.store.IcechunkStore

## Exceptions

All Icechunk exceptions derive from `IcechunkError`; see the
[error handling guide](../guides/error-handling.md) for the full tree and
usage examples.

::: icechunk.IcechunkError

::: icechunk.ConflictError

::: icechunk.RebaseFailedError

::: icechunk.NotFoundError

::: icechunk.NodeNotFoundError

::: icechunk.SnapshotNotFoundError

::: icechunk.RefNotFoundError

::: icechunk.RepositoryNotFoundError

::: icechunk.AlreadyExistsError

::: icechunk.ReadOnlyError

::: icechunk.InvalidInputError

::: icechunk.SessionStateError

::: icechunk.StorageError

::: icechunk.FormatError

::: icechunk.InternalError

## `icechunk.ErrorKind`

::: icechunk.ErrorKind

## Top-level utilities

::: icechunk.print_debug_info

::: icechunk.upgrade_icechunk_repository

::: icechunk.delete_icechunk_2_files

::: icechunk.supported_spec_versions
