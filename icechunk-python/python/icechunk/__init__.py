# module
import os
from collections.abc import Callable
from typing import Literal

from icechunk._exceptions import (
    AlreadyExistsError,
    ErrorKind,
    FormatError,
    InternalError,
    InvalidInputError,
    NodeNotFoundError,
    NotFoundError,
    ReadOnlyError,
    RefNotFoundError,
    RepositoryNotFoundError,
    SessionStateError,
    SnapshotNotFoundError,
    StorageError,
)
from icechunk._icechunk_python import (
    ChunkType,
    ConflictError,
    IcechunkError,
    MergeFailedError,
    RebaseFailedError,
    RepoAvailability,
    RepoStatus,
    SessionMode,
    SpecVersion,
    __version__,
    _delete_icechunk_2_files,
    _upgrade_icechunk_repository,
    spec_version,
    user_agent,
)
from icechunk.config import (
    Attribution,
    CachingConfig,
    CompressionAlgorithm,
    CompressionConfig,
    FeatureFlag,
    ManifestConfig,
    ManifestPreloadCondition,
    ManifestPreloadConfig,
    ManifestSplitCondition,
    ManifestSplitDimCondition,
    ManifestSplittingConfig,
    ManifestVirtualChunkLocationCompressionConfig,
    ObjectStoreConfig,
    RepositoryConfig,
    initialize_logs,
    set_logs_destination,
    set_logs_filter,
    shutdown_telemetry,
)
from icechunk.conflicts import (
    BasicConflictSolver,
    Conflict,
    ConflictDetector,
    ConflictSolver,
    ConflictType,
    VersionSelection,
)
from icechunk.credentials import (
    AnyAzureCredential,
    AnyAzureStaticCredential,
    AnyCredential,
    AnyGcsCredential,
    AnyGcsStaticCredential,
    AnyS3Credential,
    AzureCredentials,
    AzureRefreshableCredential,
    AzureStaticCredentials,
    Credentials,
    GcsBearerCredential,
    GcsCredentials,
    GcsStaticCredentials,
    S3Credentials,
    S3StaticCredentials,
    azure_anonymous_credentials,
    azure_credentials,
    azure_from_env_credentials,
    azure_refreshable_credentials,
    azure_static_credentials,
    containers_credentials,
    gcs_credentials,
    gcs_from_env_credentials,
    gcs_refreshable_credentials,
    gcs_static_credentials,
    s3_anonymous_credentials,
    s3_credentials,
    s3_from_env_credentials,
    s3_refreshable_credentials,
    s3_static_credentials,
)
from icechunk.merge import (
    ArrayRef,
    BasicMergeConflictResolver,
    BatchConflictPolicy,
    Cause,
    ChunkCollision,
    ChunkResolution,
    ChunksConflict,
    ChunksResolution,
    MergeBatchResult,
    MergeConflictResolver,
    MetadataConflict,
    MetadataResolution,
    NodeConflict,
    NodeResolution,
    ResolvedChunkRef,
    Side,
    SolverContext,
    UnresolvedMergeConflict,
)
from icechunk.ops import (
    CleanupDirectory,
    CleanupProgress,
    CleanupReport,
    GCSummary,
    Update,
    UpdateType,
    UpgradeProgress,
)
from icechunk.query import (
    And,
    Eq,
    IndexDefinition,
    Missing,
    Or,
    Query,
    Range,
    UnsupportedIndex,
)
from icechunk.repository import Repository
from icechunk.session import ForkSession, Session
from icechunk.snapshots import (
    AncestryGraph,
    Diff,
    ManifestFileInfo,
    SnapshotInfo,
)
from icechunk.storage import (
    AnyObjectStoreConfig,
    ChecksumAlgorithm,
    FilesystemStorage,
    MeteredStorage,
    S3Options,
    Storage,
    StorageConcurrencySettings,
    StorageRetriesSettings,
    StorageSettings,
    StorageTimeoutSettings,
    azure_storage,
    filesystem_storage,
    gcs_storage,
    gcs_store,
    hf_storage,
    http_storage,
    http_store,
    in_memory_storage,
    local_filesystem_storage,
    local_filesystem_store,
    r2_storage,
    redirect_storage,
    s3_storage,
    s3_store,
    tigris_storage,
)
from icechunk.store import IcechunkStore
from icechunk.types import CommitMethod
from icechunk.virtual import (
    ChunkRef,
    NativeChunkSpec,
    VirtualChunkContainer,
    VirtualChunkRef,
    VirtualChunkSpec,
)

__all__ = [
    "AlreadyExistsError",
    "AncestryGraph",
    "And",
    "AnyAzureCredential",
    "AnyAzureStaticCredential",
    "AnyCredential",
    "AnyGcsCredential",
    "AnyGcsStaticCredential",
    "AnyObjectStoreConfig",
    "AnyS3Credential",
    "ArrayRef",
    "Attribution",
    "AzureCredentials",
    "AzureRefreshableCredential",
    "AzureStaticCredentials",
    "BasicConflictSolver",
    "BasicMergeConflictResolver",
    "BatchConflictPolicy",
    "CachingConfig",
    "Cause",
    "ChecksumAlgorithm",
    "ChunkCollision",
    "ChunkRef",
    "ChunkResolution",
    "ChunkType",
    "ChunksConflict",
    "ChunksResolution",
    "CleanupDirectory",
    "CleanupProgress",
    "CleanupReport",
    "CommitMethod",
    "CompressionAlgorithm",
    "CompressionConfig",
    "Conflict",
    "ConflictDetector",
    "ConflictError",
    "ConflictSolver",
    "ConflictType",
    "Credentials",
    "Diff",
    "Eq",
    "ErrorKind",
    "FeatureFlag",
    "FilesystemStorage",
    "ForkSession",
    "FormatError",
    "GCSummary",
    "GcsBearerCredential",
    "GcsCredentials",
    "GcsStaticCredentials",
    "IcechunkError",
    "IcechunkStore",
    "IndexDefinition",
    "InternalError",
    "InvalidInputError",
    "ManifestConfig",
    "ManifestFileInfo",
    "ManifestPreloadCondition",
    "ManifestPreloadConfig",
    "ManifestSplitCondition",
    "ManifestSplitDimCondition",
    "ManifestSplittingConfig",
    "ManifestVirtualChunkLocationCompressionConfig",
    "MergeBatchResult",
    "MergeConflictResolver",
    "MergeFailedError",
    "MetadataConflict",
    "MetadataResolution",
    "MeteredStorage",
    "Missing",
    "NativeChunkSpec",
    "NodeConflict",
    "NodeNotFoundError",
    "NodeResolution",
    "NotFoundError",
    "ObjectStoreConfig",
    "Or",
    "Query",
    "Range",
    "ReadOnlyError",
    "RebaseFailedError",
    "RefNotFoundError",
    "RepoAvailability",
    "RepoStatus",
    "Repository",
    "RepositoryConfig",
    "RepositoryNotFoundError",
    "ResolvedChunkRef",
    "S3Credentials",
    "S3Options",
    "S3StaticCredentials",
    "Session",
    "SessionMode",
    "SessionStateError",
    "Side",
    "SnapshotInfo",
    "SnapshotNotFoundError",
    "SolverContext",
    "SpecVersion",
    "Storage",
    "StorageConcurrencySettings",
    "StorageError",
    "StorageRetriesSettings",
    "StorageSettings",
    "StorageTimeoutSettings",
    "UnresolvedMergeConflict",
    "UnsupportedIndex",
    "Update",
    "UpdateType",
    "UpgradeProgress",
    "VersionSelection",
    "VirtualChunkContainer",
    "VirtualChunkRef",
    "VirtualChunkSpec",
    "__version__",
    "azure_anonymous_credentials",
    "azure_credentials",
    "azure_from_env_credentials",
    "azure_refreshable_credentials",
    "azure_static_credentials",
    "azure_storage",
    "containers_credentials",
    "delete_icechunk_2_files",
    "filesystem_storage",
    "gcs_credentials",
    "gcs_from_env_credentials",
    "gcs_refreshable_credentials",
    "gcs_static_credentials",
    "gcs_storage",
    "gcs_store",
    "hf_storage",
    "http_storage",
    "http_store",
    "in_memory_storage",
    "initialize_logs",
    "local_filesystem_storage",
    "local_filesystem_store",
    "print_debug_info",
    "r2_storage",
    "redirect_storage",
    "s3_anonymous_credentials",
    "s3_credentials",
    "s3_from_env_credentials",
    "s3_refreshable_credentials",
    "s3_static_credentials",
    "s3_storage",
    "s3_store",
    "set_logs_destination",
    "set_logs_filter",
    "shutdown_telemetry",
    "spec_version",
    "tigris_storage",
    "upgrade_icechunk_repository",
    "user_agent",
]


def print_debug_info() -> None:
    import platform
    from importlib import import_module

    print(f"platform:  {platform.platform()}")
    print(f"python:  {platform.python_version()}")
    print(f"icechunk:  {__version__}")
    for package in ["zarr", "numcodecs", "xarray", "virtualizarr"]:
        try:
            print(f"{package}:  {import_module(package).__version__}")
        except ModuleNotFoundError:
            continue


class _InvalidatedRepository:
    """Sentinel replacing a PyRepository after migration to prevent stale usage."""

    def __getattr__(self, name: str) -> object:
        raise RuntimeError(
            "This repository has been invalidated by upgrade_icechunk_repository(). "
            "Use the new Repository object returned by that function instead."
        )


def upgrade_icechunk_repository(
    repo: Repository | Storage,
    *,
    dry_run: bool,
    switch: bool = True,
    check: Literal["tips", "all", "none"] = "tips",
    discard_converted: bool = False,
    no_other_writers: bool = False,
    progress: Callable[[UpgradeProgress], None] | None = None,
    log_file: str | os.PathLike[str] | None = None,
    config: RepositoryConfig | None = None,
    delete_unused_v1_files: bool = True,
    prefetch_concurrency: int | None = None,
    read_ahead_bytes: int | None = None,
    concurrency: int | None = None,
) -> Repository:
    """
    Upgrade a repository to the next version of the Icechunk format.

    The function picks the upgrade from the repository's spec version:
    1 → 2 (Icechunk 1.x to 2.x) or 2 → 3 (Icechunk 2.x to 3.x). A version 1
    repository takes two calls.

    **2 → 3.** The upgrade writes the Icechunk 3 form of every snapshot next to
    the Icechunk 2 files. The repository stays in use meanwhile, writers
    included. Then it switches the repository to Icechunk 3. After the switch,
    Icechunk 2.x clients can't open it. The call can be interrupted and run
    again: it converts only what is new. The Icechunk 2 files stay until
    `delete_icechunk_2_files` deletes them. To upgrade a repository on a
    filesystem, open it with `local_filesystem_storage`: `filesystem_storage`
    holds Icechunk 3 repositories only. See the "Migrate to 3.0" page of the
    documentation.

    On a terminal the upgrade shows its progress and sends logs to a file.
    Pass `progress` to receive the progress values instead, and `log_file`
    to send logs to a file in every case.

    **1 → 2.** This is an administrative operation, and must be executed in
    isolation from other readers and writers. It only reads and writes
    repository metadata. It is usually fast, but it can take several minutes
    for thousands of snapshots.

    Returns a new Repository object. After a real run (`dry_run=False`) the
    object passed in can't be used any more. The new object has the
    configuration of the old one. It has no credentials for virtual chunks:
    if you need them, open the repository again with `Repository.open`.

    Parameters
    ----------
    repo : Repository or Storage
        The repository to upgrade. Pass the storage instead when the
        repository can't be opened because a 2 → 3 upgrade stopped in the
        middle of the switch: the call finishes it.
    dry_run : bool
        If True, write nothing. For 2 → 3 the summary reports how many
        snapshots would be converted and how much must be read.
    switch : bool, optional
        2 → 3 only. If False, convert the snapshots and stop: the repository
        stays Icechunk 2. Garbage collection and expiration stay disabled
        until a later call switches.
    check : {"tips", "all", "none"}, optional
        2 → 3 only. Which converted snapshots are compared with their
        Icechunk 2 form before the switch: every branch and tag tip (the
        default), every snapshot, or none.
    discard_converted : bool, optional
        2 → 3 only. Delete the snapshots an earlier run converted and convert
        them again. Needed when the upgrade reports stale conversions. Never
        use it while another upgrade of the repository runs: it can delete
        objects of the Icechunk 3 repository the other run switched to.
    no_other_writers : bool, optional
        2 → 3 only. States that no other process writes to the repository.
        Needed for the switch on a storage configured without conditional
        writes, where the upgrade can't detect another writer.
    progress : callable, optional
        2 → 3 only. Called with an `UpgradeProgress` every few seconds, when
        each phase starts and ends, and once before the call returns. With
        a callback no progress display is shown. An exception in it is logged
        once and doesn't stop the upgrade.
    log_file : str or path-like, optional
        2 → 3 only. Where logs go during the call. Given, logs go there in
        every case. Not given, logs go to a file only while the progress
        display is shown: `icechunk-upgrade-<time>.log` in the working
        directory.
    config : RepositoryConfig, optional
        2 → 3 only, with a Storage: the configuration to open the repository
        with, as `Repository.open` takes it. A Repository brings its own.
    delete_unused_v1_files : bool, optional
        1 → 2 only. If True (the default), delete unused v1 files after
        upgrading.
    prefetch_concurrency : int or None, optional
        1 → 2 only. Number of snapshots to prefetch concurrently. Defaults
        to 64. Lower this value for repositories that cannot fit many
        snapshots in memory.
    read_ahead_bytes : int or None, optional
        2 → 3 only. Memory for chunk refs read ahead of their write, shared
        by the snapshots converted at once. Defaults to 1 GiB. Raise it on a
        machine with many cores to read more arrays at once. The upgrade can
        use several times this much memory.
    concurrency : int or None, optional
        2 → 3 only. Snapshots converted at once, and arrays compared at once
        by the check. Defaults to 8.

    Returns
    -------
    Repository
        A freshly opened repository: the next spec version after a completed
        upgrade, the same version after a dry run or after `switch=False`.
    """
    target = repo._repository if isinstance(repo, Repository) else repo
    new_repo = _upgrade_icechunk_repository(
        target,
        dry_run=dry_run,
        switch=switch,
        check=check,
        discard_converted=discard_converted,
        no_other_writers=no_other_writers,
        progress=progress,
        log_file=log_file,
        config=config,
        delete_unused_v1_files=delete_unused_v1_files,
        prefetch_concurrency=prefetch_concurrency,
        read_ahead_bytes=read_ahead_bytes,
        concurrency=concurrency,
    )
    if isinstance(repo, Repository) and not dry_run:
        repo._repository = _InvalidatedRepository()  # type: ignore[assignment]
    return Repository(new_repo)


def delete_icechunk_2_files(
    repo: Repository,
    *,
    dry_run: bool,
    progress: Callable[[CleanupProgress], None] | None = None,
    log_file: str | os.PathLike[str] | None = None,
) -> CleanupReport:
    """
    Delete the Icechunk 2 files of a repository upgraded to Icechunk 3.

    `upgrade_icechunk_repository` keeps the Icechunk 2 files. Run this when no
    Icechunk 2 client uses the repository any more: sessions that 2.x clients
    opened before the switch stop working. There is no way back afterwards.

    It deletes the Icechunk 2 snapshot files, manifests, transaction logs and
    old copies of the repository info, and the leftovers of version 1. It
    keeps the chunks and the `repo` object. It can be interrupted and run
    again.

    If an Icechunk 2 client wrote to the repository after the switch, nothing
    is deleted and the error lists the snapshots that exist only on the
    Icechunk 2 side.

    Parameters
    ----------
    repo : Repository
        The upgraded repository.
    dry_run : bool
        If True, delete nothing and report the objects and bytes per
        directory.
    progress : callable, optional
        Called with a `CleanupProgress` every few seconds, when the listing
        ends, and once before the call returns. With a callback no progress
        display is shown.
    log_file : str or path-like, optional
        Where logs go during the call. Given, logs go there in every case.
        Not given, logs go to a file only while the progress display is
        shown: `icechunk-cleanup-<time>.log` in the working directory.

    Returns
    -------
    CleanupReport
        What was deleted, or would be, per directory.
    """
    return _delete_icechunk_2_files(
        repo._repository, dry_run=dry_run, progress=progress, log_file=log_file
    )


def supported_spec_versions() -> list[SpecVersion]:
    return [SpecVersion.v3, SpecVersion.v2, SpecVersion.v1]


initialize_logs()
