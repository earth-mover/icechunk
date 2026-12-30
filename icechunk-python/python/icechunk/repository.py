import datetime
import json
import warnings
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any, Literal, Self, cast

from icechunk._icechunk_python import (
    AncestryGraph,
    AsyncCloseableIterator,
    ChunkStorageStats,
    PyRepository,
    RepoStatus,
    SpecVersion,
)
from icechunk.config import Attribution, FeatureFlag, RepositoryConfig
from icechunk.conflicts import ConflictSolver
from icechunk.credentials import AnyCredential
from icechunk.merge import (
    BatchConflictPolicy,
    MergeBatchResult,
    MergeConflictResolver,
    Side,
    resolver_args,
)
from icechunk.ops import GCSummary, Update
from icechunk.session import Session
from icechunk.snapshots import Diff, ManifestFileInfo, SnapshotInfo
from icechunk.storage import Storage, StorageSettings
from icechunk.store import IcechunkStore
from icechunk.types import CommitMethod


def _none_credential_guidance(scheme: str) -> tuple[str, str]:
    """The explicit replacement expression and (for S3) a security note for a deprecated
    `None` credential, keyed by the container's url prefix scheme.

    Scheme matching is reliable because icechunk enforces scheme/store correspondence
    when containers are created: `s3://`/`tigris://` are exactly the S3-family stores
    (including S3-compatible), `gs://`/`gcs://` GCS, `az://`/`azure://`/`abfs://` Azure,
    `http(s)://` HTTP, and `file://` local.
    """
    if scheme in ("s3", "tigris"):
        # FromEnv preserves the current `None` behaviour; use ic.s3_anonymous_credentials()
        # for public buckets instead.
        return "ic.Credentials.S3(ic.S3Credentials.FromEnv())", (
            " Note that `None` currently reads credentials from your environment "
            "(or uses anonymous access), which can expose private credentials."
        )
    if scheme in ("gs", "gcs"):
        return "ic.Credentials.Gcs(ic.GcsCredentials.Anonymous())", ""
    if scheme in ("az", "azure", "abfs"):
        return "ic.Credentials.Azure(ic.AzureCredentials.FromEnv())", ""
    if scheme == "file":
        return "ic.credentials.LocalFileSystemAccess", ""
    if scheme in ("http", "https"):
        return "ic.credentials.HttpAccess", ""
    # Not a supported virtual-chunk container scheme; `...` is a placeholder.
    return "...", ""


def _warn_on_none_virtual_chunk_credentials(
    authorize_virtual_chunk_access: dict[str, "AnyCredential | None"] | None,
) -> None:
    """Emit a deprecation warning for any `None` credential in the authorization map.

    `None` is overloaded and silently permissive (icechunk#2194); it is being replaced by
    explicit per-backend sentinels and will be rejected in a future release.
    """
    if not authorize_virtual_chunk_access:
        return
    issue = "https://github.com/earth-mover/icechunk/issues/2194"
    for url_prefix, cred in authorize_virtual_chunk_access.items():
        if cred is not None:
            continue
        scheme = url_prefix.split("://", 1)[0]
        replacement, security_note = _none_credential_guidance(scheme)
        example = (
            'authorize_virtual_chunk_access={"' + url_prefix + '": ' + replacement + "}"
        )
        warnings.warn(
            f"Passing `None` in `authorize_virtual_chunk_access` for container "
            f"`{url_prefix}` is deprecated and will be unsupported in a future release; "
            f"pass an explicit credential or no-auth sentinel instead. For example:\n"
            f"    {example}{security_note} See {issue} for details.",
            DeprecationWarning,
            stacklevel=3,
        )


class Repository:
    """An Icechunk repository."""

    _repository: PyRepository

    def __init__(self, repository: PyRepository):
        self._repository = repository

    def __repr__(self) -> str:
        return repr(self._repository)

    def __str__(self) -> str:
        return str(self._repository)

    def _repr_html_(self) -> str:
        return self._repository._repr_html_()

    @classmethod
    def create(
        cls,
        storage: Storage,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, AnyCredential | None] | None = None,
        spec_version: SpecVersion | int | None = None,
        check_clean_root: bool = True,
        attribution: Attribution | None = None,
    ) -> Self:
        """
        Create a new Icechunk repository.
        If one already exists at the given store location, an error will be raised.

        !!! warning
            Attempting to create a Repo concurrently in the same location from multiple processes is not safe.
            Instead, create a Repo once and then open it concurrently.

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        config : RepositoryConfig, optional
            The repository configuration. If not provided, a default configuration will be used.
        authorize_virtual_chunk_access : dict[str, AnyCredential | None], optional
            Authorize Icechunk to access virtual chunks in these containers. A mapping
            from container url_prefix to the credentials to use to access chunks in
            that container. Keys are matched exactly against the configured containers'
            url_prefix, not by prefix (e.g., authorizing ``s3://bucket/`` does not authorize a
            container defined at ``s3://bucket/sub/``). Keys that match no container
            are ignored. Each value should be an explicit credential or no-auth
            sentinel: e.g. ``S3Credentials.FromEnv()`` / ``s3_anonymous_credentials()``
            for S3, or the ``icechunk.credentials.LocalFileSystemAccess`` /
            ``icechunk.credentials.HttpAccess`` sentinels for ``file://`` and
            ``http(s)://`` containers. Passing ``None`` is deprecated and will be
            unsupported in a future release: it silently reads credentials from the
            environment (or uses anonymous access), which can expose private credentials.
            As a security measure, Icechunk will block access to virtual chunks if the
            container is not authorized using this argument.
        spec_version : SpecVersion, optional
            Use this version of the spec for the new repository. If not passed, the latest version
            of the spec that was available before the library version release will be used.
        attribution : Attribution, optional
            Labels icechunk adds to the ``User-Agent`` of every request it makes for
            this repository, so the bucket owner can attribute traffic in access logs.
            The array path and chunk coordinates are always added; this adds which
            software is talking to the bucket (``client``), what it is doing
            (``workload``) and on whose behalf (``principal``).

        Returns
        -------
        Self
            An instance of the Repository class.
        """
        _warn_on_none_virtual_chunk_credentials(authorize_virtual_chunk_access)
        return cls(
            PyRepository.create(
                storage,
                config=config,
                authorize_virtual_chunk_access=authorize_virtual_chunk_access,
                spec_version=spec_version,
                check_clean_root=check_clean_root,
                attribution=attribution,
            )
        )

    @classmethod
    async def create_async(
        cls,
        storage: Storage,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, AnyCredential | None] | None = None,
        spec_version: SpecVersion | int | None = None,
        check_clean_root: bool = True,
        attribution: Attribution | None = None,
    ) -> Self:
        """
        Create a new Icechunk repository asynchronously.
        If one already exists at the given store location, an error will be raised.

        !!! warning
            Attempting to create a Repo concurrently in the same location from multiple processes is not safe.
            Instead, create a Repo once and then open it concurrently.

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        config : RepositoryConfig, optional
            The repository configuration. If not provided, a default configuration will be used.
        authorize_virtual_chunk_access : dict[str, AnyCredential | None], optional
            Authorize Icechunk to access virtual chunks in these containers. A mapping
            from container url_prefix to the credentials to use to access chunks in
            that container. Keys are matched exactly against the configured containers'
            url_prefix, not by prefix (e.g., authorizing ``s3://bucket/`` does not authorize a
            container defined at ``s3://bucket/sub/``). Keys that match no container
            are ignored. Each value should be an explicit credential or no-auth
            sentinel: e.g. ``S3Credentials.FromEnv()`` / ``s3_anonymous_credentials()``
            for S3, or the ``icechunk.credentials.LocalFileSystemAccess`` /
            ``icechunk.credentials.HttpAccess`` sentinels for ``file://`` and
            ``http(s)://`` containers. Passing ``None`` is deprecated and will be
            unsupported in a future release: it silently reads credentials from the
            environment (or uses anonymous access), which can expose private credentials.
            As a security measure, Icechunk will block access to virtual chunks if the
            container is not authorized using this argument.
        spec_version : SpecVersion, optional
            Use this version of the spec for the new repository. If not passed, the latest version
            of the spec that was available before the library version release will be used.
        attribution : Attribution, optional
            Labels icechunk adds to the ``User-Agent`` of every request it makes for
            this repository, so the bucket owner can attribute traffic in access logs.
            The array path and chunk coordinates are always added; this adds which
            software is talking to the bucket (``client``), what it is doing
            (``workload``) and on whose behalf (``principal``).

        Returns
        -------
        Self
            An instance of the Repository class.
        """
        _warn_on_none_virtual_chunk_credentials(authorize_virtual_chunk_access)
        return cls(
            await PyRepository.create_async(
                storage,
                config=config,
                authorize_virtual_chunk_access=authorize_virtual_chunk_access,
                spec_version=spec_version,
                check_clean_root=check_clean_root,
                attribution=attribution,
            )
        )

    @classmethod
    def open(
        cls,
        storage: Storage,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, AnyCredential | None] | None = None,
        attribution: Attribution | None = None,
        freshness: Literal["current", "recent"] = "current",
    ) -> Self:
        """
        Open an existing Icechunk repository.

        If no repository exists at the given storage location, an error will be raised.

        !!! warning
            This method must be used with care in a multiprocessing context.
            Read more in our [Parallel Write Guide](../understanding/parallel.md#uncooperative-distributed-writes).

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        config : RepositoryConfig, optional
            The repository settings. If not provided, a default configuration will be
            loaded from the repository.
        authorize_virtual_chunk_access : dict[str, AnyCredential | None], optional
            Authorize Icechunk to access virtual chunks in these containers. A mapping
            from container url_prefix to the credentials to use to access chunks in
            that container. Keys are matched exactly against the configured containers'
            url_prefix, not by prefix (e.g., authorizing ``s3://bucket/`` does not authorize a
            container defined at ``s3://bucket/sub/``). Keys that match no container
            are ignored. Each value should be an explicit credential or no-auth
            sentinel: e.g. ``S3Credentials.FromEnv()`` / ``s3_anonymous_credentials()``
            for S3, or the ``icechunk.credentials.LocalFileSystemAccess`` /
            ``icechunk.credentials.HttpAccess`` sentinels for ``file://`` and
            ``http(s)://`` containers. Passing ``None`` is deprecated and will be
            unsupported in a future release: it silently reads credentials from the
            environment (or uses anonymous access), which can expose private credentials.
            As a security measure, Icechunk will block access to virtual chunks if the
            container is not authorized using this argument.
        attribution : Attribution, optional
            Labels icechunk adds to the ``User-Agent`` of every request it makes for
            this repository, so the bucket owner can attribute traffic in access logs.
            The array path and chunk coordinates are always added; this adds which
            software is talking to the bucket (``client``), what it is doing
            (``workload``) and on whose behalf (``principal``).
        freshness : Literal["current", "recent"], optional
            ``"current"`` (default) reads the current version; ``"recent"`` reads the
            copy of a recent version in one round trip, possibly stale. On filesystem
            storage that copy can lag, so ``"recent"`` checks for newer versions like
            ``"current"``. Writes are safe in both modes.

        Returns
        -------
        Self
            An instance of the Repository class.
        """
        _warn_on_none_virtual_chunk_credentials(authorize_virtual_chunk_access)
        return cls(
            PyRepository.open(
                storage,
                config=config,
                authorize_virtual_chunk_access=authorize_virtual_chunk_access,
                attribution=attribution,
                freshness=freshness,
            )
        )

    @classmethod
    async def open_async(
        cls,
        storage: Storage,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, AnyCredential | None] | None = None,
        attribution: Attribution | None = None,
        freshness: Literal["current", "recent"] = "current",
    ) -> Self:
        """
        Open an existing Icechunk repository asynchronously.

        If no repository exists at the given storage location, an error will be raised.

        !!! warning
            This method must be used with care in a multiprocessing context.
            Read more in our [Parallel Write Guide](../understanding/parallel.md#uncooperative-distributed-writes).

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        config : RepositoryConfig, optional
            The repository settings. If not provided, a default configuration will be
            loaded from the repository.
        authorize_virtual_chunk_access : dict[str, AnyCredential | None], optional
            Authorize Icechunk to access virtual chunks in these containers. A mapping
            from container url_prefix to the credentials to use to access chunks in
            that container. Keys are matched exactly against the configured containers'
            url_prefix, not by prefix (e.g., authorizing ``s3://bucket/`` does not authorize a
            container defined at ``s3://bucket/sub/``). Keys that match no container
            are ignored. Each value should be an explicit credential or no-auth
            sentinel: e.g. ``S3Credentials.FromEnv()`` / ``s3_anonymous_credentials()``
            for S3, or the ``icechunk.credentials.LocalFileSystemAccess`` /
            ``icechunk.credentials.HttpAccess`` sentinels for ``file://`` and
            ``http(s)://`` containers. Passing ``None`` is deprecated and will be
            unsupported in a future release: it silently reads credentials from the
            environment (or uses anonymous access), which can expose private credentials.
            As a security measure, Icechunk will block access to virtual chunks if the
            container is not authorized using this argument.
        attribution : Attribution, optional
            Labels icechunk adds to the ``User-Agent`` of every request it makes for
            this repository, so the bucket owner can attribute traffic in access logs.
            The array path and chunk coordinates are always added; this adds which
            software is talking to the bucket (``client``), what it is doing
            (``workload``) and on whose behalf (``principal``).
        freshness : Literal["current", "recent"], optional
            ``"current"`` (default) reads the current version; ``"recent"`` reads the
            copy of a recent version in one round trip, possibly stale. On filesystem
            storage that copy can lag, so ``"recent"`` checks for newer versions like
            ``"current"``. Writes are safe in both modes.

        Returns
        -------
        Self
            An instance of the Repository class.
        """
        _warn_on_none_virtual_chunk_credentials(authorize_virtual_chunk_access)
        return cls(
            await PyRepository.open_async(
                storage,
                config=config,
                authorize_virtual_chunk_access=authorize_virtual_chunk_access,
                attribution=attribution,
                freshness=freshness,
            )
        )

    @classmethod
    def open_or_create(
        cls,
        storage: Storage,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, AnyCredential | None] | None = None,
        create_version: SpecVersion | int | None = None,
        check_clean_root: bool = True,
        attribution: Attribution | None = None,
        freshness: Literal["current", "recent"] = "current",
    ) -> Self:
        """
        Open an existing Icechunk repository or create a new one if it does not exist.

        !!! warning
            This method must be used with care in a multiprocessing context.
            Read more in our [Parallel Write Guide](../understanding/parallel.md#uncooperative-distributed-writes).

            Attempting to create a Repo concurrently in the same location from multiple processes is not safe.
            Instead, create a Repo once and then open it concurrently.

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        config : RepositoryConfig, optional
            The repository settings. If not provided, a default configuration will be
            loaded from the repository.
        authorize_virtual_chunk_access : dict[str, AnyCredential | None], optional
            Authorize Icechunk to access virtual chunks in these containers. A mapping
            from container url_prefix to the credentials to use to access chunks in
            that container. Keys are matched exactly against the configured containers'
            url_prefix, not by prefix (e.g., authorizing ``s3://bucket/`` does not authorize a
            container defined at ``s3://bucket/sub/``). Keys that match no container
            are ignored. Each value should be an explicit credential or no-auth
            sentinel: e.g. ``S3Credentials.FromEnv()`` / ``s3_anonymous_credentials()``
            for S3, or the ``icechunk.credentials.LocalFileSystemAccess`` /
            ``icechunk.credentials.HttpAccess`` sentinels for ``file://`` and
            ``http(s)://`` containers. Passing ``None`` is deprecated and will be
            unsupported in a future release: it silently reads credentials from the
            environment (or uses anonymous access), which can expose private credentials.
            As a security measure, Icechunk will block access to virtual chunks if the
            container is not authorized using this argument.
        create_version : SpecVersion, optional
            Use this version of the spec for the new repository, if it needs to be created.
            If not passed, the latest version of the spec that was available before the
            library version release will be used.
        attribution : Attribution, optional
            Labels icechunk adds to the ``User-Agent`` of every request it makes for
            this repository, so the bucket owner can attribute traffic in access logs.
            The array path and chunk coordinates are always added; this adds which
            software is talking to the bucket (``client``), what it is doing
            (``workload``) and on whose behalf (``principal``).
        freshness : Literal["current", "recent"], optional
            ``"current"`` (default) reads the current version; ``"recent"`` reads the
            copy of a recent version in one round trip, possibly stale. On filesystem
            storage that copy can lag, so ``"recent"`` checks for newer versions like
            ``"current"``. Writes are safe in both modes.


        Returns
        -------
        Self
            An instance of the Repository class.
        """
        _warn_on_none_virtual_chunk_credentials(authorize_virtual_chunk_access)
        return cls(
            PyRepository.open_or_create(
                storage,
                config=config,
                authorize_virtual_chunk_access=authorize_virtual_chunk_access,
                create_version=create_version,
                check_clean_root=check_clean_root,
                attribution=attribution,
                freshness=freshness,
            )
        )

    @classmethod
    async def open_or_create_async(
        cls,
        storage: Storage,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, AnyCredential | None] | None = None,
        create_version: SpecVersion | int | None = None,
        check_clean_root: bool = True,
        attribution: Attribution | None = None,
        freshness: Literal["current", "recent"] = "current",
    ) -> Self:
        """
        Open an existing Icechunk repository or create a new one if it does not exist (async version).

        !!! warning
            This method must be used with care in a multiprocessing context.
            Read more in our [Parallel Write Guide](../understanding/parallel.md#uncooperative-distributed-writes).

            Attempting to create a Repo concurrently in the same location from multiple processes is not safe.
            Instead, create a Repo once and then open it concurrently.

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        config : RepositoryConfig, optional
            The repository settings. If not provided, a default configuration will be
            loaded from the repository.
        authorize_virtual_chunk_access : dict[str, AnyCredential | None], optional
            Authorize Icechunk to access virtual chunks in these containers. A mapping
            from container url_prefix to the credentials to use to access chunks in
            that container. Keys are matched exactly against the configured containers'
            url_prefix, not by prefix (e.g., authorizing ``s3://bucket/`` does not authorize a
            container defined at ``s3://bucket/sub/``). Keys that match no container
            are ignored. Each value should be an explicit credential or no-auth
            sentinel: e.g. ``S3Credentials.FromEnv()`` / ``s3_anonymous_credentials()``
            for S3, or the ``icechunk.credentials.LocalFileSystemAccess`` /
            ``icechunk.credentials.HttpAccess`` sentinels for ``file://`` and
            ``http(s)://`` containers. Passing ``None`` is deprecated and will be
            unsupported in a future release: it silently reads credentials from the
            environment (or uses anonymous access), which can expose private credentials.
            As a security measure, Icechunk will block access to virtual chunks if the
            container is not authorized using this argument.
        create_version : SpecVersion, optional
            Use this version of the spec for the new repository, if it needs to be created.
            If not passed, the latest version of the spec that was available before the
            library version release will be used.
        attribution : Attribution, optional
            Labels icechunk adds to the ``User-Agent`` of every request it makes for
            this repository, so the bucket owner can attribute traffic in access logs.
            The array path and chunk coordinates are always added; this adds which
            software is talking to the bucket (``client``), what it is doing
            (``workload``) and on whose behalf (``principal``).
        freshness : Literal["current", "recent"], optional
            ``"current"`` (default) reads the current version; ``"recent"`` reads the
            copy of a recent version in one round trip, possibly stale. On filesystem
            storage that copy can lag, so ``"recent"`` checks for newer versions like
            ``"current"``. Writes are safe in both modes.

        Returns
        -------
        Self
            An instance of the Repository class.
        """
        _warn_on_none_virtual_chunk_credentials(authorize_virtual_chunk_access)
        return cls(
            await PyRepository.open_or_create_async(
                storage,
                config=config,
                authorize_virtual_chunk_access=authorize_virtual_chunk_access,
                create_version=create_version,
                check_clean_root=check_clean_root,
                attribution=attribution,
                freshness=freshness,
            )
        )

    @staticmethod
    def exists(
        storage: Storage,
        storage_settings: StorageSettings | None = None,
    ) -> bool:
        """
        Check if a repository exists at the given storage location.

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        storage_settings : StorageSettings | None
            Optional storage settings to use for the initial storage call.

        Returns
        -------
        bool
            True if the repository exists, False otherwise.
        """
        return PyRepository.exists(storage, storage_settings)

    @staticmethod
    async def exists_async(
        storage: Storage,
        storage_settings: StorageSettings | None = None,
    ) -> bool:
        """
        Check if a repository exists at the given storage location (async version).

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        storage_settings : StorageSettings | None
            Optional storage settings to use for the initial storage call.

        Returns
        -------
        bool
            True if the repository exists, False otherwise.
        """
        return await PyRepository.exists_async(storage, storage_settings)

    @staticmethod
    def fetch_spec_version(
        storage: Storage,
        storage_settings: StorageSettings | None = None,
    ) -> SpecVersion | None:
        """
        Fetch the spec version of a repository without fully opening it.

        This is useful for checking the repository format version before opening,
        for example to know what version of the library is needed to open it.

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        storage_settings : StorageSettings | None
            Optional storage settings to use for the initial storage call.

        Returns
        -------
        SpecVersion | None
            The spec version of the repository if it exists, None if no repository
            exists at the given location.
        """
        return PyRepository.fetch_spec_version(storage, storage_settings)

    @staticmethod
    async def fetch_spec_version_async(
        storage: Storage,
        storage_settings: StorageSettings | None = None,
    ) -> SpecVersion | None:
        """
        Fetch the spec version of a repository without fully opening it (async version).

        This is useful for checking the repository format version before opening,
        for example to know what version of the library is needed to open it.

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.
        storage_settings : StorageSettings | None
            Optional storage settings to use for the initial storage call.

        Returns
        -------
        SpecVersion | None
            The spec version of the repository if it exists, None if no repository
            exists at the given location.
        """
        return await PyRepository.fetch_spec_version_async(storage, storage_settings)

    def __getstate__(self) -> object:
        return {
            "_repository": self._repository.as_bytes(),
        }

    def __setstate__(self, state: object) -> None:
        if not isinstance(state, dict):
            raise ValueError("Invalid repository state")  # noqa: TRY004
        self._repository = PyRepository.from_bytes(state["_repository"])

    @staticmethod
    def fetch_config(storage: Storage) -> RepositoryConfig | None:
        """
        Fetch the configuration for the repository saved in storage.

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.

        Returns
        -------
        RepositoryConfig | None
            The repository configuration if it exists, None otherwise.
        """
        return PyRepository.fetch_config(storage)

    @staticmethod
    async def fetch_config_async(storage: Storage) -> RepositoryConfig | None:
        """
        Fetch the configuration for the repository saved in storage (async version).

        Parameters
        ----------
        storage : Storage
            The storage configuration for the repository.

        Returns
        -------
        RepositoryConfig | None
            The repository configuration if it exists, None otherwise.
        """
        return await PyRepository.fetch_config_async(storage)

    def save_config(self) -> None:
        """
        Save the repository configuration to storage, this configuration will be used in future calls to Repository.open.

        Returns
        -------
        None
        """
        return self._repository.save_config()

    async def save_config_async(self) -> None:
        """
        Save the repository configuration to storage (async version).

        Returns
        -------
        None
        """
        return await self._repository.save_config_async()

    @property
    def config(self) -> RepositoryConfig:
        """
        Get a copy of this repository's config.

        Returns
        -------
        RepositoryConfig
            The repository configuration.
        """
        return self._repository.config()

    @property
    def attribution(self) -> Attribution:
        """
        Get the labels this repository attaches to its requests.

        Returns
        -------
        Attribution
            The repository's request attribution.
        """
        return self._repository.attribution

    @property
    def storage(self) -> Storage:
        """
        Get a copy of this repository's Storage instance.

        Returns
        -------
        Storage
            The repository storage instance.
        """
        return self._repository.storage()

    @property
    def authorized_virtual_container_prefixes(self) -> set[str]:
        """
        Get all authorized virtual chunk container prefixes.

        Returns
        -------
        url_prefixes: set[str]
            The set of authorized url prefixes for each virtual chunk container
        """
        return self._repository.authorized_virtual_container_prefixes

    def reopen(
        self,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, AnyCredential | None] | None = None,
    ) -> Self:
        """
        Reopen the repository with new configuration or credentials.

        Parameters
        ----------
        config : RepositoryConfig, optional
            The new repository configuration. If not provided, uses the existing configuration.
        authorize_virtual_chunk_access : dict[str, AnyCredential | None], optional
            New virtual chunk access credentials.

        Returns
        -------
        Self
            A new Repository instance with the updated configuration.
        """
        _warn_on_none_virtual_chunk_credentials(authorize_virtual_chunk_access)
        return self.__class__(
            self._repository.reopen(
                config=config,
                authorize_virtual_chunk_access=authorize_virtual_chunk_access,
            )
        )

    async def reopen_async(
        self,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, AnyCredential | None] | None = None,
    ) -> Self:
        """
        Reopen the repository with new configuration or credentials (async version).

        Parameters
        ----------
        config : RepositoryConfig, optional
            The new repository configuration. If not provided, uses the existing configuration.
        authorize_virtual_chunk_access : dict[str, AnyCredential | None], optional
            New virtual chunk access credentials.

        Returns
        -------
        Self
            A new Repository instance with the updated configuration.
        """
        _warn_on_none_virtual_chunk_credentials(authorize_virtual_chunk_access)
        return self.__class__(
            await self._repository.reopen_async(
                config=config,
                authorize_virtual_chunk_access=authorize_virtual_chunk_access,
            )
        )

    def set_default_commit_metadata(self, metadata: dict[str, Any]) -> None:
        """
        Set the default commit metadata for the repository. This is useful for providing
        addition static system conexted metadata to all commits.

        When a commit is made, the metadata will be merged with the metadata provided, with any
        duplicate keys being overwritten by the metadata provided in the commit.

        !!! warning
            This metadata is only applied to sessions that are created after this call. Any open
            writable sessions will not be affected and will not use the new default metadata.

        Parameters
        ----------
        metadata : dict[str, Any]
            The default commit metadata. Pass an empty dict to clear the default metadata.
        """
        return self._repository.set_default_commit_metadata(metadata)

    def default_commit_metadata(self) -> dict[str, Any]:
        """
        Get the current configured default commit metadata for the repository.

        Returns
        -------
        dict[str, Any]
            The default commit metadata.
        """
        return self._repository.default_commit_metadata()

    def get_metadata(self) -> dict[str, Any]:
        """
        Get the current configured repository metadata.

        Returns
        -------
        dict[str, Any]
            The repository level metadata.
        """
        return self._repository.get_metadata()

    @property
    def metadata(self) -> dict[str, Any]:
        """
        Get the current configured repository metadata.

        Returns
        -------
        dict[str, Any]
            The repository level metadata.
        """
        return self._repository.get_metadata()

    async def get_metadata_async(self) -> dict[str, Any]:
        """
        Get the current configured repository metadata.

        Returns
        -------
        dict[str, Any]
            The repository level metadata.
        """
        return await self._repository.get_metadata_async()

    def set_metadata(self, metadata: dict[str, Any]) -> None:
        """
        Set the repository metadata, the passed dict will replace the complete metadata.

        If you prefer to only update some metadata values, use Repository.update_metadata

        Parameters
        ----------
        metadata : dict[str, Any]
            The value to use as repository metadata.
        """
        self._repository.set_metadata(metadata)

    async def set_metadata_async(self, metadata: dict[str, Any]) -> None:
        """
        Set the repository metadata, the passed dict will replace the complete metadata.

        If you prefer to only update some metadata values, use Repository.update_metadata

        Parameters
        ----------
        metadata : dict[str, Any]
            The value to use as repository metadata.
        """
        await self._repository.set_metadata_async(metadata)

    def update_metadata(self, metadata: dict[str, Any]) -> dict[str, Any]:
        """
        Update the repository metadata.

        The passed dict will be merged with the current metadata, overriding existing keys.

        Parameters
        ----------
        metadata : dict[str, Any]
            The dict to merge into the repository metadata.
        """
        return self._repository.update_metadata(metadata)

    async def update_metadata_async(self, metadata: dict[str, Any]) -> dict[str, Any]:
        """
        Update the repository metadata.

        The passed dict will be merged with the current metadata, overriding existing keys.

        Parameters
        ----------
        metadata : dict[str, Any]
            The dict to merge into the repository metadata.
        """
        return await self._repository.update_metadata_async(metadata)

    def get_status(self) -> RepoStatus:
        """
        Get the current repository status.

        Returns
        -------
        RepoStatus
            The current status of the repository.
        """
        return self._repository.get_status()

    @property
    def status(self) -> RepoStatus:
        """
        Get the current repository status.

        Returns
        -------
        RepoStatus
            The current status of the repository.
        """
        return self._repository.get_status()

    async def get_status_async(self) -> RepoStatus:
        """
        Get the current repository status (async version).

        Returns
        -------
        RepoStatus
            The current status of the repository.
        """
        return await self._repository.get_status_async()

    def set_status(self, status: RepoStatus) -> None:
        """
        Set the repository status.

        While the status is `RepoAvailability.read_only`, every modification of
        the repository is refused, garbage collection and expiration included,
        except status changes. Setting it is the way to stop every writer, for
        example before copying a repository.

        Parameters
        ----------
        status : RepoStatus
            The new status for the repository.
        """
        self._repository.set_status(status)

    async def set_status_async(self, status: RepoStatus) -> None:
        """
        Set the repository status (async version).

        While the status is `RepoAvailability.read_only`, every modification of
        the repository is refused, garbage collection and expiration included,
        except status changes. Setting it is the way to stop every writer, for
        example before copying a repository.

        Parameters
        ----------
        status : RepoStatus
            The new status for the repository.
        """
        await self._repository.set_status_async(status)

    def feature_flags(self) -> list[FeatureFlag]:
        """
        Get all feature flags and their current state.

        Returns
        -------
        list[FeatureFlag]
            All feature flags with their id, name, default, setting, and effective state.
        """
        return self._repository.feature_flags()

    async def feature_flags_async(self) -> list[FeatureFlag]:
        """
        Get all feature flags and their current state (async version).

        Returns
        -------
        list[FeatureFlag]
            All feature flags with their id, name, default, setting, and effective state.
        """
        return await self._repository.feature_flags_async()

    def enabled_feature_flags(self) -> list[FeatureFlag]:
        """
        Get feature flags that are currently enabled.

        Returns
        -------
        list[FeatureFlag]
            Feature flags whose effective state is enabled.
        """
        return self._repository.enabled_feature_flags()

    async def enabled_feature_flags_async(self) -> list[FeatureFlag]:
        """
        Get feature flags that are currently enabled (async version).

        Returns
        -------
        list[FeatureFlag]
            Feature flags whose effective state is enabled.
        """
        return await self._repository.enabled_feature_flags_async()

    def disabled_feature_flags(self) -> list[FeatureFlag]:
        """
        Get feature flags that are currently disabled.

        Returns
        -------
        list[FeatureFlag]
            Feature flags whose effective state is disabled.
        """
        return self._repository.disabled_feature_flags()

    async def disabled_feature_flags_async(self) -> list[FeatureFlag]:
        """
        Get feature flags that are currently disabled (async version).

        Returns
        -------
        list[FeatureFlag]
            Feature flags whose effective state is disabled.
        """
        return await self._repository.disabled_feature_flags_async()

    def set_feature_flag(self, name: str, setting: bool | None) -> None:
        """
        Set a feature flag.

        Parameters
        ----------
        name : str
            The name of the feature flag.
        setting : bool | None
            True to enable, False to disable, None to reset to default.
        """
        self._repository.set_feature_flag(name, setting)

    async def set_feature_flag_async(self, name: str, setting: bool | None) -> None:
        """
        Set a feature flag (async version).

        Parameters
        ----------
        name : str
            The name of the feature flag.
        setting : bool | None
            True to enable, False to disable, None to reset to default.
        """
        await self._repository.set_feature_flag_async(name, setting)

    def ancestry(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
    ) -> Iterator[SnapshotInfo]:
        """
        Get the ancestry of a snapshot.

        Parameters
        ----------
        branch : str, optional
            The branch to get the ancestry of.
        tag : str, optional
            The tag to get the ancestry of.
        snapshot_id : str, optional
            The snapshot ID to get the ancestry of.

        Returns
        -------
        list[SnapshotInfo]
            The ancestry of the snapshot, listing out the snapshots and their metadata.

        Notes
        -----
        Only one of the arguments can be specified.
        """

        # the returned object is both an Async and Sync iterator
        res = cast(
            Iterator[SnapshotInfo],
            self._repository.async_ancestry(
                branch=branch, tag=tag, snapshot_id=snapshot_id
            ),
        )
        return res

    def async_ancestry(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
    ) -> AsyncCloseableIterator[SnapshotInfo]:
        """
        Get the ancestry of a snapshot.

        Parameters
        ----------
        branch : str, optional
            The branch to get the ancestry of.
        tag : str, optional
            The tag to get the ancestry of.
        snapshot_id : str, optional
            The snapshot ID to get the ancestry of.

        Returns
        -------
        list[SnapshotInfo]
            The ancestry of the snapshot, listing out the snapshots and their metadata.

        Notes
        -----
        Only one of the arguments can be specified.
        """
        return self._repository.async_ancestry(
            branch=branch, tag=tag, snapshot_id=snapshot_id
        )

    def ancestry_graph(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
        plain: bool = False,
    ) -> AncestryGraph:
        """
        Build a visual representation of the commit history.

        When called with no arguments, shows all branches as a tree.
        When called with one of branch/tag/snapshot_id, shows that ref's linear history.

        Parameters
        ----------
        branch : str, optional
            Show history for this branch.
        tag : str, optional
            Show history from this tag.
        snapshot_id : str, optional
            Show history from this snapshot.
        plain : bool, optional
            If True, render without colors (no ANSI codes in text, no fill colors
            in SVG). Useful for CI logs, piping to files, or LLM agents.

        Returns
        -------
        AncestryGraph
            A displayable object. Use print() for colored terminal output,
            or display in Jupyter for an SVG diagram.
        """
        return self._repository.ancestry_graph(
            branch=branch, tag=tag, snapshot_id=snapshot_id, plain=plain
        )

    async def ancestry_graph_async(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
        plain: bool = False,
    ) -> AncestryGraph:
        """
        Async version of :meth:`ancestry_graph`.
        """
        return await self._repository.ancestry_graph_async(
            branch=branch, tag=tag, snapshot_id=snapshot_id, plain=plain
        )

    def ops_log(self) -> Iterator[Update]:
        """
        Get a summary of changes to the repository
        """

        # the returned object is both an Async and Sync iterator
        res = cast(
            Iterator[Update],
            self._repository.async_ops_log(),
        )
        return res

    def ops_log_async(self) -> AsyncCloseableIterator[Update]:
        """
        Get a summary of changes to the repository
        """

        # the returned object is both an Async and Sync iterator
        return self._repository.async_ops_log()

    def create_branch(self, branch: str, snapshot_id: str) -> None:
        """
        Create a new branch at the given snapshot.

        Parameters
        ----------
        branch : str
            The name of the branch to create.
        snapshot_id : str
            The snapshot ID to create the branch at.

        Returns
        -------
        None
        """
        self._repository.create_branch(branch, snapshot_id)

    async def create_branch_async(self, branch: str, snapshot_id: str) -> None:
        """
        Create a new branch at the given snapshot (async version).

        Parameters
        ----------
        branch : str
            The name of the branch to create.
        snapshot_id : str
            The snapshot ID to create the branch at.

        Returns
        -------
        None
        """
        await self._repository.create_branch_async(branch, snapshot_id)

    def list_branches(self) -> set[str]:
        """
        List the branches in the repository.

        Returns
        -------
        set[str]
            A set of branch names.
        """
        return self._repository.list_branches()

    async def list_branches_async(self) -> set[str]:
        """
        List the branches in the repository (async version).

        Returns
        -------
        set[str]
            A set of branch names.
        """
        return await self._repository.list_branches_async()

    def lookup_branch(self, branch: str) -> str:
        """
        Get the tip snapshot ID of a branch.

        Parameters
        ----------
        branch : str
            The branch to get the tip of.

        Returns
        -------
        str
            The snapshot ID of the tip of the branch.
        """
        return self._repository.lookup_branch(branch)

    async def lookup_branch_async(self, branch: str) -> str:
        """
        Get the tip snapshot ID of a branch (async version).

        Parameters
        ----------
        branch : str
            The branch to get the tip of.

        Returns
        -------
        str
            The snapshot ID of the tip of the branch.
        """
        return await self._repository.lookup_branch_async(branch)

    def lookup_snapshot(self, snapshot_id: str) -> SnapshotInfo:
        """
        Get the SnapshotInfo given a snapshot ID

        Parameters
        ----------
        snapshot_id : str
            The id of the snapshot to look up

        Returns
        -------
        SnapshotInfo
        """
        return self._repository.lookup_snapshot(snapshot_id)

    async def lookup_snapshot_async(self, snapshot_id: str) -> SnapshotInfo:
        """
        Get the SnapshotInfo given a snapshot ID (async version)

        Parameters
        ----------
        snapshot_id : str
            The id of the snapshot to look up

        Returns
        -------
        SnapshotInfo
        """
        return await self._repository.lookup_snapshot_async(snapshot_id)

    def list_manifest_files(self, snapshot_id: str) -> list[ManifestFileInfo]:
        """
        Get the manifest files used by the given snapshot ID

        Parameters
        ----------
        snapshot_id : str
            The id of the snapshot to get information for

        Returns
        -------
        list[ManifestFileInfo]
        """
        return self._repository.list_manifest_files(snapshot_id)

    async def list_manifest_files_async(self, snapshot_id: str) -> list[ManifestFileInfo]:
        """
        Get the manifest files used by the given snapshot ID

        Parameters
        ----------
        snapshot_id : str
            The id of the snapshot to get information for

        Returns
        -------
        list[ManifestFileInfo]
        """
        return await self._repository.list_manifest_files_async(snapshot_id)

    def reset_branch(
        self, branch: str, snapshot_id: str, *, from_snapshot_id: str | None = None
    ) -> None:
        """
        Reset a branch to a specific snapshot.

        This will permanently alter the history of the branch such that the tip of
        the branch is the specified snapshot.

        Parameters
        ----------
        branch : str
            The branch to reset.
        snapshot_id : str
            The snapshot ID to reset the branch to.
        from_snapshot_id : str | None
            If passed, the reset will only be executed if the branch currently
            points to from_snapshot_id.

        Returns
        -------
        None
        """
        self._repository.reset_branch(branch, snapshot_id, from_snapshot_id)

    async def reset_branch_async(
        self, branch: str, snapshot_id: str, *, from_snapshot_id: str | None = None
    ) -> None:
        """
        Reset a branch to a specific snapshot (async version).

        This will permanently alter the history of the branch such that the tip of
        the branch is the specified snapshot.

        Parameters
        ----------
        branch : str
            The branch to reset.
        snapshot_id : str
            The snapshot ID to reset the branch to.
        from_snapshot_id : str | None
            If passed, the reset will only be executed if the branch currently
            points to from_snapshot_id.

        Returns
        -------
        None
        """
        await self._repository.reset_branch_async(branch, snapshot_id, from_snapshot_id)

    def delete_branch(self, branch: str) -> None:
        """
        Delete a branch.

        Parameters
        ----------
        branch : str
            The branch to delete.

        Returns
        -------
        None
        """
        self._repository.delete_branch(branch)

    async def delete_branch_async(self, branch: str) -> None:
        """
        Delete a branch (async version).

        Parameters
        ----------
        branch : str
            The branch to delete.

        Returns
        -------
        None
        """
        await self._repository.delete_branch_async(branch)

    def compact_indexes(
        self,
        branch: str,
        *,
        scope: Literal["all", "top_tier"] = "all",
        indexes: Sequence[str] | None = None,
    ) -> str | None:
        """
        Fold the index deltas of a branch's tip into the index trees
        (spec version 3 repositories only).

        The result is a maintenance snapshot on the branch with the same nodes and
        chunks as the tip.

        Parameters
        ----------
        branch : str
            The branch to compact.
        scope : "all" | "top_tier"
            Which deltas to fold. "all" leaves no deltas, so queries read only the
            index trees. "top_tier" folds only the top tier, which commits never
            merge; the smaller, lower-tier deltas stay.
        indexes : Sequence[str], optional
            The names of the indexes to compact; all of them by default. `scope`
            applies to each of them. A name the branch doesn't have is an error.

        Returns
        -------
        str | None
            The new snapshot id, or None when `scope` selects no delta of those
            indexes.
        """
        return self._repository.compact_indexes(
            branch, scope=scope, indexes=None if indexes is None else list(indexes)
        )

    async def compact_indexes_async(
        self,
        branch: str,
        *,
        scope: Literal["all", "top_tier"] = "all",
        indexes: Sequence[str] | None = None,
    ) -> str | None:
        """Compact a branch's indexes (async version of `compact_indexes`)."""
        return await self._repository.compact_indexes_async(
            branch, scope=scope, indexes=None if indexes is None else list(indexes)
        )

    def merge(
        self,
        source: str,
        into: str,
        *,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
        solver: MergeConflictResolver | None = None,
        tries: int = 10,
    ) -> str | None:
        """
        Merge a branch, tag or snapshot into a branch (spec version 3 repositories only).

        Adds one commit to `into` with every change of `source` that `into`
        doesn't have. Its parent is the previous tip of `into`, and it records
        `source` as its merge source (`SnapshotInfo.merge_source`). `source` is
        not changed.

        Changes made on one side only are taken. Different changes to the same
        thing on both sides are conflicts: `solver` decides them, and any it
        leaves unresolved fail the merge without changing `into`.

        Don't amend a merge commit that another branch has merged since: every
        later merge between the two branches fails as a criss-cross.

        Of the feature flags, only `commit` and `merge` are checked (and
        `set_default_commit_metadata` when default commit metadata is set). The
        content flags (`create_new_nodes`, `delete_nodes`, `update_chunks`,
        `update_array_metadata`, `update_group_metadata`) are not: the merge
        brings in changes of commits that passed them. To freeze the content of
        a branch, also disable `merge`.

        Parameters
        ----------
        source : str
            The name of a branch, else of a tag, else a snapshot id.
        into : str
            The branch to merge into.
        message : str | None, optional
            The commit message. Default: "Merge <source> into <into>".
        metadata : dict[str, Any] | None, optional
            Metadata for the merge commit, over the repository's default commit
            metadata.
        solver : MergeConflictResolver | None, optional
            Decides the conflicts. Default: every conflict fails the merge. A
            `BasicMergeConflictResolver` runs in Rust; the methods a subclass of
            `MergeConflictResolver` overrides are called one at a time, from
            another thread, while the merge runs. A resolver must not use the
            Repository being merged (it can block forever); read through the
            `ctx` sessions.
        tries : int, optional
            Maximum number of attempts; the merge starts over when `into` moves
            while it runs, or when `source` is a branch that moves while it
            runs. Default 10.

        Returns
        -------
        str | None
            The id of the merge commit, or None when `into` already has every
            change of `source`.

        Raises
        ------
        icechunk.MergeFailedError
            If conflicts were left unresolved.
        icechunk.ConflictError
            With kind `merge-attempts-exhausted` when `into` or the `source`
            branch moved during every attempt.
        icechunk.IcechunkError
            With kind `merge-base-ambiguous` for a criss-cross merge,
            `merge-history-missing` when the two sides share only the initial
            snapshot and both come from Icechunk 2 history that expiration may
            have cut, and
            `merge-index-conflict` when the index definitions of the two sides
            conflict, `merge-resolver-failed` when a method of `solver` raised
            an exception or returned an answer of the wrong type, and
            `invalid-merge-resolution` when an answer can't be applied.
        ValueError
            If `tries` is not between 1 and 65535.
        """
        basic_resolver, custom_resolver = merge_resolver_args(solver, tries)
        return self._repository.merge(
            source,
            into,
            message=message,
            metadata=metadata,
            basic_resolver=basic_resolver,
            custom_resolver=custom_resolver,
            tries=tries,
        )

    async def merge_async(
        self,
        source: str,
        into: str,
        *,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
        solver: MergeConflictResolver | None = None,
        tries: int = 10,
    ) -> str | None:
        """Merge a branch, tag or snapshot into a branch (async version of `merge`).

        A resolver must not use the Repository being merged (it can block
        forever); read through the `ctx` sessions.
        """
        basic_resolver, custom_resolver = merge_resolver_args(solver, tries)
        return await self._repository.merge_async(
            source,
            into,
            message=message,
            metadata=metadata,
            basic_resolver=basic_resolver,
            custom_resolver=custom_resolver,
            tries=tries,
        )

    def merge_batch(
        self,
        into: str,
        base: str,
        sources: Sequence[str],
        *,
        policy: BatchConflictPolicy,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
        solver: MergeConflictResolver | None = None,
        tries: int = 10,
    ) -> MergeBatchResult:
        """
        Merge detached snapshots into a branch as one commit (spec version 3
        repositories only).

        The sources are snapshots `Session.write_detached` wrote on sessions from
        `detached_session(base)`. They are merged in order; the result is that of
        merging them one at a time, but sources that change different parts of
        the hierarchy are merged together, in one pass.

        Garbage collection deletes detached snapshots no branch reaches: merge them
        before collecting garbage.

        Parameters
        ----------
        into : str
            The branch to merge into. `base` must be on it.
        base : str
            The snapshot the detached sessions were created on.
        sources : Sequence[str]
            The detached snapshots, each written on `base`, each once.
        policy : BatchConflictPolicy
            What happens to a source that keeps conflicts after `solver`: left out
            of the commit (`Skip`), or the whole batch fails (`Abort`).
        message : str | None, optional
            The commit message. Default: "Merge <n> snapshots into <into>".
        metadata : dict[str, Any] | None, optional
            Metadata for the batch commit, over the repository's default commit
            metadata.
        solver : MergeConflictResolver | None, optional
            Decides the conflicts. Default: every conflict is unresolved and goes
            to `policy`. A resolver asked about a source may see a target that
            already holds later sources of the batch that change other parts of
            the hierarchy. A resolver must not use the Repository being merged (it
            can block forever); read through the `ctx` sessions.
        tries : int, optional
            Maximum number of attempts. When `into` moves during the batch, the
            batch is redone from the new tip, asking `solver` again: its answers
            should be deterministic. Default 10.

        Returns
        -------
        MergeBatchResult
            The batch commit and the merged and skipped sources.

        Raises
        ------
        icechunk.MergeFailedError
            With kind `merge-batch-aborted` when `policy` is `Abort` and a source
            kept conflicts; `into` is not changed.
        icechunk.InvalidInputError
            With kind `merge-batch-wrong-base` when a source was not written on
            `base`, `merge-batch-base-not-in-branch` when `base` is not on
            `into`, `merge-batch-duplicate-source` when a source is given twice,
            and `invalid-snapshot-id` for a malformed id.
        icechunk.SnapshotNotFoundError
            If `base` or a source doesn't exist.
        icechunk.ConflictError
            With kind `merge-attempts-exhausted` when `into` moved during every
            attempt.
        icechunk.IcechunkError
            As `Repository.merge` for a failure of `solver`; the message names the
            source. With kind `merge-history-missing` when `base` is the initial
            snapshot and `into` and a source both come from Icechunk 2 history that
            expiration may have cut.
        ValueError
            If `tries` is not between 1 and 65535.
        """
        basic_resolver, custom_resolver = merge_resolver_args(solver, tries)
        tip, merged, skipped = self._repository.merge_batch(
            into,
            base,
            list(sources),
            policy=policy,
            message=message,
            metadata=metadata,
            basic_resolver=basic_resolver,
            custom_resolver=custom_resolver,
            tries=tries,
        )
        return MergeBatchResult(tip=tip, merged=merged, skipped=skipped)

    async def merge_batch_async(
        self,
        into: str,
        base: str,
        sources: Sequence[str],
        *,
        policy: BatchConflictPolicy,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
        solver: MergeConflictResolver | None = None,
        tries: int = 10,
    ) -> MergeBatchResult:
        """Merge detached snapshots into a branch as one commit (async version of
        `merge_batch`).

        A resolver must not use the Repository being merged (it can block
        forever); read through the `ctx` sessions.
        """
        basic_resolver, custom_resolver = merge_resolver_args(solver, tries)
        tip, merged, skipped = await self._repository.merge_batch_async(
            into,
            base,
            list(sources),
            policy=policy,
            message=message,
            metadata=metadata,
            basic_resolver=basic_resolver,
            custom_resolver=custom_resolver,
            tries=tries,
        )
        return MergeBatchResult(tip=tip, merged=merged, skipped=skipped)

    def delete_tag(self, tag: str) -> None:
        """
        Delete a tag.

        Parameters
        ----------
        tag : str
            The tag to delete.

        Returns
        -------
        None
        """
        self._repository.delete_tag(tag)

    async def delete_tag_async(self, tag: str) -> None:
        """
        Delete a tag (async version).

        Parameters
        ----------
        tag : str
            The tag to delete.

        Returns
        -------
        None
        """
        await self._repository.delete_tag_async(tag)

    def create_tag(self, tag: str, snapshot_id: str) -> None:
        """
        Create a new tag at the given snapshot.

        Parameters
        ----------
        tag : str
            The name of the tag to create.
        snapshot_id : str
            The snapshot ID to create the tag at.

        Returns
        -------
        None
        """
        self._repository.create_tag(tag, snapshot_id)

    async def create_tag_async(self, tag: str, snapshot_id: str) -> None:
        """
        Create a new tag at the given snapshot (async version).

        Parameters
        ----------
        tag : str
            The name of the tag to create.
        snapshot_id : str
            The snapshot ID to create the tag at.

        Returns
        -------
        None
        """
        await self._repository.create_tag_async(tag, snapshot_id)

    def list_tags(self) -> set[str]:
        """
        List the tags in the repository.

        Returns
        -------
        set[str]
            A set of tag names.
        """
        return self._repository.list_tags()

    async def list_tags_async(self) -> set[str]:
        """
        List the tags in the repository (async version).

        Returns
        -------
        set[str]
            A set of tag names.
        """
        return await self._repository.list_tags_async()

    def lookup_tag(self, tag: str) -> str:
        """
        Get the snapshot ID of a tag.

        Parameters
        ----------
        tag : str
            The tag to get the snapshot ID of.

        Returns
        -------
        str
            The snapshot ID of the tag.
        """
        return self._repository.lookup_tag(tag)

    async def lookup_tag_async(self, tag: str) -> str:
        """
        Get the snapshot ID of a tag (async version).

        Parameters
        ----------
        tag : str
            The tag to get the snapshot ID of.

        Returns
        -------
        str
            The snapshot ID of the tag.
        """
        return await self._repository.lookup_tag_async(tag)

    def diff(
        self,
        *,
        from_branch: str | None = None,
        from_tag: str | None = None,
        from_snapshot_id: str | None = None,
        to_branch: str | None = None,
        to_tag: str | None = None,
        to_snapshot_id: str | None = None,
    ) -> Diff:
        """
        Compute an overview of the operations executed from version `from` to version `to`.

        Both versions, `from` and `to`, must be identified. Identification can be done using a branch, tag or snapshot id.
        The styles used to identify the `from` and `to` versions can be different.

        For spec version 3 repositories, `from` and `to` can be any two versions, and
        the result is the net change between them: `moved_nodes` lists each moved
        root once (not the nodes that moved with it), and a moved node's changes are
        listed under its new path. Chunk coordinates are not read here: use
        `Diff.updated_chunks_of` for the arrays in `Diff.arrays_with_updated_chunks`.
        For earlier spec versions, the `from` version must be a member of the
        `ancestry` of `to`.

        Returns
        -------
        Diff
            The operations executed between the two versions
        """
        return self._repository.diff(
            from_branch=from_branch,
            from_tag=from_tag,
            from_snapshot_id=from_snapshot_id,
            to_branch=to_branch,
            to_tag=to_tag,
            to_snapshot_id=to_snapshot_id,
        )

    async def diff_async(
        self,
        *,
        from_branch: str | None = None,
        from_tag: str | None = None,
        from_snapshot_id: str | None = None,
        to_branch: str | None = None,
        to_tag: str | None = None,
        to_snapshot_id: str | None = None,
    ) -> Diff:
        """
        Compute an overview of the operations executed from version `from` to version `to` (async version).

        Both versions, `from` and `to`, must be identified. Identification can be done using a branch, tag or snapshot id.
        The styles used to identify the `from` and `to` versions can be different.

        For spec version 3 repositories, `from` and `to` can be any two versions, and
        the result is the net change between them: `moved_nodes` lists each moved
        root once (not the nodes that moved with it), and a moved node's changes are
        listed under its new path. Chunk coordinates are not read here: use
        `Diff.updated_chunks_of` for the arrays in `Diff.arrays_with_updated_chunks`.
        For earlier spec versions, the `from` version must be a member of the
        `ancestry` of `to`.

        Returns
        -------
        Diff
            The operations executed between the two versions
        """
        return await self._repository.diff_async(
            from_branch=from_branch,
            from_tag=from_tag,
            from_snapshot_id=from_snapshot_id,
            to_branch=to_branch,
            to_tag=to_tag,
            to_snapshot_id=to_snapshot_id,
        )

    def readonly_session(
        self,
        branch: str | None = None,
        *,
        tag: str | None = None,
        snapshot_id: str | None = None,
        as_of: datetime.datetime | None = None,
        offset: int | None = None,
    ) -> Session:
        """
        Create a read-only session.

        This can be thought of as a read-only checkout of the repository at a given snapshot.
        When branch or tag are provided, the session will be based on the tip of the branch or
        the snapshot ID of the tag.

        Parameters
        ----------
        branch : str, optional
            If provided, the branch to create the session on.
        tag : str, optional
            If provided, the tag to create the session on.
        snapshot_id : str, optional
            If provided, the snapshot ID to create the session on.
        as_of: datetime.datetime, optional
            When combined with the branch argument, it will open the session at the last
            snapshot that is at or before this datetime
        offset: int, optional
            When combined with branch, or tag, or snapshot, or branch and as_of arguments
            it will open session `offset` number of commits from specified anchor point.

        Returns
        -------
        Session
            The read-only session, pointing to the specified snapshot, tag, or branch.

        Notes
        -----
        Only one of the arguments can be specified.
        """
        return Session(
            self._repository.readonly_session(
                branch=branch, tag=tag, snapshot_id=snapshot_id, as_of=as_of, offset=offset,
            )
        )

    async def readonly_session_async(
        self,
        branch: str | None = None,
        *,
        tag: str | None = None,
        snapshot_id: str | None = None,
        as_of: datetime.datetime | None = None,
        offset: int | None = None,
    ) -> Session:
        """
        Create a read-only session (async version).

        This can be thought of as a read-only checkout of the repository at a given snapshot.
        When branch or tag are provided, the session will be based on the tip of the branch or
        the snapshot ID of the tag.

        Parameters
        ----------
        branch : str, optional
            If provided, the branch to create the session on.
        tag : str, optional
            If provided, the tag to create the session on.
        snapshot_id : str, optional
            If provided, the snapshot ID to create the session on.
        as_of: datetime.datetime, optional
            When combined with the branch argument, it will open the session at the last
            snapshot that is at or before this datetime
        offset: int, optional
            When combined with branch, or tag, or snapshot, or branch and as_of arguments
            it will open session `offset` number of commits from specified anchor point.

        Returns
        -------
        Session
            The read-only session, pointing to the specified snapshot, tag, or branch.

        Notes
        -----
        Only one of the arguments can be specified.
        """
        return Session(
            await self._repository.readonly_session_async(
                branch=branch, tag=tag, snapshot_id=snapshot_id, as_of=as_of, offset=offset,
            )
        )

    def writable_session(self, branch: str) -> Session:
        """
        Create a writable session on a branch.

        Like the read-only session, this can be thought of as a checkout of the repository at the
        tip of the branch. However, this session is writable and can be used to make changes to the
        repository. When ready, the changes can be committed to the branch, after which the session will
        become a read-only session on the new snapshot.

        Parameters
        ----------
        branch : str
            The branch to create the session on.

        Returns
        -------
        Session
            The writable session on the branch.
        """
        return Session(self._repository.writable_session(branch))

    async def writable_session_async(self, branch: str) -> Session:
        """
        Create a writable session on a branch (async version).

        Like the read-only session, this can be thought of as a checkout of the repository at the
        tip of the branch. However, this session is writable and can be used to make changes to the
        repository. When ready, the changes can be committed to the branch, after which the session will
        become a read-only session on the new snapshot.

        Parameters
        ----------
        branch : str
            The branch to create the session on.

        Returns
        -------
        Session
            The writable session on the branch.
        """
        return Session(await self._repository.writable_session_async(branch))

    def detached_session(self, snapshot_id: str) -> Session:
        """
        Create a writable session on a snapshot that no branch follows (spec version 3
        repositories only).

        Write its changes with `Session.write_detached`, then merge the detached
        snapshots into a branch with `Repository.merge_batch`. Every worker of a
        distributed write opens its own detached session on the same base: like
        any writable session, it can't be pickled.

        Parameters
        ----------
        snapshot_id : str
            The snapshot to base the session on, usually the tip of the branch the
            batch will be merged into.

        Returns
        -------
        Session
            The detached session.

        Raises
        ------
        icechunk.SnapshotNotFoundError
            If the snapshot doesn't exist.
        """
        return Session(self._repository.detached_session(snapshot_id))

    async def detached_session_async(self, snapshot_id: str) -> Session:
        """
        Create a writable session on a snapshot that no branch follows (async version
        of `detached_session`).
        """
        return Session(await self._repository.detached_session_async(snapshot_id))

    def rearrange_session(self, branch: str) -> Session:
        """
        Create a session to move/rename nodes in the Zarr hierarchy.

        Like the read-only session, this can be thought of as a checkout of the repository at the
        tip of the branch. However, this session is writable and can be used to make changes to the
        repository. When ready, the changes can be committed to the branch, after which the session will
        become a read-only session on the new snapshot.

        This session only allows to make changes through `Session.move`. If you want to modify data, and
        not only move nodes, use `Session.writable_session` instead.

        Parameters
        ----------
        branch : str
            The branch to create the session on.

        Returns
        -------
        Session
            The writable session on the branch.
        """
        return Session(self._repository.rearrange_session(branch))

    async def rearrange_session_async(self, branch: str) -> Session:
        """
        Create a session to move/rename nodes in the Zarr hierarchy.

        Like the read-only session, this can be thought of as a checkout of the repository at the
        tip of the branch. However, this session is writable and can be used to make changes to the
        repository. When ready, the changes can be committed to the branch, after which the session will
        become a read-only session on the new snapshot.

        This session only allows to make changes through `Session.move`. If you want to modify data, and
        not only move nodes, use `Session.writable_session` instead.

        Parameters
        ----------
        branch : str
            The branch to create the session on.

        Returns
        -------
        Session
            The writable session on the branch.
        """
        return Session(await self._repository.rearrange_session_async(branch))

    @contextmanager
    def transaction(
        self,
        branch: str,
        *,
        message: str,
        metadata: dict[str, Any] | None = None,
        rebase_with: ConflictSolver | MergeConflictResolver | None = None,
        rebase_tries: int = 1_000,
    ) -> Iterator[IcechunkStore]:
        """
        Create a transaction on a branch.

        This is a context manager that creates a writable session on the specified branch.
        When the context is exited, the session will be committed to the branch
        using the specified message.

        Parameters
        ----------
        branch : str
            The branch to create the transaction on.
        message : str
            The commit message to use when committing the session.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.
        rebase_with : ConflictSolver | MergeConflictResolver | None, optional
            If the branch moved since the session started, rebase onto its tip.
            Icechunk 3 repositories take a `MergeConflictResolver` (`Side.Target`
            is the branch, `Side.Source` this session; `MergeConflictResolver()`
            fails on any conflict); Icechunk 2 repositories take a `ConflictSolver`.
        rebase_tries : int, optional
            Rebase at most this many times while other sessions keep moving the branch
            (in Icechunk 3, each rebase merges onto the new tip).

        Yields
        -------
        store : IcechunkStore
            A Zarr Store which can be used to interact with the data in the repository.
        """
        session = self.writable_session(branch)
        yield session.store
        session.commit(
            message=message,
            metadata=metadata,
            rebase_with=rebase_with,
            rebase_tries=rebase_tries,
        )

    def expire_snapshots(
        self,
        older_than: datetime.datetime,
        *,
        delete_expired_branches: bool = False,
        delete_expired_tags: bool = False,
    ) -> set[str]:
        """Expire all snapshots older than a threshold.

        This processes snapshots found by navigating all references in
        the repo, tags first, branches leter, both in lexicographical order.

        Returns the ids of all snapshots considered expired and skipped
        from history. Notice that this snapshot are not necessarily
        available for garbage collection, they could still be pointed by
        ether refs.

        If `delete_expired_*` is set to True, branches or tags that, after the
        expiration process, point to expired snapshots directly, will be
        deleted.

        Danger
        ------
        This is an administrative operation, it should be run
        carefully. The repository can still operate concurrently while
        `expire_snapshots` runs, but other readers can get inconsistent
        views of the repository history.

        `older_than` must be earlier than any version that is concurrently
        being read, listed, or used as the parent of a commit. Do not run
        this concurrently with another expiration or garbage collection
        operation.

        Parameters
        ----------
        older_than: datetime.datetime
            Expire snapshots older than this time. The bound is exclusive: a
            snapshot whose ``written_at`` equals ``older_than`` is kept. The root
            snapshot and the main branch tip are never expired. Other branch and
            tag tips are kept unless ``delete_expired_branches`` /
            ``delete_expired_tags`` are True.
        delete_expired_branches: bool, optional
            Whether to delete branches whose tip points at an expired snapshot.
            The main branch is never deleted.
        delete_expired_tags: bool, optional
            Whether to delete tags whose tip points at an expired snapshot.

        Returns
        -------
        set of expires snapshot IDs
        """
        return self._repository.expire_snapshots(
            older_than,
            delete_expired_branches=delete_expired_branches,
            delete_expired_tags=delete_expired_tags,
        )

    async def expire_snapshots_async(
        self,
        older_than: datetime.datetime,
        *,
        delete_expired_branches: bool = False,
        delete_expired_tags: bool = False,
    ) -> set[str]:
        """Expire all snapshots older than a threshold (async version).

        This processes snapshots found by navigating all references in
        the repo, tags first, branches leter, both in lexicographical order.

        Returns the ids of all snapshots considered expired and skipped
        from history. Notice that this snapshot are not necessarily
        available for garbage collection, they could still be pointed by
        ether refs.

        If `delete_expired_*` is set to True, branches or tags that, after the
        expiration process, point to expired snapshots directly, will be
        deleted.

        Danger
        ------
        This is an administrative operation, it should be run
        carefully. The repository can still operate concurrently while
        `expire_snapshots` runs, but other readers can get inconsistent
        views of the repository history.

        `older_than` must be earlier than any version that is concurrently
        being read, listed, or used as the parent of a commit. Do not run
        this concurrently with another expiration or garbage collection
        operation.

        Parameters
        ----------
        older_than: datetime.datetime
            Expire snapshots older than this time. The bound is exclusive: a
            snapshot whose ``written_at`` equals ``older_than`` is kept. The root
            snapshot and the main branch tip are never expired. Other branch and
            tag tips are kept unless ``delete_expired_branches`` /
            ``delete_expired_tags`` are True.
        delete_expired_branches: bool, optional
            Whether to delete branches whose tip points at an expired snapshot.
            The main branch is never deleted.
        delete_expired_tags: bool, optional
            Whether to delete tags whose tip points at an expired snapshot.

        Returns
        -------
        set of expires snapshot IDs
        """
        return await self._repository.expire_snapshots_async(
            older_than,
            delete_expired_branches=delete_expired_branches,
            delete_expired_tags=delete_expired_tags,
        )

    def rewrite_manifests(
        self,
        message: str,
        *,
        branch: str,
        metadata: dict[str, Any] | None = None,
        commit_method: CommitMethod = "new_commit",
    ) -> str:
        """
        Rewrite manifests for all arrays.

        This method will start a new writable session on the specified branch,
        rewrite manifests for all arrays, and then commits with the specifeid ``message``
        and ``metadata``.

        A JSON representation of the currently active splitting configuration will be
        stored in the commit's metadata under the key `"splitting_config"`.

        Parameters
        ----------
        message : str
            The message to write with the commit.
        branch: str
            The branch to commit to.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.
        commit_method : CommitMethod, optional
            The commit method to use. Defaults to ``"new_commit"``.
            Use ``"amend"`` to replace the previous commit.
            Note that ``"amend"`` is only supported for spec version 2
            repositories.

        Returns
        -------
        str
            The snapshot ID of the new commit.

        """
        return self._repository.rewrite_manifests(
            message, branch=branch, metadata=metadata, commit_method=commit_method
        )

    async def rewrite_manifests_async(
        self,
        message: str,
        *,
        branch: str,
        metadata: dict[str, Any] | None = None,
        commit_method: CommitMethod = "new_commit",
    ) -> str:
        """
        Rewrite manifests for all arrays (async version).

        This method will start a new writable session on the specified branch,
        rewrite manifests for all arrays, and then commits with the specifeid ``message``
        and ``metadata``.

        A JSON representation of the currently active splitting configuration will be
        stored in the commit's metadata under the key `"splitting_config"`.

        Parameters
        ----------
        message : str
            The message to write with the commit.
        branch: str
            The branch to commit to.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.
        commit_method : CommitMethod, optional
            The commit method to use. Defaults to ``"new_commit"``.
            Use ``"amend"`` to replace the previous commit.
            Note that ``"amend"`` is only supported for spec version 2
            repositories.

        Returns
        -------
        str
            The snapshot ID of the new commit.

        """
        return await self._repository.rewrite_manifests_async(
            message, branch=branch, metadata=metadata, commit_method=commit_method
        )

    def garbage_collect(
        self,
        delete_object_older_than: datetime.datetime,
        *,
        dry_run: bool = False,
        max_snapshots_in_memory: int = 50,
        max_compressed_manifest_mem_bytes: int = 512 * 1024 * 1024,
        max_decoded_manifest_mem_bytes: int = 4 * 1024 * 1024 * 1024,
        max_concurrent_manifest_fetches: int = 500,
        max_concurrent_deletes: int = 10,
        max_consecutive_delete_failures: int = 50,
        max_concurrent_listings: int | None = None,
        timeout: datetime.timedelta | None = None,
    ) -> GCSummary:
        """Delete any objects no longer accessible from any branches or tags.

        Danger
        ------
        This is an administrative operation, it should be run
        carefully. The repository can still operate concurrently while
        `garbage_collect` runs, but other reades can get inconsistent
        views if they are trying to access the expired snapshots.

        `delete_object_older_than` must be earlier than the start of the
        oldest write session that is still running or may still commit,
        otherwise the chunks that session has written but not yet committed
        can be deleted. Do not run garbage collection with a cutoff shorter
        than your longest writing session, and do not run it concurrently
        with another garbage collection or expiration operation.

        Parameters
        ----------
        delete_object_older_than: datetime.datetime
            Delete objects older than this time. The bound is exclusive. An
            object is deleted only if it is also not referenced by any surviving
            (non-expired) snapshot. With `filesystem_storage`, files left
            by crashed or abandoned writes and older than this are also
            deleted, but never ones younger than 24 hours.
        dry_run: bool : bool
            Report results but don't delete any objects
        max_snapshots_in_memory : int
            Don't prefetch more than this many Snapshots to memory.
        max_compressed_manifest_mem_bytes : int
            Don't use more than this memory to store compressed in-flight
            manifests; see also `max_decoded_manifest_mem_bytes`.
        max_decoded_manifest_mem_bytes : int
            Keep the decoded manifests held in memory around this budget.
            Manifests can grow many times over when decoded, so this, not the
            compressed budget, is usually what bounds the memory manifests use.
            The bound is approximate: the reservations are estimates, and a
            single manifest larger than the whole budget is still processed, on
            its own. It covers manifest bytes only, not the chunk id set the
            walk accumulates, which dominates on repositories with millions of
            chunks.
        max_concurrent_manifest_fetches : int
            Don't run more than this many concurrent manifest fetches.
        max_concurrent_deletes : int
            Ceiling on concurrent delete requests. It is not the rate the run
            uses: garbage collection starts at one request in flight and ramps
            up until the store throttles it or this ceiling is reached, then
            keeps adjusting. Raising it only helps on prefixes the store has
            already partitioned, and never causes an abort.
        max_consecutive_delete_failures : int
            Give up, with an error, after this many delete requests fail in a row.
            Isolated failures are reported in the returned summary and don't stop
            the run. Throttling is not a failure: it only counts here once the
            store keeps throttling after the back-off between retries has grown
            to its maximum.
        max_concurrent_listings : int | None
            How many object listings to run concurrently while looking for
            garbage. Must be at least 1. Defaults to eight per available core,
            between 32 and 256.
        timeout : datetime.timedelta | None
            Stop cleanly once this much time has passed: no new listings or delete
            requests start, and requests in flight finish. The summary then has
            `timed_out_phase` set; see `GCSummary.timed_out_phase`. Defaults to no limit.

        Returns
        -------
        GCSummary
            Summary of objects deleted. Deletes that failed are counted in
            `objects_failed_to_delete`; if a phase had failures, later phases are
            skipped and listed in `skipped_phases`, so the next run can delete
            them in a safe order. Requests the store asked us to slow down are
            counted in `throttled_batches`; they were retried, not failed.
        """

        return self._repository.garbage_collect(
            delete_object_older_than,
            dry_run=dry_run,
            max_snapshots_in_memory=max_snapshots_in_memory,
            max_compressed_manifest_mem_bytes=max_compressed_manifest_mem_bytes,
            max_decoded_manifest_mem_bytes=max_decoded_manifest_mem_bytes,
            max_concurrent_manifest_fetches=max_concurrent_manifest_fetches,
            max_concurrent_deletes=max_concurrent_deletes,
            max_consecutive_delete_failures=max_consecutive_delete_failures,
            max_concurrent_listings=max_concurrent_listings,
            timeout=timeout,
        )

    async def garbage_collect_async(
        self,
        delete_object_older_than: datetime.datetime,
        *,
        dry_run: bool = False,
        max_snapshots_in_memory: int = 50,
        max_compressed_manifest_mem_bytes: int = 512 * 1024 * 1024,
        max_decoded_manifest_mem_bytes: int = 4 * 1024 * 1024 * 1024,
        max_concurrent_manifest_fetches: int = 500,
        max_concurrent_deletes: int = 10,
        max_consecutive_delete_failures: int = 50,
        max_concurrent_listings: int | None = None,
        timeout: datetime.timedelta | None = None,
    ) -> GCSummary:
        """Delete any objects no longer accessible from any branches or tags (async version).

        Danger
        ------
        This is an administrative operation, it should be run
        carefully. The repository can still operate concurrently while
        `garbage_collect` runs, but other reades can get inconsistent
        views if they are trying to access the expired snapshots.

        `delete_object_older_than` must be earlier than the start of the
        oldest write session that is still running or may still commit,
        otherwise the chunks that session has written but not yet committed
        can be deleted. Do not run garbage collection with a cutoff shorter
        than your longest writing session, and do not run it concurrently
        with another garbage collection or expiration operation.

        Parameters
        ----------
        delete_object_older_than: datetime.datetime
            Delete objects older than this time. The bound is exclusive. An
            object is deleted only if it is also not referenced by any surviving
            (non-expired) snapshot. With `filesystem_storage`, files left
            by crashed or abandoned writes and older than this are also
            deleted, but never ones younger than 24 hours.
        dry_run: bool : bool
            Report results but don't delete any objects
        max_snapshots_in_memory : int
            Don't prefetch more than this many Snapshots to memory.
        max_compressed_manifest_mem_bytes : int
            Don't use more than this memory to store compressed in-flight
            manifests; see also `max_decoded_manifest_mem_bytes`.
        max_decoded_manifest_mem_bytes : int
            Keep the decoded manifests held in memory around this budget.
            Manifests can grow many times over when decoded, so this, not the
            compressed budget, is usually what bounds the memory manifests use.
            The bound is approximate: the reservations are estimates, and a
            single manifest larger than the whole budget is still processed, on
            its own. It covers manifest bytes only, not the chunk id set the
            walk accumulates, which dominates on repositories with millions of
            chunks.
        max_concurrent_manifest_fetches : int
            Don't run more than this many concurrent manifest fetches.
        max_concurrent_deletes : int
            Ceiling on concurrent delete requests. It is not the rate the run
            uses: garbage collection starts at one request in flight and ramps
            up until the store throttles it or this ceiling is reached, then
            keeps adjusting. Raising it only helps on prefixes the store has
            already partitioned, and never causes an abort.
        max_consecutive_delete_failures : int
            Give up, with an error, after this many delete requests fail in a row.
            Isolated failures are reported in the returned summary and don't stop
            the run. Throttling is not a failure: it only counts here once the
            store keeps throttling after the back-off between retries has grown
            to its maximum.
        max_concurrent_listings : int | None
            How many object listings to run concurrently while looking for
            garbage. Must be at least 1. Defaults to eight per available core,
            between 32 and 256.
        timeout : datetime.timedelta | None
            Stop cleanly once this much time has passed: no new listings or delete
            requests start, and requests in flight finish. The summary then has
            `timed_out_phase` set; see `GCSummary.timed_out_phase`. Defaults to no limit.

        Returns
        -------
        GCSummary
            Summary of objects deleted. Deletes that failed are counted in
            `objects_failed_to_delete`; if a phase had failures, later phases are
            skipped and listed in `skipped_phases`, so the next run can delete
            them in a safe order. Requests the store asked us to slow down are
            counted in `throttled_batches`; they were retried, not failed.
        """

        return await self._repository.garbage_collect_async(
            delete_object_older_than,
            dry_run=dry_run,
            max_snapshots_in_memory=max_snapshots_in_memory,
            max_compressed_manifest_mem_bytes=max_compressed_manifest_mem_bytes,
            max_decoded_manifest_mem_bytes=max_decoded_manifest_mem_bytes,
            max_concurrent_manifest_fetches=max_concurrent_manifest_fetches,
            max_concurrent_deletes=max_concurrent_deletes,
            max_consecutive_delete_failures=max_consecutive_delete_failures,
            max_concurrent_listings=max_concurrent_listings,
            timeout=timeout,
        )

    def chunk_storage_stats(
        self,
        *,
        max_snapshots_in_memory: int = 50,
        max_compressed_manifest_mem_bytes: int = 512 * 1024 * 1024,
        max_decoded_manifest_mem_bytes: int = 4 * 1024 * 1024 * 1024,
        max_concurrent_manifest_fetches: int = 500,
    ) -> ChunkStorageStats:
        """Calculate the total storage used for chunks, in bytes.

        It reports the storage needed to store all snapshots in the repository that
        are reachable from any branches or tags. Unreachable snapshots can be generated
        by using `reset_branch` or `expire_snapshots`. The chunks for these snapshots
        are not included in the result, and they should probably be deleted using
        `garbage_collection`.

        The result is a dataclass with attributes for storage consumed by different
        types of chunks (e.g. `native_bytes`, `virtual_bytes`, `total_bytes`).

        Parameters
        ----------
        max_snapshots_in_memory: int
            Don't prefetch more than this many Snapshots to memory.
        max_compressed_manifest_mem_bytes : int
            Don't use more than this memory to store compressed in-flight
            manifests; see also `max_decoded_manifest_mem_bytes`.
        max_decoded_manifest_mem_bytes : int
            Keep the decoded manifests held in memory around this budget.
            Manifests can grow many times over when decoded, so this, not the
            compressed budget, is usually what bounds the memory manifests use.
            The bound is approximate: the reservations are estimates, and a
            single manifest larger than the whole budget is still processed, on
            its own. It covers manifest bytes only, not the chunk id set the
            walk accumulates, which dominates on repositories with millions of
            chunks.
        max_concurrent_manifest_fetches : int
            Don't run more than this many concurrent manifest fetches.
        """
        return self._repository.chunk_storage_stats(
            max_snapshots_in_memory=max_snapshots_in_memory,
            max_compressed_manifest_mem_bytes=max_compressed_manifest_mem_bytes,
            max_decoded_manifest_mem_bytes=max_decoded_manifest_mem_bytes,
            max_concurrent_manifest_fetches=max_concurrent_manifest_fetches,
        )

    async def chunk_storage_stats_async(
        self,
        *,
        max_snapshots_in_memory: int = 50,
        max_compressed_manifest_mem_bytes: int = 512 * 1024 * 1024,
        max_decoded_manifest_mem_bytes: int = 4 * 1024 * 1024 * 1024,
        max_concurrent_manifest_fetches: int = 500,
    ) -> ChunkStorageStats:
        """Calculate the total storage used for chunks, in bytes (async version).

        It reports the storage needed to store all snapshots in the repository that
        are reachable from any branches or tags. Unreachable snapshots can be generated
        by using `reset_branch` or `expire_snapshots`. The chunks for these snapshots
        are not included in the result, and they should probably be deleted using
        `garbage_collection`.

        The result is a dataclass with attributes for storage consumed by different
        types of chunks (e.g. `native_bytes`, `virtual_bytes`, `total_bytes`).

        Parameters
        ----------
        max_snapshots_in_memory: int
            Don't prefetch more than this many Snapshots to memory.
        max_compressed_manifest_mem_bytes : int
            Don't use more than this memory to store compressed in-flight
            manifests; see also `max_decoded_manifest_mem_bytes`.
        max_decoded_manifest_mem_bytes : int
            Keep the decoded manifests held in memory around this budget.
            Manifests can grow many times over when decoded, so this, not the
            compressed budget, is usually what bounds the memory manifests use.
            The bound is approximate: the reservations are estimates, and a
            single manifest larger than the whole budget is still processed, on
            its own. It covers manifest bytes only, not the chunk id set the
            walk accumulates, which dominates on repositories with millions of
            chunks.
        max_concurrent_manifest_fetches : int
            Don't run more than this many concurrent manifest fetches.
        """
        return await self._repository.chunk_storage_stats_async(
            max_snapshots_in_memory=max_snapshots_in_memory,
            max_compressed_manifest_mem_bytes=max_compressed_manifest_mem_bytes,
            max_decoded_manifest_mem_bytes=max_decoded_manifest_mem_bytes,
            max_concurrent_manifest_fetches=max_concurrent_manifest_fetches,
        )

    def total_chunks_storage(
        self,
        *,
        max_snapshots_in_memory: int = 50,
        max_compressed_manifest_mem_bytes: int = 512 * 1024 * 1024,
        max_decoded_manifest_mem_bytes: int = 4 * 1024 * 1024 * 1024,
        max_concurrent_manifest_fetches: int = 500,
    ) -> int:
        """Calculate the total storage used for chunks, in bytes.

        It reports the storage needed to store all snapshots in the repository that
        are reachable from any branches or tags. Unreachable snapshots can be generated
        by using `reset_branch` or `expire_snapshots`. The chunks for these snapshots
        are not included in the result, and they should probably be deleted using
        `garbage_collection`.

        The result includes only native chunks, not adding virtual or inline chunks.

        Parameters
        ----------
        max_snapshots_in_memory: int
            Don't prefetch more than this many Snapshots to memory.
        max_compressed_manifest_mem_bytes : int
            Don't use more than this memory to store compressed in-flight
            manifests; see also `max_decoded_manifest_mem_bytes`.
        max_decoded_manifest_mem_bytes : int
            Keep the decoded manifests held in memory around this budget.
            Manifests can grow many times over when decoded, so this, not the
            compressed budget, is usually what bounds the memory manifests use.
            The bound is approximate: the reservations are estimates, and a
            single manifest larger than the whole budget is still processed, on
            its own. It covers manifest bytes only, not the chunk id set the
            walk accumulates, which dominates on repositories with millions of
            chunks.
        max_concurrent_manifest_fetches : int
            Don't run more than this many concurrent manifest fetches.
        """

        warnings.warn(
            "The ``total_chunks_storage`` method has been deprecated in favour of the ``chunk_storage_stats`` method. "
            "The new method is superior, as it actually calculates storage size occupied by inlined and virtual chunks in addition to native chunks. "
            "You can still access just the total native bytes: to keep your existing behaviour using API that will not be removed in a future version, "
            "please replace your existing ``.total_chunks_storage(**kwargs)`` method call with ``.chunk_storage_stats(**same_kwargs).native_bytes``.",
            DeprecationWarning,
            stacklevel=2,
        )

        stats = self._repository.chunk_storage_stats(
            max_snapshots_in_memory=max_snapshots_in_memory,
            max_compressed_manifest_mem_bytes=max_compressed_manifest_mem_bytes,
            max_decoded_manifest_mem_bytes=max_decoded_manifest_mem_bytes,
            max_concurrent_manifest_fetches=max_concurrent_manifest_fetches,
        )
        return stats.native_bytes

    async def total_chunks_storage_async(
        self,
        *,
        max_snapshots_in_memory: int = 50,
        max_compressed_manifest_mem_bytes: int = 512 * 1024 * 1024,
        max_decoded_manifest_mem_bytes: int = 4 * 1024 * 1024 * 1024,
        max_concurrent_manifest_fetches: int = 500,
    ) -> int:
        """Calculate the total storage used for chunks, in bytes (async version).

        It reports the storage needed to store all snapshots in the repository that
        are reachable from any branches or tags. Unreachable snapshots can be generated
        by using `reset_branch` or `expire_snapshots`. The chunks for these snapshots
        are not included in the result, and they should probably be deleted using
        `garbage_collection`.

        The result includes only native chunks, not adding virtual or inline chunks.

        Parameters
        ----------
        max_snapshots_in_memory: int
            Don't prefetch more than this many Snapshots to memory.
        max_compressed_manifest_mem_bytes : int
            Don't use more than this memory to store compressed in-flight
            manifests; see also `max_decoded_manifest_mem_bytes`.
        max_decoded_manifest_mem_bytes : int
            Keep the decoded manifests held in memory around this budget.
            Manifests can grow many times over when decoded, so this, not the
            compressed budget, is usually what bounds the memory manifests use.
            The bound is approximate: the reservations are estimates, and a
            single manifest larger than the whole budget is still processed, on
            its own. It covers manifest bytes only, not the chunk id set the
            walk accumulates, which dominates on repositories with millions of
            chunks.
        max_concurrent_manifest_fetches : int
            Don't run more than this many concurrent manifest fetches.
        """

        warnings.warn(
            "The ``total_chunks_storage_async`` method has been deprecated in favour of the ``chunk_storage_stats_async`` method. "
            "The new method is superior, as it actually calculates storage size occupied by inlined and virtual chunks in addition to native chunks. "
            "You can still access just the total native bytes: to keep your existing behaviour using API that will not be removed in a future version, "
            "please replace your existing ``.total_chunks_storage_async(**kwargs)`` method call with ``.chunk_storage_stats_async(**same_kwargs).native_bytes``.",
            DeprecationWarning,
            stacklevel=2,
        )

        stats = await self._repository.chunk_storage_stats_async(
            max_snapshots_in_memory=max_snapshots_in_memory,
            max_compressed_manifest_mem_bytes=max_compressed_manifest_mem_bytes,
            max_decoded_manifest_mem_bytes=max_decoded_manifest_mem_bytes,
            max_concurrent_manifest_fetches=max_concurrent_manifest_fetches,
        )
        return stats.native_bytes

    def inspect_snapshot(self, snapshot_id: str, *, full: bool = False) -> dict[str, Any]:
        """
        Return the contents of a snapshot, as stored.

        Useful for verifying node identity across commits or inspecting what a
        snapshot contains.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        snapshot_id : str
            The snapshot to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.
            Spec version 2 always lists everything.

        Returns
        -------
        dict[str, Any]
            Spec version 2 keys: ``id``, ``header``, ``flushed_at``,
            ``commit_message``, ``metadata``, ``manifests``, ``nodes``.

            Spec version 3 keys: ``id``, ``header``, ``path``,
            ``stored_bytes``, ``flushed_at``, ``commit_message``, ``kind``,
            ``generation``, ``nodes_tree``, ``chunk_refs_tree`` and, when
            present, ``parent_id``, ``metadata`` and ``indexes``. The trees
            are tree roots: an embedded leaf with its entries, or an internal
            root whose ``children`` give the page ids for
            :meth:`inspect_node_page` and :meth:`inspect_chunk_refs_page`.
            Each index lists its base ``tree`` and its ``deltas``, whose page
            ids go to :meth:`inspect_index_page` and
            :meth:`inspect_index_delta_page`.

            See :meth:`inspect_repo_info` for the contents of ``header``.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_snapshot(snapshot_id, full=full, pretty=False)
        )
        return result

    async def inspect_snapshot_async(
        self, snapshot_id: str, *, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the contents of a snapshot, as stored.

        Useful for verifying node identity across commits or inspecting what a
        snapshot contains.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        snapshot_id : str
            The snapshot to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.
            Spec version 2 always lists everything.

        Returns
        -------
        dict[str, Any]
            Spec version 2 keys: ``id``, ``header``, ``flushed_at``,
            ``commit_message``, ``metadata``, ``manifests``, ``nodes``.

            Spec version 3 keys: ``id``, ``header``, ``path``,
            ``stored_bytes``, ``flushed_at``, ``commit_message``, ``kind``,
            ``generation``, ``nodes_tree``, ``chunk_refs_tree`` and, when
            present, ``parent_id``, ``metadata`` and ``indexes``. The trees
            are tree roots: an embedded leaf with its entries, or an internal
            root whose ``children`` give the page ids for
            :meth:`inspect_node_page` and :meth:`inspect_chunk_refs_page`.
            Each index lists its base ``tree`` and its ``deltas``, whose page
            ids go to :meth:`inspect_index_page` and
            :meth:`inspect_index_delta_page`.

            See :meth:`inspect_repo_info` for the contents of ``header``.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_snapshot_async(
                snapshot_id, full=full, pretty=False
            )
        )
        return result

    def inspect_repo_info(
        self, *, version: int | None = None, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the top-level repository metadata, as stored.

        Includes the branch-to-snapshot mapping, tags, snapshot ancestry,
        and the recent update log.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        version : int | None
            Spec version 3 only: the repo info version to inspect. By default,
            the latest. On spec version 2, passing a version fails with
            :class:`FormatError` of kind
            ``ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION``.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.
            Spec version 2 always lists everything.

        Returns
        -------
        dict[str, Any]
            Spec version 2 keys: ``header``, ``spec_version``, ``branches``,
            ``tags``, ``deleted_tags``, ``snapshots``, ``metadata``,
            ``latest_updates``, ``status`` and, when present,
            ``repo_before_updates``. ``status`` is the status as stored,
            including availability values this library never writes.

            Spec version 3 keys: ``header``, ``path``, ``stored_bytes``,
            ``version``, ``token``, ``change_id``, ``base_token``,
            ``spec_version``, ``status``, ``config_present``, ``branches``,
            ``snapshots``, ``latest_updates``, ``snapshot_tree``,
            ``ops_tree`` and, when not empty, ``metadata``, ``tags``,
            ``deleted_tags``, ``enabled_feature_flags`` and
            ``disabled_feature_flags``. ``snapshots`` and ``latest_updates``
            list only the entries held in this object, with ``num_entries``,
            ``first_key``, ``last_key`` and ``entries_truncated``.
            ``latest_updates`` is newest first, so its ``first_key`` is the
            newest version, the opposite of the key order of ``ops_tree``.
            ``snapshot_tree`` and ``ops_tree`` are tree roots whose
            ``children`` give the page ids for
            :meth:`inspect_catalog_snapshots_page` and
            :meth:`inspect_catalog_ops_page`.

            Every ``inspect_*`` method but :meth:`inspect_catalog_created`
            reports a ``header`` describing the binary header of the file it
            read. Keys: ``written_by`` (the library that wrote that file, e.g.
            ``ic-2.1.0``), ``app_name``, ``app_version``, ``spec_version`` (the
            version of that file, which can be older than the repository's
            after a migration), ``file_type`` and ``compression``.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_repo_info(version=version, full=full, pretty=False)
        )
        return result

    async def inspect_repo_info_async(
        self, *, version: int | None = None, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the top-level repository metadata, as stored.

        Includes the branch-to-snapshot mapping, tags, snapshot ancestry,
        and the recent update log.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        version : int | None
            Spec version 3 only: the repo info version to inspect. By default,
            the latest. On spec version 2, passing a version fails with
            :class:`FormatError` of kind
            ``ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION``.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.
            Spec version 2 always lists everything.

        Returns
        -------
        dict[str, Any]
            Spec version 2 keys: ``header``, ``spec_version``, ``branches``,
            ``tags``, ``deleted_tags``, ``snapshots``, ``metadata``,
            ``latest_updates``, ``status`` and, when present,
            ``repo_before_updates``. ``status`` is the status as stored,
            including availability values this library never writes.

            Spec version 3 keys: ``header``, ``path``, ``stored_bytes``,
            ``version``, ``token``, ``change_id``, ``base_token``,
            ``spec_version``, ``status``, ``config_present``, ``branches``,
            ``snapshots``, ``latest_updates``, ``snapshot_tree``,
            ``ops_tree`` and, when not empty, ``metadata``, ``tags``,
            ``deleted_tags``, ``enabled_feature_flags`` and
            ``disabled_feature_flags``. ``snapshots`` and ``latest_updates``
            list only the entries held in this object, with ``num_entries``,
            ``first_key``, ``last_key`` and ``entries_truncated``.
            ``latest_updates`` is newest first, so its ``first_key`` is the
            newest version, the opposite of the key order of ``ops_tree``.
            ``snapshot_tree`` and ``ops_tree`` are tree roots whose
            ``children`` give the page ids for
            :meth:`inspect_catalog_snapshots_page` and
            :meth:`inspect_catalog_ops_page`.

            Every ``inspect_*`` method but :meth:`inspect_catalog_created`
            reports a ``header`` describing the binary header of the file it
            read. Keys: ``written_by`` (the library that wrote that file, e.g.
            ``ic-2.1.0``), ``app_name``, ``app_version``, ``spec_version`` (the
            version of that file, which can be older than the repository's
            after a migration), ``file_type`` and ``compression``.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_repo_info_async(
                version=version, full=full, pretty=False
            )
        )
        return result

    def inspect_recent(self, *, full: bool = False) -> dict[str, Any]:
        """
        Return the contents of the ``recent`` object, as stored.

        Spec version 3 only. ``recent`` is a copy of a recent repo info
        version, read to open the repository without listing.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            The same keys as :meth:`inspect_repo_info` on spec version 3.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_recent(full=full, pretty=False)
        )
        return result

    async def inspect_recent_async(self, *, full: bool = False) -> dict[str, Any]:
        """
        Return the contents of the ``recent`` object, as stored.

        Spec version 3 only. ``recent`` is a copy of a recent repo info
        version, read to open the repository without listing.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            The same keys as :meth:`inspect_repo_info` on spec version 3.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_recent_async(full=full, pretty=False)
        )
        return result

    def inspect_catalog_created(self) -> dict[str, Any]:
        """
        Return the contents of the ``catalog/created`` object, as stored.

        Spec version 3 only. The object marks the repository's creation.

        For people to read: the structure may change in any release.

        Returns
        -------
        dict[str, Any]
            ``path``, ``stored_bytes``, ``first_version`` (the first repo info
            version) and ``token``.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_catalog_created(pretty=False)
        )
        return result

    async def inspect_catalog_created_async(self) -> dict[str, Any]:
        """
        Return the contents of the ``catalog/created`` object, as stored.

        Spec version 3 only. The object marks the repository's creation.

        For people to read: the structure may change in any release.

        Returns
        -------
        dict[str, Any]
            ``path``, ``stored_bytes``, ``first_version`` (the first repo info
            version) and ``token``.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_catalog_created_async(pretty=False)
        )
        return result

    def inspect_node_page(self, page_id: str, *, full: bool = False) -> dict[str, Any]:
        """
        Return the contents of one page of a snapshot's node tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of the
        ``nodes_tree`` root in :meth:`inspect_snapshot`, or of an internal node
        page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_node_page(page_id, full=full, pretty=False)
        )
        return result

    async def inspect_node_page_async(
        self, page_id: str, *, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the contents of one page of a snapshot's node tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of the
        ``nodes_tree`` root in :meth:`inspect_snapshot`, or of an internal node
        page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_node_page_async(
                page_id, full=full, pretty=False
            )
        )
        return result

    def inspect_chunk_refs_page(
        self, page_id: str, *, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the contents of one page of a snapshot's chunk-refs tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of the
        ``chunk_refs_tree`` root in :meth:`inspect_snapshot`, or of an internal
        chunk-refs page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_chunk_refs_page(page_id, full=full, pretty=False)
        )
        return result

    async def inspect_chunk_refs_page_async(
        self, page_id: str, *, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the contents of one page of a snapshot's chunk-refs tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of the
        ``chunk_refs_tree`` root in :meth:`inspect_snapshot`, or of an internal
        chunk-refs page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_chunk_refs_page_async(
                page_id, full=full, pretty=False
            )
        )
        return result

    def inspect_index_page(
        self,
        page_id: str,
        *,
        snapshot_id: str | None = None,
        index_name: str | None = None,
        full: bool = False,
    ) -> dict[str, Any]:
        """
        Return the contents of one page of an index's base tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of an index's
        ``tree`` in :meth:`inspect_snapshot`, or of an internal index page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        snapshot_id : str | None
            A snapshot that holds the index. With ``index_name``, keys are
            shown as values and paths; without, as hex.
        index_name : str | None
            The index's name in ``snapshot_id``. Pass both ``snapshot_id`` and
            ``index_name``, or neither.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        if (snapshot_id is None) != (index_name is None):
            raise ValueError("pass both snapshot_id and index_name, or neither")
        result: dict[str, Any] = json.loads(
            self._repository.inspect_index_page(
                page_id,
                snapshot_id=snapshot_id,
                index_name=index_name,
                full=full,
                pretty=False,
            )
        )
        return result

    async def inspect_index_page_async(
        self,
        page_id: str,
        *,
        snapshot_id: str | None = None,
        index_name: str | None = None,
        full: bool = False,
    ) -> dict[str, Any]:
        """
        Return the contents of one page of an index's base tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of an index's
        ``tree`` in :meth:`inspect_snapshot`, or of an internal index page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        snapshot_id : str | None
            A snapshot that holds the index. With ``index_name``, keys are
            shown as values and paths; without, as hex.
        index_name : str | None
            The index's name in ``snapshot_id``. Pass both ``snapshot_id`` and
            ``index_name``, or neither.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        if (snapshot_id is None) != (index_name is None):
            raise ValueError("pass both snapshot_id and index_name, or neither")
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_index_page_async(
                page_id,
                snapshot_id=snapshot_id,
                index_name=index_name,
                full=full,
                pretty=False,
            )
        )
        return result

    def inspect_index_delta_page(
        self,
        page_id: str,
        *,
        snapshot_id: str | None = None,
        index_name: str | None = None,
        full: bool = False,
    ) -> dict[str, Any]:
        """
        Return the contents of one page of an index delta tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of a delta's
        ``tree`` in :meth:`inspect_snapshot`, or of an internal index delta
        page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        snapshot_id : str | None
            A snapshot that holds the index. With ``index_name``, keys are
            shown as values and paths; without, as hex.
        index_name : str | None
            The index's name in ``snapshot_id``. Pass both ``snapshot_id`` and
            ``index_name``, or neither.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``; a delta leaf also counts its ``puts``
            and ``tombstones``.
        """
        if (snapshot_id is None) != (index_name is None):
            raise ValueError("pass both snapshot_id and index_name, or neither")
        result: dict[str, Any] = json.loads(
            self._repository.inspect_index_delta_page(
                page_id,
                snapshot_id=snapshot_id,
                index_name=index_name,
                full=full,
                pretty=False,
            )
        )
        return result

    async def inspect_index_delta_page_async(
        self,
        page_id: str,
        *,
        snapshot_id: str | None = None,
        index_name: str | None = None,
        full: bool = False,
    ) -> dict[str, Any]:
        """
        Return the contents of one page of an index delta tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of a delta's
        ``tree`` in :meth:`inspect_snapshot`, or of an internal index delta
        page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        snapshot_id : str | None
            A snapshot that holds the index. With ``index_name``, keys are
            shown as values and paths; without, as hex.
        index_name : str | None
            The index's name in ``snapshot_id``. Pass both ``snapshot_id`` and
            ``index_name``, or neither.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``; a delta leaf also counts its ``puts``
            and ``tombstones``.
        """
        if (snapshot_id is None) != (index_name is None):
            raise ValueError("pass both snapshot_id and index_name, or neither")
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_index_delta_page_async(
                page_id,
                snapshot_id=snapshot_id,
                index_name=index_name,
                full=full,
                pretty=False,
            )
        )
        return result

    def inspect_catalog_snapshots_page(
        self, page_id: str, *, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the contents of one page of the catalog's snapshot tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of the
        ``snapshot_tree`` root in :meth:`inspect_repo_info`, or of an internal
        catalog snapshots page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_catalog_snapshots_page(
                page_id, full=full, pretty=False
            )
        )
        return result

    async def inspect_catalog_snapshots_page_async(
        self, page_id: str, *, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the contents of one page of the catalog's snapshot tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of the
        ``snapshot_tree`` root in :meth:`inspect_repo_info`, or of an internal
        catalog snapshots page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_catalog_snapshots_page_async(
                page_id, full=full, pretty=False
            )
        )
        return result

    def inspect_catalog_ops_page(
        self, page_id: str, *, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the contents of one page of the catalog's ops tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of the
        ``ops_tree`` root in :meth:`inspect_repo_info`, or of an internal
        catalog ops page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_catalog_ops_page(page_id, full=full, pretty=False)
        )
        return result

    async def inspect_catalog_ops_page_async(
        self, page_id: str, *, full: bool = False
    ) -> dict[str, Any]:
        """
        Return the contents of one page of the catalog's ops tree, as stored.

        Spec version 3 only. Page ids come from the ``children`` of the
        ``ops_tree`` root in :meth:`inspect_repo_info`, or of an internal
        catalog ops page.

        For people to read: the structure may change in any release.

        Parameters
        ----------
        page_id : str
            The page to inspect.
        full : bool
            List every entry. By default only the first 20 entries of each
            list are shown; the summary (``num_entries``, ``first_key``,
            ``last_key``) always covers all of them.

        Returns
        -------
        dict[str, Any]
            ``page_id``, ``tree``, ``path``, ``stored_bytes``, ``header`` and
            ``leaf`` or ``internal``.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_catalog_ops_page_async(
                page_id, full=full, pretty=False
            )
        )
        return result

    def inspect_manifest(self, manifest_id: str) -> dict[str, Any]:
        """
        Return chunk storage statistics for a manifest.

        Shows per-array chunk counts broken down by storage type
        (inline, native, virtual) and compression details.

        This is a testing/debugging utility. The return type and structure
        may change in future versions.

        Parameters
        ----------
        manifest_id : str
            The manifest to inspect. Manifest IDs can be found in the
            ``manifest_refs`` of array nodes returned by
            :meth:`inspect_snapshot`.

        Returns
        -------
        dict[str, Any]
            Keys: ``id``, ``header``, ``size_bytes``, ``num_arrays``,
            ``total_chunk_refs``, ``total_inline``, ``total_native``,
            ``total_virtual``, ``arrays``, ``compression``.

            See :meth:`inspect_repo_info` for the contents of ``header``.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_manifest(manifest_id, pretty=False)
        )
        return result

    async def inspect_manifest_async(self, manifest_id: str) -> dict[str, Any]:
        """
        Return chunk storage statistics for a manifest.

        Shows per-array chunk counts broken down by storage type
        (inline, native, virtual) and compression details.

        This is a testing/debugging utility. The return type and structure
        may change in future versions.

        Parameters
        ----------
        manifest_id : str
            The manifest to inspect. Manifest IDs can be found in the
            ``manifest_refs`` of array nodes returned by
            :meth:`inspect_snapshot_async`.

        Returns
        -------
        dict[str, Any]
            Keys: ``id``, ``header``, ``size_bytes``, ``num_arrays``,
            ``total_chunk_refs``, ``total_inline``, ``total_native``,
            ``total_virtual``, ``arrays``, ``compression``.

            See :meth:`inspect_repo_info` for the contents of ``header``.
        """
        result: dict[str, Any] = json.loads(
            await self._repository.inspect_manifest_async(manifest_id, pretty=False)
        )
        return result

    def inspect_transaction_log(self, snapshot_id: str) -> dict[str, Any]:
        """
        Return the record of what changed in a single commit.

        Lists the node IDs of every created, deleted, and updated node,
        the chunk coordinates that were written, and any move operations.

        This is a testing/debugging utility. The return type and structure
        may change in future versions.

        Parameters
        ----------
        snapshot_id : str
            The snapshot whose transaction log to inspect.

        Returns
        -------
        dict[str, Any]
            Keys: ``header``, ``new_groups``, ``new_arrays``,
            ``deleted_groups``, ``deleted_arrays``, ``updated_groups``,
            ``updated_arrays``, ``updated_chunks``, ``moved_nodes``.

            See :meth:`inspect_repo_info` for the contents of ``header``.

            When the snapshot's ancestry was collapsed by expiration, an
            additional ``synthetic_composite`` key is present. It shows
            the transaction log is not a single on-disk file but a
            synthetic merge. Keys: ``note`` (a field text explanation),
            ``merged_pruned_ancestor_tx_logs`` (the pruned-ancestor
            transaction logs merged into this one, oldest first), and
            ``missing_tx_logs`` (referenced pruned-ancestor logs absent from
            storage, expected only when an older GC deleted them). In that
            case ``header`` describes the snapshot's own log; the merged
            logs have headers of their own, not reported here.
        """
        result: dict[str, Any] = json.loads(
            self._repository.inspect_transaction_log(snapshot_id, pretty=False)
        )
        return result

    async def inspect_transaction_log_async(self, snapshot_id: str) -> dict[str, Any]:
        """
        Return the record of what changed in a single commit.

        Lists the node IDs of every created, deleted, and updated node,
        the chunk coordinates that were written, and any move operations.

        This is a testing/debugging utility. The return type and structure
        may change in future versions.

        Parameters
        ----------
        snapshot_id : str
            The snapshot whose transaction log to inspect.

        Returns
        -------
        dict[str, Any]
            Keys: ``header``, ``new_groups``, ``new_arrays``,
            ``deleted_groups``, ``deleted_arrays``, ``updated_groups``,
            ``updated_arrays``, ``updated_chunks``, ``moved_nodes``.

            See :meth:`inspect_repo_info` for the contents of ``header``.

            When the snapshot's ancestry was collapsed by expiration, an
            additional ``synthetic_composite`` key is present. It shows
            the transaction log is not a single on-disk file but a
            synthetic merge. Keys: ``note`` (a field text explanation),
            ``merged_pruned_ancestor_tx_logs`` (the pruned-ancestor
            transaction logs merged into this one, oldest first), and
            ``missing_tx_logs`` (referenced pruned-ancestor logs absent from
            storage, expected only when an older GC deleted them). In that
            case ``header`` describes the snapshot's own log; the merged
            logs have headers of their own, not reported here.
        """
        raw = await self._repository.inspect_transaction_log_async(
            snapshot_id, pretty=False
        )
        result: dict[str, Any] = json.loads(raw)
        return result

    @property
    def spec_version(self) -> SpecVersion:
        return self._repository.spec_version


def merge_resolver_args(
    solver: MergeConflictResolver | None, tries: int
) -> tuple[
    tuple[bool, Side | None] | None,
    tuple[MergeConflictResolver, tuple[bool, bool, bool, bool]] | None,
]:
    """Checks the arguments of `Repository.merge`; the options of a basic resolver,
    or a custom resolver and the methods its class overrides."""
    # a u16 in Rust
    if not 1 <= tries <= 65_535:
        raise ValueError(f"tries must be between 1 and 65535, got {tries}")
    if solver is None:
        return None, None
    if isinstance(solver, MergeConflictResolver):
        return resolver_args(solver)
    raise TypeError(
        f"solver must be a MergeConflictResolver, got {type(solver).__name__}"
    )
