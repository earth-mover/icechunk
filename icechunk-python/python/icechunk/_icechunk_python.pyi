import datetime
import os
from collections.abc import (
    AsyncIterator,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from enum import Enum, IntEnum
from functools import total_ordering
from typing import Any, Literal, Self, TypeVar, final

import numpy as np

from icechunk.merge import MergeConflictResolver, UnresolvedMergeConflict
from icechunk.types import CommitMethod
from zarr.core.common import BytesLike

_T_co = TypeVar("_T_co", covariant=True)

@final
class AsyncCloseableIterator(AsyncIterator[_T_co]):
    """An async iterator backed by a rust stream.

    Supports ``async for`` iteration and ``aclose()`` for deterministic
    cleanup (e.g. via :func:`contextlib.aclosing`) when iteration exits early.
    It is an async *iterator*, not an async generator: it does not implement
    ``asend``/``athrow``. Plain ``for`` iteration works too, blocking on each item.
    """

    def __aiter__(self) -> AsyncCloseableIterator[_T_co]: ...
    async def __anext__(self) -> _T_co: ...
    def __iter__(self) -> AsyncCloseableIterator[_T_co]: ...
    def __next__(self) -> _T_co: ...
    async def aclose(self) -> None: ...
    def __class_getitem__(cls, item: Any) -> Any: ...

@final
class ChecksumAlgorithm(Enum):
    """Checksum algorithm to use on S3 write requests.

    When :attr:`S3Options.checksum_algorithm` is unset, the AWS SDK picks its
    own default for the ``x-amz-checksum-*`` header on ``PutObject``,
    ``UploadPart``, and ``DeleteObjects``. Some S3-compatible services only
    accept a subset of algorithms; set this option to override the SDK's
    choice.

    Attributes
    ----------
    Crc32: int
    Crc32c: int
    Crc64Nvme: int
    Sha1: int
    Sha256: int
    """

    Crc32 = 0
    Crc32c = 1
    Crc64Nvme = 2
    Sha1 = 3
    Sha256 = 4

class S3Options:
    """Options for accessing an S3-compatible storage backend"""
    def __new__(
        cls,
        region: str | None = None,
        endpoint_url: str | None = None,
        allow_http: bool = False,
        anonymous: bool = False,
        force_path_style: bool = False,
        network_stream_timeout_seconds: int | None = None,
        requester_pays: bool = False,
        checksum_algorithm: ChecksumAlgorithm | None = None,
    ) -> Self:
        """
        Create a new `S3Options` object

        Parameters
        ----------
        region: str | None
            Optional, the region to use for the storage backend.
            Default: None
        endpoint_url: str | None
            Optional, the endpoint URL to use for the storage backend.
            Default: None
        allow_http: bool
            Whether to allow HTTP requests to the storage backend.
            Default: False
        anonymous: bool
            Whether to use anonymous credentials to the storage backend. When `True`, the s3 requests will not be signed.
            Default: False
        force_path_style: bool
            Whether to force use of path-style addressing for buckets.
            Default: False
        network_stream_timeout_seconds: int | None
            Timeout requests if no bytes can be transmitted during this period of time.
            If set to 0, timeout is disabled. When None, the AWS SDK default applies.
            Default: None
        requester_pays: bool
            Enable requester pays for S3 buckets.
            Default: False
        checksum_algorithm: ChecksumAlgorithm | None
            Override the checksum algorithm used for write requests. When None,
            the AWS SDK picks its own default. Set explicitly when targeting an
            S3-compatible service that rejects the SDK's default.
            Default: None
        """

    @property
    def region(self) -> str | None:
        """
        Optional region to use for the storage backend.

        Default: None

        Returns
        -------
        str | None
            The region configured for the storage backend.
        """

    @region.setter
    def region(self, value: str | None) -> None:
        """
        Set the region to use for the storage backend.

        Parameters
        ----------
        value: str | None
            The region to use for the storage backend.
        """

    @property
    def endpoint_url(self) -> str | None:
        """
        Optional endpoint URL for the storage backend.

        Default: None

        Returns
        -------
        str | None
            The endpoint URL configured for the storage backend.
        """

    @endpoint_url.setter
    def endpoint_url(self, value: str | None) -> None:
        """
        Set the endpoint URL for the storage backend.

        Parameters
        ----------
        value: str | None
            The endpoint URL to use for the storage backend.
        """

    @property
    def allow_http(self) -> bool:
        """
        Whether HTTP requests are allowed for the storage backend.

        Default: False

        Returns
        -------
        bool
            ``True`` when HTTP requests to the storage backend are permitted.
        """

    @allow_http.setter
    def allow_http(self, value: bool) -> None:
        """
        Set whether HTTP requests are allowed for the storage backend.

        Parameters
        ----------
        value: bool
            ``True`` to allow HTTP requests to the storage backend, ``False`` otherwise.
        """

    @property
    def anonymous(self) -> bool:
        """
        Whether to use anonymous credentials (unsigned requests).

        Default: False

        Returns
        -------
        bool
            ``True`` when anonymous access is configured.
        """

    @anonymous.setter
    def anonymous(self, value: bool) -> None:
        """
        Set whether to use anonymous credentials.

        Parameters
        ----------
        value: bool
            ``True`` to perform unsigned requests, ``False`` to sign requests.
        """

    @property
    def force_path_style(self) -> bool:
        """
        Whether to force path-style bucket addressing.

        Default: False

        Returns
        -------
        bool
            ``True`` when path-style addressing is forced.
        """

    @force_path_style.setter
    def force_path_style(self, value: bool) -> None:
        """
        Set whether to force path-style bucket addressing.

        Parameters
        ----------
        value: bool
            ``True`` to always use path-style addressing, ``False`` to allow virtual-host style.
        """

    @property
    def network_stream_timeout_seconds(self) -> int | None:
        """
        Timeout in seconds for idle network streams.

        Default: None (AWS SDK default)

        Returns
        -------
        int | None
            The timeout duration; ``0`` disables the timeout and ``None`` uses the default.
        """

    @network_stream_timeout_seconds.setter
    def network_stream_timeout_seconds(self, value: int | None) -> None:
        """
        Set the timeout for idle network streams.

        Parameters
        ----------
        value: int | None
            Timeout duration in seconds. Use ``0`` to disable or ``None`` for the default.
        """

class ObjectStoreConfig:
    class InMemory:
        def __new__(cls) -> ObjectStoreConfig.InMemory: ...
        def _repr_html_(self) -> str: ...

    class LocalFileSystem:
        def __new__(cls, path: str) -> ObjectStoreConfig.LocalFileSystem: ...
        def _repr_html_(self) -> str: ...

    class S3Compatible:
        def __new__(cls, options: S3Options) -> ObjectStoreConfig.S3Compatible: ...
        def _repr_html_(self) -> str: ...

    class S3:
        def __new__(cls, options: S3Options) -> ObjectStoreConfig.S3: ...
        def _repr_html_(self) -> str: ...

    class Gcs:
        def __new__(
            cls, opts: Mapping[str, str] | None = None
        ) -> ObjectStoreConfig.Gcs: ...
        def _repr_html_(self) -> str: ...

    class Azure:
        def __new__(
            cls, opts: Mapping[str, str] | None = None
        ) -> ObjectStoreConfig.Azure: ...
        def _repr_html_(self) -> str: ...

    class Tigris:
        def __new__(cls, opts: S3Options) -> ObjectStoreConfig.Tigris: ...
        def _repr_html_(self) -> str: ...

    class Http:
        def __new__(
            cls,
            opts: Mapping[str, str] | None = None,
            headers: Mapping[str, str] | None = None,
        ) -> ObjectStoreConfig.Http: ...
        def _repr_html_(self) -> str: ...

    def _repr_html_(self) -> str: ...

type _AnyObjectStoreConfig = (
    ObjectStoreConfig.InMemory
    | ObjectStoreConfig.LocalFileSystem
    | ObjectStoreConfig.S3
    | ObjectStoreConfig.S3Compatible
    | ObjectStoreConfig.Gcs
    | ObjectStoreConfig.Azure
    | ObjectStoreConfig.Tigris
    | ObjectStoreConfig.Http
)

class VirtualChunkContainer:
    """A virtual chunk container is a configuration that allows Icechunk to read virtual references from a storage backend.

    Attributes
    ----------
    name: str | None
        Optional name for this container. When set, chunks can use relative ``vcc://name/path``
        locations instead of full absolute URLs.
    url_prefix: str
        The prefix of urls that will use this containers configuration for reading virtual references.
    store: ObjectStoreConfig
        The storage backend to use for the virtual chunk container.
    """

    name: str | None
    url_prefix: str
    store: ObjectStoreConfig

    def __new__(
        cls,
        url_prefix: str,
        store: _AnyObjectStoreConfig,
        name: str | None = None,
    ) -> Self:
        """
        Create a new `VirtualChunkContainer` object

        Parameters
        ----------
        url_prefix: str
            The prefix of urls that will use this containers configuration for reading virtual references.
        store: ObjectStoreConfig
            The storage backend to use for the virtual chunk container.
        name: str | None
            Optional name for this container. When set, chunks can use relative ``vcc://name/path``
            locations instead of full absolute URLs.
        """

    def _repr_html_(self) -> str: ...

class VirtualChunkSpec:
    """The specification for a virtual chunk reference."""
    @property
    def index(self) -> list[int]:
        """The chunk index, in chunk coordinates space"""
    @property
    def location(self) -> str:
        """The URL to the virtual chunk data, something like 's3://bucket/foo.nc'.

        The location is a URL and the object key is its path, used verbatim:
        repeated slashes (``//``) and ``.``/``..`` segments are preserved, not
        normalized. Because it is a URL, any character that is reserved in a URL
        but is part of the key must be percent-encoded -- in particular ``?`` and
        ``#`` (an unescaped one starts the query/fragment and is dropped from the
        key) and a literal ``%``. For example, the key ``a?b#c`` must be written
        ``s3://bucket/a%3Fb%23c`` (and ``%`` as ``%25``).
        """
    @property
    def offset(self) -> int:
        """The chunk offset within the pointed object, in bytes"""
    @property
    def length(self) -> int:
        """The length of the chunk in bytes"""
    @property
    def etag_checksum(self) -> str | None:
        """Optional object store e-tag for the containing object.

        Icechunk will refuse to serve data from this chunk if the etag has changed.
        """
    @property
    def last_updated_at_checksum(self) -> datetime.datetime | None:
        """Optional timestamp for the containing object.

        Icechunk will refuse to serve data from this chunk if it has been modified in object store after this time.
        """

    def __new__(
        cls,
        index: list[int],
        location: str,
        offset: int,
        length: int,
        etag_checksum: str | None = None,
        last_updated_at_checksum: datetime.datetime | None = None,
    ) -> Self: ...

@final
class NativeChunkSpec:
    """A native chunk reference (spec version 3) for ``set_native_refs_unchecked``.

    Prototype-only: the chunk object is not checked or uploaded.
    """
    @property
    def index(self) -> list[int]:
        """The chunk index, in chunk coordinates space"""
    @property
    def writer(self) -> bytes:
        """The 16-byte writer id"""
    @property
    def seq(self) -> int:
        """The writer's sequence number of the chunk"""
    @property
    def offset(self) -> int:
        """The chunk offset within the chunk object, in bytes"""
    @property
    def length(self) -> int:
        """The length of the chunk in bytes"""
    def __new__(
        cls,
        index: list[int],
        writer: bytes,
        seq: int,
        offset: int,
        length: int,
    ) -> Self: ...

class CompressionAlgorithm(Enum):
    """Enum for selecting the compression algorithm used by Icechunk to write its metadata files

    Attributes
    ----------
    Zstd: int
        The Zstd compression algorithm.
    """

    Zstd = 0

    def __new__(cls) -> Self: ...
    @staticmethod
    def default() -> CompressionAlgorithm:
        """
        The default compression algorithm used by Icechunk to write its metadata files.

        Returns
        -------
        CompressionAlgorithm
            The default compression algorithm.
        """

@final
class Attribution:
    """
    Labels icechunk adds to the User-Agent header of every request of a repository.

    They let the bucket owner break traffic down in access logs by which
    software made it (`client`), what it was doing (`workload`) and on whose
    behalf (`principal`). The array path and chunk coordinates are added per
    request by icechunk itself and need no configuration.
    """

    def __new__(
        cls,
        *,
        client: str | None = None,
        workload: str | None = None,
        principal: str | None = None,
    ) -> Self:
        """
        Create a new `Attribution` object

        Parameters
        ----------
        client: str | None
            Which software is talking to the bucket: the product token of the
            application or library that embeds icechunk, `name` or
            `name/version` in HTTP token characters, at most 128 bytes. For
            example `weatherlib/0.9`.
        workload: str | None
            What the requests are for: the job, pipeline or deployment running
            them, for example `nightly-ingest` or `dashboard-v2`. Printable
            ASCII, at most 128 bytes, none of `(`, `)`, `\\`, `;`, `=`, `"`.
        principal: str | None
            On whose behalf the requests are made: a user id, service account
            or tenant, for services that act for many users. Same rules as
            `workload`.

        Raises
        ------
        ValueError
            If any value is invalid.
        """
    @property
    def client(self) -> str | None: ...
    @property
    def workload(self) -> str | None: ...
    @property
    def principal(self) -> str | None: ...

class CompressionConfig:
    """Configuration for how Icechunk compresses its metadata files"""

    def __new__(
        cls, algorithm: CompressionAlgorithm | None = None, level: int | None = None
    ) -> Self:
        """
        Create a new `CompressionConfig` object

        Parameters
        ----------
        algorithm: CompressionAlgorithm | None
            The compression algorithm to use.
            Default: Zstd
        level: int | None
            The compression level to use.
            Default: 3
        """
    @property
    def algorithm(self) -> CompressionAlgorithm | None:
        """
        The compression algorithm used by Icechunk to write its metadata files.

        Default: Zstd

        Returns
        -------
        CompressionAlgorithm | None
            The compression algorithm used by Icechunk to write its metadata files.
        """
    @algorithm.setter
    def algorithm(self, value: CompressionAlgorithm | None) -> None:
        """
        Set the compression algorithm used by Icechunk to write its metadata files.

        Parameters
        ----------
        value: CompressionAlgorithm | None
            The compression algorithm to use.
        """
    @property
    def level(self) -> int | None:
        """
        The compression level used by Icechunk to write its metadata files.

        Default: 3

        Returns
        -------
        int | None
            The compression level used by Icechunk to write its metadata files.
        """
    @level.setter
    def level(self, value: int | None) -> None:
        """
        Set the compression level used by Icechunk to write its metadata files.

        Parameters
        ----------
        value: int | None
            The compression level to use.
        """
    @staticmethod
    def default() -> CompressionConfig:
        """
        The default compression configuration used by Icechunk to write its metadata files.

        Returns
        -------
        CompressionConfig
        """

class CachingConfig:
    """Configuration for how Icechunk caches its metadata files"""

    def __new__(
        cls,
        num_snapshot_nodes: int | None = None,
        num_chunk_refs: int | None = None,
        num_transaction_changes: int | None = None,
        num_bytes_attributes: int | None = None,
        num_bytes_chunks: int | None = None,
        num_bytes_metadata_pages: int | None = None,
        num_bytes_decoded_metadata_pages: int | None = None,
    ) -> Self:
        """
        Create a new `CachingConfig` object

        Each setting applies to the repositories of some spec versions and is ignored
        by the others, so one configuration works for repositories of any version.

        Parameters
        ----------
        num_snapshot_nodes: int | None
            The number of snapshot nodes to cache. Spec versions 1 and 2 only.
            Default: 500,000
        num_chunk_refs: int | None
            The number of chunk references to cache. Spec versions 1 and 2 only.
            Default: 15,000,000
        num_transaction_changes: int | None
            The number of transaction changes to cache. Spec versions 1 and 2 only.
            Default: 0
        num_bytes_attributes: int | None
            The number of bytes of attributes to cache.
            Default: 0
        num_bytes_chunks: int | None
            The number of bytes of chunks to cache.
            Default: 0
        num_bytes_metadata_pages: int | None
            The number of bytes of stored (compressed) metadata pages to cache.
            Spec version 3 only.
            Default: 536,870,912 (512 MiB)
        num_bytes_decoded_metadata_pages: int | None
            The number of bytes of decoded metadata pages and snapshots to cache.
            Spec version 3 only.
            Default: 268,435,456 (256 MiB)
        """
    def _repr_html_(self, /) -> str: ...
    @property
    def num_snapshot_nodes(self) -> int | None:
        """
        The number of snapshot nodes to cache.

        Default: 500,000

        Returns
        -------
        int | None
            The number of snapshot nodes to cache.
        """
    @num_snapshot_nodes.setter
    def num_snapshot_nodes(self, value: int | None) -> None:
        """
        Set the number of snapshot nodes to cache.

        Parameters
        ----------
        value: int | None
            The number of snapshot nodes to cache.
        """
    @property
    def num_chunk_refs(self) -> int | None:
        """
        The number of chunk references to cache.

        Default: 15,000,000

        Returns
        -------
        int | None
            The number of chunk references to cache.
        """
    @num_chunk_refs.setter
    def num_chunk_refs(self, value: int | None) -> None:
        """
        Set the number of chunk references to cache.

        Parameters
        ----------
        value: int | None
            The number of chunk references to cache.
        """
    @property
    def num_transaction_changes(self) -> int | None:
        """
        The number of transaction changes to cache.

        Default: 0

        Returns
        -------
        int | None
            The number of transaction changes to cache.
        """
    @num_transaction_changes.setter
    def num_transaction_changes(self, value: int | None) -> None:
        """
        Set the number of transaction changes to cache.

        Parameters
        ----------
        value: int | None
            The number of transaction changes to cache.
        """
    @property
    def num_bytes_attributes(self) -> int | None:
        """
        The number of bytes of attributes to cache.

        Default: 0

        Returns
        -------
        int | None
            The number of bytes of attributes to cache.
        """
    @num_bytes_attributes.setter
    def num_bytes_attributes(self, value: int | None) -> None:
        """
        Set the number of bytes of attributes to cache.

        Parameters
        ----------
        value: int | None
            The number of bytes of attributes to cache.
        """
    @property
    def num_bytes_chunks(self) -> int | None:
        """
        The number of bytes of chunks to cache.

        Default: 0

        Returns
        -------
        int | None
            The number of bytes of chunks to cache.
        """
    @num_bytes_chunks.setter
    def num_bytes_chunks(self, value: int | None) -> None:
        """
        Set the number of bytes of chunks to cache.

        Parameters
        ----------
        value: int | None
            The number of bytes of chunks to cache.
        """
    @property
    def num_bytes_metadata_pages(self) -> int | None:
        """
        The number of bytes of stored (compressed) metadata pages to cache.

        Spec version 3 only. Default: 536,870,912 (512 MiB)

        Returns
        -------
        int | None
            The number of bytes of stored metadata pages to cache.
        """
    @num_bytes_metadata_pages.setter
    def num_bytes_metadata_pages(self, value: int | None) -> None:
        """
        Set the number of bytes of stored (compressed) metadata pages to cache.

        Parameters
        ----------
        value: int | None
            The number of bytes of stored metadata pages to cache.
        """
    @property
    def num_bytes_decoded_metadata_pages(self) -> int | None:
        """
        The number of bytes of decoded metadata pages and snapshots to cache.

        Spec version 3 only. Default: 268,435,456 (256 MiB)

        Returns
        -------
        int | None
            The number of bytes of decoded metadata pages to cache.
        """
    @num_bytes_decoded_metadata_pages.setter
    def num_bytes_decoded_metadata_pages(self, value: int | None) -> None:
        """
        Set the number of bytes of decoded metadata pages and snapshots to cache.

        Parameters
        ----------
        value: int | None
            The number of bytes of decoded metadata pages to cache.
        """

class ManifestPreloadCondition:
    """Configuration for conditions under which manifests will preload on session creation"""

    @staticmethod
    def or_conditions(
        conditions: list[ManifestPreloadCondition],
    ) -> ManifestPreloadCondition:
        """Create a preload condition that matches if any of `conditions` matches"""
    @staticmethod
    def and_conditions(
        conditions: list[ManifestPreloadCondition],
    ) -> ManifestPreloadCondition:
        """Create a preload condition that matches only if all passed `conditions` match"""
    @staticmethod
    def path_matches(regex: str) -> ManifestPreloadCondition:
        """Create a preload condition that matches if the full path to the array matches the passed regex.

        Array paths are absolute, as in `/path/to/my/array`
        """
    @staticmethod
    def name_matches(regex: str) -> ManifestPreloadCondition:
        """Create a preload condition that matches if the array's name matches the passed regex.

        Example, for an array  `/model/outputs/temperature`, the following will match:
        ```
        name_matches(".*temp.*")
        ```
        """
    @staticmethod
    def num_refs(from_refs: int | None, to_refs: int | None) -> ManifestPreloadCondition:
        """Create a preload condition that matches only if the number of chunk references in the manifest is within the given range.

        from_refs is inclusive, to_refs is exclusive.
        """
    @staticmethod
    def true() -> ManifestPreloadCondition:
        """Create a preload condition that always matches any manifest"""
    @staticmethod
    def false() -> ManifestPreloadCondition:
        """Create a preload condition that never matches any manifests"""
    def __and__(self, other: ManifestPreloadCondition, /) -> ManifestPreloadCondition:
        """Create a preload condition that matches if both this condition and `other` match."""
    def __or__(self, other: ManifestPreloadCondition, /) -> ManifestPreloadCondition:
        """Create a preload condition that matches if either this condition or `other` match."""

class ManifestPreloadConfig:
    """Configuration for how Icechunk manifest preload on session creation"""

    def __new__(
        cls,
        max_total_refs: int | None = None,
        preload_if: ManifestPreloadCondition | None = None,
        max_arrays_to_scan: int | None = None,
    ) -> Self:
        """
        Create a new `ManifestPreloadConfig` object

        Parameters
        ----------
        max_total_refs: int | None
            The maximum number of references to preload.
            Default: 10,000
        preload_if: ManifestPreloadCondition | None
            The condition under which manifests will be preloaded. When None,
            preloads arrays whose name matches CF-like coordinate names
            (e.g. ``time``, ``lat``, ``lon``, ``x``, ``y``, ``z``) and whose
            manifest has at most 1,000 chunk references. The name-matching
            regexes are lifted from cf-xarray's coordinate-axis heuristics;
            see https://cf-xarray.readthedocs.io/en/latest/generated/cf_xarray.accessor.CFAccessor.html#cf_xarray.accessor.CFAccessor.guess_coord_axis.
            Default: None
        max_arrays_to_scan: int | None
            The maximum number of arrays to scan when looking for manifests to preload.
            Increase for repositories with many nested groups.
            Default: 50
        """
    @property
    def max_total_refs(self) -> int | None:
        """
        The maximum number of references to preload.

        Default: 10,000

        Returns
        -------
        int | None
            The maximum number of references to preload.
        """
    @max_total_refs.setter
    def max_total_refs(self, value: int | None) -> None:
        """
        Set the maximum number of references to preload.

        Parameters
        ----------
        value: int | None
            The maximum number of references to preload.
        """
    @property
    def preload_if(self) -> ManifestPreloadCondition | None:
        """
        The condition under which manifests will be preloaded.

        Default: None (preload arrays with CF-like coordinate names and at most 1,000 chunk references)

        Returns
        -------
        ManifestPreloadCondition | None
            The condition under which manifests will be preloaded.
        """
    @preload_if.setter
    def preload_if(self, value: ManifestPreloadCondition | None) -> None:
        """
        Set the condition under which manifests will be preloaded.

        Parameters
        ----------
        value: ManifestPreloadCondition | None
            The condition under which manifests will be preloaded.
        """
    @property
    def max_arrays_to_scan(self) -> int | None:
        """
        The maximum number of arrays to scan when looking for manifests to preload.

        Default: 50

        Returns
        -------
        int | None
            The maximum number of arrays to scan.
        """
    @max_arrays_to_scan.setter
    def max_arrays_to_scan(self, value: int | None) -> None:
        """
        Set the maximum number of arrays to scan when looking for manifests to preload.

        Parameters
        ----------
        value: int | None
            The maximum number of arrays to scan.
        """

class ManifestSplitCondition:
    """Configuration for conditions under which manifests will be split into splits"""

    @staticmethod
    def or_conditions(
        conditions: list[ManifestSplitCondition],
    ) -> ManifestSplitCondition:
        """Create a splitting condition that matches if any of `conditions` matches"""
    @staticmethod
    def and_conditions(
        conditions: list[ManifestSplitCondition],
    ) -> ManifestSplitCondition:
        """Create a splitting condition that matches only if all passed `conditions` match"""
    @staticmethod
    def path_matches(regex: str) -> ManifestSplitCondition:
        """Create a splitting condition that matches if the full path to the array matches the passed regex.

        Array paths are absolute, as in `/path/to/my/array`
        """
    @staticmethod
    def name_matches(regex: str) -> ManifestSplitCondition:
        """Create a splitting condition that matches if the array's name matches the passed regex.

        Example, for an array  `/model/outputs/temperature`, the following will match:
        ```
        name_matches(".*temp.*")
        ```
        """

    @staticmethod
    def AnyArray() -> ManifestSplitCondition:
        """Create a splitting condition that matches any array."""

    def __or__(self, other: ManifestSplitCondition, /) -> ManifestSplitCondition:
        """Create a splitting condition that matches if either this condition or `other` matches"""

    def __and__(self, other: ManifestSplitCondition, /) -> ManifestSplitCondition:
        """Create a splitting condition that matches if both this condition and `other` match"""

class ManifestSplitDimCondition:
    """Conditions for specifying dimensions along which to shard manifests."""
    class Axis:
        """Split along specified integer axis."""
        def __new__(cls, axis: int) -> ManifestSplitDimCondition.Axis: ...

    class DimensionName:
        """Split along specified named dimension."""
        def __new__(cls, regex: str) -> ManifestSplitDimCondition.DimensionName: ...

    class Any:
        """Split along any other unspecified dimension."""
        def __new__(cls) -> ManifestSplitDimCondition.Any: ...

type _DimSplitSize = int
type _SplitSizes = tuple[
    tuple[
        ManifestSplitCondition,
        tuple[
            tuple[
                ManifestSplitDimCondition.Axis
                | ManifestSplitDimCondition.DimensionName
                | ManifestSplitDimCondition.Any,
                _DimSplitSize,
            ],
            ...,
        ],
    ],
    ...,
]

class ManifestSplittingConfig:
    """Configuration for manifest splitting."""

    @staticmethod
    def from_dict(
        split_sizes: dict[
            ManifestSplitCondition,
            dict[
                ManifestSplitDimCondition.Axis
                | ManifestSplitDimCondition.DimensionName
                | ManifestSplitDimCondition.Any,
                int,
            ],
        ],
    ) -> ManifestSplittingConfig: ...
    def to_dict(
        self,
    ) -> dict[
        ManifestSplitCondition,
        dict[
            ManifestSplitDimCondition.Axis
            | ManifestSplitDimCondition.DimensionName
            | ManifestSplitDimCondition.Any,
            int,
        ],
    ]: ...
    def __new__(cls, split_sizes: _SplitSizes | None = None) -> Self:
        """Configuration for how Icechunk manifests will be split.

        Parameters
        ----------
        split_sizes: tuple[tuple[ManifestSplitCondition, tuple[tuple[ManifestSplitDimCondition, int], ...]], ...]
            The configuration for how Icechunk manifests will be split.
            Default: None (a single rule matching every array with no splitting, i.e. one manifest per array)

        Examples
        --------

        Split manifests for the `temperature` array, with 3 chunks per shard along the `longitude` dimension.
        >>> ManifestSplittingConfig.from_dict(
        ...     {
        ...         ManifestSplitCondition.name_matches("temperature"): {
        ...             ManifestSplitDimCondition.DimensionName("longitude"): 3
        ...         }
        ...     }
        ... )
        """

    @property
    def split_sizes(self) -> _SplitSizes:
        """
        Configuration for how Icechunk manifests will be split.

        Default: None (a single rule matching every array with no splitting, i.e. one manifest per array)

        Returns
        -------
        tuple[tuple[ManifestSplitCondition, tuple[tuple[ManifestSplitDimCondition, int], ...]], ...]
            The configuration for how Icechunk manifests will be split.
        """

    @split_sizes.setter
    def split_sizes(self, value: _SplitSizes) -> None:
        """
        Set the sizes for how Icechunk manifests will be split.

        Parameters
        ----------
        value: tuple[tuple[ManifestSplitCondition, tuple[tuple[ManifestSplitDimCondition, int], ...]], ...]
            The configuration for how Icechunk manifests will be preloaded.
        """

class ManifestVirtualChunkLocationCompressionConfig:
    """Configuration for zstd dictionary-based compression of virtual chunk location URLs in manifests."""

    def __new__(
        cls,
        min_num_chunks: int | None = None,
        *,
        dictionary_max_training_samples: int | None = None,
        dictionary_max_size_bytes: int | None = None,
        compression_level: int | None = None,
    ) -> Self:
        """
        Create a new `ManifestVirtualChunkLocationCompressionConfig` object

        Parameters
        ----------
        min_num_chunks: int | None
            Minimum number of virtual chunks required to enable compression.
            Default: 1,000
        dictionary_max_training_samples: int | None
            Maximum number of URL samples used to train the compression dictionary.
            Default: 100
        dictionary_max_size_bytes: int | None
            Maximum size of the trained compression dictionary in bytes.
            Default: 2,048
        compression_level: int | None
            Zstd compression level.
            Default: 3
        """

    @property
    def min_num_chunks(self) -> int | None:
        """
        Minimum number of virtual chunks required to enable compression.

        Default: 1,000

        Returns
        -------
        int | None
            The threshold below which virtual chunk locations are not compressed.
        """
    @min_num_chunks.setter
    def min_num_chunks(self, value: int | None) -> None: ...
    @property
    def dictionary_max_training_samples(self) -> int | None:
        """
        Maximum number of URL samples used to train the compression dictionary.

        Default: 100

        Returns
        -------
        int | None
            The maximum number of URL samples used during dictionary training.
        """
    @dictionary_max_training_samples.setter
    def dictionary_max_training_samples(self, value: int | None) -> None: ...
    @property
    def dictionary_max_size_bytes(self) -> int | None:
        """
        Maximum size of the trained compression dictionary in bytes.

        Default: 2,048

        Returns
        -------
        int | None
            The maximum dictionary size in bytes.
        """
    @dictionary_max_size_bytes.setter
    def dictionary_max_size_bytes(self, value: int | None) -> None: ...
    @property
    def compression_level(self) -> int | None:
        """
        Zstd compression level applied to virtual chunk location URLs.

        Default: 3

        Returns
        -------
        int | None
            The zstd compression level.
        """
    @compression_level.setter
    def compression_level(self, value: int | None) -> None: ...

class ManifestConfig:
    """Configuration for how Icechunk manifests"""

    def __new__(
        cls,
        preload: ManifestPreloadConfig | None = None,
        splitting: ManifestSplittingConfig | None = None,
        virtual_chunk_location_compression: ManifestVirtualChunkLocationCompressionConfig
        | None = None,
        max_concurrent_manifest_fetches_during_commit: int | None = None,
    ) -> Self:
        """
        Create a new `ManifestConfig` object

        Parameters
        ----------
        preload: ManifestPreloadConfig | None
            The configuration for how Icechunk manifests will be preloaded. When
            None, the default `ManifestPreloadConfig` is used.
            Default: None
        splitting: ManifestSplittingConfig | None
            The configuration for how Icechunk manifests will be split. When
            None, the default `ManifestSplittingConfig` is used.
            Default: None
        virtual_chunk_location_compression: ManifestVirtualChunkLocationCompressionConfig | None
            The configuration for zstd compression of virtual chunk location URLs.
            When None, the default `ManifestVirtualChunkLocationCompressionConfig` is used.
            Default: None
        max_concurrent_manifest_fetches_during_commit: int | None
            How many manifests are fetched and updated concurrently during a
            commit, amend, flush, or rewrite_manifests.
            Default: 1
        """
    @property
    def preload(self) -> ManifestPreloadConfig | None:
        """
        The configuration for how Icechunk manifests will be preloaded.

        Default: None (uses the default `ManifestPreloadConfig`)

        Returns
        -------
        ManifestPreloadConfig | None
            The configuration for how Icechunk manifests will be preloaded.
        """
    @preload.setter
    def preload(self, value: ManifestPreloadConfig | None) -> None:
        """
        Set the configuration for how Icechunk manifests will be preloaded.

        Parameters
        ----------
        value: ManifestPreloadConfig | None
            The configuration for how Icechunk manifests will be preloaded.
        """

    @property
    def splitting(self) -> ManifestSplittingConfig | None:
        """
        The configuration for how Icechunk manifests will be split.

        Default: None (uses the default `ManifestSplittingConfig`)

        Returns
        -------
        ManifestSplittingConfig | None
            The configuration for how Icechunk manifests will be split.
        """

    @splitting.setter
    def splitting(self, value: ManifestSplittingConfig | None) -> None:
        """
        Set the configuration for how Icechunk manifests will be split.

        Parameters
        ----------
        value: ManifestSplittingConfig | None
            The configuration for how Icechunk manifests will be split.
        """

    @property
    def virtual_chunk_location_compression(
        self,
    ) -> ManifestVirtualChunkLocationCompressionConfig | None:
        """
        The configuration for zstd compression of virtual chunk location URLs.

        Default: None (uses the default `ManifestVirtualChunkLocationCompressionConfig`)

        Returns
        -------
        ManifestVirtualChunkLocationCompressionConfig | None
            The compression configuration.
        """

    @virtual_chunk_location_compression.setter
    def virtual_chunk_location_compression(
        self, value: ManifestVirtualChunkLocationCompressionConfig | None
    ) -> None:
        """
        Set the configuration for zstd compression of virtual chunk location URLs.

        Parameters
        ----------
        value: ManifestVirtualChunkLocationCompressionConfig | None
            The compression configuration.
        """

    @property
    def max_concurrent_manifest_fetches_during_commit(self) -> int | None:
        """
        How many manifests are fetched and updated concurrently during a
        commit, amend, flush, or rewrite_manifests.

        Default: 1

        Returns
        -------
        int | None
            The number of manifests fetched and updated concurrently during a commit.
        """

    @max_concurrent_manifest_fetches_during_commit.setter
    def max_concurrent_manifest_fetches_during_commit(self, value: int | None) -> None:
        """
        Set how many manifests are fetched and updated concurrently during a
        commit, amend, flush, or rewrite_manifests.

        Parameters
        ----------
        value: int | None
            The number of manifests to fetch and update concurrently.
        """

class StorageRetriesSettings:
    """Configuration for how Icechunk retries requests.

    Icechunk retries failed requests with an exponential backoff algorithm."""

    def __new__(
        cls,
        max_tries: int | None = None,
        initial_backoff_ms: int | None = None,
        max_backoff_ms: int | None = None,
    ) -> Self:
        """
        Create a new `StorageRetriesSettings` object

        Parameters
        ----------
        max_tries: int | None
            The maximum number of tries, including the initial one. Set to 1 to disable retries.
            Default: 10
        initial_backoff_ms: int | None
            The initial backoff duration in milliseconds.
            Default: 100
        max_backoff_ms: int | None
            The limit to backoff duration in milliseconds.
            Default: 180,000 (3 minutes)
        """
    @property
    def max_tries(self) -> int | None:
        """
        The maximum number of tries, including the initial one.

        Default: 10

        Returns
        -------
        int | None
            The maximum number of tries.
        """
    @max_tries.setter
    def max_tries(self, value: int | None) -> None:
        """
        Set the maximum number of tries. Set to 1 to disable retries.

        Parameters
        ----------
        value: int | None
            The maximum number of tries
        """
    @property
    def initial_backoff_ms(self) -> int | None:
        """
        The initial backoff duration in milliseconds.

        Default: 100

        Returns
        -------
        int | None
            The initial backoff duration in milliseconds.
        """
    @initial_backoff_ms.setter
    def initial_backoff_ms(self, value: int | None) -> None:
        """
        Set the initial backoff duration in milliseconds.

        Parameters
        ----------
        value: int | None
            The initial backoff duration in milliseconds.
        """
    @property
    def max_backoff_ms(self) -> int | None:
        """
        The maximum backoff duration in milliseconds.

        Default: 180,000 (3 minutes)

        Returns
        -------
        int | None
            The maximum backoff duration in milliseconds.
        """
    @max_backoff_ms.setter
    def max_backoff_ms(self, value: int | None) -> None:
        """
        Set the maximum backoff duration in milliseconds.

        Parameters
        ----------
        value: int | None
            The maximum backoff duration in milliseconds.
        """

@final
class StorageTimeoutSettings:
    """Configuration for storage request timeouts.

    All four timeouts apply to the S3 client used by `s3_storage`, `r2_storage`,
    `tigris_storage` and `hf_storage`. The `object_store` based backends
    (`gcs_storage`, `azure_storage`, `http_storage` and `s3_object_store_storage`)
    honor only `connect_timeout_ms` and `operation_attempt_timeout_ms`, and these
    take precedence over the same options in the backend `config`."""

    def __new__(
        cls,
        connect_timeout_ms: int | None = None,
        read_timeout_ms: int | None = None,
        operation_timeout_ms: int | None = None,
        operation_attempt_timeout_ms: int | None = None,
    ) -> StorageTimeoutSettings:
        """
        Create a new `StorageTimeoutSettings` object

        Unset timeouts use the client defaults. For the S3 client these are a
        3.1 second connect timeout and a 10 minute per-attempt timeout, with no
        read or operation timeout. For the `object_store` backends they are a
        5 second connect timeout and a 30 second per-attempt timeout. A value of
        0 disables the timeout, including the client default.

        Parameters
        ----------
        connect_timeout_ms: int | None
            The timeout for establishing a connection in milliseconds.
            Default: None (3.1 s for S3, 5 s for `object_store` backends)
        read_timeout_ms: int | None
            The time allowed from sending a request, including its body, until
            the response headers arrive, in milliseconds. S3 client only.
            Default: None (no timeout)
        operation_timeout_ms: int | None
            The timeout for the entire operation (including retries) in milliseconds.
            S3 client only.
            Default: None (no timeout)
        operation_attempt_timeout_ms: int | None
            The timeout for a single attempt of an operation in milliseconds.
            It includes uploading the request body, so it must allow for the
            slowest upload, given how many requests share the network. For the
            S3 client it excludes downloading a response body; for the
            `object_store` backends it includes it.
            Default: None (10 min for S3, 30 s for `object_store` backends)
        """
    @property
    def connect_timeout_ms(self) -> int | None:
        """
        The timeout for establishing a connection in milliseconds.

        Default: None (3.1 s for S3, 5 s for `object_store` backends)

        Returns
        -------
        int | None
            The connect timeout in milliseconds.
        """
    @connect_timeout_ms.setter
    def connect_timeout_ms(self, value: int | None) -> None: ...
    @property
    def read_timeout_ms(self) -> int | None:
        """
        The time allowed from sending a request until the response headers
        arrive, in milliseconds. S3 client only.

        Default: None (no timeout)

        Returns
        -------
        int | None
            The read timeout in milliseconds.
        """
    @read_timeout_ms.setter
    def read_timeout_ms(self, value: int | None) -> None: ...
    @property
    def operation_timeout_ms(self) -> int | None:
        """
        The timeout for the entire operation (including retries) in milliseconds.
        S3 client only.

        Default: None (no timeout)

        Returns
        -------
        int | None
            The operation timeout in milliseconds.
        """
    @operation_timeout_ms.setter
    def operation_timeout_ms(self, value: int | None) -> None: ...
    @property
    def operation_attempt_timeout_ms(self) -> int | None:
        """
        The timeout for a single attempt of an operation in milliseconds.

        Default: None (10 min for S3, 30 s for `object_store` backends)

        Returns
        -------
        int | None
            The per-attempt operation timeout in milliseconds.
        """
    @operation_attempt_timeout_ms.setter
    def operation_attempt_timeout_ms(self, value: int | None) -> None: ...

class StorageConcurrencySettings:
    """Configuration for how Icechunk uses its Storage instance"""

    def __new__(
        cls,
        max_concurrent_requests_for_object: int | None = None,
        ideal_concurrent_request_size: int | None = None,
    ) -> Self:
        """
        Create a new `StorageConcurrencySettings` object

        Parameters
        ----------
        max_concurrent_requests_for_object: int | None
            The maximum number of concurrent requests for an object.
            Default: 18
        ideal_concurrent_request_size: int | None
            The ideal concurrent request size in bytes.
            Default: 12,582,912 (12 MB)
        """
    @property
    def max_concurrent_requests_for_object(self) -> int | None:
        """
        The maximum number of concurrent requests for an object.

        Default: 18

        Returns
        -------
        int | None
            The maximum number of concurrent requests for an object.
        """
    @max_concurrent_requests_for_object.setter
    def max_concurrent_requests_for_object(self, value: int | None) -> None:
        """
        Set the maximum number of concurrent requests for an object.

        Parameters
        ----------
        value: int | None
            The maximum number of concurrent requests for an object.
        """
    @property
    def ideal_concurrent_request_size(self) -> int | None:
        """
        The ideal concurrent request size in bytes.

        Default: 12,582,912 (12 MB)

        Returns
        -------
        int | None
            The ideal concurrent request size in bytes.
        """
    @ideal_concurrent_request_size.setter
    def ideal_concurrent_request_size(self, value: int | None) -> None:
        """
        Set the ideal concurrent request size.

        Parameters
        ----------
        value: int | None
            The ideal concurrent request size.
        """

class StorageSettings:
    """Configuration for how Icechunk uses its Storage instance"""

    def __new__(
        cls,
        concurrency: StorageConcurrencySettings | None = None,
        retries: StorageRetriesSettings | None = None,
        unsafe_use_conditional_create: bool | None = None,
        unsafe_use_conditional_update: bool | None = None,
        unsafe_use_metadata: bool | None = None,
        storage_class: str | None = None,
        metadata_storage_class: str | None = None,
        chunks_storage_class: str | None = None,
        minimum_size_for_multipart_upload: int | None = None,
        timeouts: StorageTimeoutSettings | None = None,
    ) -> Self:
        """
        Create a new `StorageSettings` object

        Parameters
        ----------
        concurrency: StorageConcurrencySettings | None
            The configuration for how Icechunk uses its Storage instance. When
            None, the default `StorageConcurrencySettings` is used.
            Default: None

        retries: StorageRetriesSettings | None
            The configuration for how Icechunk retries failed requests. When
            None, the default `StorageRetriesSettings` is used.
            Default: None

        unsafe_use_conditional_update: bool | None
            If set to False, Icechunk loses some of its consistency guarantees.
            This is only useful in object stores that don't support the feature.
            Use it at your own risk.
            Default: True

        unsafe_use_conditional_create: bool | None
            If set to False, Icechunk loses some of its consistency guarantees.
            This is only useful in object stores that don't support the feature.
            Use at your own risk.
            Default: True

        unsafe_use_metadata: bool | None
            Don't write metadata fields in Icechunk files.
            This is only useful in object stores that don't support the feature.
            Use at your own risk.
            Default: True

        storage_class: str | None
            Store all objects using this object store storage class.
            If None the object store default will be used.
            The value is passed to the provider as is, so use its own names:
            for example STANDARD_IA on S3, NEARLINE on GCS, Cool on Azure.
            Ignored by the local filesystem backend, which has no storage classes.
            Example: STANDARD_IA
            Default: None

        metadata_storage_class: str | None
            Store metadata objects using this object store storage class.
            Default: None (falls back to `storage_class`)

        chunks_storage_class: str | None
            Store chunk objects using this object store storage class.
            Default: None (falls back to `storage_class`)

        minimum_size_for_multipart_upload: int | None
            Use object store's multipart upload for objects larger than this size in bytes.
            Default: 104,857,600 (100 MB)

        timeouts: StorageTimeoutSettings | None
            The configuration for storage request timeouts. When None, all
            timeouts use the client defaults.
            Default: None
        """
    def _repr_html_(self, /) -> str: ...
    @property
    def concurrency(self) -> StorageConcurrencySettings | None:
        """
        The configuration for how much concurrency Icechunk store uses.

        Default: None (uses the default `StorageConcurrencySettings`)

        Returns
        -------
        StorageConcurrencySettings | None
            The configuration for how Icechunk uses its Storage instance.
        """

    @concurrency.setter
    def concurrency(self, value: StorageConcurrencySettings | None) -> None: ...
    @property
    def retries(self) -> StorageRetriesSettings | None:
        """
        The configuration for how Icechunk retries failed requests.

        Default: None (uses the default `StorageRetriesSettings`)

        Returns
        -------
        StorageRetriesSettings | None
            The configuration for how Icechunk retries failed requests.
        """

    @retries.setter
    def retries(self, value: StorageRetriesSettings | None) -> None: ...
    @property
    def timeouts(self) -> StorageTimeoutSettings | None:
        """
        The configuration for storage request timeouts.

        Default: None (all timeouts use the client defaults)

        Returns
        -------
        StorageTimeoutSettings | None
            The timeout configuration.
        """

    @timeouts.setter
    def timeouts(self, value: StorageTimeoutSettings | None) -> None: ...
    @property
    def unsafe_use_conditional_update(self) -> bool | None:
        """True if Icechunk will use conditional PUT operations for updates in the object store.

        Default: True
        """

    @unsafe_use_conditional_update.setter
    def unsafe_use_conditional_update(self, value: bool) -> None: ...
    @property
    def unsafe_use_conditional_create(self) -> bool | None:
        """True if Icechunk will use conditional PUT operations for creation in the object store.

        Default: True
        """

    @unsafe_use_conditional_create.setter
    def unsafe_use_conditional_create(self, value: bool) -> None: ...
    @property
    def unsafe_use_metadata(self) -> bool | None:
        """True if Icechunk will write object metadata in the object store.

        Default: True
        """

    @unsafe_use_metadata.setter
    def unsafe_use_metadata(self, value: bool) -> None: ...
    @property
    def storage_class(self) -> str | None:
        """All objects in object store will use this storage class or the default if None.

        Default: None
        """

    @storage_class.setter
    def storage_class(self, value: str) -> None: ...
    @property
    def metadata_storage_class(self) -> str | None:
        """Metadata objects in object store will use this storage class or self.storage_class if None.

        Default: None (falls back to `storage_class`)
        """

    @metadata_storage_class.setter
    def metadata_storage_class(self, value: str) -> None: ...
    @property
    def chunks_storage_class(self) -> str | None:
        """Chunk objects in object store will use this storage class or self.storage_class if None.

        Default: None (falls back to `storage_class`)
        """

    @chunks_storage_class.setter
    def chunks_storage_class(self, value: str) -> None: ...
    @property
    def minimum_size_for_multipart_upload(self) -> int | None:
        """Use object store's multipart upload for objects larger than this size in bytes.

        Default: 104,857,600 (100 MB)
        """

    @minimum_size_for_multipart_upload.setter
    def minimum_size_for_multipart_upload(self, value: int) -> None: ...

class RepoUpdateRetryConfig:
    """Configuration for retries when updating the repo info object."""

    def __new__(
        cls,
        default: StorageRetriesSettings | None = None,
    ) -> Self:
        """
        Create a new `RepoUpdateRetryConfig` object

        Parameters
        ----------
        default: StorageRetriesSettings | None
            Default retry settings for all repo update operations. Any field
            left unset, or all of them when None, takes the repo update default:
            `max_tries`=100, `initial_backoff_ms`=50, `max_backoff_ms`=30,000.
            Garbage collection and expiration write their update in a single
            attempt; these settings bound how often they start over.
            Default: None
        """
    @property
    def default(self) -> StorageRetriesSettings | None:
        """
        Default retry settings for all repo update operations. Garbage
        collection and expiration write their update in a single attempt;
        these settings bound how often they start over.

        Default: None (effective defaults: `max_tries`=100, `initial_backoff_ms`=50, `max_backoff_ms`=30,000)

        Returns
        -------
        StorageRetriesSettings | None
            The retry settings used for repo info updates.
        """
    @default.setter
    def default(self, value: StorageRetriesSettings | None) -> None: ...

class RepositoryConfig:
    """Configuration for an Icechunk repository"""

    def __new__(
        cls,
        inline_chunk_threshold_bytes: int | None = None,
        get_partial_values_concurrency: int | None = None,
        compression: CompressionConfig | None = None,
        max_concurrent_requests: int | None = None,
        caching: CachingConfig | None = None,
        storage: StorageSettings | None = None,
        virtual_chunk_containers: dict[str, VirtualChunkContainer] | None = None,
        manifest: ManifestConfig | None = None,
        repo_update_retries: RepoUpdateRetryConfig | None = None,
        num_updates_per_repo_info_file: int | None = None,
        max_concurrent_decodes: int | None = None,
    ) -> Self:
        """
        Create a new `RepositoryConfig` object

        Parameters
        ----------
        inline_chunk_threshold_bytes: int | None
            The maximum size of a chunk that will be stored inline in the repository.
            Default: 512
        get_partial_values_concurrency: int | None
            The number of concurrent requests to make when getting partial values from storage.
            Default: 10
        compression: CompressionConfig | None
            The compression configuration for the repository. When None, the
            default `CompressionConfig` is used.
            Default: None
        max_concurrent_requests: int | None
            The maximum number of concurrent HTTP requests Icechunk will do for this repo.
            Default: 256
        max_concurrent_decodes: int | None
            The maximum number of metadata files Icechunk will decompress and parse at the
            same time for this repo.
            Default: the number of CPUs available to the process
        caching: CachingConfig | None
            The caching configuration for the repository. When None, the default
            `CachingConfig` is used.
            Default: None
        storage: StorageSettings | None
            The storage configuration for the repository. When None, the
            storage backend's own default settings apply.
            Default: None
        virtual_chunk_containers: dict[str, VirtualChunkContainer] | None
            The virtual chunk containers for the repository.
            Default: None
        manifest: ManifestConfig | None
            The manifest configuration for the repository. When None, the
            default `ManifestConfig` is used.
            Default: None
        repo_update_retries: RepoUpdateRetryConfig | None
            Retry configuration for repo info update operations. When None,
            the default `RepoUpdateRetryConfig` is used.
            Default: None
        num_updates_per_repo_info_file: int | None
            Maximum number of updates stored in a single repo info file. When this
            limit is reached, a new repo info file is created. Lower values produce
            slightly smaller repo info files but require more object fetches to
            reconstruct the ops log.
            Default: 1,000
        """
    def _repr_html_(self, /) -> str: ...
    @staticmethod
    def default() -> RepositoryConfig:
        """Create a default repository config instance"""
    @property
    def inline_chunk_threshold_bytes(self) -> int | None:
        """
        The maximum size of a chunk that will be stored inline in the repository. Chunks larger than this size will be written to storage.

        Default: 512
        """
    @inline_chunk_threshold_bytes.setter
    def inline_chunk_threshold_bytes(self, value: int | None) -> None:
        """
        Set the maximum size of a chunk that will be stored inline in the repository. Chunks larger than this size will be written to storage.
        """
    @property
    def get_partial_values_concurrency(self) -> int | None:
        """
        The number of concurrent requests to make when getting partial values from storage.

        Default: 10

        Returns
        -------
        int | None
            The number of concurrent requests to make when getting partial values from storage.
        """
    @get_partial_values_concurrency.setter
    def get_partial_values_concurrency(self, value: int | None) -> None:
        """
        Set the number of concurrent requests to make when getting partial values from storage.

        Parameters
        ----------
        value: int | None
            The number of concurrent requests to make when getting partial values from storage.
        """
    @property
    def compression(self) -> CompressionConfig | None:
        """
        The compression configuration for the repository.

        Default: None (uses the default `CompressionConfig`)

        Returns
        -------
        CompressionConfig | None
            The compression configuration for the repository.
        """
    @compression.setter
    def compression(self, value: CompressionConfig | None) -> None:
        """
        Set the compression configuration for the repository.

        Parameters
        ----------
        value: CompressionConfig | None
            The compression configuration for the repository.
        """
    @property
    def max_concurrent_requests(self) -> int | None:
        """
        The maximum number of concurrent HTTP requests Icechunk will do for this repo.

        Default: 256

        Returns
        -------
        int | None
            The maximum number of concurrent HTTP requests Icechunk will do for this repo.
        """
    @max_concurrent_requests.setter
    def max_concurrent_requests(self, value: int | None) -> None:
        """
        Set the maximum number of concurrent HTTP requests Icechunk should do for this repo.

        Parameters
        ----------
        value: int | None
            The maximum allowed.
        """
    @property
    def max_concurrent_decodes(self) -> int | None:
        """
        The maximum number of metadata files Icechunk will decompress and parse at the same
        time for this repo.

        Default: the number of CPUs available to the process

        Returns
        -------
        int | None
            The maximum number of concurrent metadata decodes for this repo.
        """
    @max_concurrent_decodes.setter
    def max_concurrent_decodes(self, value: int | None) -> None:
        """
        Set the maximum number of metadata files Icechunk should decompress and parse at
        the same time for this repo.

        Parameters
        ----------
        value: int | None
            The maximum allowed.
        """
    @property
    def caching(self) -> CachingConfig | None:
        """
        The caching configuration for the repository.

        Default: None (uses the default `CachingConfig`)

        Returns
        -------
        CachingConfig | None
            The caching configuration for the repository.
        """
    @caching.setter
    def caching(self, value: CachingConfig | None) -> None:
        """
        Set the caching configuration for the repository.

        Parameters
        ----------
        value: CachingConfig | None
            The caching configuration for the repository.
        """
    @property
    def storage(self) -> StorageSettings | None:
        """
        The storage configuration for the repository.

        Default: None (the storage backend's own default settings apply)

        Returns
        -------
        StorageSettings | None
            The storage configuration for the repository.
        """
    @storage.setter
    def storage(self, value: StorageSettings | None) -> None:
        """
        Set the storage configuration for the repository.

        Parameters
        ----------
        value: StorageSettings | None
            The storage configuration for the repository.
        """
    @property
    def manifest(self) -> ManifestConfig | None:
        """
        The manifest configuration for the repository.

        Default: None (uses the default `ManifestConfig`)

        Returns
        -------
        ManifestConfig | None
            The manifest configuration for the repository.
        """
    @manifest.setter
    def manifest(self, value: ManifestConfig | None) -> None:
        """
        Set the manifest configuration for the repository.

        Parameters
        ----------
        value: ManifestConfig | None
            The manifest configuration for the repository.
        """
    @property
    def virtual_chunk_containers(self) -> dict[str, VirtualChunkContainer] | None:
        """
        The virtual chunk containers for the repository.

        Default: None

        Returns
        -------
        dict[str, VirtualChunkContainer] | None
            The virtual chunk containers for the repository.
        """
    def get_virtual_chunk_container(self, name: str) -> VirtualChunkContainer | None:
        """
        Get the virtual chunk container for the repository associated with the given name.

        Parameters
        ----------
        name: str
            The name of the virtual chunk container to get.

        Returns
        -------
        VirtualChunkContainer | None
            The virtual chunk container for the repository associated with the given name.
        """
    def set_virtual_chunk_container(self, cont: VirtualChunkContainer) -> None:
        """
        Add or update a virtual chunk container in the repository configuration.

        For named containers, the name is the identity: if a container with the
        same name already exists (even with a different url_prefix), it will be
        replaced. For unnamed containers, the url_prefix is the key.

        Parameters
        ----------
        cont: VirtualChunkContainer
            The virtual chunk container to set.
        """
    def clear_virtual_chunk_containers(self) -> None:
        """
        Clear the virtual chunk containers.

        Containers whose store settings this library can't decode, such as
        ones written by a newer Icechunk, stay.
        """
    @property
    def repo_update_retries(self) -> RepoUpdateRetryConfig | None:
        """Retry configuration for repo info update operations.

        Default: None (uses the default `RepoUpdateRetryConfig`)
        """
    @repo_update_retries.setter
    def repo_update_retries(self, value: RepoUpdateRetryConfig | None) -> None: ...
    @property
    def num_updates_per_repo_info_file(self) -> int | None:
        """Maximum number of updates stored in a single repo info file. When this
        limit is reached, a new repo info file is created. Lower values produce
        slightly smaller repo info files but require more object fetches to
        reconstruct the ops log.

        Default: 1,000
        """
    @num_updates_per_repo_info_file.setter
    def num_updates_per_repo_info_file(self, value: int | None) -> None: ...
    def merge(self, other: RepositoryConfig) -> RepositoryConfig:
        """
        Merge another RepositoryConfig with this one.

        When merging, values from the other config take precedence. For nested configs
        (compression, caching, manifest, storage), the merge is applied recursively.
        For virtual_chunk_containers, entries from the other config extend this one.

        Parameters
        ----------
        other: RepositoryConfig
            The configuration to merge with this one.

        Returns
        -------
        RepositoryConfig
            A new merged configuration.
        """

class Diff:
    """
    The result of comparing two snapshots.

    For spec version 3 repositories, chunk coordinates are read only when asked
    for: `arrays_with_updated_chunks` needs no chunk reads, `updated_chunks_of`
    reads one array's coordinates.
    """
    def is_empty(self) -> bool:
        """
        Returns True if the diff contains no changes.
        """
    @property
    def new_groups(self) -> set[str]:
        """
        The groups that were added to the target ref.
        """
    @property
    def new_arrays(self) -> set[str]:
        """
        The arrays that were added to the target ref.
        """
    @property
    def deleted_groups(self) -> set[str]:
        """
        The groups that were deleted in the target ref.
        """
    @property
    def deleted_arrays(self) -> set[str]:
        """
        The arrays that were deleted in the target ref.
        """
    @property
    def updated_groups(self) -> set[str]:
        """
        The groups that were updated via zarr metadata in the target ref.
        """
    @property
    def arrays_with_updated_metadata(self) -> set[str]:
        """
        The arrays whose zarr metadata was updated in the target ref.
        """
    @property
    def arrays_with_updated_chunks(self) -> set[str]:
        """
        The arrays whose chunks may have been updated in the target ref, independent of
        `arrays_with_updated_metadata`. In spec version 3 repositories, an array can
        be listed with no updated chunks after writes that changed nothing, such as a
        delete of a chunk that doesn't exist.
        """
    def updated_chunks_of(self, path: str) -> AsyncCloseableIterator[list[int]]:
        """
        The indices of the chunks of the array at `path` that had data updated in the
        target ref, read as the iterator is consumed, with `for` or `async for`.
        Empty for an array not in `arrays_with_updated_chunks`.
        """
    @property
    def updated_arrays(self) -> set[str]:
        """
        Deprecated: use `arrays_with_updated_metadata`.
        """
    @property
    def updated_chunks(self) -> dict[str, list[list[int]]]:
        """
        Deprecated: use `arrays_with_updated_chunks` and `updated_chunks_of`, which
        don't read every array's chunks.

        The chunks indices that had data updated in the target ref, keyed by the path
        to the array.
        """
    @property
    def moved_nodes(self) -> list[tuple[str, str]]:
        """
        The list of node moves, as tuples (from_path, to_path): in order of
        application in spec version 2 repositories; in spec version 3, the net
        moves, one per moved root, sorted by from_path.
        """
    def _repr_html_(self) -> str: ...

class GCSummary:
    """Summarizes the results of a garbage collection operation on an icechunk repo"""
    @property
    def bytes_deleted(self) -> int:
        """
        How many bytes were deleted.
        """
    @property
    def chunks_deleted(self) -> int:
        """
        How many chunks were deleted. In a repository upgraded from Icechunk 2 this
        includes the chunks Icechunk 2 wrote.
        """
    @property
    def manifests_deleted(self) -> int:
        """
        How many manifests were deleted. Always 0 in spec version 3 repositories,
        which have pages instead.
        """
    @property
    def snapshots_deleted(self) -> int:
        """
        How many snapshots were deleted.
        """
    @property
    def attributes_deleted(self) -> int:
        """
        How many attributes were deleted. Always 0 in spec version 3 repositories.
        """
    @property
    def transaction_logs_deleted(self) -> int:
        """
        How many transaction logs were deleted. Always 0 in spec version 3
        repositories, which have none.
        """
    @property
    def pages_deleted(self) -> int:
        """
        How many node, chunk-refs and index pages were deleted. Always 0 in
        repositories of spec version 1 or 2, which have manifests instead.
        """
    @property
    def objects_failed_to_delete(self) -> int:
        """
        How many objects could not be deleted because the delete request failed.
        They remain garbage for the next run.
        """
    @property
    def throttled_batches(self) -> int:
        """
        How many delete requests the store throttled. Each one was retried
        after a pause, and none of them counts as a failure.
        """
    @property
    def delete_errors(self) -> list[str]:
        """
        The first distinct delete error messages, at most ten.
        """
    @property
    def skipped_phases(self) -> list[str]:
        """
        Delete phases skipped because an earlier phase had failures, in order.
        Possible values: "transaction_logs", "manifests", "chunks"; in spec
        version 3 repositories, "pages", "chunks".
        """
    @property
    def storage_leftovers_deleted(self) -> int:
        """
        Leftovers of the storage backend's change protocol that it deleted:
        superseded versions of the `repo` file, and files of crashed or
        abandoned writes. Their bytes are included in `bytes_deleted`. Only
        `filesystem_storage` has such leftovers.
        """
    def _repr_html_(self) -> str: ...

class UpgradeProgress:
    """What the `progress` callback of `upgrade_icechunk_repository` receives.

    The upgrade from Icechunk 2 to Icechunk 3 runs in four phases: `plan`,
    `convert`, `check` and `switch`. The work of a phase is counted in chunk
    refs read.
    """
    @property
    def phase(self) -> str:
        """The running phase: "plan", "convert", "check" or "switch"."""
    @property
    def phase_number(self) -> int:
        """The number of the running phase, 1 to 4."""
    @property
    def snapshots_done(self) -> int:
        """Snapshots the running phase has handled."""
    @property
    def snapshots_total(self) -> int:
        """Snapshots the running phase must handle."""
    @property
    def refs_done(self) -> int:
        """Chunk refs the running phase has read."""
    @property
    def refs_total(self) -> int:
        """Chunk refs the running phase must read. An estimate in the convert phase."""
    @property
    def refs_per_second(self) -> float | None:
        """The rate over the last minutes. None until one has been measured."""
    @property
    def phase_elapsed(self) -> datetime.timedelta:
        """Time since the running phase started."""
    @property
    def phase_remaining(self) -> datetime.timedelta | None:
        """Estimated time left in the running phase. None until a rate has been measured."""
    @property
    def total_elapsed(self) -> datetime.timedelta:
        """Time since the upgrade started."""
    @property
    def total_remaining(self) -> datetime.timedelta | None:
        """Estimated time left in the whole upgrade. None during the plan phase."""
    @property
    def total_fraction(self) -> float | None:
        """The part of all chunk refs of the convert and check phases that is done,
        0 to 1. None during the plan phase. It never decreases."""
    @property
    def switch_attempt(self) -> int:
        """The attempt of the switch, from 1. 0 before the switch phase."""
    @property
    def warnings(self) -> int:
        """How many warnings the upgrade has logged."""
    @property
    def latest_warning(self) -> str | None:
        """The text of the latest warning."""
    def _repr_html_(self) -> str: ...

class CleanupProgress:
    """What the `progress` callback of `delete_icechunk_2_files` receives."""
    @property
    def listing(self) -> bool:
        """True while objects are still being listed: the totals are not final."""
    @property
    def objects_done(self) -> int:
        """Objects deleted so far."""
    @property
    def objects_total(self) -> int:
        """Objects to delete."""
    @property
    def bytes_done(self) -> int:
        """Bytes deleted so far."""
    @property
    def bytes_total(self) -> int:
        """Bytes to delete."""
    @property
    def elapsed(self) -> datetime.timedelta:
        """Time since the call started."""
    @property
    def remaining(self) -> datetime.timedelta | None:
        """Estimated time left. None until a rate has been measured."""
    def _repr_html_(self) -> str: ...

class CleanupDirectory:
    """What `delete_icechunk_2_files` deleted, or would delete, in one directory."""
    @property
    def directory(self) -> str:
        """The directory, for example "manifests"."""
    @property
    def objects(self) -> int:
        """Objects deleted, or in a dry run the objects found."""
    @property
    def bytes(self) -> int:
        """Their size in bytes."""
    @property
    def failed(self) -> int:
        """Objects whose delete request failed. They are deleted by the next run."""
    def _repr_html_(self) -> str: ...

class CleanupReport:
    """The result of `delete_icechunk_2_files`."""
    @property
    def dry_run(self) -> bool:
        """True if nothing was deleted."""
    @property
    def directories(self) -> list[CleanupDirectory]:
        """One entry per directory."""
    @property
    def objects(self) -> int:
        """Objects deleted in all directories, or in a dry run the objects found."""
    @property
    def bytes(self) -> int:
        """Their size in bytes."""
    @property
    def failed(self) -> int:
        """Objects whose delete request failed."""
    @property
    def elapsed(self) -> datetime.timedelta:
        """How long the call took."""
    @property
    def log_file(self) -> str | None:
        """The file that received the logs: `log_file` if it was given, else the
        default file if a progress display was shown. None if no file did."""
    def _repr_html_(self) -> str: ...

@final
class RepoAvailability(Enum):
    """The availability status of a repository.

    Attributes
    ----------
    online: int
        The repository is fully available for reads and writes.
    read_only: int
        The repository is available for reads only.
    """

    online = 0
    read_only = 1

@final
class RepoStatus:
    """The current status of a repository."""

    availability: RepoAvailability
    set_at: datetime.datetime
    limited_availability_reason: str | None

    def __new__(
        cls,
        availability: RepoAvailability,
        set_at: datetime.datetime | None = None,
        limited_availability_reason: str | None = None,
    ) -> RepoStatus:
        """
        Create a new `RepoStatus` object

        Parameters
        ----------
        availability: RepoAvailability
            The availability status of the repository.
        set_at: datetime.datetime | None
            The time at which the status was set. Defaults to the current time.
        limited_availability_reason: str | None
            An optional reason for limited availability.
        """
    def _repr_html_(self) -> str: ...

@final
class Update:
    """A single entry in the repository operations log.

    Each update records an administrative action taken on the repository,
    along with when it occurred.

    Attributes
    ----------
    kind : UpdateType
        The type of operation that was performed.
    updated_at : datetime.datetime
        When the operation occurred.
    backup_path : str | None
        Path to a backup created before the operation, if any.
    """
    @property
    def kind(self) -> UpdateType: ...
    @property
    def updated_at(self) -> datetime.datetime: ...
    @property
    def backup_path(self) -> str | None: ...
    def _repr_html_(self) -> str: ...

class UpdateType:
    """The type of operation recorded in an ``Update``.

    This is a tagged union — each variant is a nested class with its own
    fields describing what happened.
    """
    @final
    class BranchCreated(UpdateType):
        """A new branch was created."""
        @property
        def name(self) -> str: ...

    @final
    class BranchDeleted(UpdateType):
        """A branch was deleted."""
        @property
        def name(self) -> str: ...
        @property
        def previous_snap_id(self) -> str: ...

    @final
    class BranchMerged(UpdateType):
        """A merge commit was made on a branch."""
        @property
        def branch(self) -> str: ...
        @property
        def new_snap_id(self) -> str: ...
        @property
        def source_snap_id(self) -> str: ...

    @final
    class BranchReset(UpdateType):
        """A branch was reset to a different snapshot."""
        @property
        def name(self) -> str: ...
        @property
        def previous_snap_id(self) -> str: ...

    @final
    class CommitAmended(UpdateType):
        """A commit on a branch was amended."""
        @property
        def branch(self) -> str: ...
        @property
        def previous_snap_id(self) -> str: ...
        @property
        def new_snap_id(self) -> str: ...

    @final
    class ConfigChanged(UpdateType):
        """The repository configuration was changed."""

    @final
    class ExpirationRan(UpdateType):
        """Snapshot expiration was run."""

    @final
    class FeatureFlagChanged(UpdateType):
        """A feature flag was changed."""
        @property
        def id(self) -> int: ...
        @property
        def new_value(self) -> bool | None: ...

    @final
    class GCRan(UpdateType):
        """Garbage collection was run."""

    @final
    class MetadataChanged(UpdateType):
        """Repository metadata was changed."""

    @final
    class NewCommit(UpdateType):
        """A new commit was made on a branch."""
        @property
        def branch(self) -> str: ...
        @property
        def new_snap_id(self) -> str: ...

    @final
    class NewDetachedSnapshot(UpdateType):
        """A new detached snapshot was created."""
        @property
        def new_snap_id(self) -> str: ...

    @final
    class RepoInitialized(UpdateType):
        """The repository was initialized."""

    @final
    class RepoMigrated(UpdateType):
        """The repository was migrated to a new spec version."""
        @property
        def from_version(self) -> int: ...
        @property
        def to_version(self) -> int: ...

    @final
    class RepoStatusChanged(UpdateType):
        """The repository availability status was changed."""
        @property
        def status(self) -> RepoStatus: ...

    @final
    class TagCreated(UpdateType):
        """A new tag was created."""
        @property
        def name(self) -> str: ...

    @final
    class TagDeleted(UpdateType):
        """A tag was deleted."""
        @property
        def name(self) -> str: ...
        @property
        def previous_snap_id(self) -> str: ...

class FeatureFlag:
    @property
    def id(self) -> int: ...
    @property
    def name(self) -> str: ...
    @property
    def default_enabled(self) -> bool: ...
    @property
    def setting(self) -> bool | None: ...
    @property
    def enabled(self) -> bool: ...
    def _repr_html_(self) -> str: ...

class ManifestFileInfo:
    """Manifest file metadata"""

    def _repr_html_(self, /) -> str: ...
    @property
    def id(self) -> str:
        """The manifest id"""
    @property
    def size_bytes(self) -> int:
        """The size in bytes of the"""
    @property
    def num_chunk_refs(self) -> int:
        """The number of chunk references contained in this manifest"""

@final
@total_ordering
class SpecVersion(IntEnum):
    v1 = 1
    v2 = 2
    v3 = 3

    def __eq__(self, other: object, /) -> bool: ...
    def __lt__(self, other: object, /) -> bool: ...
    @staticmethod
    def current() -> SpecVersion: ...

class PyRepository:
    def _repr_html_(self) -> str: ...
    @classmethod
    def create(
        cls,
        storage: Storage,
        *,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, _AnyCredential | None] | None = None,
        spec_version: SpecVersion | int | None = None,
        check_clean_root: bool = True,
        attribution: Attribution | None = None,
    ) -> PyRepository: ...
    @classmethod
    async def create_async(
        cls,
        storage: Storage,
        *,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, _AnyCredential | None] | None = None,
        spec_version: SpecVersion | int | None = None,
        check_clean_root: bool = True,
        attribution: Attribution | None = None,
    ) -> PyRepository: ...
    @classmethod
    def open(
        cls,
        storage: Storage,
        *,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, _AnyCredential | None] | None = None,
        attribution: Attribution | None = None,
        freshness: Literal["current", "recent"] = "current",
    ) -> PyRepository: ...
    @classmethod
    async def open_async(
        cls,
        storage: Storage,
        *,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, _AnyCredential | None] | None = None,
        attribution: Attribution | None = None,
        freshness: Literal["current", "recent"] = "current",
    ) -> PyRepository: ...
    @classmethod
    def open_or_create(
        cls,
        storage: Storage,
        *,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, _AnyCredential | None] | None = None,
        create_version: SpecVersion | int | None = None,
        check_clean_root: bool = True,
        attribution: Attribution | None = None,
        freshness: Literal["current", "recent"] = "current",
    ) -> PyRepository: ...
    @classmethod
    async def open_or_create_async(
        cls,
        storage: Storage,
        *,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, _AnyCredential | None] | None = None,
        create_version: SpecVersion | int | None = None,
        check_clean_root: bool = True,
        attribution: Attribution | None = None,
        freshness: Literal["current", "recent"] = "current",
    ) -> PyRepository: ...
    @staticmethod
    def exists(
        storage: Storage, storage_settings: StorageSettings | None = None
    ) -> bool: ...
    @staticmethod
    async def exists_async(
        storage: Storage, storage_settings: StorageSettings | None = None
    ) -> bool: ...
    @staticmethod
    def fetch_spec_version(
        storage: Storage, storage_settings: StorageSettings | None = None
    ) -> SpecVersion | None: ...
    @staticmethod
    async def fetch_spec_version_async(
        storage: Storage, storage_settings: StorageSettings | None = None
    ) -> SpecVersion | None: ...
    @classmethod
    def from_bytes(cls, bytes: bytes) -> PyRepository: ...
    def as_bytes(self) -> bytes: ...
    @staticmethod
    def fetch_config(storage: Storage) -> RepositoryConfig | None: ...
    @staticmethod
    async def fetch_config_async(storage: Storage) -> RepositoryConfig | None: ...
    def save_config(self) -> None: ...
    async def save_config_async(self) -> None: ...
    def config(self) -> RepositoryConfig: ...
    @property
    def attribution(self) -> Attribution: ...
    def storage_settings(self) -> StorageSettings: ...
    def storage(self) -> Storage: ...
    @property
    def authorized_virtual_container_prefixes(self) -> set[str]: ...
    def reopen(
        self,
        *,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, _AnyCredential | None] | None = ...,
    ) -> PyRepository: ...
    async def reopen_async(
        self,
        *,
        config: RepositoryConfig | None = None,
        authorize_virtual_chunk_access: dict[str, _AnyCredential | None] | None = ...,
    ) -> PyRepository: ...
    def set_default_commit_metadata(self, metadata: dict[str, Any]) -> None: ...
    def default_commit_metadata(self) -> dict[str, Any]: ...
    def get_metadata(self) -> dict[str, Any]: ...
    async def get_metadata_async(self) -> dict[str, Any]: ...
    def set_metadata(self, metadata: dict[str, Any]) -> None: ...
    async def set_metadata_async(self, metadata: dict[str, Any]) -> None: ...
    def update_metadata(self, metadata: dict[str, Any]) -> dict[str, Any]: ...
    async def update_metadata_async(self, metadata: dict[str, Any]) -> dict[str, Any]: ...
    def get_status(self) -> RepoStatus: ...
    async def get_status_async(self) -> RepoStatus: ...
    def set_status(self, status: RepoStatus) -> None: ...
    async def set_status_async(self, status: RepoStatus) -> None: ...
    def feature_flags(self) -> list[FeatureFlag]: ...
    async def feature_flags_async(self) -> list[FeatureFlag]: ...
    def enabled_feature_flags(self) -> list[FeatureFlag]: ...
    async def enabled_feature_flags_async(self) -> list[FeatureFlag]: ...
    def disabled_feature_flags(self) -> list[FeatureFlag]: ...
    async def disabled_feature_flags_async(self) -> list[FeatureFlag]: ...
    def set_feature_flag(self, name: str, setting: bool | None) -> None: ...
    async def set_feature_flag_async(self, name: str, setting: bool | None) -> None: ...
    def async_ancestry(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
    ) -> AsyncCloseableIterator[SnapshotInfo]: ...
    def ancestry_graph(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
        plain: bool = False,
    ) -> AncestryGraph: ...
    async def ancestry_graph_async(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
        plain: bool = False,
    ) -> AncestryGraph: ...
    def async_ops_log(self) -> AsyncCloseableIterator[Update]: ...
    def create_branch(self, branch_name: str, snapshot_id: str) -> None: ...
    async def create_branch_async(self, branch_name: str, snapshot_id: str) -> None: ...
    def list_branches(self) -> set[str]: ...
    async def list_branches_async(self) -> set[str]: ...
    def lookup_branch(self, branch_name: str) -> str: ...
    async def lookup_branch_async(self, branch_name: str) -> str: ...
    def lookup_snapshot(self, snapshot_id: str) -> SnapshotInfo: ...
    async def lookup_snapshot_async(self, snapshot_id: str) -> SnapshotInfo: ...
    def list_manifest_files(self, snapshot_id: str) -> list[ManifestFileInfo]: ...
    async def list_manifest_files_async(
        self, snapshot_id: str
    ) -> list[ManifestFileInfo]: ...
    def reset_branch(
        self, branch_name: str, to_snapshot_id: str, from_snapshot_id: str | None
    ) -> None: ...
    async def reset_branch_async(
        self, branch_name: str, to_snapshot_id: str, from_snapshot_id: str | None
    ) -> None: ...
    def compact_indexes(
        self,
        branch: str,
        *,
        scope: Literal["all", "top_tier"] = "all",
        indexes: Sequence[str] | None = None,
    ) -> str | None: ...
    async def compact_indexes_async(
        self,
        branch: str,
        *,
        scope: Literal["all", "top_tier"] = "all",
        indexes: Sequence[str] | None = None,
    ) -> str | None: ...
    def merge(
        self,
        source: str,
        into: str,
        *,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
        basic_resolver: tuple[bool, Side | None] | None = None,
        custom_resolver: tuple[MergeConflictResolver, tuple[bool, bool, bool, bool]]
        | None = None,
        tries: int = 10,
    ) -> str | None: ...
    async def merge_async(
        self,
        source: str,
        into: str,
        *,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
        basic_resolver: tuple[bool, Side | None] | None = None,
        custom_resolver: tuple[MergeConflictResolver, tuple[bool, bool, bool, bool]]
        | None = None,
        tries: int = 10,
    ) -> str | None: ...
    def merge_batch(
        self,
        into: str,
        base: str,
        sources: list[str],
        *,
        policy: BatchConflictPolicy,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
        basic_resolver: tuple[bool, Side | None] | None = None,
        custom_resolver: tuple[MergeConflictResolver, tuple[bool, bool, bool, bool]]
        | None = None,
        tries: int = 10,
    ) -> tuple[
        str | None, list[str], list[tuple[str, list[UnresolvedMergeConflict]]]
    ]: ...
    async def merge_batch_async(
        self,
        into: str,
        base: str,
        sources: list[str],
        *,
        policy: BatchConflictPolicy,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
        basic_resolver: tuple[bool, Side | None] | None = None,
        custom_resolver: tuple[MergeConflictResolver, tuple[bool, bool, bool, bool]]
        | None = None,
        tries: int = 10,
    ) -> tuple[
        str | None, list[str], list[tuple[str, list[UnresolvedMergeConflict]]]
    ]: ...
    def delete_branch(self, branch: str) -> None: ...
    async def delete_branch_async(self, branch: str) -> None: ...
    def delete_tag(self, tag: str) -> None: ...
    async def delete_tag_async(self, tag: str) -> None: ...
    def create_tag(self, tag_name: str, snapshot_id: str) -> None: ...
    async def create_tag_async(self, tag_name: str, snapshot_id: str) -> None: ...
    def list_tags(self) -> set[str]: ...
    async def list_tags_async(self) -> set[str]: ...
    def lookup_tag(self, tag: str) -> str: ...
    async def lookup_tag_async(self, tag: str) -> str: ...
    def diff(
        self,
        *,
        from_branch: str | None = None,
        from_tag: str | None = None,
        from_snapshot_id: str | None = None,
        to_branch: str | None = None,
        to_tag: str | None = None,
        to_snapshot_id: str | None = None,
    ) -> Diff: ...
    async def diff_async(
        self,
        *,
        from_branch: str | None = None,
        from_tag: str | None = None,
        from_snapshot_id: str | None = None,
        to_branch: str | None = None,
        to_tag: str | None = None,
        to_snapshot_id: str | None = None,
    ) -> Diff: ...
    def readonly_session(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
        as_of: datetime.datetime | None = None,
    ) -> PySession: ...
    async def readonly_session_async(
        self,
        *,
        branch: str | None = None,
        tag: str | None = None,
        snapshot_id: str | None = None,
        as_of: datetime.datetime | None = None,
    ) -> PySession: ...
    def writable_session(self, branch: str) -> PySession: ...
    async def writable_session_async(self, branch: str) -> PySession: ...
    def detached_session(self, snapshot_id: str) -> PySession: ...
    async def detached_session_async(self, snapshot_id: str) -> PySession: ...
    def rearrange_session(self, branch: str) -> PySession: ...
    async def rearrange_session_async(self, branch: str) -> PySession: ...
    def expire_snapshots(
        self,
        older_than: datetime.datetime,
        *,
        delete_expired_branches: bool = False,
        delete_expired_tags: bool = False,
    ) -> set[str]: ...
    async def expire_snapshots_async(
        self,
        older_than: datetime.datetime,
        *,
        delete_expired_branches: bool = False,
        delete_expired_tags: bool = False,
    ) -> set[str]: ...
    def rewrite_manifests(
        self,
        message: str,
        *,
        branch: str,
        metadata: dict[str, Any] | None = None,
        commit_method: CommitMethod = "new_commit",
    ) -> str: ...
    async def rewrite_manifests_async(
        self,
        message: str,
        *,
        branch: str,
        metadata: dict[str, Any] | None = None,
        commit_method: CommitMethod = "new_commit",
    ) -> str: ...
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
    ) -> GCSummary: ...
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
    ) -> GCSummary: ...
    def chunk_storage_stats(
        self,
        *,
        max_snapshots_in_memory: int = 50,
        max_compressed_manifest_mem_bytes: int = 512 * 1024 * 1024,
        max_decoded_manifest_mem_bytes: int = 4 * 1024 * 1024 * 1024,
        max_concurrent_manifest_fetches: int = 500,
    ) -> ChunkStorageStats: ...
    async def chunk_storage_stats_async(
        self,
        *,
        max_snapshots_in_memory: int = 50,
        max_compressed_manifest_mem_bytes: int = 512 * 1024 * 1024,
        max_decoded_manifest_mem_bytes: int = 4 * 1024 * 1024 * 1024,
        max_concurrent_manifest_fetches: int = 500,
    ) -> ChunkStorageStats: ...
    def inspect_snapshot(self, snapshot_id: str, *, pretty: bool = True) -> str: ...
    async def inspect_snapshot_async(
        self, snapshot_id: str, *, pretty: bool = True
    ) -> str: ...
    def inspect_repo_info(self, *, pretty: bool = True) -> str: ...
    async def inspect_repo_info_async(self, *, pretty: bool = True) -> str: ...
    def inspect_manifest(self, manifest_id: str, *, pretty: bool = True) -> str: ...
    async def inspect_manifest_async(
        self, manifest_id: str, *, pretty: bool = True
    ) -> str: ...
    def inspect_transaction_log(
        self, snapshot_id: str, *, pretty: bool = True
    ) -> str: ...
    async def inspect_transaction_log_async(
        self, snapshot_id: str, *, pretty: bool = True
    ) -> str: ...
    @property
    def spec_version(self) -> SpecVersion: ...

class ChunkType(Enum):
    """Enum for Zarr chunk types

    Attributes
    ----------
    Uninitialized: int
        Chunk doesn't have a materialized type yet
    Native: int
        Regular Zarr chunks
    Virtual: int
        Chunk conforming to the VirtualiZarr spec
    Inline: int
        Chunk is store inline in the manifest
    """

    uninitialized = 0
    native = 1
    virtual = 2
    inline = 3

class SessionMode(Enum):
    """Enum for session access modes

    Attributes
    ----------
    readonly: int
        Session can only read data
    writable: int
        Session can read and write data
    rearrange: int
        Session can only move nodes and reindex arrays
    """

    readonly = 0
    writable = 1
    rearrange = 2

class PySession:
    def _repr_html_(self) -> str: ...
    @classmethod
    def from_bytes(cls, bytes: bytes) -> PySession: ...
    def __eq__(self, value: object, /) -> bool: ...
    def as_bytes(self) -> bytes: ...
    def fork(self) -> PySession: ...
    @property
    def read_only(self) -> bool: ...
    @property
    def is_fork(self) -> bool: ...
    @property
    def mode(self) -> SessionMode: ...
    @property
    def snapshot_id(self) -> str: ...
    @property
    def branch(self) -> str | None: ...
    @property
    def has_uncommitted_changes(self) -> bool: ...
    def status(self) -> Diff: ...
    def discard_changes(self) -> None: ...
    def move_node(self, from_path: str, to_path: str) -> None: ...
    def get_node_id(self, path: str) -> str: ...
    async def get_node_id_async(self, path: str) -> str: ...
    def reindex_array(
        self,
        array_path: str,
        forward: Callable[[Iterable[int]], Iterable[int] | None],
        backward: Callable[[Iterable[int]], Iterable[int] | None] | None = None,
    ) -> None:
        """Reindex chunks in an array by applying a transformation function.

        Only existing (non-empty) chunks are visited — empty positions are
        skipped. This means that if an empty chunk would have shifted into an
        occupied position, that position retains stale data unless a backward
        function is also provided.

        Parameters
        ----------
        array_path : str
            Path to the array.
        forward : Callable[[Iterable[int]], Iterable[int] | None]
            Function that maps old chunk coordinates to new coordinates. Receives
            a list of non-negative integers (the current chunk index) and must return
            either a new index (as a list/tuple of non-negative integers within the
            array's chunk grid bounds) or ``None`` to skip the chunk (leave it in place).
        backward : Callable[[Iterable[int]], Iterable[int] | None], optional
            Inverse of ``forward``: given a chunk position, returns the position
            that would have mapped there under ``forward``. Must follow the same
            return conventions as ``forward``. When provided, each existing chunk
            position is checked to determine whether it should be cleared — if
            ``backward`` returns ``None`` (out of bounds) or points to a position
            with no chunk, that position is reset to the fill value.
        """
    def shift_array(self, array_path: str, chunk_offset: Iterable[int]) -> None: ...
    async def move_node_async(self, from_path: str, to_path: str) -> None: ...
    def all_virtual_chunk_locations(self) -> list[str]: ...
    async def all_virtual_chunk_locations_async(self) -> list[str]: ...
    def chunk_coordinates(
        self, array_path: str, batch_size: int
    ) -> AsyncCloseableIterator[list[list[int]]]: ...
    def chunk_type(self, array_path: str, coords: Sequence[int]) -> ChunkType: ...
    async def chunk_type_async(
        self, array_path: str, coords: Sequence[int]
    ) -> ChunkType: ...
    @property
    def store(self) -> PyStore: ...
    @property
    def config(self) -> RepositoryConfig: ...
    def merge(self, other: PySession) -> None: ...
    async def merge_async(self, other: PySession) -> None: ...
    def commit(
        self,
        message: str,
        metadata: dict[str, Any] | None = None,
        rebase_with: ConflictSolver | None = None,
        basic_resolver: tuple[bool, Side | None] | None = None,
        custom_resolver: tuple[MergeConflictResolver, tuple[bool, bool, bool, bool]]
        | None = None,
        rebase_tries: int = 1_000,
        allow_empty: bool = False,
    ) -> str: ...
    async def commit_async(
        self,
        message: str,
        metadata: dict[str, Any] | None = None,
        rebase_with: ConflictSolver | None = None,
        basic_resolver: tuple[bool, Side | None] | None = None,
        custom_resolver: tuple[MergeConflictResolver, tuple[bool, bool, bool, bool]]
        | None = None,
        rebase_tries: int = 1_000,
        allow_empty: bool = False,
    ) -> str: ...
    def flush(
        self,
        message: str,
        metadata: dict[str, Any] | None = None,
    ) -> str: ...
    async def flush_async(
        self,
        message: str,
        metadata: dict[str, Any] | None,
    ) -> str: ...
    def write_detached(
        self, message: str, metadata: dict[str, Any] | None = None
    ) -> str: ...
    async def write_detached_async(
        self, message: str, metadata: dict[str, Any] | None = None
    ) -> str: ...
    def amend(
        self,
        message: str,
        metadata: dict[str, Any] | None = None,
        allow_empty: bool = False,
    ) -> str: ...
    async def amend_async(
        self,
        message: str,
        metadata: dict[str, Any] | None = None,
        allow_empty: bool = False,
    ) -> str: ...
    def rebase(self, solver: ConflictSolver) -> None: ...
    async def rebase_async(self, solver: ConflictSolver) -> None: ...
    def create_index(self, definition_json: str) -> None: ...
    async def create_index_async(self, definition_json: str) -> None: ...
    def drop_index(self, name: str) -> None: ...
    async def drop_index_async(self, name: str) -> None: ...
    def rename_index(self, old: str, new: str) -> None: ...
    async def rename_index_async(self, old: str, new: str) -> None: ...
    def list_indexes(self) -> list[tuple[str, str]]: ...
    async def list_indexes_async(self) -> list[tuple[str, str]]: ...
    def query(
        self,
        query_json: str,
        output: str,
        limit: int | None = None,
    ) -> int | list[str] | list[tuple[str, bytes]]: ...
    async def query_async(
        self,
        query_json: str,
        output: str,
        limit: int | None = None,
    ) -> int | list[str] | list[tuple[str, bytes]]: ...
    def index_table(
        self,
        name: str,
        where_json: str | None = None,
        literals: list[object] = ...,
        superset: bool = False,
    ) -> IndexTable: ...
    def index_stats(self) -> dict[str, Any]: ...
    async def index_stats_async(self) -> dict[str, Any]: ...
    def resolve_chunk_refs(
        self, array_path: str, coords: list[list[int]]
    ) -> list[dict[str, Any] | None]: ...
    async def resolve_chunk_refs_async(
        self, array_path: str, coords: list[list[int]]
    ) -> list[dict[str, Any] | None]: ...

@final
class IndexTable:
    def __arrow_c_schema__(self) -> object: ...
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...
    def batches(self) -> IndexBatches: ...

@final
class IndexBatches:
    def __iter__(self) -> IndexBatches: ...
    def __next__(self) -> IndexBatch: ...

@final
class IndexBatch:
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...

class PyStore:
    def _repr_html_(self) -> str: ...
    @classmethod
    def from_bytes(cls, bytes: bytes) -> PyStore: ...
    def __eq__(self, value: object, /) -> bool: ...
    @property
    def read_only(self) -> bool: ...
    @property
    def session(self) -> PySession: ...
    def as_bytes(self) -> bytes: ...
    async def is_empty(self, prefix: str) -> bool: ...
    async def clear(self) -> None: ...
    def sync_clear(self) -> None: ...
    async def get(
        self, key: str, byte_range: tuple[int | None, int | None] | None = None
    ) -> bytes: ...
    async def get_partial_values(
        self, key_ranges: list[tuple[str, tuple[int | None, int | None]]]
    ) -> list[bytes]: ...
    async def exists(self, key: str) -> bool: ...
    @property
    def supports_writes(self) -> bool: ...
    @property
    def supports_consolidated_metadata(self) -> bool: ...
    @property
    def supports_deletes(self) -> bool: ...
    async def set(self, key: str, value: BytesLike) -> None: ...
    async def set_if_not_exists(self, key: str, value: BytesLike) -> None: ...
    def set_virtual_ref(
        self,
        key: str,
        location: str,
        offset: int,
        length: int,
        checksum: str | datetime.datetime | None,
        validate_container: bool,
    ) -> None: ...
    def array_chunk_iterator(
        self,
        array_path: str,
        batch_size: int,
    ) -> AsyncCloseableIterator[
        tuple[
            np.ndarray[tuple[int, int], np.dtype[np.uint32]],  # coords (n, ndim)
            np.ndarray[tuple[int], np.dtype[np.uint8]],  # kinds (n,)
            list[str],  # paths
            np.ndarray[tuple[int], np.dtype[np.uint64]],  # offsets (n,)
            np.ndarray[tuple[int], np.dtype[np.uint64]],  # lengths (n,)
            dict[int, bytes],  # inlined
        ]
    ]: ...
    async def set_virtual_ref_async(
        self,
        key: str,
        location: str,
        offset: int,
        length: int,
        checksum: str | datetime.datetime | None,
        validate_container: bool,
    ) -> None: ...
    def set_virtual_refs(
        self,
        array_path: str,
        chunks: list[VirtualChunkSpec],
        validate_containers: bool,
    ) -> list[tuple[int, ...]] | None: ...
    async def set_virtual_refs_async(
        self,
        array_path: str,
        chunks: list[VirtualChunkSpec],
        validate_containers: bool,
    ) -> list[tuple[int, ...]] | None: ...
    def set_native_refs_unchecked(
        self, array_path: str, chunks: list[NativeChunkSpec]
    ) -> None: ...
    async def set_native_refs_unchecked_async(
        self, array_path: str, chunks: list[NativeChunkSpec]
    ) -> None: ...
    def set_virtual_refs_arr(
        self,
        array_path: str,
        chunk_grid_shape: list[int],
        locations: list[str],
        offsets: np.ndarray[Any, np.dtype[np.uint64]],
        lengths: np.ndarray[Any, np.dtype[np.uint64]],
        *,
        validate_containers: bool = True,
        arr_offset: list[int] | None = None,
        checksum: datetime.datetime | str | None = None,
    ) -> list[tuple[int, ...]] | None: ...
    async def set_virtual_refs_arr_async(
        self,
        array_path: str,
        chunk_grid_shape: list[int],
        locations: list[str],
        offsets: np.ndarray[Any, np.dtype[np.uint64]],
        lengths: np.ndarray[Any, np.dtype[np.uint64]],
        *,
        validate_containers: bool = True,
        arr_offset: list[int] | None = None,
        checksum: datetime.datetime | str | None = None,
    ) -> list[tuple[int, ...]] | None: ...
    async def delete(self, key: str) -> None: ...
    async def delete_dir(self, prefix: str) -> None: ...
    @property
    def supports_partial_writes(self) -> bool: ...
    async def set_partial_values(
        self, key_start_values: list[tuple[str, int, bytes]]
    ) -> None: ...
    @property
    def supports_listing(self) -> bool: ...
    def list(self) -> AsyncCloseableIterator[str]: ...
    def list_prefix(self, prefix: str) -> AsyncCloseableIterator[str]: ...
    def list_dir(self, prefix: str) -> AsyncCloseableIterator[str]: ...
    async def getsize(self, key: str) -> int: ...
    async def getsize_prefix(self, prefix: str) -> int: ...

class SnapshotInfo:
    """Metadata for a snapshot"""
    @property
    def id(self) -> str:
        """The snapshot ID"""
    @property
    def parent_id(self) -> str | None:
        """The snapshot ID"""
    @property
    def written_at(self) -> datetime.datetime:
        """
        The timestamp when the snapshot was written
        """
    @property
    def message(self) -> str:
        """
        The commit message of the snapshot
        """
    @property
    def metadata(self) -> dict[str, Any]:
        """
        The metadata of the snapshot
        """
    @property
    def merge_source(self) -> str | None:
        """
        The snapshot ID this merge commit merged, None if it is not a merge commit
        """
    def _repr_html_(self) -> str: ...

@final
class AncestryGraph:
    """A visual representation of commit history.

    Use ``print()`` for colored Unicode output in a terminal, or display
    in Jupyter for an SVG diagram. Pass ``plain=True`` to
    ``ancestry_graph()`` for output without colors (useful for CI, files,
    or LLM agents).

    Note: only commits reachable from branches are included. Anonymous/detached
    snapshots are not attached to any branch and will not appear.
    """
    def _repr_svg_(self) -> str:
        """Return a raw SVG string for Jupyter notebooks."""

class S3StaticCredentials:
    """Credentials for an S3 storage backend

    Attributes:
        access_key_id: str
            The access key ID to use for authentication.
        secret_access_key: str
            The secret access key to use for authentication.
        session_token: str | None
            The session token to use for authentication.
        expires_after: datetime.datetime | None
            Optional, the expiration time of the credentials.
    """

    access_key_id: str
    secret_access_key: str
    session_token: str | None
    expires_after: datetime.datetime | None

    def __new__(
        cls,
        access_key_id: str,
        secret_access_key: str,
        session_token: str | None = None,
        expires_after: datetime.datetime | None = None,
    ) -> Self:
        """
        Create a new `S3StaticCredentials` object

        Parameters
        ----------
        access_key_id: str
            The access key ID to use for authentication.
        secret_access_key: str
            The secret access key to use for authentication.
        session_token: str | None
            Optional, the session token to use for authentication.
        expires_after: datetime.datetime | None
            Optional, the expiration time of the credentials.
        """

class S3Credentials:
    """Credentials for an S3 storage backend"""
    class FromEnv:
        """Uses credentials from environment variables"""
        def __new__(cls) -> S3Credentials.FromEnv: ...

    class Anonymous:
        """Does not sign requests, useful for public buckets"""
        def __new__(cls) -> S3Credentials.Anonymous: ...

    class Static:
        """Uses s3 credentials without expiration"""
        def __new__(cls, credentials: S3StaticCredentials) -> S3Credentials.Static:
            """Create static S3 credentials.

            Parameters
            ----------
            credentials: S3StaticCredentials
                The credentials to use for authentication.
            """

    class Refreshable:
        """Allows for an outside authority to pass in a function that can be used to provide credentials.

        This is useful for credentials that have an expiration time, or are otherwise not known ahead of time.
        """
        def __new__(
            cls, pickled_function: bytes, current: S3StaticCredentials | None = None
        ) -> S3Credentials.Refreshable:
            """Create refreshable S3 credentials.

            Parameters
            ----------
            pickled_function: bytes
                The pickled function to use to provide credentials.
            current: S3StaticCredentials
                The initial credentials. They will be returned the first time credentials
                are requested and then deleted.
            """

type _AnyS3Credential = (
    S3Credentials.Static
    | S3Credentials.Anonymous
    | S3Credentials.FromEnv
    | S3Credentials.Refreshable
)

class GcsBearerCredential:
    """Credentials for a google cloud storage backend

    This is a bearer token that has an expiration time.
    """

    def __new__(
        cls, bearer: str, *, expires_after: datetime.datetime | None = None
    ) -> Self:
        """Create a GcsBearerCredential object

        Parameters
        ----------
        bearer: str
            The bearer token to use for authentication.
        expires_after: datetime.datetime | None
            The expiration time of the bearer token.
        """

    @property
    def bearer(self) -> str: ...
    @property
    def expires_after(self) -> datetime.datetime | None: ...

class GcsStaticCredentials:
    """Credentials for a google cloud storage backend"""
    class ServiceAccount:
        """Credentials for a google cloud storage backend using a service account json file"""
        def __new__(cls, path: str) -> GcsStaticCredentials.ServiceAccount:
            """Create service account credentials.

            Parameters
            ----------
            path: str
                The path to the service account json file.
            """

    class ServiceAccountKey:
        """Credentials for a google cloud storage backend using a serialized service account key"""
        def __new__(cls, key: str) -> GcsStaticCredentials.ServiceAccountKey:
            """Create service account key credentials.

            Parameters
            ----------
            key: str
                The serialized service account key.
            """

    class ApplicationCredentials:
        """Credentials for a google cloud storage backend using application default credentials"""
        def __new__(cls, path: str) -> GcsStaticCredentials.ApplicationCredentials:
            """Create application default credentials.

            Parameters
            ----------
            path: str
                The path to the application default credentials (ADC) file.
            """

    class BearerToken:
        """Credentials for a google cloud storage backend using a bearer token"""
        def __new__(cls, token: str) -> GcsStaticCredentials.BearerToken:
            """Create bearer token credentials.

            Parameters
            ----------
            token: str
                The bearer token to use for authentication.
            """

type _AnyGcsStaticCredential = (
    GcsStaticCredentials.ServiceAccount
    | GcsStaticCredentials.ServiceAccountKey
    | GcsStaticCredentials.ApplicationCredentials
    | GcsStaticCredentials.BearerToken
)

class GcsCredentials:
    """Credentials for a google cloud storage backend

    This can be used to authenticate with a google cloud storage backend.
    """
    class Anonymous:
        """Uses anonymous credentials"""
        def __new__(cls) -> GcsCredentials.Anonymous: ...

    class FromEnv:
        """Uses credentials from environment variables"""
        def __new__(cls) -> GcsCredentials.FromEnv: ...

    class Static:
        """Uses gcs credentials without expiration"""
        def __new__(
            cls, credentials: _AnyGcsStaticCredential
        ) -> GcsCredentials.Static: ...

    class Refreshable:
        """Allows for an outside authority to pass in a function that can be used to provide credentials.

        This is useful for credentials that have an expiration time, or are otherwise not known ahead of time.
        """
        def __new__(
            cls, pickled_function: bytes, current: GcsBearerCredential | None = None
        ) -> GcsCredentials.Refreshable: ...

type _AnyGcsCredential = (
    GcsCredentials.Anonymous
    | GcsCredentials.FromEnv
    | GcsCredentials.Static
    | GcsCredentials.Refreshable
)

class AzureRefreshableCredential:
    """A refreshable credential for Azure storage with optional expiration."""

    class AccessKey(AzureRefreshableCredential):
        """Refreshable access key credential."""
        def __new__(
            cls, key: str, *, expires_after: datetime.datetime | None = None
        ) -> AzureRefreshableCredential.AccessKey: ...

    class SasToken(AzureRefreshableCredential):
        """Refreshable SAS token credential."""
        def __new__(
            cls, token: str, *, expires_after: datetime.datetime | None = None
        ) -> AzureRefreshableCredential.SasToken: ...

    class BearerToken(AzureRefreshableCredential):
        """Refreshable bearer token credential."""
        def __new__(
            cls, bearer: str, *, expires_after: datetime.datetime | None = None
        ) -> AzureRefreshableCredential.BearerToken: ...

class AzureStaticCredentials:
    """Credentials for an azure storage backend"""
    class AccessKey:
        """Credentials for an azure storage backend using an access key"""
        def __new__(cls, key: str) -> AzureStaticCredentials.AccessKey:
            """Create access key credentials.

            Parameters
            ----------
            key: str
                The access key to use for authentication.
            """

    class SasToken:
        """Credentials for an azure storage backend using a shared access signature token"""
        def __new__(cls, token: str) -> AzureStaticCredentials.SasToken:
            """Create SAS token credentials.

            Parameters
            ----------
            token: str
                The shared access signature token to use for authentication.
            """

    class BearerToken:
        """Credentials for an azure storage backend using a bearer token"""
        def __new__(cls, token: str) -> AzureStaticCredentials.BearerToken:
            """Create bearer token credentials.

            Parameters
            ----------
            token: str
                The bearer token to use for authentication.
            """

type _AnyAzureStaticCredential = (
    AzureStaticCredentials.AccessKey
    | AzureStaticCredentials.SasToken
    | AzureStaticCredentials.BearerToken
)

class AzureCredentials:
    """Credentials for an azure storage backend

    This can be used to authenticate with an azure storage backend.
    """
    class Anonymous:
        """Uses anonymous credentials"""
        def __new__(cls) -> AzureCredentials.Anonymous: ...

    class FromEnv:
        """Uses credentials from environment variables"""
        def __new__(cls) -> AzureCredentials.FromEnv: ...

    class Static:
        """Uses azure credentials without expiration"""
        def __new__(
            cls, credentials: _AnyAzureStaticCredential
        ) -> AzureCredentials.Static: ...

    class Refreshable:
        """Allows for an outside authority to pass in a function that can be used to provide credentials.

        This is useful for credentials that have an expiration time, or are otherwise not known ahead of time.
        """
        def __new__(
            cls,
            pickled_function: bytes,
            current: AzureRefreshableCredential | None = None,
        ) -> AzureCredentials.Refreshable: ...

type _AnyAzureCredential = (
    AzureCredentials.Anonymous
    | AzureCredentials.FromEnv
    | AzureCredentials.Static
    | AzureCredentials.Refreshable
)

class Credentials:
    class S3:
        def __new__(cls, credentials: _AnyS3Credential) -> Credentials.S3: ...

    class Gcs:
        def __new__(cls, credentials: GcsCredentials) -> Credentials.Gcs: ...

    class Azure:
        def __new__(cls, credentials: AzureCredentials) -> Credentials.Azure: ...

    class LocalFileSystemAccess:
        """Sentinel authorizing access to a local-filesystem (``file://``) virtual
        chunk container, which requires no credentials. Surfaced as
        ``LocalFileSystemAccess``."""

        def __new__(cls) -> Credentials.LocalFileSystemAccess: ...

    class HttpAccess:
        """Sentinel authorizing access to an HTTP(S) virtual chunk container, which
        requires no credentials."""

        def __new__(cls) -> Credentials.HttpAccess: ...

type _AnyCredential = (
    Credentials.S3
    | Credentials.Gcs
    | Credentials.Azure
    | Credentials.LocalFileSystemAccess
    | Credentials.HttpAccess
)

@final
class LatencyStorage(Storage):
    """Storage wrapper that adds artificial read/write latency for testing.

    Wraps any ``Storage`` backend and injects configurable delays before
    write and read operations. Useful for reproducing timing-sensitive bugs
    or for benchmarking.

    Parameters
    ----------
    inner : Storage
        The storage backend to wrap.
    write_latency_ms : int, default 0
        Delay in milliseconds before each write operation.
    read_latency_ms : int, default 0
        Delay in milliseconds before each read operation.

    Examples
    --------
    >>> from icechunk.testing import LatencyStorage
    >>> storage = LatencyStorage(ic.in_memory_storage(), write_latency_ms=15)
    >>> repo = ic.Repository.create(storage=storage, ...)
    >>> storage.write_latency_ms = 50  # adjust at runtime
    """

    def __new__(
        cls,
        inner: Storage,
        *,
        write_latency_ms: int = 0,
        read_latency_ms: int = 0,
    ) -> LatencyStorage: ...
    @property
    def write_latency_ms(self) -> int: ...
    @write_latency_ms.setter
    def write_latency_ms(self, ms: int) -> None: ...
    @property
    def read_latency_ms(self) -> int: ...
    @read_latency_ms.setter
    def read_latency_ms(self, ms: int) -> None: ...

@final
class MeteredStorage(Storage):
    """Storage wrapper that counts the requests Icechunk makes and the bytes they move,
    by object kind and op.

    Kinds: ``repo``, ``config``, ``snapshots``, ``nodes``, ``chunk-refs``,
    ``index-base``, ``index-delta``, ``chunks``, ``manifests``, ``transactions``,
    ``recent``, ``other``. Ops: ``get``, ``head``, ``put``, ``list``, ``delete``; only
    ``get`` and ``put`` count bytes. The kind × op counters are lock-free; nothing is
    called in Python per request. Virtual chunk reads go through their containers' own
    clients and are not counted. Wrapping a filesystem storage splits a large ``repo``
    read into ranged parts, each counted as a separate get: the wrapper doesn't forward
    the filesystem backend's whole-object read of ``repo``.
    """

    def __new__(cls, inner: Storage) -> MeteredStorage:
        """
        Parameters
        ----------
        inner : Storage
            The storage backend to wrap.
        """
    def counters(self) -> dict[tuple[str, str], tuple[int, int]]:
        """Cumulative ``(kind, op) -> (requests, bytes)``, nonzero entries only."""

@final
class FilesystemStorage(Storage):
    """The `Storage` returned by `filesystem_storage`.

    It adds the operations specific to the repository format of
    `filesystem_storage`.
    """

    def convert_to_filesystem_layout(self) -> bool:
        """Convert a repository in the object store layout, as
        `local_filesystem_storage` and Icechunk before 2.4.0 write it, to the
        filesystem layout of `filesystem_storage`.

        `filesystem_storage` refuses to open such a repository until it is
        converted. The conversion backs `repo` up to `overwritten/`, builds
        `repo.d/` from it and deletes `repo`. Only the writer features and the
        ops log change; the status is kept, except that a stored offline or
        undefined status is written as `RepoAvailability.read_only`.

        This is an administrative operation: run it with nothing else using
        the repository, no writer in any process and no other administrative
        operation. Anything else is undefined behavior. If it is interrupted,
        run it again under the same condition: the rerun completes the
        conversion.

        Returns
        -------
        bool
            True if this call converted the repository, including when it
            completed an interrupted conversion. False if it was in the
            filesystem layout already.

        Raises
        ------
        StorageError
            With kind `object-not-found` if there is no repository, or kind
            `storage-other` if `repo` can't be read or decoded, or if a rerun
            finds `repo.d/` next to a `repo` it can't attribute to its earlier
            run; that message names the manual recovery.
        ReadOnlyError
            With kind `missing-writer-features` if the repository lists writer
            features this library doesn't implement.
        SessionStateError
            With kind `layout-conversion-in-progress` if a conversion to the
            object store layout was interrupted: rerun `convert_to_object_store_layout`.
        """
    async def convert_to_filesystem_layout_async(self) -> bool:
        """Convert a repository in the object store layout to the filesystem layout
        of `filesystem_storage` (async version).

        See `convert_to_filesystem_layout`.

        Returns
        -------
        bool
            True if this call converted the repository, False if it was in the
            filesystem layout already.
        """
    def convert_to_object_store_layout(self) -> bool:
        """Convert a repository in the filesystem layout of `filesystem_storage`
        back to the object store layout that `local_filesystem_storage`, other
        storage backends and Icechunk before 2.4.0 write.

        The conversion backs the current version up to `overwritten/`, writes
        it without the writer feature `filesystem-layout-v1` as `repo`, then
        deletes `repo.d/`. It creates `repo` only if it doesn't exist, never
        replacing one. Only the writer features and the ops log change; the
        status is kept, except that a stored offline or undefined status is
        written as `RepoAvailability.read_only`.

        This is an administrative operation: run it with nothing else using
        the repository, no writer in any process and no other administrative
        operation. Anything else is undefined behavior. If it is interrupted,
        run it again under the same condition: the rerun completes the
        conversion, keeping a `repo` in the object store layout that it finds.
        Until then, every write and garbage collection through
        `filesystem_storage` fails with a `SessionStateError` of kind
        `layout-conversion-in-progress` saying that a conversion to the object
        store layout is in progress and to rerun it.

        Other storage backends and Icechunk before 2.4.0 can't open a repository
        in the filesystem layout. To get a copy that they can use: set the status
        of the source to `RepoAvailability.read_only`, convert it to the object
        store layout, copy it, convert the source back with
        `convert_to_filesystem_layout` if it should stay in this layout, and
        set the statuses to `RepoAvailability.online`.

        Returns
        -------
        bool
            True if this call converted the repository, False if it was in the
            object store layout already, including when this call only cleaned up
            after an interrupted conversion.

        Raises
        ------
        StorageError
            With kind `object-not-found` if there is no repository, or kind
            `storage-other` if `repo` can't be read or decoded, if directory
            listings are stale (nothing was changed: run it again once they
            refresh), if `repo` exists next to `repo.d/`, which an interrupted
            `convert_to_filesystem_layout` leaves (nothing was changed: rerun
            `convert_to_filesystem_layout` to finish it), if something else
            wrote `repo` while this conversion ran (its change landed and
            `repo.d/` was kept: check `repo`, then rerun, which keeps `repo`),
            or if a rerun finds a `repo` that isn't a repo info in the object
            store layout (`repo.d/` was kept; that message names the manual
            recovery).
        ReadOnlyError
            With kind `missing-writer-features` if the repository lists writer
            features this library doesn't implement.
        """
    async def convert_to_object_store_layout_async(self) -> bool:
        """Convert a repository in the filesystem layout of `filesystem_storage`
        back to the object store layout (async version).

        See `convert_to_object_store_layout`.

        Returns
        -------
        bool
            True if this call converted the repository, False if it was in the
            object store layout already.
        """

@final
class StorageObjectInfo:
    """Metadata for an object in storage.

    Parameters
    ----------
    key : str
        The object key (path relative to the storage prefix).
    size_bytes : int
        Size of the object in bytes.
    created_at : datetime.datetime
        Timestamp when the object was written to storage.
    """

    @property
    def key(self) -> str: ...
    @property
    def size_bytes(self) -> int: ...
    @property
    def created_at(self) -> datetime.datetime: ...

class Storage:
    """Storage configuration for an IcechunkStore

    Currently supports memory, filesystem S3, azure blob, and google cloud storage backends.
    Use the following methods to create a Storage object with the desired backend.

    Ex:
    ```
    storage = icechunk.in_memory_storage()
    storage = icechunk.local_filesystem_storage("/path/to/root")
    storage = icechunk.s3_storage("bucket", "prefix", ...)
    storage = icechunk.gcs_storage("bucket", "prefix", ...)
    storage = icechunk.azure_storage("container", "prefix", ...)
    ```
    """

    @classmethod
    def new_s3(
        cls,
        config: S3Options,
        bucket: str,
        prefix: str | None,
        credentials: _AnyS3Credential | None = None,
        legacy_rooted_keys: bool | None = None,
        *,
        read_headers: dict[str, str] | None = None,
        write_headers: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Storage: ...
    @classmethod
    def new_s3_object_store(
        cls,
        config: S3Options,
        bucket: str,
        prefix: str | None,
        credentials: _AnyS3Credential | None = None,
        *,
        read_headers: dict[str, str] | None = None,
        write_headers: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Storage: ...
    @classmethod
    def new_tigris(
        cls,
        config: S3Options,
        bucket: str,
        prefix: str | None,
        use_weak_consistency: bool,
        credentials: _AnyS3Credential | None = None,
        legacy_rooted_keys: bool | None = None,
        *,
        read_headers: dict[str, str] | None = None,
        write_headers: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Storage: ...
    @classmethod
    def new_in_memory(cls) -> Storage: ...
    @classmethod
    def new_local_filesystem(cls, path: str) -> Storage: ...
    @classmethod
    def new_filesystem(
        cls,
        path: str,
        *,
        fsync: bool = True,
    ) -> FilesystemStorage: ...
    @classmethod
    def new_gcs(
        cls,
        bucket: str,
        prefix: str | None,
        credentials: _AnyGcsCredential | None = None,
        *,
        config: dict[str, str] | None = None,
        read_headers: dict[str, str] | None = None,
        write_headers: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Storage: ...
    @classmethod
    def new_r2(
        cls,
        config: S3Options,
        bucket: str | None = None,
        prefix: str | None = None,
        account_id: str | None = None,
        credentials: _AnyS3Credential | None = None,
        legacy_rooted_keys: bool | None = None,
        *,
        read_headers: dict[str, str] | None = None,
        write_headers: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Storage: ...
    @classmethod
    def new_hf(
        cls,
        config: S3Options,
        bucket: str,
        prefix: str | None,
        namespace: str,
        credentials: _AnyS3Credential | None = None,
        legacy_rooted_keys: bool | None = None,
        *,
        read_headers: dict[str, str] | None = None,
        write_headers: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Storage: ...
    @classmethod
    def new_azure_blob(
        cls,
        account: str,
        container: str,
        prefix: str,
        credentials: _AnyAzureCredential | None = None,
        *,
        config: dict[str, str] | None = None,
    ) -> Storage: ...
    @classmethod
    def new_http(
        cls,
        base_url: str,
        config: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Storage: ...
    @classmethod
    def new_redirect(
        cls,
        base_url: str,
    ) -> Storage: ...
    def _repr_html_(self) -> str: ...
    def default_settings(self) -> StorageSettings: ...
    def list_objects(
        self, settings: StorageSettings | None = None, prefix: str | None = None
    ) -> list[tuple[str, int]]:
        """List objects in the storage backend, optionally filtered by a key prefix.

        Deprecated: use ``list_objects_metadata`` instead, which also returns
        the ``created_at`` timestamp.

        Parameters
        ----------
        settings : StorageSettings | None
            Optional storage settings to override the defaults (retries, concurrency, etc.).
        prefix : str | None
            If provided, only objects whose keys start with this prefix are returned.
            When ``None`` or empty, all objects under the repository root are listed.

        Returns
        -------
        list[tuple[str, int]]
            A list of ``(key, size_in_bytes)`` tuples for each object found.
        """
    def list_objects_metadata(
        self, settings: StorageSettings | None = None, prefix: str | None = None
    ) -> list[StorageObjectInfo]:
        """List objects with full metadata, optionally filtered by a key prefix.

        Parameters
        ----------
        settings : StorageSettings | None
            Optional storage settings to override the defaults.
        prefix : str | None
            If provided, only objects whose keys start with this prefix are returned.

        Returns
        -------
        list[StorageObjectInfo]
            A list of :class:`StorageObjectInfo` objects.
        """

class VersionSelection(Enum):
    """Enum for selecting the which version of a conflict

    Attributes
    ----------
    Fail: int
        Fail the rebase operation
    UseOurs: int
        Use the version from the source store
    UseTheirs: int
        Use the version from the target store
    """

    Fail = 0
    UseOurs = 1
    UseTheirs = 2

@final
class Side(Enum):
    """A side of a merge.

    Attributes
    ----------
    Target: int
        The branch being merged into, or rebased onto.
    Source: int
        The branch, tag or snapshot being merged, or the session being rebased.
    """

    Target = 0
    Source = 1

@final
class BatchConflictPolicy(Enum):
    """What `Repository.merge_batch` does with a source that still has conflicts
    after the resolver.

    Attributes
    ----------
    Skip: int
        Leave the source out of the batch commit; it is reported in
        `MergeBatchResult.skipped`.
    Abort: int
        Fail the whole batch with `MergeFailedError` (kind
        `merge-batch-aborted`); the target branch is not changed.
    """

    Skip = 0
    Abort = 1

@final
class Cause(Enum):
    """Why the two sides of a merge conflict.

    Attributes
    ----------
    MetadataChangedOnBoth: int
        Both sides changed the node's metadata, with different results.
    CreatedOnBoth: int
        Both sides created a node at this path. An array deleted and created
        again counts as created, so the base can have a node at this path.
    DeletedVsChanged: int
        One side deleted the node; the other changed it or something under it.
        Reported once, at the topmost deleted node. An array deleted and created
        again at the same path counts as deleted, so all three sides can have a
        node at this path.
    MetadataVsChunks: int
        One side changed the array's metadata; the other wrote chunks to it.
    SameChunks: int
        Both sides wrote the same chunk.
    MovedVsChanged: int
        One side moved the node; the other changed or deleted it, or changed
        something under it. The conflict's `side` is the side that moved it.
        Always fails the merge: a resolver is never asked about it.
    MovedOnBoth: int
        Both sides moved the node, to different paths. Always fails the merge:
        a resolver is never asked about it.
    """

    MetadataChangedOnBoth = 0
    CreatedOnBoth = 1
    DeletedVsChanged = 2
    MetadataVsChunks = 3
    SameChunks = 4
    MovedVsChanged = 5
    MovedOnBoth = 6

@final
class NodeResolution(Enum):
    """A merge conflict resolver's answer about a conflicting node.

    Attributes
    ----------
    TakeTarget: int
        The node exactly as on the target: its metadata and all its chunks.
    TakeSource: int
        The node exactly as on the source.
    Inspect: int
        Decide in more detail: the resolver is asked about the node's metadata
        and about its conflicting chunks, separately. A conflict whose metadata
        can't be decided apart from its chunks stays unresolved (see
        `MergeConflictResolver.resolve_metadata`).
    Fail: int
        Leave the conflict unresolved.
    """

    TakeTarget = 0
    TakeSource = 1
    Inspect = 2
    Fail = 3

@final
class ChunksResolution(Enum):
    """A merge conflict resolver's answer about the conflicting chunks of an array.

    Attributes
    ----------
    TakeTarget: int
        The target's version of every conflicting chunk of the array. Chunks
        without a conflict are not affected.
    TakeSource: int
        The source's version of every conflicting chunk of the array.
    PerChunk: int
        Decide chunk by chunk: the resolver is asked once for each conflicting
        chunk of the array.
    Fail: int
        Leave the conflict unresolved.
    """

    TakeTarget = 0
    TakeSource = 1
    PerChunk = 2
    Fail = 3

@final
class ChunkResolution(Enum):
    """A merge conflict resolver's answer about one conflicting chunk.

    Attributes
    ----------
    TakeTarget: int
        The target's version of the chunk.
    TakeSource: int
        The source's version of the chunk.
    Fail: int
        Leave the conflict unresolved.
    """

    TakeTarget = 0
    TakeSource = 1
    Fail = 2

@final
class MetadataResolution:
    """A merge conflict resolver's answer about a node's metadata.

    `TakeTarget`, `TakeSource` and `Fail` are values; `replace` builds a
    replacement.
    """

    TakeTarget: MetadataResolution
    """The target's metadata."""
    TakeSource: MetadataResolution
    """The source's metadata."""
    Fail: MetadataResolution
    """Leave the conflict unresolved."""

    @staticmethod
    def replace(zarr_json: dict[str, Any]) -> MetadataResolution:
        """New metadata for the node; a shallow copy of `zarr_json` is kept.

        Parameters
        ----------
        zarr_json: dict[str, Any]
            The node's `zarr.json` document.
        """

    @property
    def document(self) -> dict[str, Any] | None:
        """The replacement `zarr.json` document, None for the other answers."""

class ConflictSolver:
    """An abstract conflict solver that can be used to detect or resolve conflicts between two stores

    This should never be used directly, but should be subclassed to provide specific conflict resolution behavior
    """

class BasicConflictSolver(ConflictSolver):
    """A basic conflict solver that allows for simple configuration of resolution behavior

    This conflict solver allows for simple configuration of resolution behavior for conflicts that may occur during a rebase operation.
    It will attempt to resolve a limited set of conflicts based on the configuration options provided.

    - When a chunk conflict is encountered, the behavior is determined by the `on_chunk_conflict` option
    - When an array is deleted that has been updated, `fail_on_delete_of_updated_array` will determine whether to fail the rebase operation
    - When a group is deleted that has been updated, `fail_on_delete_of_updated_group` will determine whether to fail the rebase operation
    """

    def __new__(
        cls,
        *,
        on_chunk_conflict: VersionSelection = VersionSelection.UseOurs,
        fail_on_delete_of_updated_array: bool = False,
        fail_on_delete_of_updated_group: bool = False,
    ) -> Self:
        """Create a BasicConflictSolver object with the given configuration options

        Parameters
        ----------
        on_chunk_conflict: VersionSelection
            The behavior to use when a chunk conflict is encountered, by default VersionSelection.use_theirs()
        fail_on_delete_of_updated_array: bool
            Whether to fail when a chunk is deleted that has been updated, by default False
        fail_on_delete_of_updated_group: bool
            Whether to fail when a group is deleted that has been updated, by default False
        """

class ConflictDetector(ConflictSolver):
    """A conflict solver that can be used to detect conflicts between two stores, but does not resolve them

    Where the `BasicConflictSolver` will attempt to resolve conflicts, the `ConflictDetector` will only detect them. This means
    that during a rebase operation the `ConflictDetector` will raise a `RebaseFailed` error if any conflicts are detected, and
    allow the rebase operation to be retried with a different conflict resolution strategy. Otherwise, if no conflicts are detected
    the rebase operation will succeed.
    """

    def __new__(cls) -> Self: ...

class IcechunkError(Exception):
    """Base class for all Icechunk errors"""

    def __new__(cls, message: str, kind: str | None = None) -> Self: ...
    @property
    def message(self) -> str: ...
    @property
    def kind(self) -> str:
        """Stable machine-readable error code, see `icechunk.ErrorKind`"""

class ConflictError(IcechunkError):
    """An error that occurs when a conflict is detected"""

    def __new__(
        cls,
        expected_parent: str | None = None,
        actual_parent: str | None = None,
        message: str | None = None,
        kind: str | None = None,
    ) -> Self:
        """
        Create a new ConflictError.

        Parameters
        ----------
        expected_parent: str | None
            The expected parent snapshot ID.
        actual_parent: str | None
            The actual parent snapshot ID of the branch.
        message: str | None
            Error message; a default is synthesized from the parents.
        kind: str | None
            Machine-readable error code, see `icechunk.ErrorKind`.
        """

    @property
    def expected_parent(self) -> str:
        """The expected parent snapshot ID.

        This is the snapshot ID that the session was based on when the
        commit operation was called.
        """
    @property
    def actual_parent(self) -> str:
        """
        The actual parent snapshot ID of the branch that the session attempted to commit to.

        When the session is based on a branch, this is the snapshot ID of the branch tip. If this
        error is raised, it means the branch was modified and committed by another session after
        the session was created.
        """

__version__: str

class ConflictType(Enum):
    """Type of conflict detected"""

    NewNodeConflictsWithExistingNode = (1,)
    """A new node conflicts with an existing node"""

    NewNodeInInvalidGroup = (2,)
    """A new node is in an invalid group"""

    ZarrMetadataDoubleUpdate = (3,)
    """A zarr metadata update conflicts with an existing zarr metadata update"""

    ZarrMetadataUpdateOfDeletedArray = (4,)
    """A zarr metadata update is attempted on a deleted array"""

    ZarrMetadataUpdateOfDeletedGroup = (5,)
    """A zarr metadata update is attempted on a deleted group"""

    ChunkDoubleUpdate = (6,)
    """A chunk update conflicts with an existing chunk update"""

    ChunksUpdatedInDeletedArray = (7,)
    """Chunks are updated in a deleted array"""

    ChunksUpdatedInUpdatedArray = (8,)
    """Chunks are updated in an updated array"""

    DeleteOfUpdatedArray = (9,)
    """A delete is attempted on an updated array"""

    DeleteOfUpdatedGroup = (10,)
    """A delete is attempted on an updated group"""

    MoveOperationCannotBeRebased = (11,)
    """Move operation cannot be rebased"""

class Conflict:
    """A conflict detected between snapshots"""

    def __new__(
        cls,
        conflict_type: ConflictType,
        path: str,
        conflicted_chunks: list[list[int]] | None = None,
    ) -> Self:
        """
        Create a new Conflict.

        Parameters
        ----------
        conflict_type: ConflictType
            The type of conflict.
        path: str
            The path of the node that caused the conflict.
        conflicted_chunks: list[list[int]] | None
            If the conflict is a chunk conflict, the list of chunk indices in conflict.
        """

    @property
    def conflict_type(self) -> ConflictType:
        """The type of conflict detected

        Returns:
            ConflictType: The type of conflict detected
        """

    @property
    def path(self) -> str:
        """The path of the node that caused the conflict

        Returns:
            str: The path of the node that caused the conflict
        """

    @property
    def conflicted_chunks(self) -> list[list[int]] | None:
        """If the conflict is a chunk conflict, this will return the list of chunk indices that are in conflict

        Returns:
            list[list[int]] | None: The list of chunk indices that are in conflict
        """

class RebaseFailedError(ConflictError):
    """An error that occurs when a rebase operation fails"""

    def __new__(
        cls,
        snapshot: str,
        conflicts: list[Conflict] | list[UnresolvedMergeConflict],
        message: str | None = None,
    ) -> Self:
        """
        Create a new RebaseFailedError.

        Parameters
        ----------
        snapshot: str
            The snapshot ID that the session was rebased to.
        conflicts: list[Conflict] | list[UnresolvedMergeConflict]
            The conflicts that occurred during the rebase operation.
        message: str | None
            Error message; a default is synthesized from the snapshot and the
            number of conflicts.
        """

    @property
    def snapshot(self) -> str:
        """The snapshot ID that the session was rebased to"""

    # FIXME(ic3): API break: UnresolvedMergeConflict instead of Conflict in IC3
    @property
    def conflicts(self) -> list[Conflict] | list[UnresolvedMergeConflict]:
        """The conflicts that occurred during the rebase operation

        Returns:
            list[Conflict] | list[UnresolvedMergeConflict]: The conflicts that
            occurred during the rebase operation: `Conflict` in Icechunk 2
            repositories, `UnresolvedMergeConflict` in Icechunk 3
        """

@final
class MergeFailedError(IcechunkError):
    """A branch merge left conflicts unresolved; the target branch was not changed."""

    def __new__(
        cls,
        source_snapshot: str,
        target_snapshot: str,
        conflicts: list[UnresolvedMergeConflict],
        message: str | None = None,
        kind: str | None = None,
    ) -> Self:
        """
        Create a new MergeFailedError.

        Parameters
        ----------
        source_snapshot: str
            The snapshot being merged.
        target_snapshot: str
            The tip of the target branch the merge started from.
        conflicts: list[UnresolvedMergeConflict]
            The conflicts left unresolved.
        message: str | None
            Error message; a default is synthesized from the conflicts.
        kind: str | None
            Error code; defaults to `merge-conflicts-unresolved`.
        """

    @property
    def source_snapshot(self) -> str:
        """The snapshot being merged."""

    @property
    def target_snapshot(self) -> str:
        """The tip of the target branch the merge started from."""

    @property
    def conflicts(self) -> list[UnresolvedMergeConflict]:
        """The conflicts left unresolved."""

def initialize_logs() -> None:
    """
    Initialize the logging system for the library.

    Reads the value of the environment variable ICECHUNK_LOG to obtain the filters.
    This is autamtically called on `import icechunk`.

    Logs are written to stderr by default. Set ICECHUNK_LOG_TO_STDOUT (to any value)
    before importing icechunk to write them to stdout instead.

    To send logs to the Python `logging` module instead, set ICECHUNK_LOG_DESTINATION
    to "python" before you import icechunk. See `set_logs_destination`.
    """

def set_logs_filter(log_filter_directive: str | None) -> None:
    """
    Set filters and log levels for the different modules.

    The filter applies to the active destination. See `set_logs_destination`.

    Examples:
      - set_logs_filter("trace")  # trace level for all modules
      - set_logs_filter("error")  # error level for all modules
      - set_logs_filter("icechunk=debug,info")  # debug level for icechunk, info for everything else

    Full spec for the log_filter_directive syntax is documented in
    https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html#directives

    Parameters
    ----------
    log_filter_directive: str | None
        The comma separated list of directives for modules and log levels.
        If None, the directive will be read from the environment variable
        ICECHUNK_LOG
    """

def set_logs_destination(destination: Literal["console", "python"]) -> None:
    """
    Choose where Icechunk sends its logs. The default is "console".

    With "console", Icechunk writes logs to stderr, or to stdout if
    ICECHUNK_LOG_TO_STDOUT is set. With "python", each log event becomes a
    `logging.LogRecord` on the logger that matches its Rust module, for example
    `icechunk.repository.builder`. Configure handlers and levels with the standard
    `logging` API. The Rust `trace` level maps to level 5, with the name "TRACE".

    Logs go to one destination only. `set_logs_filter` controls which events go there.
    To set the destination at import, set ICECHUNK_LOG_DESTINATION.

    For "python", a background thread delivers the records. Thus a record can arrive
    after the call that made it returns. If the handlers are too slow, up to 10,000
    records wait in a queue. Set ICECHUNK_PYTHON_LOG_QUEUE_SIZE before the first log
    event to change this size. Icechunk drops the records that do not fit. Later, it logs a
    warning with the count on the `icechunk` logger. At interpreter exit, Icechunk
    waits at most 2 seconds for the queued records. A child process from `os.fork`
    does not send logs to Python.

    Parameters
    ----------
    destination: "console" | "python"
        Where the logs go.
    """

def _flush_python_logs(timeout: float | None = None) -> None:
    """
    Wait until all log records sent so far reach the Python `logging` module.

    If you give a `timeout`, it stops after that many seconds. Ctrl+C stops the wait.
    """

def shutdown_telemetry() -> None:
    """
    Flush and shut down OpenTelemetry trace export.

    Experimental: OpenTelemetry export and its configuration may change in future
    releases.

    Registered with `atexit` on `import icechunk`, so the final batch of spans is
    exported before the interpreter exits. Idempotent, and a no-op unless the
    library was built with the `otel` feature and an OTLP endpoint was configured.

    Trace export is opt-in and off by default. It is configured at `import icechunk`
    through these environment variables (each Icechunk-specific variable falls back
    to the standard OpenTelemetry one):

    - ICECHUNK_OTLP_ENDPOINT (else OTEL_EXPORTER_OTLP_ENDPOINT): OTLP/gRPC endpoint of
      the collector. Setting it enables export; with neither set, nothing is exported.
    - ICECHUNK_OTEL_SERVICE_NAME (else OTEL_SERVICE_NAME): the `service.name` reported
      to the collector. Defaults to "icechunk".
    - ICECHUNK_OTEL_FILTER: which spans are exported, in `tracing-subscriber` filter
      syntax. Defaults to "icechunk=info".
    """

def spec_version() -> SpecVersion:
    """
    The version of the Icechunk specification that the library is compatible with.

    Returns:
        int: The version of the Icechunk specification that the library is compatible with
    """

def user_agent() -> str:
    """
    The user-agent string sent with icechunk storage requests.

    Returns:
        str: The user-agent string (e.g., "icechunk-rust-2.0.0-alpha.3")
    """

def _all_error_kinds() -> list[str]:
    """All `kind` codes raised exceptions can carry; mirrored by `icechunk.ErrorKind`."""

def _upgrade_icechunk_repository(
    repo: PyRepository | Storage,
    *,
    dry_run: bool = True,
    switch: bool = True,
    check: str = "tips",
    discard_converted: bool = False,
    no_other_writers: bool = False,
    progress: Callable[[UpgradeProgress], None] | None = None,
    log_file: str | os.PathLike[str] | None = None,
    config: RepositoryConfig | None = None,
    delete_unused_v1_files: bool = True,
    prefetch_concurrency: int | None = None,
    read_ahead_bytes: int | None = None,
    concurrency: int | None = None,
) -> PyRepository:
    """
    Upgrade a repository to the next version of the Icechunk format: 1 → 2 or
    2 → 3, by its spec version. See `icechunk.upgrade_icechunk_repository`.

    Given a storage, finishes a 2 → 3 switch that stopped half way, or does the
    whole upgrade of the Icechunk 2 repository in it.
    """

def _delete_icechunk_2_files(
    repo: PyRepository,
    *,
    dry_run: bool = True,
    progress: Callable[[CleanupProgress], None] | None = None,
    log_file: str | os.PathLike[str] | None = None,
) -> CleanupReport:
    """
    Delete the Icechunk 2 files of a repository upgraded to Icechunk 3.
    See `icechunk.delete_icechunk_2_files`.
    """

class ChunkStorageStats:
    """Statistics about chunk storage across different chunk types."""

    @property
    def native_bytes(self) -> int:
        """Total bytes stored in native chunks (stored in icechunk's chunk storage)"""

    @property
    def virtual_bytes(self) -> int:
        """Total bytes stored in virtual chunks (references to external data)"""

    @property
    def inlined_bytes(self) -> int:
        """Total bytes stored in inline chunks (stored directly in manifests)"""

    def non_virtual_bytes(self) -> int:
        """
        Total bytes excluding virtual chunks.

        This represents the approximate size of all objects stored in the
        icechunk repository itself (native chunks plus inline chunks).
        Virtual chunks are not included since they reference external data.

        Returns:
            int: The sum of native_bytes and inlined_bytes
        """

    def total_bytes(self) -> int:
        """
        Total bytes across all chunk types.

        Returns the sum of native_bytes, virtual_bytes, and inlined_bytes.
        This represents the total size of all data referenced by the repository,
        including both data stored in icechunk and external virtual references.

        Returns:
            int: The sum of all chunk storage bytes
        """

    def _repr_html_(self) -> str: ...
    def __add__(self, other: ChunkStorageStats, /) -> ChunkStorageStats: ...
