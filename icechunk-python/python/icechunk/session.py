import json
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from typing import Any, Literal, cast, overload

from icechunk._icechunk_python import ChunkType, IndexTable, PySession, SessionMode
from icechunk.config import RepositoryConfig
from icechunk.conflicts import ConflictSolver
from icechunk.query import (
    IndexDefinition,
    Query,
    ValueType,
    definition_from_json,
    definition_json,
    query_value,
    to_wire,
)
from icechunk.snapshots import Diff
from icechunk.store import IcechunkStore

__all__ = [
    "ForkSession",
    "Session",
    "SessionMode",
]


def query_output(
    output: str, res: int | list[str] | list[tuple[str, bytes]]
) -> list[str] | int | list[tuple[str, dict[str, Any]]]:
    if output == "records":
        records = cast(list[tuple[str, bytes]], res)
        return [(path, json.loads(doc)) for path, doc in records]
    return cast(int | list[str], res)


class Session:
    """A session object that allows for reading and writing data from an Icechunk repository."""

    _session: PySession

    def __init__(self, session: PySession):
        self._session = session

    def __repr__(self) -> str:
        return repr(self._session)

    def __str__(self) -> str:
        return str(self._session)

    def _repr_html_(self) -> str:
        return self._session._repr_html_()

    def __eq__(self, value: object) -> bool:
        if not isinstance(value, Session):
            return False
        return self._session == value._session

    def __getstate__(self) -> object:
        if not self.read_only:
            raise ValueError(
                "You must opt-in to pickle writable sessions in a distributed context "
                "using Session.fork(). "
                "See https://icechunk.io/en/stable/parallel/#distributed-writes for more. "
                "If you are using xarray's `Dataset.to_zarr` method to write dask arrays, "
                "please use `icechunk.xarray.to_icechunk` instead. "
                "If you are using dask & distributed or multi-processing to read/write from the same repository, "
                "then pass a readonly session created using Repository.readonly_session for the read step. "
                "Alternatively, make sure to pass the ForkSession created by Session.fork() for the read step. "
            )
        state = {
            "_session": self._session.as_bytes(),
        }
        return state

    def __setstate__(self, state: object) -> None:
        if not isinstance(state, dict):
            raise ValueError("Invalid state")  # noqa: TRY004
        self._session = PySession.from_bytes(state["_session"])

    @property
    def read_only(self) -> bool:
        """
        Whether the session is read-only.

        Returns
        -------
        bool
            True if the session is read-only, False otherwise.
        """
        return self._session.read_only

    @property
    def mode(self) -> SessionMode:
        """
        The mode of this session.

        Returns
        -------
        SessionMode
            The session mode - one of READONLY, WRITABLE, or REARRANGE.
        """
        return self._session.mode

    @property
    def snapshot_id(self) -> str:
        """
        The base snapshot ID of the session.

        Returns
        -------
        str
            The base snapshot ID of the session.
        """
        return self._session.snapshot_id

    @property
    def branch(self) -> str | None:
        """
        The branch that the session is based on. This is only set if the session is writable.

        Returns
        -------
        str or None
            The branch that the session is based on if the session is writable, None otherwise.
        """
        return self._session.branch

    @property
    def has_uncommitted_changes(self) -> bool:
        """
        Whether the session has uncommitted changes. This is only possibly true if the session is writable.

        Returns
        -------
        bool
            True if the session has uncommitted changes, False otherwise.
        """
        return self._session.has_uncommitted_changes

    def status(self) -> Diff:
        """
        Compute an overview of the current session changes

        Returns
        -------
        Diff
            The operations executed in the current session but still not committed.
        """
        return self._session.status()

    def discard_changes(self) -> None:
        """
        When the session is writable, discard any uncommitted changes.
        """
        self._session.discard_changes()

    @property
    def store(self) -> IcechunkStore:
        """
        Get a zarr Store object for reading and writing data from the repository using zarr python.

        Returns
        -------
        IcechunkStore
            A zarr Store object for reading and writing data from the repository.
        """
        return IcechunkStore(self._session.store)

    @property
    def config(self) -> RepositoryConfig:
        """
        Get the repository configuration.

        Notice that changes to the returned object won't be impacted. To change configuration values
        use `Repository.reopen`.

        Returns
        -------
        RepositoryConfig
            The config for the repository that owns this session.
        """
        return self._session.config

    def move(self, from_path: str, to_path: str) -> None:
        """Move or rename a node (array or group) in the hierarchy.

        This is a metadata-only operation—no data is copied. Requires a rearrange session:

            session = repo.rearrange_session("main")
            session.move("/data/raw", "/data/v1")

        Parameters
        ----------
        from_path : str
            The current path of the node (e.g., "/data/raw").
        to_path : str
            The new path for the node (e.g., "/data/v1").
        """
        return self._session.move_node(from_path, to_path)

    async def move_async(self, from_path: str, to_path: str) -> None:
        """Async version of :meth:`move`."""
        return await self._session.move_node_async(from_path, to_path)

    def get_node_id(self, path: str) -> str:
        """
        Return the node ID for the array or group at the given path.

        Each node is assigned an opaque ID when it is created. This ID is
        stable across moves and renames — a node keeps the same ID for its
        entire lifetime. See the `icechunk spec <https://icechunk.io/en/stable/spec/>`_
        for details on node identity.

        Parameters
        ----------
        path : str
            Absolute path to the node (e.g., "/data/temperature").

        Returns
        -------
        str
            The node ID as an opaque string.

        Raises
        ------
        IcechunkError
            If no node exists at the given path.
        """
        return self._session.get_node_id(path)

    async def get_node_id_async(self, path: str) -> str:
        """
        Return the node ID for the array or group at the given path.

        Each node is assigned an opaque ID when it is created. This ID is
        stable across moves and renames — a node keeps the same ID for its
        entire lifetime. See the `icechunk spec <https://icechunk.io/en/stable/spec/>`_
        for details on node identity.

        Parameters
        ----------
        path : str
            Absolute path to the node (e.g., "/data/temperature").

        Returns
        -------
        str
            The node ID as an opaque string.

        Raises
        ------
        IcechunkError
            If no node exists at the given path.
        """
        return await self._session.get_node_id_async(path)

    def all_virtual_chunk_locations(self) -> list[str]:
        """
        Return the location URLs of all virtual chunks.

        Returns
        -------
        list of str
            The location URLs of all virtual chunks.
        """
        return self._session.all_virtual_chunk_locations()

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

        Notes
        -----
        Only arrays with regular chunk grids can be reindexed. Chunks on other
        grids (e.g. rectilinear) have position-dependent sizes, so moving them
        would corrupt the array.
        """
        return self._session.reindex_array(array_path, forward, backward)

    def shift_array(
        self,
        array_path: str,
        chunk_offset: Iterable[int],
    ) -> None:
        """Shift all chunks in an array by the given chunk offset.

        Out-of-bounds chunks are discarded. To preserve them, resize the array first
        to make room. Vacated source positions are cleared (reset to fill value).

        Parameters
        ----------
        array_path : str
            The path to the array to shift.
        chunk_offset : Iterable[int]
            The number of chunks to shift by in each dimension. Positive values
            shift right/down, negative values shift left/up.

        Notes
        -----
        To shift right while preserving all data, first resize the array using zarr's
        array.resize(), then shift.

        Only arrays with regular chunk grids can be shifted. Chunks on other
        grids (e.g. rectilinear) have position-dependent sizes, so moving them
        would corrupt the array.
        """
        self._session.shift_array(array_path, list(chunk_offset))

    async def all_virtual_chunk_locations_async(self) -> list[str]:
        """
        Return the location URLs of all virtual chunks (async version).

        Returns
        -------
        list of str
            The location URLs of all virtual chunks.
        """
        return await self._session.all_virtual_chunk_locations_async()

    async def chunk_coordinates(
        self, array_path: str, batch_size: int = 1000
    ) -> AsyncIterator[tuple[int, ...]]:
        """
        Return an async iterator to all initialized chunks for the array at array_path

        Returns
        -------
        an async iterator to chunk coordinates as tuples
        """
        # We do unbatching here to improve speed. Switching to rust to get
        # a batch is much faster than switching for every element
        async for batch in self._session.chunk_coordinates(array_path, batch_size):
            for coord in batch:
                yield tuple(coord)

    def chunk_type(
        self,
        array_path: str,
        chunk_coordinates: Sequence[int],
    ) -> ChunkType:
        """
        Return the chunk type for the specified coordinates

        Parameters
        ----------
        array_path : str
            The path to the array inside the Zarr store. Example: "/groupA/groupB/outputs/my-array".
        chunk_coordinates: Sequence[int]
            A sequence of integers (list or tuple) used to locate the chunk. Example: [0, 1, 5].

        Returns
        -------
        ChunkType
            One of the supported chunk types.
        """
        return self._session.chunk_type(array_path, chunk_coordinates)

    async def chunk_type_async(
        self,
        array_path: str,
        chunk_coordinates: Sequence[int],
    ) -> ChunkType:
        """
        Return the chunk type for the specified coordinates

        Parameters
        ----------
        array_path : str
            The path to the array inside the Zarr store. Example: "/groupA/groupB/outputs/my-array".
        chunk_coordinates: Sequence[int]
            A sequence of integers (list or tuple) used to locate the chunk. Example: [0, 1, 5].

        Returns
        -------
        ChunkType
            One of the supported chunk types.
        """
        return await self._session.chunk_type_async(array_path, chunk_coordinates)

    def merge(self, *others: "ForkSession") -> None:
        """
        Merge the changes for this session with the changes from another session.

        Parameters
        ----------
        others : ForkSession
            The forked sessions to merge changes from.
        """
        for other in others:
            self._session.merge(other._session)

    async def merge_async(self, *others: "ForkSession") -> None:
        """
        Merge the changes for this session with the changes from another session (async version).

        Parameters
        ----------
        others : ForkSession
            The forked sessions to merge changes from.
        """
        for other in others:
            await self._session.merge_async(other._session)

    def commit(
        self,
        message: str,
        metadata: dict[str, Any] | None = None,
        *,
        rebase_with: ConflictSolver | None = None,
        rebase_tries: int = 1_000,
        allow_empty: bool = False,
    ) -> str:
        """
        Commit the changes in the session to the repository.

        When successful, the writable session is completed and the session is now read-only and based on the new commit. The snapshot ID of the new commit is returned.

        If the session is out of date, this will raise a ConflictError exception depicting the conflict that occurred. The session will need to be rebased before committing.

        Parameters
        ----------
        message : str
            The message to write with the commit.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.
        rebase_with : ConflictSolver | None, optional
            If other session committed while the current session was writing, use Session.rebase with this solver.
        rebase_tries : int, optional
            If other session committed while the current session was writing, use Session.rebase up to this many times in a loop.
        allow_empty : bool, optional
            If True, allow creating a commit even if there are no changes. Default is False.

        Returns
        -------
        str
            The snapshot ID of the new commit.

        Raises
        ------
        icechunk.ConflictError
            If the session is out of date and a conflict occurs.
        icechunk.CommitDurableButRepositoryForkedError
            If the commit landed but the repository is forked. The commit is
            durable and must not be retried; the error carries its snapshot ID.
        icechunk.SessionStateError
            With kind `no-changes-to-commit` if there are no changes to commit
            and allow_empty is False.
        """
        return self._session.commit(
            message,
            metadata,
            rebase_with=rebase_with,
            rebase_tries=rebase_tries,
            allow_empty=allow_empty,
        )

    async def commit_async(
        self,
        message: str,
        metadata: dict[str, Any] | None = None,
        *,
        rebase_with: ConflictSolver | None = None,
        rebase_tries: int = 1_000,
        allow_empty: bool = False,
    ) -> str:
        """
        Commit the changes in the session to the repository (async version).

        When successful, the writable session is completed and the session is now read-only and based on the new commit. The snapshot ID of the new commit is returned.

        If the session is out of date, this will raise a ConflictError exception depicting the conflict that occurred. The session will need to be rebased before committing.

        Parameters
        ----------
        message : str
            The message to write with the commit.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.
        rebase_with : ConflictSolver | None, optional
            If other session committed while the current session was writing, use Session.rebase with this solver.
        rebase_tries : int, optional
            If other session committed while the current session was writing, use Session.rebase up to this many times in a loop.
        allow_empty : bool, optional
            If True, allow creating a commit even if there are no changes. Default is False.

        Returns
        -------
        str
            The snapshot ID of the new commit.

        Raises
        ------
        icechunk.ConflictError
            If the session is out of date and a conflict occurs.
        icechunk.CommitDurableButRepositoryForkedError
            If the commit landed but the repository is forked. The commit is
            durable and must not be retried; the error carries its snapshot ID.
        icechunk.SessionStateError
            With kind `no-changes-to-commit` if there are no changes to commit
            and allow_empty is False.
        """
        return await self._session.commit_async(
            message,
            metadata,
            rebase_with=rebase_with,
            rebase_tries=rebase_tries,
            allow_empty=allow_empty,
        )

    def amend(
        self,
        message: str,
        *,
        metadata: dict[str, Any] | None = None,
        allow_empty: bool = False,
    ) -> str:
        """
        Commit the changes in the session to the repository, by amending/overwriting the previous commit.

        When successful, the writable session is completed and the session is now read-only and based on the new commit. The snapshot ID of the new commit is returned.

        If the session is out of date, this will raise a ConflictError exception depicting the conflict that occurred. The session will need to be rebased before committing.

        This operation doesn't create a new commit in the repo ancestry. It replaces the previous commit.

        The first commit to the repo cannot be amended.

        Parameters
        ----------
        message : str
            The message to write with the commit.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.
        allow_empty : bool, optional
            If True, allow amending even if no data changes have been made to the session.
            This is useful when you only want to update the commit message. Default is False.

        Returns
        -------
        str
            The snapshot ID of the new commit.

        Raises
        ------
        icechunk.ConflictError
            If the session is out of date and a conflict occurs.
        icechunk.CommitDurableButRepositoryForkedError
            If the commit landed but the repository is forked. The commit is
            durable and must not be retried; the error carries its snapshot ID.
        """
        return self._session.amend(message, metadata, allow_empty=allow_empty)

    async def amend_async(
        self,
        message: str,
        *,
        metadata: dict[str, Any] | None = None,
        allow_empty: bool = False,
    ) -> str:
        """
        Commit the changes in the session to the repository, by amending/overwriting the previous commit.

        When successful, the writable session is completed and the session is now read-only and based on the new commit. The snapshot ID of the new commit is returned.

        If the session is out of date, this will raise a ConflictError exception depicting the conflict that occurred. The session will need to be rebased before committing.

        This operation doesn't create a new commit in the repo ancestry. It replaces the previous commit.

        The first commit to the repo cannot be amended.

        Parameters
        ----------
        message : str
            The message to write with the commit.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.
        allow_empty : bool, optional
            If True, allow amending even if no data changes have been made to the session.
            This is useful when you only want to update the commit message. Default is False.

        Returns
        -------
        str
            The snapshot ID of the new commit.

        Raises
        ------
        icechunk.ConflictError
            If the session is out of date and a conflict occurs.
        icechunk.CommitDurableButRepositoryForkedError
            If the commit landed but the repository is forked. The commit is
            durable and must not be retried; the error carries its snapshot ID.
        """
        return await self._session.amend_async(message, metadata, allow_empty=allow_empty)

    def flush(
        self,
        message: str,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        """
        Save the changes in the session to a new snapshot without modifying the current branch.

        When successful, the writable session is completed and the session is now read-only and based on the new snapshot. The ID of the new snapshot is returned.

        Parameters
        ----------
        message : str
            The message to write with the commit.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.

        Returns
        -------
        str
            The ID of the new snapshot.

        Raises
        ------
        icechunk.CommitDurableButRepositoryForkedError
            If the flush landed but the repository is forked. The snapshot is
            durable and must not be retried; the error carries its snapshot ID.
        """
        return self._session.flush(message, metadata)

    async def flush_async(
        self,
        message: str,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        """
        Save the changes in the session to a new snapshot without modifying the current branch.

        When successful, the writable session is completed and the session is now read-only and based on the new snapshot. The ID of the new snapshot is returned.

        Parameters
        ----------
        message : str
            The message to write with the commit.
        metadata : dict[str, Any] | None, optional
            Additional metadata to store with the commit snapshot.

        Returns
        -------
        str
            The ID of the new snapshot.

        Raises
        ------
        icechunk.CommitDurableButRepositoryForkedError
            If the flush landed but the repository is forked. The snapshot is
            durable and must not be retried; the error carries its snapshot ID.
        """
        return await self._session.flush_async(message, metadata)

    def rebase(self, solver: ConflictSolver) -> None:
        """
        Rebase the session to the latest ancestry of the branch.

        This method will iteratively crawl the ancestry of the branch and apply the changes from the branch to the session. If a conflict is detected, the conflict solver will be used to optionally resolve the conflict. When complete, the session will be based on the latest commit of the branch and the session will be ready to attempt another commit.

        When a conflict is detected and a resolution is not possible with the provided solver, a RebaseFailed exception will be raised. This exception will contain the snapshot ID that the rebase failed on and a list of conflicts that occurred.

        Parameters
        ----------
        solver : ConflictSolver
            The conflict solver to use when a conflict is detected.

        Raises
        ------
        RebaseFailedError
            When a conflict is detected and the solver fails to resolve it.
        """
        self._session.rebase(solver)

    async def rebase_async(self, solver: ConflictSolver) -> None:
        """
        Rebase the session to the latest ancestry of the branch (async version).

        This method will iteratively crawl the ancestry of the branch and apply the changes from the branch to the session. If a conflict is detected, the conflict solver will be used to optionally resolve the conflict. When complete, the session will be based on the latest commit of the branch and the session will be ready to attempt another commit.

        When a conflict is detected and a resolution is not possible with the provided solver, a RebaseFailed exception will be raised. This exception will contain the snapshot ID that the rebase failed on and a list of conflicts that occurred.

        Parameters
        ----------
        solver : ConflictSolver
            The conflict solver to use when a conflict is detected.

        Raises
        ------
        RebaseFailedError
            When a conflict is detected and the solver fails to resolve it.
        """
        await self._session.rebase_async(solver)

    def create_index(
        self,
        name: str,
        value_type: ValueType,
        selector: str | dict[str, str],
        *,
        where: dict[str, Any] | None = None,
        transforms: list[dict[str, Any]] | None = None,
        strict: bool = False,
    ) -> None:
        """
        Create an index (spec version 3 repositories only), built by the next commit.

        Parameters
        ----------
        name : str
            The index name, unique in the repository.
        value_type : "int64" | "float64" | "timestamp" | "bool" | "string"
            The type of the indexed values.
        selector : str | dict
            An attribute JSON Pointer such as ``"/proj/epsg"``, or ``{"meta": "dtype"}``,
            ``{"meta": "shape"}``, ``{"meta": "dimension_names"}`` for array metadata.
        where : dict, optional
            A predicate selecting the indexed nodes, for example
            ``{"and": [{"node_type": "group"}, {"path_glob": "/*/*"}]}``.
        transforms : list[dict], optional
            Value transforms, for example ``[{"round": "floor"}]`` or
            ``[{"parse_timestamp": "%Y%jT%H%M%S"}, {"assume_tz": "UTC"}]``.
        strict : bool
            Fail the commit on values that don't convert, instead of skipping them.
        """
        definition = definition_json(
            name, value_type, selector, where, transforms, strict
        )
        self._session.create_index(json.dumps(definition))

    async def create_index_async(
        self,
        name: str,
        value_type: ValueType,
        selector: str | dict[str, str],
        *,
        where: dict[str, Any] | None = None,
        transforms: list[dict[str, Any]] | None = None,
        strict: bool = False,
    ) -> None:
        """Create an index (async version of `create_index`)."""
        definition = definition_json(
            name, value_type, selector, where, transforms, strict
        )
        await self._session.create_index_async(json.dumps(definition))

    def drop_index(self, name: str) -> None:
        """Drop an index (spec version 3 repositories only) at the next commit."""
        self._session.drop_index(name)

    async def drop_index_async(self, name: str) -> None:
        """Drop an index (async version of `drop_index`)."""
        await self._session.drop_index_async(name)

    def rename_index(self, old: str, new: str) -> None:
        """Rename an index (spec version 3 repositories only) at the next commit."""
        self._session.rename_index(old, new)

    async def rename_index_async(self, old: str, new: str) -> None:
        """Rename an index (async version of `rename_index`)."""
        await self._session.rename_index_async(old, new)

    def list_indexes(self) -> list[IndexDefinition]:
        """The index definitions of the session's base snapshot (spec version 3)."""
        return [
            definition_from_json(index_id, json.loads(d))
            for index_id, d in self._session.list_indexes()
        ]

    async def list_indexes_async(self) -> list[IndexDefinition]:
        """The index definitions (async version of `list_indexes`)."""
        return [
            definition_from_json(index_id, json.loads(d))
            for index_id, d in await self._session.list_indexes_async()
        ]

    @overload
    def query(
        self, q: Query, output: Literal["paths"] = "paths", limit: int | None = None
    ) -> list[str]: ...
    @overload
    def query(
        self, q: Query, output: Literal["count"], limit: int | None = None
    ) -> int: ...
    @overload
    def query(
        self, q: Query, output: Literal["records"], limit: int | None = None
    ) -> list[tuple[str, dict[str, Any]]]: ...
    def query(
        self,
        q: Query,
        output: Literal["paths", "count", "records"] = "paths",
        limit: int | None = None,
    ) -> list[str] | int | list[tuple[str, dict[str, Any]]]:
        """
        Query the indexes (spec version 3 repositories only).

        The query runs against the session's base snapshot: uncommitted changes are
        not reflected.

        Parameters
        ----------
        q : Query
            ``Eq``, ``Range``, ``And`` or ``Or`` over index names; combine them with
            ``&`` and ``|``. A literal with ``__arrow_c_stream__`` is an Arrow literal:
            see `Eq`. A failing literal producer raises its own error. A bad capsule
            raises ``TypeError`` or ``ValueError``. Neither is an ``IcechunkError``.
        output : "paths" | "count" | "records"
            Node paths, the number of matching nodes, or ``(path, zarr.json)`` pairs.
        limit : int, optional
            Keep the first ``limit`` paths or records; the count ignores it.

        Returns
        -------
        Paths and records come in node-key order: a group's children, by name, come
        before the nodes deeper below it, so ``/a/c`` comes before ``/a/b/c``.
        """
        res = self._session.query(*to_wire(q), output, limit)
        return query_output(output, res)

    @overload
    async def query_async(
        self, q: Query, output: Literal["paths"] = "paths", limit: int | None = None
    ) -> list[str]: ...
    @overload
    async def query_async(
        self, q: Query, output: Literal["count"], limit: int | None = None
    ) -> int: ...
    @overload
    async def query_async(
        self, q: Query, output: Literal["records"], limit: int | None = None
    ) -> list[tuple[str, dict[str, Any]]]: ...
    async def query_async(
        self,
        q: Query,
        output: Literal["paths", "count", "records"] = "paths",
        limit: int | None = None,
    ) -> list[str] | int | list[tuple[str, dict[str, Any]]]:
        """Query the indexes (async version of `query`)."""
        res = await self._session.query_async(*to_wire(q), output, limit)
        return query_output(output, res)

    def index_table(
        self, index: str, lo: Any = None, hi: Any = None, *, where: Query | None = None
    ) -> IndexTable:
        """
        An index as an Arrow table, for joins in DuckDB or Polars.

        The table reads the base snapshot, not uncommitted changes. Rows come in value
        order and then node-key order. A node with many values has one row for each
        value. Each read of the table scans the index again; the table holds no rows.

        DuckDB cannot push a ``WHERE`` into this table. Use ``where=``, or use
        `icechunk.polars.scan_index` with ``pyarrow`` installed.

        Parameters
        ----------
        index : str
            The name of the index.
        lo : Any, optional
            Inclusive lower bound of the values; ``None`` is open.
        hi : Any, optional
            Exclusive upper bound of the values; ``None`` is open. Bounds have the
            semantics of `Range`. Thus a bound excludes the NaN rows of a float64
            index. With no bound and no ``where``, the table has every row.
        where : Query, optional
            Keep the rows whose value matches. Every leaf must name ``index``. A
            literal can be an Arrow object (``__arrow_c_stream__``): see `Eq`.
            Each ``(value, path)`` row is tested alone. Thus ``Range(n, 1, 2) &
            Range(n, 4, 6)`` gives no row here. `query` tests nodes, so it matches a
            node that holds both values. ``lo``, ``hi`` and ``where`` combine as
            ``And``. A leaf on another index is an error. A failing literal producer
            raises its own error. A bad capsule raises ``TypeError`` or
            ``ValueError``. Neither is an ``IcechunkError``.

        Returns
        -------
        IndexTable
            An Arrow table with the columns ``value`` and ``path``. It implements the
            Arrow PyCapsule interface. For a table ``t``, ``polars.DataFrame(t)`` and
            ``duckdb.sql("SELECT * FROM t")`` read it without ``pyarrow``. A timestamp
            index has nanosecond values. A read fails at a timestamp outside the
            nanosecond range (years 1677 to 2262).
        """
        return self._session.index_table(*table_args(index, lo, hi, where))

    async def index_table_async(
        self, index: str, lo: Any = None, hi: Any = None, *, where: Query | None = None
    ) -> IndexTable:
        """
        An index as an Arrow table (async version of `index_table`).

        Only the index lookup is async. Each read of the table blocks its thread.
        """
        return await self._session.index_table_async(*table_args(index, lo, hi, where))

    def index_stats(self) -> dict[str, Any]:
        """
        Statistics of the base snapshot's indexes (spec version 3 repositories only).

        Returns
        -------
        dict
            ``{"indexes": [...], "deltas": [...]}``. Each index has ``name``, ``id``,
            ``value_type`` and its index tree's ``entries``, ``height``, ``objects``,
            ``stored_bytes``. Deltas are oldest first; each has ``id``, ``tier`` and
            ``parts``, one per index with ``index`` (name, ``None`` if dropped),
            ``index_id``, ``puts``, ``tombstones`` and the part tree's statistics.
        """
        return self._session.index_stats()

    async def index_stats_async(self) -> dict[str, Any]:
        """Index statistics (async version of `index_stats`)."""
        return await self._session.index_stats_async()

    def resolve_chunk_refs(
        self, array_path: str, coords: Sequence[Sequence[int]]
    ) -> list[dict[str, Any] | None]:
        """
        The chunk refs at many coordinates of one array, without fetching chunk data.

        Parameters
        ----------
        array_path : str
            The path to the array.
        coords : Sequence[Sequence[int]]
            Chunk coordinates.

        Returns
        -------
        list[dict | None]
            One entry per coordinate: ``None`` if there is no chunk, else a dict with
            ``kind`` and its fields: ``"native"`` with ``writer`` (hex), ``seq``,
            ``chunk_name``, ``offset``, ``length`` (Icechunk 2 native refs have
            ``chunk_id`` instead of ``writer``, ``seq`` and ``chunk_name``);
            ``"virtual"`` with ``url``, ``offset``, ``length``; ``"inline"`` with
            ``length``.
        """
        return self._session.resolve_chunk_refs(array_path, [list(c) for c in coords])

    async def resolve_chunk_refs_async(
        self, array_path: str, coords: Sequence[Sequence[int]]
    ) -> list[dict[str, Any] | None]:
        """Batched chunk refs (async version of `resolve_chunk_refs`)."""
        return await self._session.resolve_chunk_refs_async(
            array_path, [list(c) for c in coords]
        )

    def fork(self) -> "ForkSession":
        """
        Create a child session that can be pickled to a worker job and later merged.

        This method supports Icechunk's distributed, collaborative jobs. A coordinator task creates a new session using
        `Repository.writable_session`. Then `Session.fork` is called repeatedly to create as many serializable sessions
        as worker jobs. Each new `ForkSession` is pickled to the worker that uses it to do all its writes.
        Finally, the `ForkSessions` are pickled back to the coordinator that uses `ForkSession.merge` to merge them
        back into the original session and `commit`.

        Learn more about collaborative writes at https://icechunk.io/en/latest/parallel/

        Raises
        ------
        ValueError
            When `self` already has uncommitted changes.
        ValueError
            When `self` is read-only.
        """
        # TODO: Do we still need ForkSession?
        return ForkSession(self._session.fork())


class ForkSession(Session):
    """A `Session` that can be pickled to a worker, written to, and merged back.

    Fork sessions can neither be committed nor flushed. Merge them back into
    the `Session` that created them with `Session.merge`, and commit that one.
    """

    def __getstate__(self) -> object:
        state = {"_session": self._session.as_bytes()}
        return state

    def __setstate__(self, state: object) -> None:
        if not isinstance(state, dict):
            raise ValueError("Invalid state")  # noqa: TRY004
        self._session = PySession.from_bytes(state["_session"])


def table_bound(name: str, bound: Any) -> str | None:
    if hasattr(bound, "__arrow_c_stream__"):
        raise TypeError(f"`{name}` cannot be an Arrow object: use `where=` instead")
    return None if bound is None else json.dumps(query_value(bound))


def table_args(
    index: str, lo: Any, hi: Any, where: Query | None
) -> tuple[str, str | None, str | None, str | None, list[object]]:
    where_json, literals = (None, []) if where is None else to_wire(where)
    return (
        index,
        table_bound("lo", lo),
        table_bound("hi", hi),
        where_json,
        literals,
    )
