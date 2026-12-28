"""Merge conflict resolvers for `Repository.merge` (spec version 3 repositories).

A merge compares the target branch and the source with their merge base. Changes
made on one side only are taken; different changes to the same thing on both
sides are conflicts, which go to a `MergeConflictResolver`. It answers in layers:
first about the node, then, if asked to inspect it, about its metadata and its
conflicting chunks.
"""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, final

from icechunk._icechunk_python import (
    BatchConflictPolicy,
    Cause,
    ChunkResolution,
    ChunksResolution,
    MetadataResolution,
    NodeResolution,
    PySession,
    Side,
)
from icechunk.session import Session

__all__ = [
    "ArrayRef",
    "BasicMergeConflictResolver",
    "BatchConflictPolicy",
    "Cause",
    "ChunkCollision",
    "ChunkResolution",
    "ChunksConflict",
    "ChunksResolution",
    "MergeBatchResult",
    "MergeConflictResolver",
    "MetadataConflict",
    "MetadataResolution",
    "NodeConflict",
    "NodeResolution",
    "ResolvedChunkRef",
    "Side",
    "SolverContext",
    "UnresolvedMergeConflict",
]

ResolvedChunkRef = dict[str, Any]
"""Where a chunk is stored, as `Session.resolve_chunk_refs` returns it; two
different refs never compare equal."""


@dataclass(frozen=True)
class SolverContext:
    """Read-only sessions on the three snapshots of a merge.

    Attributes
    ----------
    base : Session
        The merge base: the most recent snapshot both sides have behind them.
    target : Session
        The tip of the branch being merged into.
    source : Session
        The snapshot being merged.
    """

    base: Session
    target: Session
    source: Session


@dataclass(frozen=True)
class NodeConflict:
    """A node both sides changed in conflicting ways.

    `base`, `target` and `source` are the node's type on each side, `"group"` or
    `"array"`, or `None` when there is no node at `path` on that side.

    Attributes
    ----------
    path : str
        The node's path.
    cause : Cause
        Why the two sides conflict.
    side : Side | None
        The side that deleted the node (`Cause.DeletedVsChanged`) or changed its
        metadata (`Cause.MetadataVsChunks`); `None` for the other causes.
    base : str | None
    target : str | None
    source : str | None
    """

    path: str
    cause: Cause
    side: Side | None
    base: str | None
    target: str | None
    source: str | None


@dataclass(frozen=True)
class MetadataConflict:
    """A node whose metadata conflicts.

    `base`, `target` and `source` are the node's `zarr.json` document on each
    side, or `None` when there is no node at `path` on that side.

    Attributes
    ----------
    path : str
        The node's path.
    cause : Cause
        Why the two sides conflict.
    side : Side | None
        The side that deleted the node (`Cause.DeletedVsChanged`) or changed its
        metadata (`Cause.MetadataVsChunks`); `None` for the other causes.
    base : dict[str, Any] | None
    target : dict[str, Any] | None
    source : dict[str, Any] | None
    """

    path: str
    cause: Cause
    side: Side | None
    base: dict[str, Any] | None
    target: dict[str, Any] | None
    source: dict[str, Any] | None


@dataclass(frozen=True)
class ChunkCollision:
    """A chunk both sides wrote.

    `base`, `target` and `source` are the chunk's ref on each side, or `None`
    when the chunk doesn't exist on that side.

    Attributes
    ----------
    coords : tuple[int, ...]
        The chunk's coordinates.
    base : ResolvedChunkRef | None
    target : ResolvedChunkRef | None
    source : ResolvedChunkRef | None
    """

    coords: tuple[int, ...]
    base: ResolvedChunkRef | None
    target: ResolvedChunkRef | None
    source: ResolvedChunkRef | None


@dataclass(frozen=True)
class ChunksConflict:
    """An array with chunks both sides wrote.

    Attributes
    ----------
    path : str
        The array's path.
    collisions : Iterator[ChunkCollision]
        Every conflicting chunk of the array, read lazily.
    """

    path: str
    collisions: Iterator[ChunkCollision]


@dataclass(frozen=True)
class ArrayRef:
    """The array a chunk collision belongs to.

    Attributes
    ----------
    path : str
        The array's path.
    node_id : str
        The array's node id.
    """

    path: str
    node_id: str


@dataclass(frozen=True)
class UnresolvedMergeConflict:
    """A conflict a merge left unresolved, in `MergeFailedError.conflicts` (and, in
    Icechunk 3, `RebaseFailedError.conflicts`).

    Attributes
    ----------
    path : str
        The node's path; for a move conflict, its path in the merge base.
    cause : Cause
        Why the two sides conflict.
    side : Side | None
        The side that deleted the node (`Cause.DeletedVsChanged`), changed its
        metadata (`Cause.MetadataVsChunks`) or moved it (`Cause.MovedVsChanged`);
        `None` for the other causes.
    chunk_count : int | None
        For a chunks conflict, how many chunks conflict; `None` otherwise.
    chunks : list[tuple[int, ...]]
        For a chunks conflict, the coordinates of the first conflicting chunks
        (at most 10); empty otherwise.
    target_moved_to : str | None
        For a move conflict, where the target moved the node; `None` if it
        didn't.
    source_moved_to : str | None
        For a move conflict, where the source moved the node; `None` if it
        didn't.
    """

    path: str
    cause: Cause
    side: Side | None
    chunk_count: int | None
    chunks: list[tuple[int, ...]]
    target_moved_to: str | None = None
    source_moved_to: str | None = None


@dataclass(frozen=True)
class MergeBatchResult:
    """What `Repository.merge_batch` did.

    Attributes
    ----------
    tip : str | None
        The id of the batch commit; `None` when no source was merged (no commit).
    merged : list[str]
        The merged sources, in input order.
    skipped : list[tuple[str, list[UnresolvedMergeConflict]]]
        The sources left out by `BatchConflictPolicy.Skip`, with the conflicts
        they kept.
    """

    tip: str | None
    merged: list[str]
    skipped: list[tuple[str, list[UnresolvedMergeConflict]]]


class MergeConflictResolver:
    """Decides the conflicts of a merge.

    Subclass it and override the methods you need; the others keep their
    default answers. Without a resolver, `Repository.merge` fails on any
    conflict.

    A resolver can be asked more than once about the same conflict. Its methods
    are called one at a time, from a thread other than the one calling `merge`.
    An exception raised by a method stops the merge. A method the subclass
    doesn't override is never called.

    A resolver is never asked about move conflicts (`Cause.MovedVsChanged`,
    `Cause.MovedOnBoth`): they always fail the merge.

    A resolver must not use the Repository being merged (it can block forever);
    read through the `ctx` sessions.
    """

    def resolve_node(self, ctx: SolverContext, conflict: NodeConflict) -> NodeResolution:
        """Once per conflicting node.

        The default, `NodeResolution.Inspect`, asks `resolve_metadata` and
        `resolve_chunks` about the node. A conflict whose metadata can't be
        decided apart from its chunks stays unresolved after `Inspect` (see
        `resolve_metadata`).
        """
        return NodeResolution.Inspect

    def resolve_metadata(
        self, ctx: SolverContext, conflict: MetadataConflict
    ) -> MetadataResolution:
        """After `NodeResolution.Inspect`, for some conflicts only.

        Asked for `Cause.MetadataChangedOnBoth`, `Cause.MetadataVsChunks`, and
        `Cause.CreatedOnBoth` of two groups or of two arrays without chunks. For
        the other conflicts (`Cause.DeletedVsChanged`, `Cause.CreatedOnBoth` of
        an array with chunks or of a group and an array) the answer would decide
        the chunks too: only `resolve_node` resolves them.

        The default, `MetadataResolution.Fail`, leaves the conflict unresolved.
        """
        return MetadataResolution.Fail

    def resolve_chunks(
        self, ctx: SolverContext, conflict: ChunksConflict
    ) -> ChunksResolution:
        """After `NodeResolution.Inspect`, once per array with conflicting chunks.

        The default, `ChunksResolution.Fail`, leaves the conflict unresolved.
        """
        return ChunksResolution.Fail

    def resolve_chunk(
        self, ctx: SolverContext, array: ArrayRef, collision: ChunkCollision
    ) -> ChunkResolution:
        """After `ChunksResolution.PerChunk`, once per conflicting chunk of the array.

        The default, `ChunkResolution.Fail`, leaves the conflict unresolved.
        """
        return ChunkResolution.Fail


@final
@dataclass(frozen=True)
class BasicMergeConflictResolver(MergeConflictResolver):
    """Resolves the conflicts that have an obvious answer and fails all others.

    It runs in Rust: none of its methods is called from Python during a merge.
    It can't be subclassed.

    Attributes
    ----------
    merge_attributes : bool
        Merge the `attributes` changes of both sides when nothing else in the
        metadata differs and the attribute keys each side changed are disjoint
        or changed to the same value; and take a metadata change of only
        `attributes` against chunk writes on the other side.
    on_chunk_conflict : Side | None
        Take that side's version of every chunk both sides wrote; `None` fails
        such conflicts.
    """

    merge_attributes: bool = False
    on_chunk_conflict: Side | None = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        # FIXME(ic3): define what subclasses of BasicMergeConflictResolver mean
        raise TypeError("BasicMergeConflictResolver can't be subclassed")


# The bridge from the Rust merge to a resolver's methods: Rust calls these with the
# raw values of a conflict, one call at a time.

RawSessions = tuple[PySession, PySession, PySession]
RawCollision = tuple[
    tuple[int, ...],
    ResolvedChunkRef | None,
    ResolvedChunkRef | None,
    ResolvedChunkRef | None,
]


def solver_context(sessions: RawSessions) -> SolverContext:
    base, target, source = sessions
    return SolverContext(
        base=Session(base), target=Session(target), source=Session(source)
    )


def checked[T](answer: object, kind: type[T], method: str) -> T:
    if not isinstance(answer, kind):
        raise TypeError(f"{method} must return a {kind.__name__}, got {answer!r}")
    return answer


def call_resolve_node(
    resolver: MergeConflictResolver,
    sessions: RawSessions,
    path: str,
    cause: Cause,
    side: Side | None,
    base: str | None,
    target: str | None,
    source: str | None,
) -> NodeResolution:
    conflict = NodeConflict(path, cause, side, base, target, source)
    answer = resolver.resolve_node(solver_context(sessions), conflict)
    return checked(answer, NodeResolution, "resolve_node")


def call_resolve_metadata(
    resolver: MergeConflictResolver,
    sessions: RawSessions,
    path: str,
    cause: Cause,
    side: Side | None,
    base: bytes | None,
    target: bytes | None,
    source: bytes | None,
) -> tuple[MetadataResolution, str | None]:
    """The answer, and the replacement document as JSON for `replace`."""
    base_doc, target_doc, source_doc = (
        None if doc is None else json.loads(doc) for doc in (base, target, source)
    )
    conflict = MetadataConflict(path, cause, side, base_doc, target_doc, source_doc)
    answer = checked(
        resolver.resolve_metadata(solver_context(sessions), conflict),
        MetadataResolution,
        "resolve_metadata",
    )
    document = answer.document
    return answer, None if document is None else json.dumps(document)


def call_resolve_chunks(
    resolver: MergeConflictResolver,
    sessions: RawSessions,
    path: str,
    collisions: Iterator[RawCollision],
) -> ChunksResolution:
    conflict = ChunksConflict(path, (ChunkCollision(*raw) for raw in collisions))
    answer = resolver.resolve_chunks(solver_context(sessions), conflict)
    return checked(answer, ChunksResolution, "resolve_chunks")


def call_resolve_chunk(
    resolver: MergeConflictResolver,
    sessions: RawSessions,
    path: str,
    node_id: str,
    collision: RawCollision,
) -> ChunkResolution:
    array = ArrayRef(path, node_id)
    answer = resolver.resolve_chunk(
        solver_context(sessions), array, ChunkCollision(*collision)
    )
    return checked(answer, ChunkResolution, "resolve_chunk")


def overridden_methods(
    resolver: MergeConflictResolver,
) -> tuple[bool, bool, bool, bool]:
    """Whether the resolver's class overrides `resolve_node`, `resolve_metadata`,
    `resolve_chunks` and `resolve_chunk`."""
    cls, base = type(resolver), MergeConflictResolver
    return (
        cls.resolve_node is not base.resolve_node,
        cls.resolve_metadata is not base.resolve_metadata,
        cls.resolve_chunks is not base.resolve_chunks,
        cls.resolve_chunk is not base.resolve_chunk,
    )


def resolver_args(
    solver: MergeConflictResolver,
) -> tuple[
    tuple[bool, Side | None] | None,
    tuple[MergeConflictResolver, tuple[bool, bool, bool, bool]] | None,
]:
    """The options of a basic resolver, or a custom resolver and the methods its
    class overrides."""
    if isinstance(solver, BasicMergeConflictResolver):
        return (solver.merge_attributes, solver.on_chunk_conflict), None
    return None, (solver, overridden_methods(solver))
