# Branch merges in Icechunk 3

RFC: [discussion #2570](https://github.com/earth-mover/icechunk/discussions/2570)

## Goals

- Bring the changes of one branch into another, repeatedly and in either
  direction.
- Keep the history of every branch linear.
- Never break user data silently: a merge is strict in conflict resolution unless the user asks
  otherwise.
- Make the cost of a merge depend on what the source changed, not on the size
  of the repository or the length of the target's history.

Merges are available in Icechunk 3 repositories only.

Not goals: multi-parent ancestry as in git.

## The model

A merge has a source and a target:

- The **source** is where the changes come from: a branch, a tag or a snapshot
  id. A merge never modifies it.
- The **target** is the branch that receives the changes.

A merge adds exactly one commit to the target. That commit contains every
change of the source that the target doesn't have yet.

For example:

```
          ┌── S1 ─── S2 ─── S3 ─── S4 ─── S5    new_model
          │                 ┆             ┆
… ─── M ──┴── T1 ─── T2 ─── X ──── T3 ─── Y     main
```

`X` merges the source, `new_model` at `S3`, into the target, `main`, bringing
`S1`, `S2` and `S3`. Later, `Y` merges the same source again, now at `S5`, into
the same target and brings only `S4` and `S5`.

This is a form of squashing: the target receives the commits of the source as
a single commit. Unlike a squash merge in git, the commit records what it
merged, so the same branch can be merged again.

- The parent of a merge commit is the previous tip of the target.
- The merge commit also records which snapshot of the source it merged (`S3`
  for `X`, `S5` for `Y`). This link is the
  **merge edge**. It is not a second parent: it is used only to find what a
  later merge still has to bring.
- `ancestry` follows parents only: `S1..S5` never appear in the ancestry of
  `main`.
- A merge always creates a commit, also when the target has not changed since
  the branches diverged.

## Merge base

The base of a merge is the most recent snapshot that the source and the target
both have behind them, following parents and merge edges. The merge brings
what the source changed since the base.

In the diagrams, `┆` and diagonal lines are merge edges.

**First merge.** The base is `M`, where the branches diverged. The merge
brings `S1`, `S2` and `S3`.

```
          ┌── S1 ─── S2 ─── S3     new_model
          │
… ─── M ──┴── T1 ─── T2            main
```

**Later merge.** The base is `S3`: `main` already has it behind, through the
merge edge of `X`. The merge brings `S4` and `S5`.

```
          ┌── S1 ─── S2 ─── S3 ─── S4 ─── S5    new_model
          │                 ┆
… ─── M ──┴── T1 ─── T2 ─── X ──── T3           main
```

**Nothing to merge.** The source itself is behind the target: `main` already
has `S3`. No commit is created.

```
          ┌── S1 ─── S2 ─── S3            new_model
          │                 ┆
… ─── M ──┴── T1 ─── T2 ─── X ──── T3     main
```

**Criss-cross.** `X` merged `dev` at `S1` while `Z` merged `main` at `T1`.
Now `T1` and `S1` are both behind both branches and neither is behind the
other: there is no single base. The merge fails.

```
          ┌── T1 ─────── X ─── T2     main
          │      ╲     ╱
… ─── M ──┤        ╲ ╱
          │        ╱ ╲
          │      ╱     ╲
          └── S1 ─────── Z ─── S2     dev
```

The way out is to reset one of the branches to before its merge commit
(`dev` to `S1`, or `main` to `T1`) and merge again. A future version could
handle criss-cross merges without this step.

Amending a merge commit that another branch has merged since produces a
criss-cross too: the amended commit is a new snapshot the other branch
doesn't have behind. Don't amend such a merge commit.

## The merge

A merge is a three-way comparison of the base, the target tip and the source.

- First it finds what the source changed since the base, by comparing the two
  snapshots. A snapshot stores its nodes and chunk refs in trees of pages, and
  the source shares with the base every page it didn't modify. Shared pages
  are skipped without reading them, so the work is proportional to what
  changed.
- Then, for each node and each chunk the source changed, it checks whether the
  target changed it too. The rest of the target is not read.
- A change made on one side only is taken. The same change made on both sides
  is not a conflict. Different changes to the same thing are a conflict.
- A group is identified by its path, an array by its node id. A group deleted
  and created again is the same group with new metadata; an array deleted and
  created again is another array.
- A merge never leaves a node under an array. A node of one side under the
  other side's array is a conflict at the array's path that covers everything
  under it (`CreatedOnBoth` for a new array). This happens only when a parent
  group has no node of its own.
- The new snapshot is a copy-on-write update of the target's trees. The
  source's changed chunk refs are written again; chunks are never copied.
- An array whose merged refs are exactly the source's keeps the source's refs
  stamp. Equal stamps mean equal refs, so a later merge of the same branch
  doesn't read the refs an earlier merge wrote.
- Chunk refs are compared wherever each side stores them (node record or
  chunk-refs tree). Refs outside the final shape of an array are dropped.
- The generation of the merge commit is the larger generation of the target
  tip and the source, plus one.
- The merge commit's timestamp is later than the target tip's, as for any
  commit. It is not ordered against the source's: clocks of different
  machines differ.

## Conflicts

The merge detects conflicts and a **solver** decides what to do with each one.
Without a solver, every conflict fails the merge: the error lists all of them
and nothing is written to the branch.

A solver answers in layers, from the whole node down to a single chunk, and
implements only the layers it needs. The library provides some basic solvers that implement some lenient behaviors (for example,
merging changes to different attributes).

Rebase uses the same interface, with the session in place of the source (see
[Rebase](#rebase)).

### Solver interface

```rust
pub enum Side { Target, Source }

pub enum Cause {
    /// Both sides changed the node's metadata, with different results.
    MetadataChangedOnBoth,
    /// Both sides created a node at this path. An array deleted and created again
    /// counts as created, so the base can have a node at this path.
    CreatedOnBoth,
    /// One side deleted the node; the other changed it or something under it.
    /// Reported once, at the topmost deleted node. An array deleted and created
    /// again at the same path counts as deleted, so all three sides can have a node
    /// at this path.
    DeletedVsChanged { deleted_by: Side },
    /// One side changed the array's metadata; the other wrote chunks to it.
    MetadataVsChunks { metadata_changed_by: Side },
    /// Both sides wrote the same chunk.
    SameChunks,
    /// One side moved the node; the other changed or deleted it, or changed
    /// something under it. Never passed to a solver.
    MovedVsChanged { moved_by: Side },
    /// Both sides moved the node, to different paths. Never passed to a solver.
    MovedOnBoth,
}

/// Read-only sessions on the three snapshots.
pub struct SolverContext<'a> {
    pub base: &'a Session,
    pub target: &'a Session,
    pub source: &'a Session,
}

// `None` in a conflict: nothing on that side.

pub struct NodeConflict<'a> {
    pub path: &'a Path,
    pub cause: Cause,
    pub base: Option<NodeType>,
    pub target: Option<NodeType>,
    pub source: Option<NodeType>,
}

pub enum NodeResolution {
    /// The node is exactly as on that side: its metadata and all its chunks.
    TakeTarget,
    TakeSource,
    /// Decide in more detail: the solver is asked about the node's metadata
    /// and about its conflicting chunks, separately. A conflict whose metadata
    /// can't be decided apart from its chunks stays unresolved (see
    /// `resolve_metadata`).
    Inspect,
    /// Leave the conflict unresolved.
    Fail,
}

/// The user-visible metadata of a node: no chunk refs.
pub struct MetadataConflict<'a> {
    pub path: &'a Path,
    pub cause: Cause,
    pub base: Option<&'a NodeMetadata>,
    pub target: Option<&'a NodeMetadata>,
    pub source: Option<&'a NodeMetadata>,
}

pub enum MetadataResolution { TakeTarget, TakeSource, Replace(NodeMetadata), Fail }

pub struct ChunkCollision {
    pub coords: ChunkIndices,
    // FIXME: these are encoded chunks
    pub base: Option<ChunkPayload>,
    pub target: Option<ChunkPayload>,
    pub source: Option<ChunkPayload>,
}

/// The array a chunk collision belongs to.
pub struct ArrayRef<'a> {
    pub path: &'a Path,
    pub node_id: &'a NodeId,
}

pub struct ChunksConflict<'a> {
    pub path: &'a Path,
    pub node_id: &'a NodeId,
    /// Every conflicting chunk of the array, read lazily.
    pub collisions: BoxStream<'a, SolverResult<ChunkCollision>>,
}

pub enum ChunksResolution {
    /// That side's version of every conflicting chunk of the array. Chunks
    /// without a conflict are not affected.
    TakeTarget,
    TakeSource,
    /// Decide chunk by chunk: the solver is asked once for each conflicting
    /// chunk of the array.
    PerChunk,
    /// Leave the conflict unresolved.
    Fail,
}

pub enum ChunkResolution { TakeTarget, TakeSource, Fail }

#[async_trait]
pub trait MergeConflictResolver: Send + Sync {
    /// Once per conflicting node.
    async fn resolve_node(
        &self, ctx: &SolverContext<'_>, conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        Ok(NodeResolution::Inspect)
    }

    /// After `Inspect`, for `MetadataChangedOnBoth`, `MetadataVsChunks`, and
    /// `CreatedOnBoth` of two groups or of two arrays without chunks. For the
    /// other conflicts the answer would decide chunks too: they are resolved only
    /// by `resolve_node`, and stay unresolved after `Inspect`.
    async fn resolve_metadata(
        &self, ctx: &SolverContext<'_>, conflict: &MetadataConflict<'_>,
    ) -> SolverResult<MetadataResolution> {
        Ok(MetadataResolution::Fail)
    }

    /// After `Inspect`, once per array with conflicting chunks.
    async fn resolve_chunks(
        &self, ctx: &SolverContext<'_>, conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        Ok(ChunksResolution::Fail)
    }

    /// After `PerChunk`, once per conflicting chunk of the array.
    async fn resolve_chunk(
        &self, ctx: &SolverContext<'_>, array: &ArrayRef<'_>,
        collision: &ChunkCollision,
    ) -> SolverResult<ChunkResolution> {
        Ok(ChunkResolution::Fail)
    }
}
```

`Fail` leaves the conflict unresolved and the merge keeps looking for others.
An error returned by a solver stops the merge. A solver can be asked more than
once about the same conflict.

### Solvers in Python

A solver can be written in Python as a subclass of
`icechunk.MergeConflictResolver`. The base class has the four methods with
their default answers; a subclass overrides the ones it needs.

```python
class MergeConflictResolver:
    def resolve_node(
        self, ctx: SolverContext, conflict: NodeConflict
    ) -> NodeResolution: ...
    def resolve_metadata(
        self, ctx: SolverContext, conflict: MetadataConflict
    ) -> MetadataResolution: ...
    def resolve_chunks(
        self, ctx: SolverContext, conflict: ChunksConflict
    ) -> ChunksResolution: ...
    def resolve_chunk(
        self, ctx: SolverContext, array: ArrayRef, collision: ChunkCollision
    ) -> ChunkResolution: ...


class SolverContext:
    # read-only sessions on the three snapshots
    base: Session
    target: Session
    source: Session


# In a conflict, None means there is nothing on that side.

class NodeConflict:
    path: str
    cause: Cause
    # who deleted the node (DeletedVsChanged) or changed its metadata
    # (MetadataVsChunks); None for the other causes
    side: Side | None
    base: Literal["group", "array"] | None
    target: Literal["group", "array"] | None
    source: Literal["group", "array"] | None


class MetadataConflict:
    path: str
    cause: Cause
    side: Side | None  # as in NodeConflict
    # the node's zarr.json document
    base: dict | None
    target: dict | None
    source: dict | None


class ChunksConflict:
    path: str
    # every conflicting chunk of the array, read lazily
    collisions: Iterator[ChunkCollision]


# where a chunk is stored: the dict Session.resolve_chunk_refs returns
ChunkRef = dict[str, Any]


class ChunkCollision:
    coords: tuple[int, ...]
    base: ChunkRef | None
    target: ChunkRef | None
    source: ChunkRef | None


class ArrayRef:
    # the array a collision belongs to
    path: str
    node_id: str
```

The four resolutions are the ones of the Rust interface. `Cause` has the
variants of the Rust `Cause` without their fields: the side is the conflict's
`side`. A metadata replacement is a `zarr.json` document as a `dict`.

For example, a solver that takes the source's chunks and fails on any other
conflict:

```python
class SourceChunksWin(icechunk.MergeConflictResolver):
    def resolve_chunks(self, ctx, conflict):
        return icechunk.ChunksResolution.TakeSource

repo.merge("new_model", into="main", solver=SourceChunksWin())
```

- The methods are regular functions, called one at a time. An exception stops
  the merge.
- Every conflict costs a call into Python: one per conflicting node, or one
  per chunk for an array resolved chunk by chunk. A method the subclass
  doesn't override is never called.

## Indexes

- Indexes of the target stay up to date: the merge commit writes an index
  delta like any other commit.
- Indexes created, dropped or renamed on the source are created, dropped or
  renamed by the merge. A created index is built by scanning every node.
  FIXME: reuse the source's index in future version.
- An index created on both sides with equal definitions is kept as on the
  target, under the source's index id, so later drops and renames on the
  source reach the target.
- Two different definitions under the same name, or two different renames of
  the same index, fail the merge. They are fixed with a rename or a drop on
  either branch.
- A value that violates a `strict` index fails the merge, as it fails a
  commit.

## Concurrent changes

- If the repo info changed but the target tip didn't, the merge retries its
  change.
- If the target advanced, the merge applies the target's new changes onto its
  result instead of starting over. The outcome is the same as a new merge
  against the new tip. The solver is asked about any new conflict.
- If the base is no longer the same, the merge starts over.
- If the source was given as a branch and that branch moved, the merge starts
  over with its new tip. Two merges in opposite directions that run at the
  same time then don't criss-cross: the later one sees the earlier one's
  merge commit.
- The number of attempts is bounded. A merge that runs out of attempts fails
  without changing the branch.

## Rebase

A commit whose branch moved since the session started is rebased with a merge.

```
B ── T1 ── T    main
 └── S          the session's commit, never added to the repo info
```

- The commit writes its snapshot `S` on the session's base `B`. If the branch
  is now at `T`, it merges with base `B`, target `T` and source `S`, and commits
  the result on `T`.
- The result is a plain commit: no merge edge.
- The base is always `B`, also when the branch was reset and `B` is not behind
  `T`.
- If the branch moves again, the merge is repeated against the new tip with the
  same `S`, at most `rebase_tries` times.
- Unresolved conflicts fail the commit with `RebaseFailedError`: `snapshot` is
  the tip, `conflicts` the merge's unresolved conflicts. The session is left as
  it was: same base, same changes, still writable.
- Checks the feature flags the session's changes need, and `rebase`; not
  `merge`.

```python
session.commit(
    "message",
    rebase_with=icechunk.BasicMergeConflictResolver(
        on_chunk_conflict=icechunk.Side.Source
    ),
    rebase_tries=10,
)
```

- `rebase_with` takes a `MergeConflictResolver`; `Target` is the branch,
  `Source` the session. `MergeConflictResolver()` fails on any conflict.
- The Icechunk 2 solvers (`ConflictDetector`, `BasicConflictSolver`) are
  refused, with the equivalent resolver in the error.
- `Session.rebase` is not available: it raises an error pointing to
  `commit(rebase_with=…)` and `Repository.merge`.
- `amend` can't be combined with rebase, in any spec version.

## Repo info

```
table SnapshotInfo {
  ...
  // Index of the merge source in Repo.snapshots; -1 if not a merge commit.
  merge_source_offset: int32 = -1;
}

table BranchMergedUpdate {
  branch: string (required);
  new_snap_id: ObjectId12 (required);
  source_snap_id: ObjectId12 (required);
}
```

Snapshots are unchanged: parents and merge edges live only in the repo info.

## Garbage collection and expiration

Both must keep this invariant: any two snapshots that remain have the same
lowest common ancestor as before.

A snapshot can be removed only if at most one remaining snapshot has it as
parent or merge source. So:

- the snapshot where two branches diverged is kept while both exist;
- a merge source is kept, fully readable, while its merge commit exists;
- the rest of a deleted branch's history is removed.

Expiration in Icechunk 2 doesn't keep this invariant. An upgrade from Icechunk
2 must mark the history that was expired there, so that a merge can refuse a
base that may have been removed. That mark is part of the upgrade's design.

## API

```python
repo.merge(
    source,              # branch, tag or snapshot id
    into,                # the target branch
    *,
    message=None,        # default: "Merge <source> into <branch>"
    metadata=None,
    solver=None,         # default: fail on any conflict
    tries=10,            # attempts when the target moves during the merge
) -> str | None          # id of the merge commit; None: nothing to merge

snapshot_info.merge_source  # snapshot id, or None
```

Feature flags: a merge checks `commit` and `merge`, not the content flags (`create_new_nodes`, `delete_nodes`, `update_chunks`, `update_array_metadata`, `update_group_metadata`); see design doc 013, "Flag interactions".

A strict merge, and a merge with one of the solvers included in the library:

```python
# fails if there is any conflict
repo.merge("new_model", into="main")

# resolves the conflicts the solver is configured for, fails on the rest
solver = icechunk.BasicMergeConflictResolver(
    merge_attributes=True,              # changes to different attributes
    on_chunk_conflict=icechunk.Side.Source,
)
repo.merge("new_model", into="main", solver=solver)
```

## Not in the first version

- Rewriting a conflicting chunk from its three versions: a solver can only
  pick the target's or the source's. We'll get back to this, including how a
  solver written in Python returns the new chunk.
- `async def` methods in solvers written in Python, called concurrently. They
  matter once a solver does I/O for each conflict, so they come back together
  with chunk rewriting.
- Merging branches that are criss-crossed. A merge of a tag or snapshot id
  that is not the tip of its branch any more can still produce one.
- Reusing the source's pages instead of rewriting its changed refs.
- `Session.rebase`: moving an uncommitted session onto the branch tip and
  keeping it writable.
