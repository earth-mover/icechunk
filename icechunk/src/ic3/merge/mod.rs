//! Branch merges (design doc 021).

pub mod batch;
mod chunks;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "batch merges do not group sources yet")
)]
mod groups;
mod indexes;
mod nodes;
mod resolve;
pub mod resolver;

use std::{
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use futures::{FutureExt as _, StreamExt as _, stream, try_join};

use self::{
    chunks::RefsBatcher,
    indexes::IndexMerge,
    nodes::{Classified, REFS_COMPARISONS},
    resolve::Resolving,
    resolver::{Cause, MergeConflictResolver, SolverContext, UnresolvedConflict},
};
use super::{
    V3ResultExt as _,
    commit::{IndexPlan, flushed_after, stored_metadata},
    cow::{self, Mutation},
    invalid,
    leaf_run::leaf_run,
    pack::TreePolicy,
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    format::{
        SnapshotId,
        manifest::ChunkPayload,
        snapshot::SnapshotProperties,
        v3::{
            ids::CommitStamp,
            keys::path_from_node_key,
            page::{SnapshotData, SnapshotKind, TreeRootData},
            record::NodeRecord,
        },
    },
    repository::{RepositoryResult, session_to_repository_error},
    session::SessionResult,
};

pub struct MergeRequest<'a> {
    pub am: &'a Arc<AssetManager>,
    pub config: &'a RepositoryConfig,
    pub base: &'a SnapshotV3,
    pub target: &'a SnapshotV3,
    pub source: &'a SnapshotV3,
    /// The snapshot the result follows in history; its `parent_id`.
    pub parent: &'a SnapshotId,
    pub resolver: &'a dyn MergeConflictResolver,
    pub ctx: &'a SolverContext<'a>,
    pub message: &'a str,
    pub properties: SnapshotProperties,
}

impl std::fmt::Debug for MergeRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeRequest")
            .field("base", self.base.id())
            .field("target", self.target.id())
            .field("source", self.source.id())
            .field("parent", self.parent)
            .field("message", &self.message)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub enum MergeResult {
    Snapshot(Arc<SnapshotV3>),
    Unresolved(Vec<UnresolvedConflict>),
}

/// Writes the pages and the snapshot of the merge of `source` into `target`; the
/// repo info is left to the caller.
pub async fn merge_snapshots(req: MergeRequest<'_>) -> RepositoryResult<MergeResult> {
    if req.base.id() == req.target.id() {
        into_unmoved_target(req).await
    } else {
        three_way(req).await
    }
}

/// The merge commit's generation: one more than both sides'.
fn generation_after(target: &SnapshotV3, source: &SnapshotV3) -> RepositoryResult<u64> {
    target
        .data
        .generation
        .max(source.data.generation)
        .checked_add(1)
        .ok_or_else(|| invalid("snapshot generation overflow"))
}

/// M9: the target has nothing the source lacks, so the merge has the source's trees.
async fn into_unmoved_target(req: MergeRequest<'_>) -> RepositoryResult<MergeResult> {
    let MergeRequest { am, target, source, parent, message, properties, .. } = req;
    let data = SnapshotData {
        id: SnapshotId::random(),
        // after the parent only: the source may come from a machine whose clock is ahead
        flushed_at: flushed_after(&[target]).or_repository()?,
        message: message.to_string(),
        metadata: stored_metadata(&properties)?,
        kind: SnapshotKind::Commit,
        generation: generation_after(target, source)?,
        parent_id: Some(parent.clone()),
        nodes: source.data.nodes.clone(),
        chunk_refs: source.data.chunk_refs.clone(),
        indexes: source.data.indexes.clone(),
        deltas: source.data.deltas.clone(),
    };
    Ok(MergeResult::Snapshot(am.write_snapshot_v3(&data).await?))
}

/// The three snapshots of a merge.
struct Snapshots<'a> {
    am: &'a Arc<AssetManager>,
    base: &'a SnapshotV3,
    target: &'a SnapshotV3,
    source: &'a SnapshotV3,
}

trait SessionResultExt<T> {
    fn or_repository(self) -> RepositoryResult<T>;
}

impl<T> SessionResultExt<T> for SessionResult<T> {
    fn or_repository(self) -> RepositoryResult<T> {
        self.map_err(session_to_repository_error)
    }
}

/// The source's changes since the base, merged three ways into the target: nodes,
/// then chunk refs, then the node tree, indexes and snapshot.
async fn three_way(req: MergeRequest<'_>) -> RepositoryResult<MergeResult> {
    let MergeRequest {
        am,
        config,
        base,
        target,
        source,
        parent,
        resolver,
        ctx,
        message,
        properties,
    } = req;
    let snaps = Snapshots { am, base, target, source };
    let generation = generation_after(target, source)?;
    let stamp = CommitStamp::random(target.data.generation.max(source.data.generation))
        .or_repo()?;

    let index_merge = indexes::merge_index_defs(base, target, source)?;
    let triples = nodes::source_changes(&snaps).await?;
    // before `classify`, which rewrites triples
    let created = chunks::created_in_tree(base, &triples);
    let Classified { mut planned, conflicts, moves, moved_bases } =
        nodes::classify(&snaps, triples).await?;

    let mut resolving = Resolving::new(resolver, ctx);
    let mut unresolved = resolve::node_conflicts(
        &snaps,
        &mut resolving,
        conflicts,
        &moved_bases,
        &mut planned,
    )
    .await?;
    unresolved.extend(moves.into_iter().map(|m| UnresolvedConflict {
        path: m.path,
        cause: m.cause,
        chunks: None,
        target_moved_to: m.target_moved_to,
        source_moved_to: m.source_moved_to,
    }));
    // a failing merge writes nothing, and doesn't take its moves
    if unresolved.is_empty() {
        nodes::check_refs_kept(&planned)?;
    }
    let runs = chunks::plan_runs(&created, &mut planned);
    let mut batcher = RefsBatcher::new(Arc::clone(am), config, target)?;
    let discarded = AtomicBool::new(!unresolved.is_empty());
    if unresolved.is_empty() {
        let reader = TreeReader::new(Arc::clone(am), source);
        let min_stored = chunks::reuse_threshold(config);
        for (lo, hi) in runs {
            let run =
                leaf_run::<ChunkPayload>(&reader, TreeSel::ChunkRefs, lo, hi, min_stored)
                    .await?;
            batcher.push(Mutation::Run(run)).await?;
        }
    } else {
        batcher.discard();
    }
    let max_bytes = config.ic3().in_record_refs_max_bytes();
    // reads ahead concurrently; resolver calls and writes stay in key order
    let mut jobs = pin!(
        stream::iter(planned)
            .map(|plan| {
                chunks::read_ahead(&snaps, max_bytes, stamp, &discarded, plan).boxed()
            })
            .buffered(REFS_COMPARISONS)
    );
    let mut planned = Vec::new();
    while let Some((mut plan, ahead)) = jobs.next().await {
        let run = chunks::run_job(
            &snaps,
            &mut batcher,
            &mut resolving,
            max_bytes,
            stamp,
            &mut plan,
            ahead,
        );
        if let Some(chunks) = run.await? {
            // M12: nothing is written once a conflict is unresolved
            batcher.discard();
            discarded.store(true, Ordering::Relaxed);
            let path = path_from_node_key(&plan.triple.key).or_repo()?;
            unresolved.push(UnresolvedConflict {
                path,
                cause: Cause::SameChunks,
                chunks: Some(chunks),
                target_moved_to: None,
                source_moved_to: None,
            });
        }
        planned.push(plan);
    }
    if !unresolved.is_empty() {
        unresolved.sort_by(|a, b| a.path.cmp(&b.path));
        return Ok(MergeResult::Unresolved(unresolved));
    }
    let chunk_refs = batcher.finish().await?;

    let merged = write_merged(Finish {
        am,
        config,
        target,
        parent,
        generation,
        stamp,
        chunk_refs,
        muts: nodes::node_mutations(planned),
        index_merge: &index_merge,
        message,
        properties,
    });
    Ok(MergeResult::Snapshot(merged.await?))
}

/// The trees and snapshot of a merge whose refs are merged.
struct Finish<'a> {
    am: &'a Arc<AssetManager>,
    config: &'a RepositoryConfig,
    target: &'a SnapshotV3,
    parent: &'a SnapshotId,
    generation: u64,
    stamp: CommitStamp,
    chunk_refs: TreeRootData,
    muts: Vec<Mutation<NodeRecord>>,
    index_merge: &'a IndexMerge,
    message: &'a str,
    properties: SnapshotProperties,
}

/// Writes the node tree with `muts` applied to the target's, the indexes and the
/// snapshot.
async fn write_merged(f: Finish<'_>) -> RepositoryResult<Arc<SnapshotV3>> {
    let Finish {
        am,
        config,
        target,
        parent,
        generation,
        stamp,
        chunk_refs,
        muts,
        index_merge,
        message,
        properties,
    } = f;
    let reader = TreeReader::new(Arc::clone(am), target);
    let indexes = IndexPlan::new(
        target,
        &index_merge.ops,
        &index_merge.adopted,
        &index_merge.aliases,
        &stamp,
    )
    .or_repository()?;
    let captured = if indexes.has_defs() {
        cow::capture_with_new(&reader, TreeSel::Nodes, muts).await
    } else {
        cow::capture(&reader, TreeSel::Nodes, muts).await
    }
    .or_repository()?;
    let index_entries =
        indexes.entries(captured.old(), captured.new_entries()).or_repository()?;
    let replaced: Vec<Vec<u8>> = match indexes.creates() {
        true => captured.old().iter().map(|(k, _)| k.clone()).collect(),
        false => Vec::new(),
    };
    let node_policy = TreePolicy::for_tree(config.ic3(), TreeSel::Nodes);
    let (nodes, (indexes, deltas)) = try_join!(
        cow::finish(am, captured, &node_policy),
        indexes.write(&reader, am, config, index_entries, &replaced)
    )
    .or_repository()?;

    let data = SnapshotData {
        id: SnapshotId::random(),
        flushed_at: flushed_after(&[target]).or_repository()?,
        message: message.to_string(),
        metadata: stored_metadata(&properties)?,
        kind: SnapshotKind::Commit,
        generation,
        parent_id: Some(parent.clone()),
        nodes: nodes.root,
        chunk_refs,
        indexes,
        deltas,
    };
    am.write_snapshot_v3(&data).await
}
