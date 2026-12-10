//! The chunk phase of a merge: changes of an array's logical refs between two
//! snapshots, and their application to the target's array, batched into the
//! chunk-refs tree.

use std::{
    collections::{BTreeMap, HashMap},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use async_stream::try_stream;
use futures::{
    StreamExt as _, TryStreamExt as _,
    stream::{self, BoxStream},
};

use super::{
    SessionResultExt as _, Snapshots,
    nodes::{NodeAction, Planned, REFS_COMPARISONS, RefsJob, Triple},
    resolve::Resolving,
    resolver::{
        ArrayRef, Cause, ChunkCollision, ChunkConflicts, ChunkResolution, ChunksConflict,
        ChunksResolution, NodeConflict, NodeResolution, SolverError,
    },
};
use crate::compat::ic_boxed;
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    format::{
        ChunkIndices, NodeId, Path,
        manifest::ChunkPayload,
        snapshot::ArrayShape,
        v3::{
            ids::{CommitStamp, node_generation},
            keys::{chunk_refs_key, chunk_refs_range, path_from_node_key},
            page::TreeRootData,
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::{
        V3ResultExt as _,
        commit::{Placed, in_key_order, place, shrinks},
        cow::{self, LeafRun, Mutation},
        invalid,
        leaf_run::leaf_run,
        logical::{RefChange, array_meta, in_tree, ref_changes, same_stamp},
        pack::TreePolicy,
        read::{self, in_grid, record_refs},
        snapshot::{SnapshotV3, TreeSel},
        tree::TreeReader,
    },
    repository::{RepositoryError, RepositoryResult},
};

/// Whether the logical refs of two records differ, stopping at the first difference
/// (M6). Groups have no refs. Both in-tree with the
/// same id: equal stamps mean equal refs, else the tree diff skips the pages the two
/// snapshots share.
pub(super) async fn refs_differ(
    am: &Arc<AssetManager>,
    x: (&SnapshotV3, &NodeRecord),
    y: (&SnapshotV3, &NodeRecord),
) -> RepositoryResult<bool> {
    let (RecordBody::Array(xm), RecordBody::Array(ym)) = (&x.1.body, &y.1.body) else {
        return Ok(false);
    };
    if xm.key_order != ym.key_order {
        // FIXME(ic3): M19, no API sets a key order yet; refs under two key orders
        // count as different
        return Ok(true);
    }
    if !in_tree(x.1) && !in_tree(y.1) {
        return Ok(record_refs(xm) != record_refs(ym));
    }
    if in_tree(x.1) && in_tree(y.1) && x.1.id == y.1.id && same_stamp(x.1, y.1) {
        return Ok(false);
    }
    let mut changes = ref_changes(am, (x.0, Some(x.1)), (y.0, Some(y.1)));
    Ok(changes.try_next().await?.is_some())
}

/// The `refs_stamp` of refs the merge wrote over the target's `old`: `stamp` if they
/// changed, else the target's, so the node record stays the target's. The stamp is
/// the change marker the node diff of a later merge finds them by, and equal stamps
/// of one array mean equal refs: `stamp` is the merge's fresh one, or the source's
/// for refs exactly the source's.
fn stamp_after(
    old: &ArrayMeta,
    changed: bool,
    stamp: CommitStamp,
) -> Option<CommitStamp> {
    if changed { Some(stamp) } else { old.refs_stamp }
}

/// One chunk of an array whose refs changed on both sides, compared three ways.
#[derive(Debug)]
pub(super) enum Compared {
    TakeSource(Option<ChunkPayload>),
    KeepTarget,
    Collision(ChunkCollision),
}

/// `ref_changes(base → source)` inside the merge's `grid`, with the target's ref
/// looked up for each changed coordinate, in key order.
pub(super) fn three_way<'a>(
    am: &'a Arc<AssetManager>,
    base: (&'a SnapshotV3, Option<&'a NodeRecord>),
    target: (&'a SnapshotV3, &'a NodeRecord),
    source: (&'a SnapshotV3, &'a NodeRecord),
    grid: &'a ArrayShape,
) -> BoxStream<'a, RepositoryResult<(Vec<u32>, Compared)>> {
    let (target_snap, t) = target;
    ref_changes(am, base, (source.0, Some(source.1)))
        .try_filter(move |(coords, _, _)| futures::future::ready(in_grid(grid, coords)))
        .try_chunks(am.ic3_config().merge_lookup_batch())
        .map_err(|e| e.1)
        .and_then(move |changes| async move {
            let coords: Vec<ChunkIndices> =
                changes.iter().map(|(c, _, _)| ChunkIndices(c.clone())).collect();
            let coords: Vec<&ChunkIndices> = coords.iter().collect();
            let targets = read::existing_chunk_refs(am, target_snap, t, &coords)
                .await
                .or_repository()?;
            let compared = changes
                .into_iter()
                .zip(targets)
                .map(|((coords, b, s), t)| Ok(compare(coords, b, t, s)));
            Ok(stream::iter(compared))
        })
        .try_flatten()
        .boxed()
}

fn compare(
    coords: Vec<u32>,
    base: Option<ChunkPayload>,
    target: Option<ChunkPayload>,
    source: Option<ChunkPayload>,
) -> (Vec<u32>, Compared) {
    let compared = if target == base {
        Compared::TakeSource(source)
    } else if target == source {
        Compared::KeepTarget
    } else {
        Compared::Collision(ChunkCollision {
            coords: ChunkIndices(coords.clone()),
            base,
            target,
            source,
        })
    };
    (coords, compared)
}

/// What a [`three_way`] detection walk found.
struct Detected {
    /// The count and the first collisions, in key order.
    collisions: Option<ChunkConflicts>,
    /// The chunks both sides changed the same way.
    kept: u64,
}

async fn detect(
    mut compared: BoxStream<'_, RepositoryResult<(Vec<u32>, Compared)>>,
) -> RepositoryResult<Detected> {
    let mut found = Detected { collisions: None, kept: 0 };
    while let Some((_, c)) = compared.try_next().await? {
        match c {
            Compared::TakeSource(_) => {}
            Compared::KeepTarget => found.kept += 1,
            Compared::Collision(collision) => {
                let found = found.collisions.get_or_insert_with(|| ChunkConflicts {
                    count: 0,
                    first: Vec::new(),
                });
                found.count += 1;
                if found.first.len() < ChunkConflicts::MAX_FIRST {
                    found.first.push(collision.coords);
                }
            }
        }
    }
    Ok(found)
}

/// Whether the target changed no more than `kept` chunks since the base. Without
/// collisions, the target's changes are then all among the source's, and the merged
/// refs are exactly the source's.
async fn target_changes_at_most(
    am: &Arc<AssetManager>,
    base: (&SnapshotV3, Option<&NodeRecord>),
    target: (&SnapshotV3, &NodeRecord),
    kept: u64,
) -> RepositoryResult<bool> {
    let mut changes = ref_changes(am, base, (target.0, Some(target.1)));
    let mut count = 0u64;
    while changes.try_next().await?.is_some() {
        count += 1;
        if count > kept {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Applies chunk-refs mutations in key-sorted batches (M5) to an evolving chunk-refs
/// root, starting with the target's. A batch rejects two mutations of one key and a
/// run whose range holds another mutation's key; a run whose range holds a key of the
/// tree fails, so a run meets the keys earlier batches wrote. Nothing else is checked
/// across batches: the callers keep keys apart. In one merge, no job emits two
/// mutations of one key, the jobs of different nodes touch different node ids, no job
/// writes in a run's range, and no merge deletes the refs of an array it puts
/// (`nodes::check_refs_kept`). A group shares one batcher among members whose written
/// key ranges (runs, the records' refs, the dropped refs) are pairwise disjoint
/// (`group::apply`).
pub(crate) struct RefsBatcher {
    am: Arc<AssetManager>,
    policy: TreePolicy,
    /// The target with the current chunk-refs root.
    snap: SnapshotV3,
    target_root: TreeRootData,
    pending: Vec<Mutation<ChunkPayload>>,
    /// Mutations per `cow::apply` (M5).
    batch: usize,
    discarded: bool,
}

impl RefsBatcher {
    pub(crate) fn new(
        am: Arc<AssetManager>,
        config: &RepositoryConfig,
        target: &SnapshotV3,
    ) -> RepositoryResult<Self> {
        let snap = SnapshotV3::new(target.data.clone()).or_repo()?;
        Ok(Self {
            am,
            policy: TreePolicy::for_tree(config.ic3(), TreeSel::ChunkRefs),
            target_root: target.data.chunk_refs.clone(),
            snap,
            pending: Vec::new(),
            batch: config.ic3().merge_refs_batch(),
            discarded: false,
        })
    }

    /// Flushes at `batch` mutations.
    pub(crate) async fn push(
        &mut self,
        m: Mutation<ChunkPayload>,
    ) -> RepositoryResult<()> {
        if self.discarded {
            return Ok(());
        }
        self.pending.push(m);
        if self.pending.len() >= self.batch {
            self.flush().await?;
        }
        Ok(())
    }

    /// Stops writing (M12): later pushes are dropped and [`RefsBatcher::finish`]
    /// returns the target's root.
    pub(super) fn discard(&mut self) {
        self.discarded = true;
        self.pending = Vec::new();
    }

    pub(super) fn discarded(&self) -> bool {
        self.discarded
    }

    async fn flush(&mut self) -> RepositoryResult<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let muts = in_key_order(std::mem::take(&mut self.pending)).or_repository()?;
        let reader = TreeReader::new(Arc::clone(&self.am), &self.snap);
        let outcome =
            cow::apply(&reader, &self.am, TreeSel::ChunkRefs, muts, &self.policy)
                .await
                .or_repository()?;
        self.snap.data.chunk_refs = outcome.root;
        Ok(())
    }

    pub(crate) async fn finish(mut self) -> RepositoryResult<TreeRootData> {
        if self.discarded {
            return Ok(self.target_root);
        }
        self.flush().await?;
        Ok(self.snap.data.chunk_refs)
    }
}

/// Mutations a job read ahead of its turn holds at most; a job with more runs in its
/// turn.
const AHEAD_MUTATIONS: usize = 10_000;

/// Where a job puts its chunk-refs mutations: the batcher in the job's turn, or a
/// bounded list ahead of it.
enum Sink<'a> {
    Batcher(&'a mut RefsBatcher),
    Ahead(&'a mut Vec<Mutation<ChunkPayload>>),
}

impl Sink<'_> {
    async fn push(&mut self, m: Mutation<ChunkPayload>) -> JobResult<()> {
        match self {
            Sink::Batcher(batcher) => Ok(batcher.push(m).await?),
            Sink::Ahead(muts) if muts.len() < AHEAD_MUTATIONS => {
                muts.push(m);
                Ok(())
            }
            Sink::Ahead(_) => Err(JobError::TooMany),
        }
    }
}

/// A job's error, or a job read ahead stopping at [`AHEAD_MUTATIONS`].
enum JobError {
    Repository(RepositoryError),
    TooMany,
}

impl From<RepositoryError> for JobError {
    fn from(e: RepositoryError) -> Self {
        JobError::Repository(e)
    }
}

type JobResult<T> = Result<T, JobError>;

/// The result of a job in its turn, which has no bound.
fn in_turn<T>(r: JobResult<T>) -> RepositoryResult<T> {
    r.map_err(|e| match e {
        JobError::Repository(e) => e,
        JobError::TooMany => {
            invalid("a refs job in its turn stopped at the read-ahead bound")
        }
    })
}

/// Applies the wanted changes `(coords, _, new ref)` to the target's array `rec`, whose
/// metadata is the merge's and whose refs are those of `old`, the target's.
/// Changes outside the final grid are dropped. In-record refs are placed again, for
/// refs blended from both sides. Returns the record with its new refs, and with
/// `stamp` if they differ from `old`'s.
#[expect(clippy::too_many_arguments)]
async fn apply_changes(
    am: &Arc<AssetManager>,
    target: &SnapshotV3,
    sink: &mut Sink<'_>,
    max_bytes: u64,
    rec: NodeRecord,
    old: &ArrayMeta,
    mut changes: BoxStream<'_, RepositoryResult<RefChange>>,
    stamp: CommitStamp,
) -> JobResult<NodeRecord> {
    let NodeRecord { key, id, doc, body } = rec;
    let RecordBody::Array(mut meta) = body else {
        return Err(invalid(format!("chunk refs of group {id}")).into());
    };
    let order = meta.key_order.clone();
    let order = order.as_deref();
    let shape = meta.shape.clone();
    let tree_key = |coords: &[u32]| chunk_refs_key(&id, coords, order).or_repo();
    let mutation = |coords: &[u32], new: Option<ChunkPayload>| {
        let key = tree_key(coords)?;
        Ok::<_, RepositoryError>(match new {
            Some(p) => Mutation::Put(key, p),
            None => Mutation::Delete(key),
        })
    };
    // the wanted changes are changes of the target's refs
    let mut changed = false;
    if matches!(old.refs, RecordRefs::InTree) {
        while let Some((coords, _, new)) = changes.try_next().await? {
            if in_grid(&shape, &coords) {
                changed = true;
                sink.push(mutation(&coords, new)?).await?;
            }
        }
        if shrinks(&old.shape, &shape) {
            for key in read::out_of_grid_keys(am, target, &id, order, &shape)
                .await
                .or_repository()?
            {
                changed = true;
                sink.push(Mutation::Delete(key)).await?;
            }
        }
    } else {
        // dense positions are of the old grid
        let before: BTreeMap<Vec<u32>, ChunkPayload> =
            record_refs(old).into_iter().collect();
        let mut refs = before.clone();
        refs.retain(|coords, _| in_grid(&shape, coords));
        // every packed ref takes at least one byte: past this many changes the
        // refs may not fit the record
        let limit = usize::try_from(max_bytes).unwrap_or(usize::MAX).saturating_add(1);
        let mut buffered = Vec::new();
        let mut overflow = false;
        while let Some((coords, _, new)) = changes.try_next().await? {
            if !in_grid(&shape, &coords) {
                continue;
            }
            buffered.push((coords, new));
            if buffered.len() > limit {
                overflow = true;
                break;
            }
        }
        if !overflow {
            for (coords, new) in buffered {
                match new {
                    Some(p) => refs.insert(coords, p),
                    None => refs.remove(&coords),
                };
            }
            changed = refs != before;
            meta.refs = match place(refs, &shape, order, max_bytes).or_repository()? {
                Placed::InRecord(refs) => refs,
                Placed::InTree(refs) => {
                    changed = true;
                    for (coords, p) in refs {
                        sink.push(Mutation::Put(tree_key(&coords)?, p)).await?;
                    }
                    RecordRefs::InTree
                }
            };
        } else {
            let mut rest = stream::iter(buffered.into_iter().map(Ok))
                .chain(changes.map_ok(|(coords, _, new)| (coords, new)));
            while let Some((coords, new)) = rest.try_next().await? {
                if in_grid(&shape, &coords) {
                    refs.remove(&coords);
                    // an in-record array has no keys in the tree to delete
                    if let Some(p) = new {
                        sink.push(Mutation::Put(tree_key(&coords)?, p)).await?;
                    }
                }
            }
            for (coords, p) in refs {
                sink.push(Mutation::Put(tree_key(&coords)?, p)).await?;
            }
            changed = true;
            meta.refs = RecordRefs::InTree;
        }
    }
    meta.refs_stamp = stamp_after(old, changed, stamp);
    Ok(NodeRecord { key, id, doc, body: RecordBody::Array(meta) })
}

/// Puts every ref of the source's in-tree array `s` under its key.
async fn copy_all(
    am: &Arc<AssetManager>,
    source: &SnapshotV3,
    sink: &mut Sink<'_>,
    s: &NodeRecord,
) -> JobResult<()> {
    let order = array_meta(s)?.key_order.as_deref();
    let mut chunks = pin!(read::existing_chunks(am, source, s.clone()));
    while let Some((coords, p)) = chunks.try_next().await.or_repository()? {
        let key = chunk_refs_key(&s.id, &coords.0, order).or_repo()?;
        sink.push(Mutation::Put(key, p)).await?;
    }
    Ok(())
}

/// Gives `rec`, a node new in the merge, the refs of the source's array `s` inside
/// its grid, which differs from `s`'s.
async fn copy_regridded(
    snaps: &Snapshots<'_>,
    sink: &mut Sink<'_>,
    max_bytes: u64,
    stamp: CommitStamp,
    rec: NodeRecord,
    s: &NodeRecord,
) -> JobResult<NodeRecord> {
    // a node new to the target: its refs get the merge's stamp, even when empty
    let none = ArrayMeta {
        refs: RecordRefs::Sparse(Vec::new()),
        refs_stamp: Some(stamp),
        ..array_meta(&rec)?.clone()
    };
    let changes = ref_changes(snaps.am, (snaps.source, None), (snaps.source, Some(s)));
    apply_changes(snaps.am, snaps.target, sink, max_bytes, rec, &none, changes, stamp)
        .await
}

/// Gives the target's array `rec` (the merge's metadata) exactly the refs of the
/// source's `s`, in the source's placement, with the source's stamp if they differ
/// from the target's (M7); `stamp` if the source has none. `t` is the target's record
/// of the same node. `from` holds the same refs as the target: for in-tree refs on
/// both sides, `ref_changes(from → source)` turns the target's tree into the source's.
#[expect(clippy::too_many_arguments)]
async fn take_source(
    snaps: &Snapshots<'_>,
    sink: &mut Sink<'_>,
    max_bytes: u64,
    stamp: CommitStamp,
    rec: NodeRecord,
    t: &NodeRecord,
    s: &NodeRecord,
    from: (&SnapshotV3, Option<&NodeRecord>),
) -> JobResult<NodeRecord> {
    let (old, src) = (array_meta(t)?, array_meta(s)?);
    if rec.id != t.id || rec.id != s.id {
        return Err(invalid(format!(
            "the source's refs of {} for node {}",
            s.id, rec.id
        ))
        .into());
    }
    let NodeRecord { key, id, doc, body } = rec;
    let RecordBody::Array(mut meta) = body else {
        return Err(invalid(format!("chunk refs of group {id}")).into());
    };
    if meta.shape != src.shape {
        return Err(
            invalid(format!("the source's refs of {id} under another shape")).into()
        );
    }
    let stamp = src.refs_stamp.unwrap_or(stamp);
    match (&old.refs, &src.refs) {
        (RecordRefs::InTree, RecordRefs::InTree) => {
            let changes = ref_changes(snaps.am, from, (snaps.source, Some(s)));
            let rec = NodeRecord { key, id, doc, body: RecordBody::Array(meta) };
            return apply_changes(
                snaps.am,
                snaps.target,
                sink,
                max_bytes,
                rec,
                old,
                changes,
                stamp,
            )
            .await;
        }
        (_, RecordRefs::InTree) => {
            // an in-record array has no keys in the tree
            copy_all(snaps.am, snaps.source, sink, s).await?;
            meta.refs_stamp = Some(stamp);
        }
        (old_refs, _) => {
            let changed = match old_refs {
                RecordRefs::InTree => {
                    let (lo, hi) = chunk_refs_range(&id);
                    sink.push(Mutation::DeleteRange(lo, hi)).await?;
                    true
                }
                _ => record_refs(old) != record_refs(src),
            };
            meta.refs_stamp = stamp_after(old, changed, stamp);
        }
    }
    meta.refs = src.refs.clone();
    Ok(NodeRecord { key, id, doc, body: RecordBody::Array(meta) })
}

/// The source's in-tree arrays created since the base, by id.
pub(super) fn created_in_tree(base: &SnapshotV3, triples: &[Triple]) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = triples
        .iter()
        .filter_map(|t| t.source.as_ref())
        .filter(|s| in_tree(s) && node_generation(&s.id) >= base.data.generation)
        .map(|s| s.id.clone())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// The id in `created` of the array `plan` copies whole: the source's in-tree refs,
/// for a record of the source's node and shape.
fn copied_whole<'c>(created: &'c [NodeId], plan: &Planned) -> Option<&'c NodeId> {
    let (RefsJob::CopyAll, NodeAction::Put(rec), Some(s)) =
        (plan.job, &plan.action, &plan.triple.source)
    else {
        return None;
    };
    let same_shape = match (&rec.body, &s.body) {
        (RecordBody::Array(r), RecordBody::Array(m)) => r.shape == m.shape,
        _ => false,
    };
    if !(in_tree(s) && rec.id == s.id && same_shape) {
        return None;
    }
    created.binary_search(&s.id).ok().and_then(|i| created.get(i))
}

/// The commit stamp an id starts with.
fn stamp_of(id: &NodeId) -> &[u8] {
    &id.0[..12]
}

/// Marks the plans that copy a created array whole as `InRun` and returns the key
/// range of each run of consecutive such arrays in `created`. A run has one commit
/// stamp: target ids of another stamp may sort between two stamps' ids. A run copies
/// the source's keys as stored; this equals the per-ref copy because shrinking an
/// array deletes its out-of-grid refs.
pub(super) fn plan_runs(
    created: &[NodeId],
    planned: &mut [Planned],
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let copied: HashMap<&NodeId, usize> = planned
        .iter()
        .enumerate()
        .filter_map(|(i, plan)| copied_whole(created, plan).map(|id| (id, i)))
        .collect();
    let runs = created
        .split(|id| !copied.contains_key(id))
        .flat_map(|ids| ids.chunk_by(|a, b| stamp_of(a) == stamp_of(b)))
        .filter_map(|run| {
            Some((chunk_refs_range(run.first()?).0, chunk_refs_range(run.last()?).1))
        })
        .collect();
    for i in copied.into_values() {
        if let Some(plan) = planned.get_mut(i) {
            plan.job = RefsJob::InRun;
        }
    }
    runs
}

/// The stored size from which a leaf run keeps a source leaf by id.
pub(crate) fn reuse_threshold(config: &RepositoryConfig) -> u64 {
    cow::small_leaf_bytes(TreePolicy::for_tree(config.ic3(), TreeSel::ChunkRefs).leaf)
}

/// The leaf runs of `source`'s chunk-refs tree over `ranges`, keeping leaves that
/// store at least `min_stored` bytes by id.
pub(super) async fn walk_runs(
    am: &Arc<AssetManager>,
    source: &SnapshotV3,
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
    min_stored: u64,
) -> RepositoryResult<Vec<LeafRun<ChunkPayload>>> {
    let reader = TreeReader::new(Arc::clone(am), source);
    let mut runs = Vec::with_capacity(ranges.len());
    for (lo, hi) in ranges {
        runs.push(leaf_run(&reader, TreeSel::ChunkRefs, lo, hi, min_stored).await?);
    }
    Ok(runs)
}

/// Pushes `runs` into `batcher`, in order.
pub(super) async fn push_runs(
    batcher: &mut RefsBatcher,
    runs: Vec<LeafRun<ChunkPayload>>,
) -> RepositoryResult<()> {
    for run in runs {
        batcher.push(Mutation::Run(run)).await?;
    }
    Ok(())
}

/// The chunk-refs key ranges the refs jobs of `planned` may write: those of the array
/// records put by a plan whose refs aren't in a run, and those of the arrays whose
/// refs are dropped.
pub(super) fn job_ranges(
    planned: &[Planned],
) -> impl Iterator<Item = (Vec<u8>, Vec<u8>)> + '_ {
    planned.iter().flat_map(|plan| {
        let put = match (&plan.action, plan.job) {
            (_, RefsJob::InRun) => None,
            (NodeAction::Put(rec), _) if matches!(rec.body, RecordBody::Array(_)) => {
                Some(&rec.id)
            }
            _ => None,
        };
        put.into_iter().chain(plan.drop_refs.as_ref()).map(chunk_refs_range)
    })
}

/// What a job read ahead of its turn.
pub(super) struct Ahead {
    /// A `ThreeWay` job's detection walk.
    detected: Option<Detected>,
    /// The job's mutations and its action's record; `None` when it runs in its turn:
    /// a conflict was already unresolved, the resolver is needed, or it has more than
    /// [`AHEAD_MUTATIONS`]. Its error is reported only if the job runs in its turn.
    applied: Option<RepositoryResult<(Vec<Mutation<ChunkPayload>>, NodeAction)>>,
}

/// Reads the refs job of `plan` ahead of its turn, concurrently with other jobs
/// (review 1 F10): a `ThreeWay` job's detection walk and, unless it needs the
/// resolver, the job's mutations up to a bound. Writes nothing; errors are the
/// detection's.
pub(super) async fn read_ahead(
    snaps: &Snapshots<'_>,
    max_bytes: u64,
    stamp: CommitStamp,
    discarded: &AtomicBool,
    plan: Planned,
) -> (Planned, RepositoryResult<Ahead>) {
    let ahead = read_plan(snaps, max_bytes, stamp, discarded, &plan).await;
    (plan, ahead)
}

async fn read_plan(
    snaps: &Snapshots<'_>,
    max_bytes: u64,
    stamp: CommitStamp,
    discarded: &AtomicBool,
    plan: &Planned,
) -> RepositoryResult<Ahead> {
    let Planned { triple, action, job, .. } = plan;
    let detected = match job {
        RefsJob::ThreeWay => {
            let (t, s) = sides(triple)?;
            let grid = array_meta(put_record(action, t)?)?.shape.clone();
            let b = triple.base.as_ref();
            let walk = three_way(
                snaps.am,
                (snaps.base, b),
                (snaps.target, t),
                (snaps.source, s),
                &grid,
            );
            Some(detect(walk).await?)
        }
        _ => None,
    };
    let collisions = detected.as_ref().is_some_and(|d| d.collisions.is_some());
    if collisions || discarded.load(Ordering::Relaxed) {
        return Ok(Ahead { detected, applied: None });
    }
    let mut muts = Vec::new();
    let mut action = action.clone();
    let mut sink = Sink::Ahead(&mut muts);
    let done = match &detected {
        Some(d) => three_way_apply(
            snaps,
            &mut sink,
            max_bytes,
            stamp,
            triple,
            &mut action,
            d.kept,
            None,
        )
        .await
        .map(|_| ()),
        None => {
            run_refs_job(snaps, &mut sink, max_bytes, stamp, triple, &mut action, *job)
                .await
        }
    };
    let applied = match done {
        Ok(()) => Some(Ok((muts, action))),
        Err(JobError::TooMany) => None,
        Err(JobError::Repository(e)) => Some(Err(e)),
    };
    Ok(Ahead { detected, applied })
}

/// Runs the refs job of `plan` in its turn, from what [`read_ahead`] read, and its
/// deletion of in-tree refs; the job may change the action's record. A `ThreeWay`
/// job with collisions asks `resolving` and may change the plan;
/// it returns the collisions left unresolved, and writes nothing then. Refs the
/// merge changes get `stamp` (M7).
pub(super) async fn run_job(
    snaps: &Snapshots<'_>,
    batcher: &mut RefsBatcher,
    resolving: &mut Resolving<'_>,
    max_bytes: u64,
    stamp: CommitStamp,
    plan: &mut Planned,
    ahead: RepositoryResult<Ahead>,
) -> RepositoryResult<Option<ChunkConflicts>> {
    match run_without_resolver(snaps, batcher, max_bytes, stamp, plan, ahead?).await? {
        None => Ok(None),
        Some(detected) => {
            three_way_job(snaps, batcher, resolving, max_bytes, stamp, plan, detected)
                .await
        }
    }
}

/// Runs the refs jobs of plans without a `ThreeWay` job into `batcher`, in order,
/// reading ahead as [`run_job`]'s caller does; a `ThreeWay` job is `invalid`.
pub(super) async fn run_plain_jobs(
    snaps: &Snapshots<'_>,
    batcher: &mut RefsBatcher,
    max_bytes: u64,
    stamp: CommitStamp,
    planned: Vec<Planned>,
) -> RepositoryResult<Vec<Planned>> {
    let three_way = || invalid("a three-way refs job among plain jobs");
    if planned.iter().any(|plan| plan.job == RefsJob::ThreeWay) {
        return Err(three_way());
    }
    // nothing here discards the batcher
    let discarded = AtomicBool::new(batcher.discarded());
    let mut jobs = pin!(
        stream::iter(planned)
            .map(|plan| ic_boxed!(read_ahead(snaps, max_bytes, stamp, &discarded, plan)))
            .buffered(REFS_COMPARISONS)
    );
    let mut done = Vec::new();
    while let Some((mut plan, ahead)) = jobs.next().await {
        let run =
            run_without_resolver(snaps, batcher, max_bytes, stamp, &mut plan, ahead?);
        if run.await?.is_some() {
            return Err(three_way());
        }
        done.push(plan);
    }
    Ok(done)
}

/// The part of a job's turn that needs no resolver: its deletion of in-tree refs,
/// then what [`read_ahead`] read, or else a job other than `ThreeWay`. Returns the
/// detection of a `ThreeWay` job still to run.
async fn run_without_resolver(
    snaps: &Snapshots<'_>,
    batcher: &mut RefsBatcher,
    max_bytes: u64,
    stamp: CommitStamp,
    plan: &mut Planned,
    ahead: Ahead,
) -> RepositoryResult<Option<Detected>> {
    let Ahead { detected, applied } = ahead;
    if let Some(id) = plan.drop_refs.as_ref() {
        let (lo, hi) = chunk_refs_range(id);
        batcher.push(Mutation::DeleteRange(lo, hi)).await?;
    }
    // M12: nothing is written once a conflict is unresolved; collisions are still
    // reported
    let detected = match detected {
        None if batcher.discarded() => return Ok(None),
        Some(d) if batcher.discarded() && d.collisions.is_none() => return Ok(None),
        detected => detected,
    };
    if let Some(applied) = applied {
        let (muts, done) = applied?;
        for m in muts {
            batcher.push(m).await?;
        }
        plan.action = done;
        return Ok(None);
    }
    match detected {
        None => {
            let Planned { triple, action, job, .. } = plan;
            let mut sink = Sink::Batcher(batcher);
            let done =
                run_refs_job(snaps, &mut sink, max_bytes, stamp, triple, action, *job);
            in_turn(done.await)?;
            Ok(None)
        }
        Some(detected) => Ok(Some(detected)),
    }
}

/// The target's and the source's records of a refs job.
fn sides(triple: &Triple) -> RepositoryResult<(&NodeRecord, &NodeRecord)> {
    triple
        .target
        .as_ref()
        .zip(triple.source.as_ref())
        .ok_or_else(|| invalid("a refs job without target or source record"))
}

/// The record a refs job gives its refs to.
fn put_record<'a>(
    action: &'a NodeAction,
    t: &NodeRecord,
) -> RepositoryResult<&'a NodeRecord> {
    match action {
        NodeAction::Put(rec) => Ok(rec),
        _ => Err(invalid(format!("a refs job for {} without a record", t.id))),
    }
}

/// A refs job other than `ThreeWay`.
async fn run_refs_job(
    snaps: &Snapshots<'_>,
    sink: &mut Sink<'_>,
    max_bytes: u64,
    stamp: CommitStamp,
    triple: &Triple,
    action: &mut NodeAction,
    job: RefsJob,
) -> JobResult<()> {
    let Triple { base: b, target: t, source: s, .. } = triple;
    let (b, t, s) = (b.as_ref(), t.as_ref(), s.as_ref());
    match job {
        RefsJob::None => {
            // only the source's shape changed: its in-record refs are the target's,
            // placed for that shape (dense positions depend on it)
            if let NodeAction::Put(rec) = action
                && let (Some(t), Some(s)) = (t, s)
                && let (RecordBody::Array(new), RecordBody::Array(old)) =
                    (&rec.body, &t.body)
                && rec.id == t.id
                && !matches!(old.refs, RecordRefs::InTree)
                && new.shape != old.shape
            {
                *rec = take_source(
                    snaps,
                    sink,
                    max_bytes,
                    stamp,
                    rec.clone(),
                    t,
                    s,
                    (snaps.base, b),
                )
                .await?;
            }
        }
        RefsJob::CopyAll => {
            let s = s.ok_or_else(|| invalid("a copy without a source record"))?;
            match action {
                NodeAction::Put(rec)
                    if array_meta(rec)?.shape != array_meta(s)?.shape =>
                {
                    *rec = copy_regridded(snaps, sink, max_bytes, stamp, rec.clone(), s)
                        .await?;
                }
                _ if in_tree(s) => copy_all(snaps.am, snaps.source, sink, s).await?,
                _ => {}
            }
        }
        RefsJob::Regrid => {
            let t = t.ok_or_else(|| invalid("a regrid without a target record"))?;
            let NodeAction::Put(rec) = action else {
                return Err(
                    invalid(format!("a regrid of {} without a record", t.id)).into()
                );
            };
            let old = array_meta(t)?;
            if array_meta(rec)?.shape != old.shape {
                let none = stream::empty().boxed();
                *rec = apply_changes(
                    snaps.am,
                    snaps.target,
                    sink,
                    max_bytes,
                    rec.clone(),
                    old,
                    none,
                    stamp,
                )
                .await?;
            }
        }
        RefsJob::FromSource | RefsJob::ReplaceWithSource => {
            let (t, s) = t
                .zip(s)
                .ok_or_else(|| invalid("a refs job without target or source record"))?;
            let NodeAction::Put(rec) = action else {
                return Err(
                    invalid(format!("a refs job for {} without a record", t.id)).into()
                );
            };
            // the target's refs are the base's (FromSource) or its own
            let from = match job {
                RefsJob::FromSource => (snaps.base, b),
                _ => (snaps.target, Some(t)),
            };
            *rec = take_source(snaps, sink, max_bytes, stamp, rec.clone(), t, s, from)
                .await?;
        }
        RefsJob::ThreeWay => {
            return Err(invalid("a three-way refs job without its detection").into());
        }
        // the merge puts the run before the jobs
        RefsJob::InRun => {}
    }
    Ok(())
}

/// A `ThreeWay` job in its turn, after its detection walk: the resolver for its
/// collisions, then the merged refs.
async fn three_way_job(
    snaps: &Snapshots<'_>,
    batcher: &mut RefsBatcher,
    resolving: &mut Resolving<'_>,
    max_bytes: u64,
    stamp: CommitStamp,
    plan: &mut Planned,
    detected: Detected,
) -> RepositoryResult<Option<ChunkConflicts>> {
    let Planned { triple, action, job, .. } = plan;
    let (t, s) = sides(triple)?;
    let Detected { collisions, kept } = detected;
    let Some(found) = collisions else {
        if !batcher.discarded() {
            let mut sink = Sink::Batcher(batcher);
            let applied = three_way_apply(
                snaps, &mut sink, max_bytes, stamp, triple, action, kept, None,
            );
            in_turn(applied.await)?;
        }
        return Ok(None);
    };
    let path = path_from_node_key(&triple.key).or_repo()?;
    let answer = match resolving.asked(&triple.key) {
        Some(NodeResolution::Inspect) => NodeResolution::Inspect,
        Some(other) => {
            return Err(invalid(format!(
                "chunks of {path} merged after the node answer {other:?}"
            )));
        }
        None => {
            let conflict = NodeConflict {
                path: &path,
                cause: Cause::SameChunks,
                base: triple.base.as_ref().map(NodeRecord::node_type),
                target: Some(t.node_type()),
                source: Some(s.node_type()),
            };
            resolving.node(&triple.key, &conflict).await?
        }
    };
    let chunks = match answer {
        NodeResolution::Fail => return Ok(Some(found)),
        NodeResolution::TakeTarget => {
            *action = NodeAction::Keep;
            return Ok(None);
        }
        NodeResolution::TakeSource => {
            *action = NodeAction::Put(s.clone());
            *job = RefsJob::ReplaceWithSource;
            if !batcher.discarded() {
                let from = (snaps.target, Some(t));
                let mut sink = Sink::Batcher(batcher);
                let rec = take_source(
                    snaps,
                    &mut sink,
                    max_bytes,
                    stamp,
                    s.clone(),
                    t,
                    s,
                    from,
                );
                *action = NodeAction::Put(in_turn(rec.await)?);
            }
            return Ok(None);
        }
        NodeResolution::Inspect => {
            let grid = array_meta(put_record(action, t)?)?.shape.clone();
            let collisions = three_way(
                snaps.am,
                (snaps.base, triple.base.as_ref()),
                (snaps.target, t),
                (snaps.source, s),
                &grid,
            )
            .try_filter_map(|(_, c)| {
                futures::future::ready(Ok(match c {
                    Compared::Collision(c) => Some(c),
                    _ => None,
                }))
            })
            .map_err(|e| Box::new(e) as SolverError)
            .boxed();
            let conflict = ChunksConflict { path: &path, node_id: &t.id, collisions };
            resolving.chunks(conflict).await?
        }
    };
    if chunks == ChunksResolution::Fail {
        return Ok(Some(found));
    }
    let resolved = Some(Resolved {
        chunks,
        count: found.count,
        path: &path,
        resolving: &*resolving,
    });
    let failed = if batcher.discarded() {
        // nothing is written; asking chunk by chunk finds whether it fails
        if chunks == ChunksResolution::PerChunk {
            let failed = AtomicBool::new(false);
            let grid = array_meta(put_record(action, t)?)?.shape.clone();
            let base = triple.base.as_ref();
            let mut asked = wanted(snaps, base, (t, s), &grid, resolved, &failed);
            while asked.try_next().await?.is_some() {}
            failed.load(Ordering::Relaxed)
        } else {
            false
        }
    } else {
        let mut sink = Sink::Batcher(batcher);
        let applied = three_way_apply(
            snaps, &mut sink, max_bytes, stamp, triple, action, kept, resolved,
        );
        in_turn(applied.await)?
    };
    Ok(failed.then_some(found))
}

/// How a `ThreeWay` job's collisions were resolved.
#[derive(Clone, Copy)]
struct Resolved<'a, 'r> {
    chunks: ChunksResolution,
    /// The number of collisions.
    count: u64,
    path: &'a Path,
    /// Asked chunk by chunk for `PerChunk`.
    resolving: &'a Resolving<'r>,
}

/// The changes a `ThreeWay` job applies to the target's refs, asking chunk by chunk
/// for `PerChunk`; sets `failed` and stops at a `Fail`.
fn wanted<'a, 'r: 'a>(
    snaps: &'a Snapshots<'a>,
    base: Option<&'a NodeRecord>,
    (t, s): (&'a NodeRecord, &'a NodeRecord),
    grid: &'a ArrayShape,
    resolved: Option<Resolved<'a, 'r>>,
    failed: &'a AtomicBool,
) -> BoxStream<'a, RepositoryResult<RefChange>> {
    try_stream! {
        let mut compared =
            three_way(snaps.am, (snaps.base, base), (snaps.target, t), (snaps.source, s), grid);
        while let Some((coords, c)) = compared.try_next().await? {
            let new = match c {
                Compared::TakeSource(new) => new,
                Compared::KeepTarget => continue,
                Compared::Collision(c) => match resolved.map(|r| (r.chunks, r)) {
                    Some((ChunksResolution::TakeTarget, _)) => continue,
                    Some((ChunksResolution::TakeSource, _)) => c.source,
                    Some((ChunksResolution::PerChunk, r)) => {
                        let array = ArrayRef { path: r.path, node_id: &t.id };
                        match r.resolving.chunk(&array, &c).await? {
                            ChunkResolution::TakeTarget => continue,
                            ChunkResolution::TakeSource => c.source,
                            ChunkResolution::Fail => {
                                failed.store(true, Ordering::Relaxed);
                                break;
                            }
                        }
                    }
                    _ => Err::<Option<ChunkPayload>, _>(invalid(format!(
                        "an unresolved chunk collision at {:?} in {}",
                        c.coords, t.id
                    )))?,
                },
            };
            yield (coords, None, new);
        }
    }
    .boxed()
}

/// Gives a `ThreeWay` job's record its merged refs; whether a chunk's resolution
/// failed.
#[expect(clippy::too_many_arguments)]
async fn three_way_apply(
    snaps: &Snapshots<'_>,
    sink: &mut Sink<'_>,
    max_bytes: u64,
    stamp: CommitStamp,
    triple: &Triple,
    action: &mut NodeAction,
    kept: u64,
    resolved: Option<Resolved<'_, '_>>,
) -> JobResult<bool> {
    let (t, s) = sides(triple)?;
    let NodeAction::Put(rec) = action else {
        return Err(invalid(format!("a refs job for {} without a record", t.id)).into());
    };
    let grid = array_meta(rec)?.shape.clone();
    // refs that are exactly the source's keep its placement; in-tree on both sides
    // it is the same, and the target's changes aren't walked again only to keep the
    // source's stamp
    let placement_may_differ = !(in_tree(t) && in_tree(s));
    let shape_is_source = grid == array_meta(s)?.shape;
    let all_from_source = match resolved {
        None => Some(kept),
        Some(Resolved { chunks: ChunksResolution::TakeSource, count, .. }) => {
            Some(kept.saturating_add(count))
        }
        Some(_) => None,
    };
    let exact = match all_from_source {
        Some(n) if shape_is_source && placement_may_differ => {
            target_changes_at_most(
                snaps.am,
                (snaps.base, triple.base.as_ref()),
                (snaps.target, t),
                n,
            )
            .await?
        }
        _ => false,
    };
    let failed = AtomicBool::new(false);
    *rec = if exact {
        let from = (snaps.target, Some(t));
        take_source(snaps, sink, max_bytes, stamp, rec.clone(), t, s, from).await?
    } else {
        // FIXME(ic3): no way to treat any chunk change on both sides of an array as
        // a conflict (a stricter merge mode); neither the default nor a resolver can
        // detect it, since resolvers only see collisions
        let changes =
            wanted(snaps, triple.base.as_ref(), (t, s), &grid, resolved, &failed);
        apply_changes(
            snaps.am,
            snaps.target,
            sink,
            max_bytes,
            rec.clone(),
            array_meta(t)?,
            changes,
            stamp,
        )
        .await?
    };
    Ok(failed.load(Ordering::Relaxed))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::{
        Repository,
        format::{
            format_constants::SpecVersionBin,
            v3::{ids::node_id, keys::node_key, page::SnapshotData},
        },
        ic3::merge::nodes::{Classified, classify, source_changes},
        new_in_memory_storage,
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// A committed snapshot and the record of its array `/a`.
    async fn base_and_array()
    -> Result<(Arc<SnapshotV3>, NodeRecord), Box<dyn std::error::Error>> {
        let repo = Repository::create(new_in_memory_storage().await?)
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let array =
            br#"{"zarr_format":3,"node_type":"array","shape":[2],"data_type":"int32",
            "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1]}},
            "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
            "fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}"#;
        let mut s = repo.writable_session("main").await?;
        let shape = ArrayShape::new([(2, 1)]).ok_or("shape")?;
        s.add_array(Path::new("/a")?, shape, None, Bytes::from_static(array)).await?;
        let m = s.commit("m").execute().await?;
        let am = repo.asset_manager();
        let base = am.fetch_snapshot_v3(&m).await?;
        let a =
            read::existing_record(am, &base, &Path::new("/a")?).await?.ok_or("no /a")?;
        Ok((base, a))
    }

    /// The array `template` at `/n{i}` with id `id` and refs `refs`.
    fn array(template: &NodeRecord, i: u32, id: NodeId, refs: RecordRefs) -> NodeRecord {
        let RecordBody::Array(meta) = &template.body else { panic!("not an array") };
        NodeRecord {
            key: node_key(&Path::new(&format!("/n{i}")).expect("path")),
            id,
            doc: Arc::clone(&template.doc),
            body: RecordBody::Array(ArrayMeta { refs, ..meta.clone() }),
        }
    }

    /// The source's creation of `s`, planned as the table plans it.
    fn created(s: &NodeRecord) -> Planned {
        Planned {
            triple: Triple {
                key: s.key.clone(),
                base: None,
                target: None,
                source: Some(s.clone()),
            },
            action: NodeAction::Put(s.clone()),
            job: if in_tree(s) { RefsJob::CopyAll } else { RefsJob::None },
            drop_refs: None,
        }
    }

    fn range(first: &NodeId, last: &NodeId) -> (Vec<u8>, Vec<u8>) {
        (chunk_refs_range(first).0, chunk_refs_range(last).1)
    }

    fn jobs(planned: &[Planned]) -> Vec<RefsJob> {
        planned.iter().map(|p| p.job).collect()
    }

    #[tokio::test]
    async fn plan_runs_of_consecutive_created_arrays() -> TestResult {
        let (base, a) = base_and_array().await?;
        let generation = base.data.generation;
        let stamp = CommitStamp::new(generation, 7)?;
        let ids: Vec<NodeId> = (0..3).map(|i| node_id(&stamp, i)).collect();
        let records: Vec<NodeRecord> = ids
            .iter()
            .zip(0..)
            .map(|(id, i)| array(&a, i, id.clone(), RecordRefs::InTree))
            .collect();
        let triples: Vec<Triple> = records.iter().map(|r| created(r).triple).collect();

        // all copied whole: one run
        let created_ids = created_in_tree(&base, &triples);
        assert_eq!(created_ids, ids);
        let mut planned: Vec<Planned> = records.iter().map(created).collect();
        assert_eq!(plan_runs(&created_ids, &mut planned), [range(&ids[0], &ids[2])]);
        assert_eq!(jobs(&planned), [RefsJob::InRun; 3]);

        // the middle one in-record: not created in the tree, the run spans it
        let mut middle_in_record = records.clone();
        middle_in_record[1] =
            array(&a, 1, ids[1].clone(), RecordRefs::Sparse(Vec::new()));
        let triples: Vec<Triple> =
            middle_in_record.iter().map(|r| created(r).triple).collect();
        let created_ids = created_in_tree(&base, &triples);
        assert_eq!(created_ids, [ids[0].clone(), ids[2].clone()]);
        let mut planned: Vec<Planned> = middle_in_record.iter().map(created).collect();
        assert_eq!(plan_runs(&created_ids, &mut planned), [range(&ids[0], &ids[2])]);
        assert_eq!(jobs(&planned), [RefsJob::InRun, RefsJob::None, RefsJob::InRun]);

        // the middle one merged three ways: two runs
        let created_ids = created_in_tree(
            &base,
            &records.iter().map(|r| created(r).triple).collect::<Vec<_>>(),
        );
        let mut planned: Vec<Planned> = records.iter().map(created).collect();
        planned[1].job = RefsJob::ThreeWay;
        assert_eq!(
            plan_runs(&created_ids, &mut planned),
            [range(&ids[0], &ids[0]), range(&ids[2], &ids[2])]
        );
        assert_eq!(jobs(&planned), [RefsJob::InRun, RefsJob::ThreeWay, RefsJob::InRun]);

        // the middle one taken with another shape: two runs
        let mut planned: Vec<Planned> = records.iter().map(created).collect();
        if let NodeAction::Put(NodeRecord { body: RecordBody::Array(meta), .. }) =
            &mut planned[1].action
        {
            meta.shape = ArrayShape::new([(4, 1)]).ok_or("shape")?;
        }
        assert_eq!(
            plan_runs(&created_ids, &mut planned),
            [range(&ids[0], &ids[0]), range(&ids[2], &ids[2])]
        );
        assert_eq!(jobs(&planned), [RefsJob::InRun, RefsJob::CopyAll, RefsJob::InRun]);
        Ok(())
    }

    #[tokio::test]
    async fn plan_runs_skip_arrays_older_than_the_base() -> TestResult {
        let (base, a) = base_and_array().await?;
        let generation = base.data.generation;
        let older =
            CommitStamp::new(generation.checked_sub(1).ok_or("generation 0")?, 7)?;
        let newer = CommitStamp::new(generation, 7)?;
        let old = array(&a, 0, node_id(&older, 0), RecordRefs::InTree);
        let new = array(&a, 1, node_id(&newer, 0), RecordRefs::InTree);
        let triples = [created(&old).triple, created(&new).triple];
        let created_ids = created_in_tree(&base, &triples);
        assert_eq!(created_ids, std::slice::from_ref(&new.id));
        let mut planned = vec![created(&old), created(&new)];
        assert_eq!(plan_runs(&created_ids, &mut planned), [range(&new.id, &new.id)]);
        assert_eq!(jobs(&planned), [RefsJob::CopyAll, RefsJob::InRun]);
        Ok(())
    }

    /// Ids the target created can sort between two source commits' ids: a run has
    /// one commit stamp, so their refs and their `drop_refs` ranges stay outside.
    #[tokio::test]
    async fn plan_runs_end_at_a_new_commit_stamp() -> TestResult {
        let (base, a) = base_and_array().await?;
        let generation = base.data.generation;
        let first = CommitStamp::new(generation, 5)?;
        let target = CommitStamp::new(generation, 9)?;
        let second = CommitStamp::new(generation + 1, 5)?;
        let x = array(&a, 0, node_id(&first, 0), RecordRefs::InTree);
        let y = array(&a, 1, node_id(&second, 0), RecordRefs::InTree);
        let t = array(&a, 2, node_id(&target, 0), RecordRefs::InTree);
        assert!(x.id < t.id && t.id < y.id);

        // the source puts its array over the target's at the key of `t`, dropping its refs
        let over_t = array(&a, 2, node_id(&first, 1), RecordRefs::InTree);
        let mut replace = created(&over_t);
        replace.triple.target = Some(t.clone());
        replace.drop_refs = Some(t.id.clone());

        let mut planned = vec![created(&x), created(&y), replace];
        let triples: Vec<Triple> = planned.iter().map(|p| p.triple.clone()).collect();
        let created_ids = created_in_tree(&base, &triples);
        assert_eq!(created_ids, [x.id.clone(), over_t.id.clone(), y.id.clone()]);
        let runs = plan_runs(&created_ids, &mut planned);
        assert_eq!(runs, [range(&x.id, &over_t.id), range(&y.id, &y.id)]);
        assert_eq!(jobs(&planned), [RefsJob::InRun; 3]);
        let (t_lo, t_hi) = chunk_refs_range(&t.id);
        assert!(runs.iter().all(|(lo, hi)| t_hi <= *lo || *hi <= t_lo), "{runs:?}");
        Ok(())
    }

    /// Plain jobs give the merge the source's refs; a `ThreeWay` job among them is a
    /// caller mistake.
    #[tokio::test]
    async fn run_plain_jobs_copy_the_sources_refs() -> TestResult {
        const ROWS: u32 = 300;
        let repo = Repository::create(new_in_memory_storage().await?)
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let mut s = repo.writable_session("main").await?;
        let group = br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#;
        s.add_group(Path::root(), Bytes::from_static(group)).await?;
        let m = s.commit("m").execute().await?;
        let array = format!(
            r#"{{"zarr_format":3,"node_type":"array","shape":[{ROWS}],"data_type":"int32",
            "chunk_grid":{{"name":"regular","configuration":{{"chunk_shape":[1]}}}},
            "chunk_key_encoding":{{"name":"default","configuration":{{"separator":"/"}}}},
            "fill_value":0,"codecs":[{{"name":"bytes"}}],"attributes":{{}}}}"#
        );
        let mut s = repo.writable_session("main").await?;
        let shape = ArrayShape::new([(u64::from(ROWS), ROWS)]).ok_or("shape")?;
        s.add_array(Path::new("/a")?, shape, None, Bytes::from(array)).await?;
        for i in 0..ROWS {
            let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
            s.set_chunk_ref(Path::new("/a")?, ChunkIndices(vec![i]), Some(payload))
                .await?;
        }
        let d = s.commit("d").execute().await?;

        let am = repo.asset_manager();
        let (base, source) =
            (am.fetch_snapshot_v3(&m).await?, am.fetch_snapshot_v3(&d).await?);
        let snaps = Snapshots { am, base: &base, target: &base, source: &source };
        let triples = source_changes(&snaps).await?;
        let Classified { planned, conflicts, moves, .. } =
            classify(&snaps, triples).await?;
        assert!(conflicts.is_empty() && moves.is_empty());
        assert_eq!(jobs(&planned), [RefsJob::CopyAll]);

        let config = repo.config();
        let max_bytes = config.ic3().in_record_refs_max_bytes();
        let stamp = CommitStamp::new(source.data.generation, 7)?;
        let mut batcher = RefsBatcher::new(Arc::clone(am), config, &base)?;
        let mut planned =
            run_plain_jobs(&snaps, &mut batcher, max_bytes, stamp, planned).await?;
        let chunk_refs = batcher.finish().await?;
        let merged = SnapshotV3::new(SnapshotData { chunk_refs, ..base.data.clone() })?;
        let [plan] = planned.as_mut_slice() else { panic!("one plan") };
        let NodeAction::Put(rec) = &plan.action else { panic!("not a put") };
        assert!(in_tree(rec));
        let merged_refs: Vec<_> =
            read::existing_chunks(am, &merged, rec.clone()).try_collect().await?;
        let source_refs: Vec<_> =
            read::existing_chunks(am, &source, rec.clone()).try_collect().await?;
        assert_eq!(merged_refs.len(), ROWS as usize);
        assert_eq!(merged_refs, source_refs);

        plan.job = RefsJob::ThreeWay;
        let mut batcher = RefsBatcher::new(Arc::clone(am), config, &base)?;
        let err = run_plain_jobs(&snaps, &mut batcher, max_bytes, stamp, planned)
            .await
            .err()
            .ok_or("a three-way job must be refused")?;
        assert!(
            matches!(
                err.kind,
                crate::repository::RepositoryErrorKind::FormatError(
                    crate::format::IcechunkFormatErrorKind::V3(
                        crate::format::v3::V3Error::Invalid(_)
                    )
                )
            ),
            "{err}"
        );
        Ok(())
    }
}
