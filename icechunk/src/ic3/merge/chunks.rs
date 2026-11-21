//! The chunk phase of a merge: changes of an array's logical refs between two
//! snapshots, and their application to the target's array, batched into the
//! chunk-refs tree.

use std::{
    collections::BTreeMap,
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
    nodes::{NodeAction, Planned, RefsJob, Triple, in_tree, same_stamp},
    resolve::Resolving,
    resolver::{
        ArrayRef, Cause, ChunkCollision, ChunkConflicts, ChunkResolution, ChunksConflict,
        ChunksResolution, NodeConflict, NodeResolution, SolverError,
    },
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    format::{
        ChunkIndices, Path,
        manifest::ChunkPayload,
        snapshot::ArrayShape,
        v3::{
            ids::CommitStamp,
            keys::{
                chunk_refs_key, chunk_refs_range, path_from_node_key,
                split_chunk_refs_key,
            },
            page::TreeRootData,
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::{
        V3ResultExt as _,
        commit::{Placed, in_key_order, place, shrinks},
        cow::{self, Mutation},
        diff::{Changed, diff_trees},
        invalid,
        pack::TreePolicy,
        read::{self, in_grid, key_order_coords, record_refs},
        snapshot::{SnapshotV3, TreeSel},
        tree::TreeReader,
    },
    repository::{
        RepositoryError, RepositoryResult, ic3_unsupported_error,
        session_to_repository_error,
    },
};

/// The coordinates of a chunk, its old ref and its new ref.
pub(super) type RefChange = (Vec<u32>, Option<ChunkPayload>, Option<ChunkPayload>);

fn array_meta(rec: &NodeRecord) -> RepositoryResult<&ArrayMeta> {
    match &rec.body {
        RecordBody::Array(meta) => Ok(meta),
        RecordBody::Group => Err(invalid(format!("chunk refs of group {}", rec.id))),
    }
}

/// The logical ref of an in-tree entry of an array: `None` for a key of another
/// number of dimensions or outside the grid.
fn logical(
    key: &[u8],
    payload: Option<ChunkPayload>,
    rec: &NodeRecord,
    meta: &ArrayMeta,
) -> RepositoryResult<Option<(Vec<u32>, ChunkPayload)>> {
    let Some(payload) = payload else { return Ok(None) };
    let ndim = meta.shape.len();
    if Some(key.len()) != ndim.checked_mul(4).and_then(|n| n.checked_add(rec.id.0.len()))
    {
        return Ok(None);
    }
    let (_, coords) =
        split_chunk_refs_key(key, ndim, meta.key_order.as_deref()).or_repo()?;
    Ok(in_grid(&meta.shape, &coords).then_some((coords, payload)))
}

/// Changes of one array's logical refs from `(old_snap, old_rec)` to `(new_snap,
/// new_rec)`, in key order. A `None` record is an array without refs. Both in-tree
/// with the same id: a tree diff of the id's range (committed in-tree arrays have no
/// keys outside their grid). Otherwise a merge-join of `read::existing_chunks` on both
/// sides.
pub(super) fn ref_changes<'a>(
    am: &'a Arc<AssetManager>,
    old: (&'a SnapshotV3, Option<&'a NodeRecord>),
    new: (&'a SnapshotV3, Option<&'a NodeRecord>),
) -> BoxStream<'a, RepositoryResult<RefChange>> {
    try_stream! {
        let ((old_snap, old_rec), (new_snap, new_rec)) = (old, new);
        let old_meta = old_rec.map(array_meta).transpose()?;
        let new_meta = new_rec.map(array_meta).transpose()?;
        if let (Some(o), Some(n)) = (old_meta, new_meta)
            && o.key_order != n.key_order
        {
            // FIXME(ic3): M19, no API sets a key order yet
            Err::<(), _>(ic3_unsupported_error("merging arrays whose chunk key orders differ"))?;
        }
        let order = old_meta.or(new_meta).and_then(|m| m.key_order.clone());
        match (old_rec.zip(old_meta), new_rec.zip(new_meta)) {
            (Some((o, om)), Some((n, nm)))
                if o.id == n.id && in_tree(o) && in_tree(n) =>
            {
                let (lo, hi) = chunk_refs_range(&o.id);
                let mut diff = pin!(diff_trees::<ChunkPayload>(
                    am,
                    old_snap,
                    new_snap,
                    TreeSel::ChunkRefs,
                    lo,
                    Some(hi)
                ));
                while let Some(Changed { key, old, new }) = diff.try_next().await? {
                    match (logical(&key, old, o, om)?, logical(&key, new, n, nm)?) {
                        (None, None) => {}
                        (Some((c, p)), None) => yield (c, Some(p), None),
                        (None, Some((c, p))) => yield (c, None, Some(p)),
                        (Some((c, po)), Some((_, pn))) => {
                            if po != pn {
                                yield (c, Some(po), Some(pn));
                            }
                        }
                    }
                }
            }
            _ => {
                let chunks = |snap: &'a SnapshotV3, rec: Option<&'a NodeRecord>| match rec {
                    Some(rec) => read::existing_chunks(am, snap, rec.clone())
                        .map_ok(|(c, p)| (c.0, p))
                        .map_err(session_to_repository_error)
                        .left_stream(),
                    None => stream::empty().right_stream(),
                };
                let mut olds = pin!(chunks(old_snap, old_rec));
                let mut news = pin!(chunks(new_snap, new_rec));
                let (mut o, mut n) = (olds.try_next().await?, news.try_next().await?);
                loop {
                    match (o.take(), n.take()) {
                        (None, None) => break,
                        (Some((c, p)), None) => {
                            o = olds.try_next().await?;
                            yield (c, Some(p), None);
                        }
                        (None, Some((c, p))) => {
                            n = news.try_next().await?;
                            yield (c, None, Some(p));
                        }
                        (Some((co, po)), Some((cn, pn))) => {
                            let ko = key_order_coords(&co, order.as_deref());
                            let kn = key_order_coords(&cn, order.as_deref());
                            match ko.cmp(&kn) {
                                std::cmp::Ordering::Less => {
                                    n = Some((cn, pn));
                                    o = olds.try_next().await?;
                                    yield (co, Some(po), None);
                                }
                                std::cmp::Ordering::Greater => {
                                    o = Some((co, po));
                                    n = news.try_next().await?;
                                    yield (cn, None, Some(pn));
                                }
                                std::cmp::Ordering::Equal => {
                                    o = olds.try_next().await?;
                                    n = news.try_next().await?;
                                    if po != pn {
                                        yield (co, Some(po), Some(pn));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    .boxed()
}

/// Whether the logical refs of two records differ, stopping at the first difference
/// (M6 as revised in merge plan Task 13). Groups have no refs. Both in-tree with the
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
/// root, starting with the target's. A batch rejects two mutations of one key; across
/// batches nothing checks it: no job emits two mutations of one key, and the jobs of
/// different nodes touch different node ids.
// FIXME(ic3): node moves (unsupported in V3 today) could put a DeleteRange and the
// Puts of one node id into different batches
pub(super) struct RefsBatcher {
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
    pub(super) fn new(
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
    pub(super) async fn push(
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

    pub(super) async fn finish(mut self) -> RepositoryResult<TreeRootData> {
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
/// job with collisions asks `resolving` (merge plan Task 8) and may change the plan;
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
    let Ahead { detected, applied } = ahead?;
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
        Some(detected) => {
            three_way_job(snaps, batcher, resolving, max_bytes, stamp, plan, detected)
                .await
        }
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
