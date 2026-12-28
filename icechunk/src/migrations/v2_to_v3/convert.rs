//! Converting snapshots: the delta of a snapshot against its parent, its apply on the
//! parent's converted trees, the pipeline that converts a history, and
//! `discard_converted`.

use std::{
    collections::{HashMap, VecDeque},
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
};

use futures::{StreamExt as _, stream::FuturesUnordered, try_join};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tracing::info;

use super::{
    Generations, Stored, Upgrade,
    bulk::{self, Built, BulkArray, Source, row_major},
    fail_if_stale,
    history::{History, fetch_v2_snapshot},
    nodes::{NodeChange, compare_nodes},
    other,
    plan::Survey,
    refs::{ArrayRefs, GROUP_BYTES, RefChange, Side, change_bytes, manifest_sizes, side},
    repo_object::{RepoObject, read_repo_object},
};
use crate::{
    asset_manager::{AssetManager, ConvertedWrite},
    format::{
        ManifestId, NodeId, Path, SnapshotId,
        snapshot::{
            ArrayShape, DimensionName, NodeData, NodeSnapshot, Snapshot, SnapshotInfo,
        },
        v3::{
            fields::{Doc, split_doc},
            ids::{SNAPSHOTS_DIR, converted_node_id, v2_node_id_of},
            page::SnapshotData,
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::{
        V3ResultExt as _,
        convert::{ArrayWriter, ConvertWriter, ConvertedInfo},
        malformed,
        pack::TreePolicy,
        pages::PageDir,
        read::{existing_records, record_refs},
        snapshot::{SnapshotV3, TreeSel},
    },
    migrations::{MigrationError, MigrationErrorKind, MigrationResult},
    ops::deleter::{
        DELETE_BATCH_SIZE, DeleteBackoff, DeleteConfig, DeleteError, DeleteReport,
        delete_listed,
    },
    repository::{RepositoryErrorKind, session_to_repository_error},
    rt::{JoinError, JoinSet},
};

/// Memory for deltas computed ahead of their apply.
pub(crate) struct Budget {
    limit: u64,
    used: AtomicU64,
}

impl Budget {
    pub(crate) fn new(limit: u64) -> Arc<Self> {
        Arc::new(Budget { limit, used: AtomicU64::new(0) })
    }

    fn reserve(self: &Arc<Self>) -> Reservation {
        Reservation { budget: Arc::clone(self), bytes: 0 }
    }
}

/// Bytes of a [`Budget`] held until dropped.
struct Reservation {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Reservation {
    /// Takes `bytes` more; takes nothing and returns false if they don't fit.
    fn grow(&mut self, bytes: u64) -> bool {
        let limit = self.budget.limit;
        let ok = self
            .budget
            .used
            .fetch_update(SeqCst, SeqCst, |used| {
                used.checked_add(bytes).filter(|&n| n <= limit)
            })
            .is_ok();
        if ok {
            self.bytes += bytes;
        }
        ok
    }
}

impl Reservation {
    /// Gives back `bytes` it took.
    fn shrink(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        self.budget.used.fetch_sub(bytes, SeqCst);
        self.bytes -= bytes;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, SeqCst);
    }
}

/// S against P, from the two Icechunk 2 snapshots only.
pub(crate) struct Prepared {
    pub(crate) entry: SnapshotInfo,
    pub(crate) generation: u64,
    sizes: Arc<HashMap<ManifestId, u64>>,
    nodes: Vec<NodeChange>,
    /// Per entry of `nodes`, its ref changes in coordinate order; `None`: read by
    /// `apply`.
    refs: Vec<Option<Vec<RefChange>>>,
    streamed: bool,
    _held: Reservation,
}

impl Prepared {
    /// The delta didn't fit the budget: `apply` reads the refs of the arrays from the
    /// one that didn't fit on.
    pub(crate) fn streamed(&self) -> bool {
        self.streamed
    }
}

/// A format error from comparing `snapshot` with its parent becomes `DamagedSnapshot`.
fn damaged(snapshot: &SnapshotId) -> impl Fn(MigrationError) -> MigrationError + '_ {
    move |err| {
        let format = matches!(
            err.kind(),
            MigrationErrorKind::FormatError(_)
                | MigrationErrorKind::RepositoryError(RepositoryErrorKind::FormatError(
                    _
                ))
        );
        if !format {
            return err;
        }
        MigrationError::capture(MigrationErrorKind::DamagedSnapshot {
            snapshot: snapshot.clone(),
            reason: err.kind().to_string(),
            repo_replaced: false,
        })
    }
}

pub(crate) fn empty_base() -> MigrationResult<Arc<SnapshotV3>> {
    Ok(Arc::new(SnapshotV3::new(SnapshotV3::initial()).or_repo().inject()?))
}

fn nodes_of(snapshot: &Snapshot) -> MigrationResult<Vec<NodeSnapshot>> {
    snapshot.iter().collect::<Result<_, _>>().inject()
}

/// The sides of `change` whose refs may change: the parent's, if it has one, and the
/// snapshot's.
fn ref_sides(change: &NodeChange) -> Option<(Option<Side>, Side)> {
    let (old, new) = match change {
        NodeChange::New(new) => (None, new),
        NodeChange::Changed { old, new, refs: true, .. } => (side(old), new),
        _ => return None,
    };
    Some((old, side(new)?))
}

/// `path` and `node`: the array's path and Icechunk 2 id in the snapshot.
fn array_refs(
    snapshot: &SnapshotId,
    sizes: &Arc<HashMap<ManifestId, u64>>,
    (path, node): (&Path, &NodeId),
    (p, s): (Option<Side>, Side),
    budget: u64,
) -> ArrayRefs {
    ArrayRefs::new(
        snapshot.clone(),
        path.clone(),
        node.clone(),
        p,
        s,
        Arc::clone(sizes),
        budget,
    )
}

fn changed_node(change: &NodeChange) -> &NodeSnapshot {
    match change {
        NodeChange::New(node) | NodeChange::Deleted(node) => node,
        NodeChange::Changed { new, .. } => new,
    }
}

pub(crate) async fn prepare(
    up: &Upgrade,
    history: &History,
    id: &SnapshotId,
    budget: &Arc<Budget>,
) -> MigrationResult<Prepared> {
    let entry = history
        .get(id)
        .cloned()
        .ok_or_else(|| other(format!("{id} left the history")))?;
    let generation =
        history.generation(id).ok_or_else(|| other(format!("{id} has no generation")))?;
    let parent = async {
        match &entry.parent_id {
            Some(p) => fetch_v2_snapshot(up, p).await.map(Some).map_err(damaged(p)),
            None => Ok(None),
        }
    };
    let child = async { fetch_v2_snapshot(up, id).await.map_err(damaged(id)) };
    let (s2, p2) = try_join!(child, parent)?;
    if entry.is_initial() && !s2.is_empty() {
        return Err(MigrationError::capture(MigrationErrorKind::DamagedSnapshot {
            snapshot: id.clone(),
            reason: "the initial snapshot holds nodes".to_string(),
            repo_replaced: false,
        }));
    }
    let compared = || -> MigrationResult<_> {
        let parent_nodes = match &p2 {
            Some(p2) => nodes_of(p2)?,
            None => Vec::new(),
        };
        let nodes = compare_nodes(id, parent_nodes, nodes_of(&s2)?)?;
        let mut sources: Vec<&Snapshot> = vec![&s2];
        sources.extend(p2.as_deref());
        Ok((nodes, manifest_sizes(&sources)?))
    };
    let (nodes, sizes) = compared().map_err(damaged(id))?;
    let sizes = Arc::new(sizes);

    let mut held = budget.reserve();
    let mut refs = Vec::with_capacity(nodes.len());
    let mut streamed = false;
    for change in &nodes {
        let sides = ref_sides(change);
        if streamed && sides.is_some() {
            refs.push(None);
            continue;
        }
        let Some(sides) = sides else {
            refs.push(Some(Vec::new()));
            continue;
        };
        let node = changed_node(change);
        let mut array =
            array_refs(id, &sizes, (&node.path, &node.id), sides, GROUP_BYTES);
        let mut changes = Vec::new();
        let mut bytes = 0u64;
        while let Some(slice) = array.next_slice(up).await.map_err(damaged(id))? {
            let more = slice.iter().map(change_bytes).sum();
            if !held.grow(more) {
                streamed = true;
                break;
            }
            bytes += more;
            changes.extend(slice);
        }
        if streamed {
            held.shrink(bytes);
            refs.push(None);
            continue;
        }
        up.progress.add_refs(array.read);
        changes.sort_by(|a, b| a.0.cmp(&b.0));
        refs.push(Some(changes));
    }
    Ok(Prepared { entry, generation, sizes, nodes, refs, streamed, _held: held })
}

/// P's record of `node`, which must hold `node`'s Icechunk 2 id and kind.
fn take_record(
    records: &mut HashMap<Path, NodeRecord>,
    entry: &SnapshotInfo,
    node: &NodeSnapshot,
) -> MigrationResult<NodeRecord> {
    let stale = |what: &str| {
        let parent = entry.parent_id.clone().unwrap_or_else(|| entry.id.clone());
        MigrationError::capture(MigrationErrorKind::StaleConversion {
            snapshot: parent,
            stale: 1,
            reason: format!("its converted form {what} at {}", node.path),
            repo_replaced: false,
        })
    };
    let rec = records.remove(&node.path).ok_or_else(|| stale("has no node"))?;
    let same_kind = matches!(
        (&rec.body, &node.node_data),
        (RecordBody::Group, NodeData::Group)
            | (RecordBody::Array(_), NodeData::Array { .. })
    );
    if v2_node_id_of(&rec.id) != node.id.v2_bytes() || !same_kind {
        return Err(stale("holds another node"));
    }
    Ok(rec)
}

/// An array's record but its refs.
struct ArrayHead {
    path: Path,
    id: NodeId,
    doc: Doc,
    shape: ArrayShape,
    dimension_names: Option<Vec<DimensionName>>,
    /// Its record in the parent.
    old: Option<ArrayMeta>,
}

impl ArrayHead {
    fn open(self, w: &mut ConvertWriter) -> ArrayWriter<'_> {
        w.array(self.path, self.id, self.doc, self.shape, self.dimension_names, self.old)
    }
}

/// Where an array's ref changes come from.
enum Changes {
    None,
    Ready(Vec<RefChange>),
    /// The read-ahead.
    Read,
    /// The bulk build.
    Built,
}

/// One write of an apply, in the order of the node changes.
enum Step {
    Delete {
        path: Path,
        old: NodeRecord,
    },
    /// A moved node's old path.
    Unlink(Path),
    Group {
        path: Path,
        id: NodeId,
        doc: Doc,
    },
    Array {
        head: ArrayHead,
        changes: Changes,
    },
}

/// Ref changes read ahead of their write, for the array at a step.
type ReadAhead = (usize, Option<(Vec<RefChange>, OwnedSemaphorePermit)>);

/// Bytes of ref changes the read-ahead of one apply holds, in KiB.
const READ_AHEAD_QUEUE_KIB: u32 = 64 << 10;

/// Whether the parent's record of an array holds no refs, in itself or in the tree.
fn holds_no_refs(meta: Option<&ArrayMeta>) -> bool {
    meta.is_none_or(|m| m.refs != RecordRefs::InTree && record_refs(m).is_empty())
}

fn split_node_doc(snapshot: &SnapshotId, node: &NodeSnapshot) -> MigrationResult<Doc> {
    split_doc(&node.user_data).map_err(|e| {
        MigrationError::capture(MigrationErrorKind::InvalidNodeMetadata {
            snapshot: snapshot.clone(),
            path: node.path.to_string(),
            reason: e.to_string(),
            repo_replaced: false,
        })
    })
}

/// Applies `prepared` to `parent`, S's parent's converted snapshot (the empty
/// snapshot for a root), and writes the trees' pages. Not the snapshot object.
///
/// Arrays whose refs start empty and arrive in key order are built in bulk; the
/// changes of other arrays not computed ahead are read ahead of their write.
pub(crate) async fn apply(
    up: &Upgrade,
    prepared: Prepared,
    parent: Arc<SnapshotV3>,
) -> MigrationResult<(SnapshotData, ArrayPaths)> {
    let Prepared { entry, generation, sizes, nodes, refs, .. } = prepared;
    let old_paths: Vec<Path> = nodes
        .iter()
        .filter_map(|change| match change {
            NodeChange::Deleted(old) | NodeChange::Changed { old, .. } => {
                Some(old.path.clone())
            }
            NodeChange::New(_) => None,
        })
        .collect();
    let found = existing_records(&up.v3, &parent, &old_paths)
        .await
        .map_err(session_to_repository_error)
        .inject()?;
    let mut records: HashMap<Path, NodeRecord> = old_paths
        .into_iter()
        .zip(found)
        .filter_map(|(path, rec)| rec.map(|rec| (path, rec)))
        .collect();

    let info = ConvertedInfo {
        id: entry.id.clone(),
        parent_id: entry.parent_id.clone(),
        generation,
        flushed_at: entry.flushed_at,
        message: entry.message.clone(),
        metadata: entry.metadata.clone(),
    };
    let mut w = ConvertWriter::new(Arc::clone(&up.v3), up.repo.config(), parent, info)
        .inject()?;
    let in_record_max = usize::try_from(w.in_record_max()).unwrap_or(usize::MAX);
    let chunk = up.bulk_chunk_refs.max(in_record_max.saturating_add(1));
    let snapshot = &entry.id;

    let mut steps = Vec::with_capacity(nodes.len());
    let mut bulk = Vec::new();
    let mut reads = Vec::new();
    for (change, ready) in nodes.into_iter().zip(refs) {
        let sides = ref_sides(&change);
        let (node, id, rec) = match change {
            NodeChange::Deleted(node) => {
                let old = take_record(&mut records, &entry, &node)?;
                steps.push(Step::Delete { path: node.path, old });
                continue;
            }
            NodeChange::New(node) => {
                let v2 = node.id.v2_bytes().ok_or_else(|| {
                    malformed(format!("node {} is not an Icechunk 2 id", node.id))
                        .inject::<MigrationErrorKind>()
                })?;
                let id = converted_node_id(w.node_generation(), v2).or_repo().inject()?;
                (node, id, None)
            }
            NodeChange::Changed { old, new, moved, .. } => {
                let rec = take_record(&mut records, &entry, &old)?;
                if moved {
                    steps.push(Step::Unlink(old.path));
                }
                (new, rec.id.clone(), Some(rec))
            }
        };
        let doc = split_node_doc(snapshot, &node)?;
        let v2_id = node.id.clone();
        let NodeData::Array { shape, dimension_names, .. } = node.node_data else {
            steps.push(Step::Group { path: node.path, id, doc });
            continue;
        };
        let old = rec.and_then(|rec| match rec.body {
            RecordBody::Array(meta) => Some(meta),
            RecordBody::Group => None,
        });
        let empty = holds_no_refs(old.as_ref());
        let key_order = old.as_ref().and_then(|m| m.key_order.clone());
        let slot = steps.len();
        let bulk_array = |source| BulkArray {
            slot,
            id: id.clone(),
            key_order: key_order.clone(),
            source,
        };
        let changes = match (ready, sides) {
            (_, None) => Changes::None,
            (Some(changes), Some(_)) => {
                let puts = changes.iter().filter(|(_, p)| p.is_some()).count();
                if empty && puts >= chunk {
                    bulk.push(bulk_array(Source::Ready(changes)));
                    Changes::Built
                } else {
                    Changes::Ready(changes)
                }
            }
            (None, Some(sides)) => {
                let try_bulk = empty && row_major(key_order.as_deref());
                let planned = try_bulk.then(|| {
                    let at = (&node.path, &v2_id);
                    array_refs(snapshot, &sizes, at, sides.clone(), up.bulk_group_bytes)
                });
                match planned {
                    Some(refs) if refs.puts_in_order() => {
                        bulk.push(bulk_array(Source::Read(refs.into_groups())));
                        Changes::Built
                    }
                    _ => {
                        reads.push((
                            slot,
                            array_refs(
                                snapshot,
                                &sizes,
                                (&node.path, &v2_id),
                                sides,
                                GROUP_BYTES,
                            ),
                        ));
                        Changes::Read
                    }
                }
            }
        };
        let head = ArrayHead { path: node.path, id, doc, shape, dimension_names, old };
        steps.push(Step::Array { head, changes });
    }
    let mut paths =
        ArrayPaths { bulk: bulk.len() as u64, leaves: 0, read_ahead: reads.len() as u64 };

    let (built_tx, mut built_rx) = mpsc::unbounded_channel();
    let policy = TreePolicy::for_tree(up.repo.config().ic3(), TreeSel::ChunkRefs).leaf;
    let cores =
        std::thread::available_parallelism().map_or(8, std::num::NonZeroUsize::get);
    let pool = async {
        bulk::build(up, bulk, chunk, policy, cores, built_tx)
            .await
            .map_err(damaged(snapshot))
    };

    let (read_tx, mut read_rx) = mpsc::unbounded_channel::<ReadAhead>();
    let queue = Arc::new(Semaphore::new(READ_AHEAD_QUEUE_KIB as usize));
    let reader = async {
        for (slot, mut refs) in reads {
            let mut counted = 0;
            while let Some(slice) =
                refs.next_slice(up).await.map_err(damaged(snapshot))?
            {
                up.progress.add_refs(refs.read - counted);
                counted = refs.read;
                let kib = slice.iter().map(change_bytes).sum::<u64>().div_ceil(1 << 10);
                let kib =
                    u32::try_from(kib).unwrap_or(u32::MAX).clamp(1, READ_AHEAD_QUEUE_KIB);
                let held = Arc::clone(&queue)
                    .acquire_many_owned(kib)
                    .await
                    .map_err(|e| other(format!("read-ahead queue: {e}")))?;
                if read_tx.send((slot, Some((slice, held)))).is_err() {
                    return Ok(());
                }
            }
            up.progress.add_refs(refs.read - counted);
            if read_tx.send((slot, None)).is_err() {
                return Ok(());
            }
        }
        Ok::<_, MigrationError>(())
    };

    let writer = async {
        let mut waiting = Waiting::default();
        for (slot, step) in steps.into_iter().enumerate() {
            while let Ok((at, built)) = built_rx.try_recv() {
                waiting.built(&mut w, at, built).await?;
            }
            match step {
                Step::Delete { path, old } => {
                    w.delete_node(&path);
                    w.delete_refs(&old).await.inject()?;
                }
                Step::Unlink(path) => w.delete_node(&path),
                Step::Group { path, id, doc } => w.put_group(&path, id, doc),
                Step::Array { head, changes: Changes::Built } => {
                    waiting.head(&mut w, slot, head).await?;
                }
                Step::Array { head, changes } => {
                    let mut array = head.open(&mut w);
                    match changes {
                        Changes::None | Changes::Built => {}
                        Changes::Ready(changes) => {
                            for (coords, payload) in changes {
                                array.change(coords, payload).await.inject()?;
                            }
                        }
                        Changes::Read => loop {
                            match read_rx.recv().await {
                                Some((at, Some((slice, _held)))) if at == slot => {
                                    for (coords, payload) in slice {
                                        array.change(coords, payload).await.inject()?;
                                    }
                                }
                                Some((at, None)) if at == slot => break,
                                _ => {
                                    return Err(other(format!(
                                        "the read-ahead lost step at step {slot}"
                                    )));
                                }
                            }
                        },
                    }
                    array.finish().await.inject()?;
                }
            }
        }
        while let Some((at, built)) = built_rx.recv().await {
            waiting.built(&mut w, at, built).await?;
        }
        if !waiting.heads.is_empty() || !waiting.early.is_empty() {
            return Err(other(format!(
                "{} arrays were not built",
                waiting.heads.len() + waiting.early.len()
            )));
        }
        Ok(waiting.leaves)
    };
    ((), (), paths.leaves) = try_join!(pool, reader, writer)?;
    if paths != ArrayPaths::default() {
        info!(
            snapshot = %snapshot,
            bulk = paths.bulk,
            leaves = paths.leaves,
            read_ahead = paths.read_ahead,
            "arrays built in bulk or read ahead"
        );
    }
    Ok((w.finish().await.inject()?, paths))
}

/// How many arrays of an apply were built in bulk, how many of those had enough refs
/// for leaves of their own, and how many were read ahead.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ArrayPaths {
    pub(crate) bulk: u64,
    pub(crate) leaves: u64,
    pub(crate) read_ahead: u64,
}

/// Arrays built in bulk whose step or build the writer hasn't reached yet.
#[derive(Default)]
struct Waiting {
    heads: HashMap<usize, ArrayHead>,
    early: HashMap<usize, Built>,
    /// Arrays written from leaves.
    leaves: u64,
}

impl Waiting {
    async fn head(
        &mut self,
        w: &mut ConvertWriter,
        at: usize,
        head: ArrayHead,
    ) -> MigrationResult<()> {
        match self.early.remove(&at) {
            Some(built) => self.write(w, head, built).await,
            None => {
                self.heads.insert(at, head);
                Ok(())
            }
        }
    }

    async fn built(
        &mut self,
        w: &mut ConvertWriter,
        at: usize,
        built: Built,
    ) -> MigrationResult<()> {
        match self.heads.remove(&at) {
            Some(head) => self.write(w, head, built).await,
            None if self.early.insert(at, built).is_none() => Ok(()),
            None => Err(other(format!("step {at} built twice"))),
        }
    }

    async fn write(
        &mut self,
        w: &mut ConvertWriter,
        head: ArrayHead,
        built: Built,
    ) -> MigrationResult<()> {
        if matches!(built, Built::Leaves(_)) {
            self.leaves += 1;
        }
        write_built(w, head, built).await
    }
}

async fn write_built(
    w: &mut ConvertWriter,
    head: ArrayHead,
    built: Built,
) -> MigrationResult<()> {
    match built {
        Built::Leaves(leaves) => {
            let key_order = head.old.as_ref().and_then(|m| m.key_order.clone());
            w.put_built_array(
                &head.path,
                head.id,
                head.doc,
                head.shape,
                head.dimension_names,
                key_order,
                leaves,
            )
            .await
            .inject()
        }
        Built::Small { puts, changed } => {
            let mut array = head.open(w);
            if changed {
                array.mark_changed();
            }
            for (coords, payload) in puts {
                array.change(coords, Some(payload)).await.inject()?;
            }
            array.finish().await.inject()
        }
    }
}

/// Writes the snapshot object. One already there must have the same parent and
/// generation.
pub(crate) async fn write_converted(
    v3: Arc<AssetManager>,
    data: SnapshotData,
) -> MigrationResult<(SnapshotId, Stored)> {
    let written = || (data.id.clone(), (data.parent_id.clone(), data.generation));
    match v3.write_converted_snapshot_v3(&data).await.inject()? {
        ConvertedWrite::Created => Ok(written()),
        ConvertedWrite::Exists(stored)
            if stored.data.parent_id == data.parent_id
                && stored.data.generation == data.generation =>
        {
            Ok(written())
        }
        ConvertedWrite::Exists(stored) => Err(MigrationErrorKind::StaleConversion {
            snapshot: data.id.clone(),
            stale: 1,
            reason: format!(
                "another process converted it with parent {} and generation {}",
                stored
                    .data
                    .parent_id
                    .as_ref()
                    .map_or_else(|| "none".to_string(), ToString::to_string),
                stored.data.generation
            ),
            repo_replaced: false,
        })
        .capture(),
    }
}

/// Converts `survey.pending`. Afterwards `generations` holds every snapshot of
/// `history`.
pub(crate) async fn convert_pending(
    up: &Upgrade,
    history: &History,
    survey: &Survey,
    generations: &mut Generations,
) -> MigrationResult<()> {
    pipeline(up, history, survey, generations).await.map(|_| ())
}

/// How the deltas of a run were made.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct PipelineStats {
    pub(crate) precomputed: u64,
    pub(crate) streamed: u64,
    pub(crate) arrays: ArrayPaths,
}

impl PipelineStats {
    fn count(&mut self, prepared: &Prepared) {
        if prepared.streamed() {
            self.streamed += 1;
        } else {
            self.precomputed += 1;
        }
    }

    fn add(&mut self, paths: ArrayPaths) {
        self.arrays.bulk += paths.bulk;
        self.arrays.leaves += paths.leaves;
        self.arrays.read_ahead += paths.read_ahead;
    }
}

pub(crate) async fn pipeline(
    up: &Upgrade,
    history: &History,
    survey: &Survey,
    generations: &mut Generations,
) -> MigrationResult<PipelineStats> {
    fail_if_stale(survey)?;
    let concurrency = usize::from(up.options.concurrency.get());
    let budget = Budget::new(up.options.delta_budget_bytes);
    let mut children: HashMap<SnapshotId, Vec<SnapshotId>> = HashMap::new();
    for id in &survey.pending {
        if let Some(parent) = history.get(id).and_then(|e| e.parent_id.clone()) {
            children.entry(parent).or_default().push(id.clone());
        }
    }
    // Applied in this run and kept while children of theirs are pending.
    let mut converted: HashMap<SnapshotId, Arc<SnapshotV3>> = HashMap::new();
    let mut children_left: HashMap<SnapshotId, usize> =
        children.iter().map(|(parent, kids)| (parent.clone(), kids.len())).collect();
    let mut stats = PipelineStats::default();

    // the converted initial snapshot is written first: the flags code tells a
    // started conversion by it
    let initial = Snapshot::INITIAL_SNAPSHOT_ID;
    if survey.pending.contains(&initial) {
        let p = prepare(up, history, &initial, &budget).await?;
        stats.count(&p);
        let generation = p.generation;
        let (data, paths) = apply(up, p, empty_base()?).await?;
        stats.add(paths);
        if children.contains_key(&initial) {
            let snap = SnapshotV3::new(data.clone()).or_repo().inject()?;
            converted.insert(initial.clone(), Arc::new(snap));
        }
        let (id, stored) = write_converted(Arc::clone(&up.v3), data).await?;
        up.record_stored(id, stored);
        up.progress.add_snapshots(1);
        generations.insert(initial.clone(), generation);
    }

    let mut to_prepare: VecDeque<SnapshotId> =
        survey.pending.iter().filter(|id| **id != initial).cloned().collect();
    let mut preparing = FuturesUnordered::new();
    let mut prepared: HashMap<SnapshotId, Prepared> = HashMap::new();
    let mut ready: VecDeque<SnapshotId> = VecDeque::new();
    let mut applying = FuturesUnordered::new();
    let mut writing: JoinSet<MigrationResult<(SnapshotId, Stored)>> = JoinSet::new();

    loop {
        while preparing.len() + prepared.len() < concurrency
            && let Some(id) = to_prepare.pop_front()
        {
            let budget = Arc::clone(&budget);
            preparing.push(async move { prepare(up, history, &id, &budget).await });
        }
        while applying.len() < concurrency
            && let Some(id) = ready.pop_front()
        {
            let Some(p) = prepared.remove(&id) else { continue };
            let known =
                p.entry.parent_id.as_ref().and_then(|q| converted.get(q).cloned());
            applying.push(async move {
                let parent = match (known, &p.entry.parent_id) {
                    (Some(parent), _) => parent,
                    (None, None) => empty_base()?,
                    (None, Some(q)) => up.v3.fetch_snapshot_v3(q).await.inject()?,
                };
                let (id, generation) = (p.entry.id.clone(), p.generation);
                let (data, paths) = apply(up, p, parent).await?;
                Ok::<_, MigrationError>((id, generation, data, paths))
            });
        }
        if preparing.is_empty() && applying.is_empty() && writing.is_empty() {
            break;
        }
        tokio::select! {
            Some(done) = preparing.next(), if !preparing.is_empty() => {
                let p = done?;
                stats.count(&p);
                let id = p.entry.id.clone();
                let parent_ready =
                    p.entry.parent_id.as_ref().is_none_or(|q| generations.contains_key(q));
                prepared.insert(id.clone(), p);
                if parent_ready {
                    ready.push_back(id);
                }
            }
            Some(done) = applying.next(), if !applying.is_empty() => {
                let (id, generation, data, paths) = done?;
                stats.add(paths);
                generations.insert(id.clone(), generation);
                if children_left.get(&id).is_some_and(|&n| n > 0) {
                    let snap = SnapshotV3::new(data.clone()).or_repo().inject()?;
                    converted.insert(id.clone(), Arc::new(snap));
                }
                if let Some(parent) = history.get(&id).and_then(|e| e.parent_id.as_ref())
                    && let Some(n) = children_left.get_mut(parent)
                {
                    *n = n.saturating_sub(1);
                    if *n == 0 {
                        converted.remove(parent);
                    }
                }
                for child in children.get(&id).into_iter().flatten() {
                    if prepared.contains_key(child) {
                        ready.push_back(child.clone());
                    }
                }
                while writing.len() >= concurrency
                    && let Some(written) = writing.join_next().await
                {
                    joined(up, written)?;
                }
                writing.spawn(write_converted(Arc::clone(&up.v3), data));
            }
            Some(written) = writing.join_next(), if !writing.is_empty() => {
                joined(up, written)?;
            }
        }
    }
    if let Some(left) = prepared.keys().next().or_else(|| to_prepare.front()) {
        return Err(other(format!(
            "snapshot {left} could not be converted: its parent is neither converted nor pending. The repository was not switched: it is still a working Icechunk 2 repository. This is a bug in the upgrade, please report it: https://github.com/earth-mover/icechunk/issues"
        )));
    }
    Ok(stats)
}

fn joined(
    up: &Upgrade,
    written: Result<MigrationResult<(SnapshotId, Stored)>, JoinError>,
) -> MigrationResult<()> {
    let (id, stored) = written.map_err(|e| {
        MigrationError::capture(RepositoryErrorKind::ConcurrencyError(e).into())
    })??;
    up.record_stored(id, stored);
    up.progress.add_snapshots(1);
    Ok(())
}

/// Deletes every converted snapshot and page. Returns the number of objects deleted.
pub(crate) async fn discard_converted(up: &Upgrade) -> MigrationResult<u64> {
    let ctx = up.repo.storage_context();
    match read_repo_object(up.repo.storage().as_ref(), &ctx).await.inject()? {
        RepoObject::V2 { .. } => {}
        RepoObject::Missing => {
            return Err(MigrationError::capture(
                RepositoryErrorKind::RepositoryDoesntExist.into(),
            ));
        }
        RepoObject::Replaced { .. } => {
            return Err(MigrationError::capture(MigrationErrorKind::AlreadySwitched));
        }
    }
    let config = DeleteConfig {
        max_in_flight: NonZeroU16::new(16).unwrap_or(NonZeroU16::MIN),
        max_consecutive_failures: NonZeroU16::new(10).unwrap_or(NonZeroU16::MIN),
        backoff: DeleteBackoff::default(),
        dry_run: false,
        deadline: None,
    };
    let discard_failed = |reason: String| {
        MigrationError::capture(MigrationErrorKind::DiscardFailed { reason })
    };
    let failed = |prefix: &str, failed: u64, errors: &[String]| {
        discard_failed(format!(
            "{failed} objects under {prefix}/ failed ({})",
            errors.join("; ")
        ))
    };
    let from_delete = |e: DeleteError| match e {
        DeleteError::Repository(e) => e.inject(),
        e @ DeleteError::DeletesFailing { .. } => discard_failed(e.to_string()),
    };
    let checked = |prefix: &str, report: DeleteReport| {
        if report.failed_objects > 0 {
            Err(failed(prefix, report.failed_objects, &report.errors))
        } else {
            Ok(report.deleted_objects)
        }
    };
    // the converted initial snapshot is deleted last: the flags code tells a
    // started conversion by it
    let initial = Snapshot::INITIAL_SNAPSHOT_ID;
    let mut deleted = 0u64;
    let snapshots = up.v3.list_ic3_snapshots(up.options.concurrency).await.inject()?;
    let report = delete_listed(
        &up.v3,
        config,
        SNAPSHOTS_DIR,
        DELETE_BATCH_SIZE,
        snapshots,
        |listed| listed.id.0 != initial,
    )
    .await
    .map_err(from_delete)?;
    deleted += checked(SNAPSHOTS_DIR, report)?;
    for dir in [
        PageDir::Nodes,
        PageDir::ChunkRefs,
        PageDir::CatalogSnapshots,
        PageDir::CatalogOps,
    ] {
        let pages = up.v3.list_ic3_pages(dir, up.options.concurrency).await.inject()?;
        let report =
            delete_listed(&up.v3, config, dir.prefix(), DELETE_BATCH_SIZE, pages, |_| {
                true
            })
            .await
            .map_err(from_delete)?;
        deleted += checked(dir.prefix(), report)?;
    }
    let snapshots = up.v3.list_ic3_snapshots(up.options.concurrency).await.inject()?;
    let report = delete_listed(
        &up.v3,
        config,
        SNAPSHOTS_DIR,
        DELETE_BATCH_SIZE,
        snapshots,
        |listed| listed.id.0 == initial,
    )
    .await
    .map_err(from_delete)?;
    deleted += checked(SNAPSHOTS_DIR, report)?;
    up.v3.clear_ic3_page_cache();
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        num::NonZeroU16,
        sync::Arc,
    };

    use bytes::Bytes;
    use chrono::Utc;
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;

    use super::{
        ArrayPaths, Budget, PipelineStats, apply, convert_pending, discard_converted,
        empty_base, pipeline, prepare, write_converted,
    };
    use crate::{
        Repository, RepositoryConfig,
        config::{Ic3Config, ManifestConfig, ManifestSplittingConfig},
        format::{
            ChunkIndices, IcechunkFormatError, NodeId, Path, SnapshotId,
            format_constants::SpecVersionBin,
            manifest::ChunkPayload,
            repo_info::UpdateType,
            snapshot::{NodeData, NodeSnapshot, Snapshot, SnapshotInfo},
            v3::{
                ids::{SNAPSHOTS_DIR, snapshot_path, v2_node_id_of},
                record::{NodeRecord, RecordBody, RecordRefs},
            },
        },
        ic3::{
            read::{existing_chunks, existing_descendants, existing_record, in_grid},
            test_utils::{Fault, Req, recorded_storage},
        },
        migrations::{
            MigrationErrorKind,
            v2_to_v3::{
                Generations, Upgrade, UpgradeOptions,
                history::{
                    History,
                    fixtures::{
                        TestResult, array_json, commit_chunks, commit_group, group_json,
                        inline, native, shape, upgrade, v2_repo, virtual_ref,
                    },
                },
                plan::{Survey, survey},
                progress::Phase,
                repo_object::{RepoObject, read_repo_object, replace_repo_object},
            },
        },
        new_in_memory_storage,
        ops::gc::{ExpiredRefAction, expire},
        repository::VersionInfo,
        storage::WriteHint,
    };

    /// Converts every pending snapshot, one at a time, in history order.
    pub(super) async fn convert_in_order(up: &Upgrade) -> TestResult<Generations> {
        Ok(convert_with_budget(up, &Budget::new(u64::MAX), false).await?.0)
    }

    async fn convert_with_budget(
        up: &Upgrade,
        budget: &Arc<Budget>,
        streamed: bool,
    ) -> TestResult<(Generations, ArrayPaths)> {
        let history = History::read(up).await?;
        let mut generations = Generations::new();
        let mut paths = ArrayPaths::default();
        let survey = survey(up, &history, &mut generations).await?;
        for id in &survey.pending {
            let prepared = prepare(up, &history, id, budget).await?;
            if prepared.streamed() {
                assert!(streamed, "{id} was streamed");
            }
            let parent = match &prepared.entry.parent_id {
                Some(p) => up.v3.fetch_snapshot_v3(p).await?,
                None => empty_base()?,
            };
            let generation = prepared.generation;
            let (data, applied) = apply(up, prepared, parent).await?;
            paths.bulk += applied.bulk;
            paths.leaves += applied.leaves;
            paths.read_ahead += applied.read_ahead;
            write_converted(Arc::clone(&up.v3), data).await?;
            generations.insert(id.clone(), generation);
        }
        Ok((generations, paths))
    }

    /// The converted snapshot shows what an Icechunk 2 session shows.
    pub(super) async fn assert_converted(up: &Upgrade, id: &SnapshotId) -> TestResult {
        let session =
            up.repo.readonly_session(&VersionInfo::SnapshotId(id.clone())).await?;
        let nodes: Vec<NodeSnapshot> =
            session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
        let mut expected = BTreeMap::new();
        for node in nodes {
            let mut chunks = BTreeMap::new();
            if let NodeData::Array { shape, .. } = &node.node_data {
                let coords: Vec<ChunkIndices> = session
                    .array_chunk_iterator(&node.path)
                    .await
                    .map_ok(|info| info.coord)
                    .try_collect()
                    .await?;
                for c in coords {
                    if in_grid(shape, &c.0)
                        && let Some(p) = session.get_chunk_ref(&node.path, &c).await?
                    {
                        chunks.insert(c.0, p);
                    }
                }
            }
            expected.insert(node.path.clone(), (node, chunks));
        }
        let snap = up.v3.fetch_snapshot_v3(id).await?;
        let records = existing_descendants(&up.v3, &snap, &Path::root()).await?;
        assert_eq!(records.len(), expected.len(), "node count of {id}");
        let json = |b: &[u8]| serde_json::from_slice::<serde_json::Value>(b);
        for rec in records {
            let path = rec.path()?;
            let (node, chunks) =
                expected.get(&path).ok_or("a node Icechunk 2 doesn't show")?;
            assert_eq!(v2_node_id_of(&rec.id), node.id.v2_bytes(), "id of {path}");
            assert_eq!(
                json(&rec.zarr_json())?,
                json(&node.user_data)?,
                "zarr.json of {path}"
            );
            match (&rec.body, &node.node_data) {
                (RecordBody::Group, NodeData::Group) => {}
                (
                    RecordBody::Array(meta),
                    NodeData::Array { shape, dimension_names, .. },
                ) => {
                    assert_eq!(&meta.shape, shape);
                    assert_eq!(&meta.dimension_names, dimension_names);
                    let got: BTreeMap<Vec<u32>, ChunkPayload> =
                        existing_chunks(&up.v3, &snap, rec.clone())
                            .map_ok(|(c, p)| (c.0, p))
                            .try_collect()
                            .await?;
                    assert_eq!(&got, chunks, "refs of {path} in {id}");
                }
                _ => panic!("{path} changed kind"),
            }
        }
        Ok(())
    }

    pub(super) async fn assert_all_converted(up: &Upgrade) -> TestResult {
        for entry in History::read(up).await?.ordered() {
            assert_converted(up, &entry.id).await?;
        }
        Ok(())
    }

    async fn fresh() -> TestResult<Upgrade> {
        Ok(upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        ))
    }

    #[tokio_test]
    async fn converts_refs_of_every_kind() -> TestResult {
        let up = fresh().await?;
        let mut s = up.repo.writable_session("main").await?;
        s.add_group(Path::root(), group_json()).await?;
        s.add_group(Path::new("/g")?, group_json()).await?;
        s.add_array(Path::new("/g/a")?, shape(&[3, 2]), None, array_json()).await?;
        s.set_chunk_ref(Path::new("/g/a")?, ChunkIndices(vec![0, 0]), Some(inline(1)))
            .await?;
        s.set_chunk_ref(Path::new("/g/a")?, ChunkIndices(vec![1, 1]), Some(native(2)))
            .await?;
        s.set_chunk_ref(
            Path::new("/g/a")?,
            ChunkIndices(vec![2, 0]),
            Some(virtual_ref(3)),
        )
        .await?;
        s.commit("c1").execute().await?;
        let mut s = up.repo.writable_session("main").await?;
        s.set_chunk_ref(Path::new("/g/a")?, ChunkIndices(vec![0, 0]), Some(native(4)))
            .await?;
        s.delete_chunks(&Path::new("/g/a")?, [ChunkIndices(vec![1, 1])]).await?;
        s.update_group(
            &Path::new("/g")?,
            Bytes::from_static(
                br#"{"zarr_format":3,"node_type":"group","attributes":{"x":1}}"#,
            ),
        )
        .await?;
        s.commit("c2").execute().await?;
        convert_in_order(&up).await?;
        assert_all_converted(&up).await
    }

    #[tokio_test]
    async fn a_delta_over_the_budget_is_streamed() -> TestResult {
        let history_of = async || -> TestResult<Upgrade> {
            let up = fresh().await?;
            commit_chunks(&up.repo, "main", "/a", 4, 0..4).await?;
            commit_chunks(&up.repo, "main", "/a", 6, 2..6).await?;
            commit_chunks(&up.repo, "main", "/a", 3, 0..0).await?;
            up.progress.start_phase(Phase::Convert, 0, 0);
            Ok(up)
        };
        let up = history_of().await?;
        let history = History::read(&up).await?;
        let tip = history.ordered().last().ok_or("no snapshot")?.id.clone();
        let budget = Budget::new(0);
        let prepared = prepare(&up, &history, &tip, &budget).await?;
        assert!(prepared.streamed());
        drop(prepared);
        convert_with_budget(&up, &budget, true).await?;
        assert_eq!(budget.used.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_all_converted(&up).await?;
        // Each ref read is counted once, streamed or computed ahead.
        let ahead = history_of().await?;
        convert_with_budget(&ahead, &Budget::new(u64::MAX), false).await?;
        let read = up.progress.refs_done_overall();
        assert!(read > 0);
        assert_eq!(read, ahead.progress.refs_done_overall());
        Ok(())
    }

    #[tokio_test]
    async fn converts_moves_swaps_and_recreates() -> TestResult {
        let up = fresh().await?;
        // A move needs the destination's parent group.
        commit_group(&up.repo, "main", "/").await?;
        commit_chunks(&up.repo, "main", "/a", 4, 0..2).await?;
        let c1 = commit_chunks(&up.repo, "main", "/b", 4, 2..4).await?;
        let mut s = up.repo.writable_session("main").await?;
        s.add_group(Path::new("/g")?, group_json()).await?;
        s.add_array(Path::new("/g/x")?, shape(&[2]), None, array_json()).await?;
        s.commit("c2").execute().await?;
        let mut s = up.repo.rearrange_session("main").await?;
        s.move_node(Path::new("/a")?, Path::new("/t")?).await?;
        s.move_node(Path::new("/b")?, Path::new("/a")?).await?;
        s.move_node(Path::new("/t")?, Path::new("/b")?).await?;
        s.move_node(Path::new("/g")?, Path::new("/h")?).await?;
        let swapped = s.commit("swap").execute().await?;
        let mut s = up.repo.writable_session("main").await?;
        s.delete_array(Path::new("/a")?).await?;
        s.add_array(Path::new("/a")?, shape(&[4]), None, array_json()).await?;
        s.set_chunk_ref(Path::new("/a")?, ChunkIndices(vec![0]), Some(inline(9))).await?;
        s.commit("recreate").execute().await?;
        convert_in_order(&up).await?;
        assert_all_converted(&up).await?;
        // A moved node keeps its Icechunk 3 id.
        let before = up.v3.fetch_snapshot_v3(&c1).await?;
        let after = up.v3.fetch_snapshot_v3(&swapped).await?;
        let a_before =
            existing_record(&up.v3, &before, &Path::new("/a")?).await?.ok_or("no /a")?;
        let b_after =
            existing_record(&up.v3, &after, &Path::new("/b")?).await?.ok_or("no /b")?;
        assert_eq!(a_before.id, b_after.id);
        Ok(())
    }

    #[tokio_test]
    async fn converts_resizes_and_shifts() -> TestResult {
        let up = fresh().await?;
        commit_chunks(&up.repo, "main", "/a", 4, 0..4).await?;
        commit_chunks(&up.repo, "main", "/a", 6, 4..6).await?;
        commit_chunks(&up.repo, "main", "/a", 3, 0..0).await?;
        commit_chunks(&up.repo, "main", "/a", 6, 5..6).await?;
        // A shift: every ref moves one place down.
        let path = Path::new("/a")?;
        let mut s = up.repo.writable_session("main").await?;
        for i in 0..5 {
            let next = s.get_chunk_ref(&path, &ChunkIndices(vec![i + 1])).await?;
            s.set_chunk_ref(path.clone(), ChunkIndices(vec![i]), next).await?;
        }
        s.delete_chunks(&path, [ChunkIndices(vec![5])]).await?;
        s.commit("shift").execute().await?;
        convert_in_order(&up).await?;
        assert_all_converted(&up).await
    }

    #[tokio_test]
    async fn a_manifest_rewrite_writes_no_pages() -> TestResult {
        let up = fresh().await?;
        commit_chunks(&up.repo, "main", "/a", 4, 0..4).await?;
        let c1 = commit_chunks(&up.repo, "main", "/b", 300, 0..300).await?;
        let mut s = up.repo.writable_session("main").await?;
        let c2 = s.commit("rewrite").rewrite_manifests().execute().await?;
        convert_in_order(&up).await?;
        let (p, s) =
            (up.v3.fetch_snapshot_v3(&c1).await?, up.v3.fetch_snapshot_v3(&c2).await?);
        assert_eq!(s.data.nodes, p.data.nodes);
        assert_eq!(s.data.chunk_refs, p.data.chunk_refs);
        assert_converted(&up, &c2).await
    }

    #[tokio_test]
    async fn converts_amends_branches_and_tags() -> TestResult {
        let up = fresh().await?;
        let c1 = commit_chunks(&up.repo, "main", "/a", 4, 0..2).await?;
        commit_chunks(&up.repo, "main", "/a", 4, 2..3).await?;
        let mut s = up.repo.writable_session("main").await?;
        s.set_chunk_ref(Path::new("/a")?, ChunkIndices(vec![3]), Some(inline(3))).await?;
        s.commit("amended").amend().execute().await?;
        up.repo.create_branch("dev", &c1).await?;
        commit_group(&up.repo, "dev", "/d").await?;
        up.repo.create_tag("t", &c1).await?;
        convert_in_order(&up).await?;
        assert_all_converted(&up).await
    }

    #[tokio_test]
    async fn a_snapshot_reattached_to_the_initial_snapshot_is_built_in_full() -> TestResult
    {
        let up = fresh().await?;
        commit_chunks(&up.repo, "main", "/a", 4, 0..2).await?;
        commit_group(&up.repo, "main", "/g").await?;
        let tip = commit_chunks(&up.repo, "main", "/a", 4, 2..4).await?;
        expire(
            Arc::clone(up.repo.asset_manager()),
            Utc::now(),
            ExpiredRefAction::Ignore,
            ExpiredRefAction::Ignore,
            &Default::default(),
            100,
        )
        .await?;
        let generations = convert_in_order(&up).await?;
        assert_eq!(generations.get(&tip), Some(&1));
        assert_converted(&up, &tip).await
    }

    #[tokio_test]
    async fn arrays_cross_the_in_record_limit_both_ways() -> TestResult {
        // One packed ref takes about 66 bytes: a smaller limit keeps none in a record.
        let ic3 = Ic3Config { in_record_refs_max_bytes: Some(96), ..Default::default() };
        let config = RepositoryConfig { ic3: Some(ic3), ..Default::default() };
        let up = upgrade(v2_repo(new_in_memory_storage().await?, config).await?);
        commit_chunks(&up.repo, "main", "/big", 100, 0..100).await?;
        let c2 = commit_chunks(&up.repo, "main", "/small", 100, 0..3).await?;
        let mut s = up.repo.writable_session("main").await?;
        s.delete_chunks(&Path::new("/big")?, (1..100).map(|i| ChunkIndices(vec![i])))
            .await?;
        for i in 3..100 {
            s.set_chunk_ref(Path::new("/small")?, ChunkIndices(vec![i]), Some(inline(i)))
                .await?;
        }
        let c3 = s.commit("cross").execute().await?;
        convert_in_order(&up).await?;
        assert_all_converted(&up).await?;
        let in_tree = async |id: &SnapshotId, path: &str| -> TestResult<bool> {
            let snap = up.v3.fetch_snapshot_v3(id).await?;
            let rec = existing_record(&up.v3, &snap, &Path::new(path)?)
                .await?
                .ok_or("no record")?;
            Ok(matches!(&rec.body, RecordBody::Array(m) if m.refs == RecordRefs::InTree))
        };
        assert!(in_tree(&c2, "/big").await?);
        assert!(!in_tree(&c2, "/small").await?);
        assert!(in_tree(&c3, "/big").await?, "in-tree placement is sticky");
        assert!(in_tree(&c3, "/small").await?);
        Ok(())
    }

    #[tokio_test]
    async fn invalid_metadata_names_the_node() -> TestResult {
        let up = fresh().await?;
        let mut s = up.repo.writable_session("main").await?;
        s.add_group(Path::new("/bad")?, Bytes::from_static(b"not json")).await?;
        let c1 = s.commit("bad").execute().await?;
        let err = convert_in_order(&up).await.expect_err("invalid metadata");
        let kind = err
            .downcast_ref::<crate::migrations::MigrationError>()
            .ok_or("another error")?
            .kind();
        match kind {
            MigrationErrorKind::InvalidNodeMetadata { snapshot, path, .. } => {
                assert_eq!(snapshot, &c1);
                assert_eq!(path, "/bad");
            }
            other => panic!("{other}"),
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_missing_manifest_of_a_listed_snapshot() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = v2_repo(Arc::clone(&storage), RepositoryConfig::default()).await?;
        let c1 = commit_chunks(&repo, "main", "/a", 4, 0..2).await?;
        let file = repo
            .asset_manager()
            .fetch_snapshot(&c1)
            .await?
            .manifest_files()
            .next()
            .ok_or("no manifest")??;
        storage
            .delete_batch(
                &repo.storage_context(),
                "manifests",
                vec![(file.id.to_string(), 0)],
            )
            .await?;
        // A fresh asset manager: `reopen` would share the manifest cache.
        let up = upgrade(Repository::open(storage).execute().await?);
        let err = convert_in_order(&up).await.expect_err("a missing manifest");
        let kind = err
            .downcast_ref::<crate::migrations::MigrationError>()
            .ok_or("another error")?
            .kind();
        assert!(
            matches!(kind, MigrationErrorKind::MissingObject { listed: true, .. }),
            "{kind}"
        );
        Ok(())
    }

    /// Commits on `main` a snapshot written by hand, holding the tip's nodes after
    /// `edit`.
    async fn commit_by_hand(
        repo: &Repository,
        edit: impl FnOnce(&mut Vec<NodeSnapshot>),
    ) -> TestResult<SnapshotId> {
        let am = repo.asset_manager();
        let tip = repo.lookup_branch("main").await?;
        let parent = am.fetch_snapshot(&tip).await?;
        let mut nodes: Vec<NodeSnapshot> = parent.iter().collect::<Result<_, _>>()?;
        edit(&mut nodes);
        nodes.sort_by(|a, b| a.path.cmp(&b.path));
        let manifests = parent.manifest_files().collect::<Result<Vec<_>, _>>()?;
        let snap = Arc::new(Snapshot::from_iter(
            None,
            Some(tip),
            SpecVersionBin::V2,
            "by hand",
            None,
            manifests,
            None,
            nodes.into_iter().map(Ok::<_, IcechunkFormatError>),
        )?);
        am.write_snapshot(Arc::clone(&snap), WriteHint::NewObject).await?;
        let info = SnapshotInfo::from_snapshot_file(&snap)?;
        am.update_repo_info(
            repo.config().repo_update_retries(),
            |repo_info, backup, _| {
                let update = UpdateType::NewCommitUpdate {
                    branch: "main".to_string(),
                    new_snap_id: info.id.clone(),
                };
                Ok(Arc::new(
                    repo_info
                        .add_snapshot(
                            SpecVersionBin::V2,
                            info.clone(),
                            Some("main"),
                            update,
                            None,
                            backup,
                            100,
                        )
                        .map_err(|e| e.inject())?,
                ))
            },
        )
        .await?;
        Ok(snap.id().clone())
    }

    #[tokio_test]
    async fn an_initial_snapshot_with_nodes_is_damaged() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = v2_repo(Arc::clone(&storage), RepositoryConfig::default()).await?;
        let initial = Snapshot::INITIAL_SNAPSHOT_ID;
        let root = NodeSnapshot {
            id: NodeId::random_v2(),
            path: Path::root(),
            user_data: group_json(),
            node_data: NodeData::Group,
        };
        let snap = Snapshot::from_iter(
            Some(initial.clone()),
            None,
            SpecVersionBin::V2,
            "Repository initialized",
            None,
            Vec::new(),
            None,
            [Ok::<_, IcechunkFormatError>(root)],
        )?;
        repo.asset_manager().write_snapshot(Arc::new(snap), WriteHint::Atomic).await?;
        let up = upgrade(Repository::open(storage).execute().await?);
        let err = convert_in_order(&up).await.expect_err("a damaged initial snapshot");
        let kind = err
            .downcast_ref::<crate::migrations::MigrationError>()
            .ok_or("another error")?
            .kind();
        assert!(
            matches!(kind, MigrationErrorKind::DamagedSnapshot { snapshot, .. } if snapshot == &initial),
            "{kind}"
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_damaged_snapshot_names_itself() -> TestResult {
        let up = fresh().await?;
        commit_group(&up.repo, "main", "/g").await?;
        let damaged = commit_by_hand(&up.repo, |nodes| {
            for node in nodes.iter_mut().filter(|n| n.path == Path::new("/g").unwrap()) {
                node.node_data = NodeData::Array {
                    shape: shape(&[2]),
                    dimension_names: None,
                    manifests: Vec::new(),
                };
            }
        })
        .await?;
        let up = upgrade(up.repo.reopen(None, None).await?);
        let err = convert_in_order(&up).await.expect_err("a damaged snapshot");
        let kind = err
            .downcast_ref::<crate::migrations::MigrationError>()
            .ok_or("another error")?
            .kind();
        match kind {
            MigrationErrorKind::DamagedSnapshot { snapshot, .. } => {
                assert_eq!(snapshot, &damaged);
            }
            other => panic!("{other}"),
        }
        let text = kind.to_string();
        assert!(text.contains(&damaged.to_string()), "{text}");
        assert!(text.contains("still a working Icechunk 2 repository"), "{text}");
        Ok(())
    }

    /// Every key in storage with its size, read from storage, not from a cache.
    async fn stored(up: &Upgrade) -> TestResult<BTreeSet<(String, u64)>> {
        Ok(up
            .repo
            .storage()
            .list_objects(&up.repo.storage_context(), "")
            .await?
            .map_ok(|o| (o.id.trim_start_matches('/').to_string(), o.size_bytes))
            .try_collect()
            .await?)
    }

    /// Written apart from the code under test: Icechunk 3 snapshot objects sit under
    /// fan-out directories, Icechunk 2 snapshot files directly under `snapshots/`.
    fn is_icechunk_3_key(key: &str) -> bool {
        key.strip_prefix("snapshots/").is_some_and(|name| name.contains('/'))
            || ["nodes/", "chunk-refs/", "catalog/", "indexes/", "recent"]
                .iter()
                .any(|dir| key.starts_with(dir))
    }

    async fn icechunk_2_keys(up: &Upgrade) -> TestResult<BTreeSet<(String, u64)>> {
        let mut keys = stored(up).await?;
        keys.retain(|(key, _)| !is_icechunk_3_key(key));
        assert!(keys.iter().any(|(key, _)| key.starts_with("snapshots/")));
        Ok(keys)
    }

    async fn survey_now(up: &Upgrade) -> TestResult<(History, Survey, Generations)> {
        let history = History::read(up).await?;
        let mut generations = Generations::new();
        let found = survey(up, &history, &mut generations).await?;
        Ok((history, found, generations))
    }

    #[tokio_test]
    async fn a_survey_reads_only_converted_snapshots_the_upgrade_has_not_seen()
    -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let up =
            upgrade(v2_repo(Arc::clone(&storage), RepositoryConfig::default()).await?);
        commit_group(&up.repo, "main", "/g").await?;
        commit_chunks(&up.repo, "main", "/a", 4, 0..2).await?;
        let (history, found, mut generations) = survey_now(&up).await?;
        convert_pending(&up, &history, &found, &mut generations).await?;

        let snapshot_reads = async |up: &Upgrade| -> TestResult<usize> {
            let history = History::read(up).await?;
            // the page cache would serve them too
            up.v3.clear_ic3_page_cache();
            recorder.take_requests();
            let found = survey(up, &history, &mut Generations::new()).await?;
            assert!(found.pending.is_empty());
            assert_eq!(found.converted, history.len() as u64);
            let paths: Vec<String> =
                history.ordered().iter().map(|e| snapshot_path(&e.id)).collect();
            Ok(recorder
                .take_requests()
                .into_iter()
                .filter(|(req, path)| *req == Req::Get && paths.contains(path))
                .count())
        };
        assert_eq!(snapshot_reads(&up).await?, 0);

        let other = Upgrade::new(
            Repository::open(storage).execute().await?,
            UpgradeOptions::new(false),
        );
        assert_eq!(snapshot_reads(&other).await?, history.len());
        assert_eq!(snapshot_reads(&other).await?, 0);
        Ok(())
    }

    #[tokio_test]
    async fn converts_branches_and_a_rerun_converts_nothing() -> TestResult {
        let up = fresh().await?;
        let c1 = commit_chunks(&up.repo, "main", "/a", 8, 0..4).await?;
        commit_chunks(&up.repo, "main", "/a", 8, 4..8).await?;
        up.repo.create_branch("dev", &c1).await?;
        commit_group(&up.repo, "dev", "/d").await?;
        commit_chunks(&up.repo, "dev", "/a", 8, 0..1).await?;

        let (history, found, mut generations) = survey_now(&up).await?;
        convert_pending(&up, &history, &found, &mut generations).await?;
        assert_eq!(generations.len(), history.len());
        assert_all_converted(&up).await?;

        let (history, found, mut generations) = survey_now(&up).await?;
        assert!(found.pending.is_empty());
        assert_eq!(found.converted, history.len() as u64);
        let stats = pipeline(&up, &history, &found, &mut generations).await?;
        assert_eq!(stats, PipelineStats::default());
        Ok(())
    }

    #[tokio_test]
    async fn a_linear_history_computes_deltas_ahead() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let repo = v2_repo(storage, RepositoryConfig::default()).await?;
        let mut ids = Vec::new();
        for i in 0..6 {
            ids.push(commit_chunks(&repo, "main", "/a", 12, 2 * i..2 * i + 2).await?);
        }
        let up = upgrade(repo.reopen(None, None).await?);
        let (history, found, mut generations) = survey_now(&up).await?;
        // The survey read the Icechunk 2 files; drop them so the pipeline reads again.
        up.v2.clear_snapshot_cache();
        recorder.take_requests();
        pipeline(&up, &history, &found, &mut generations).await?;
        let requests = recorder.take_requests();
        let last = ids.last().ok_or("no commit")?;
        let read_last = requests
            .iter()
            .position(|(req, path)| {
                *req == Req::Get && path == &format!("snapshots/{last}")
            })
            .ok_or("the last snapshot file was not read")?;
        let wrote_first = requests
            .iter()
            .position(|(req, path)| {
                *req == Req::Create && path == &snapshot_path(&ids[0])
            })
            .ok_or("the first converted snapshot was not written")?;
        assert!(
            read_last < wrote_first,
            "the last delta started after the first apply ended"
        );
        assert_all_converted(&up).await
    }

    #[tokio_test]
    async fn resumes_after_a_child_was_written_before_its_parent() -> TestResult {
        let up = fresh().await?;
        let c1 = commit_chunks(&up.repo, "main", "/a", 4, 0..2).await?;
        let c2 = commit_chunks(&up.repo, "main", "/b", 4, 0..2).await?;
        convert_in_order(&up).await?;
        let key = snapshot_path(&c1);
        let name =
            key.strip_prefix(&format!("{SNAPSHOTS_DIR}/")).ok_or("a snapshot path")?;
        up.repo
            .storage()
            .delete_batch(
                &up.repo.storage_context(),
                SNAPSHOTS_DIR,
                vec![(name.to_string(), 0)],
            )
            .await?;

        let up = upgrade(up.repo.reopen(None, None).await?);
        let (history, found, mut generations) = survey_now(&up).await?;
        assert_eq!(found.pending, vec![c1.clone()]);
        assert_eq!(generations.get(&c2), Some(&2));
        convert_pending(&up, &history, &found, &mut generations).await?;
        assert_converted(&up, &c1).await?;
        assert_converted(&up, &c2).await?;
        let (s1, s2) =
            (up.v3.fetch_snapshot_v3(&c1).await?, up.v3.fetch_snapshot_v3(&c2).await?);
        let a1 = existing_record(&up.v3, &s1, &Path::new("/a")?).await?.ok_or("no /a")?;
        let a2 = existing_record(&up.v3, &s2, &Path::new("/a")?).await?.ok_or("no /a")?;
        assert_eq!(a1.id, a2.id);
        Ok(())
    }

    #[tokio_test]
    async fn the_pipeline_streams_a_delta_over_the_budget() -> TestResult {
        let repo =
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?;
        commit_chunks(&repo, "main", "/a", 600, 0..2).await?;
        commit_chunks(&repo, "main", "/a", 600, 2..502).await?;
        commit_chunks(&repo, "main", "/a", 600, 502..504).await?;
        let mut options = UpgradeOptions::new(false);
        options.delta_budget_bytes = 8 << 10;
        options.concurrency = NonZeroU16::MIN;
        let up = Upgrade::new(repo, options);
        let (history, found, mut generations) = survey_now(&up).await?;
        let stats = pipeline(&up, &history, &found, &mut generations).await?;
        assert_eq!(stats.streamed, 1);
        assert_eq!(stats.precomputed, history.len() as u64 - 1);
        assert_all_converted(&up).await
    }

    #[tokio_test]
    async fn a_stale_conversion_stops_and_discard_recovers() -> TestResult {
        let up = fresh().await?;
        commit_chunks(&up.repo, "main", "/a", 4, 0..2).await?;
        let tip = commit_chunks(&up.repo, "main", "/a", 4, 2..4).await?;
        let before_conversion = icechunk_2_keys(&up).await?;
        convert_in_order(&up).await?;
        expire(
            Arc::clone(up.repo.asset_manager()),
            Utc::now(),
            ExpiredRefAction::Ignore,
            ExpiredRefAction::Ignore,
            &Default::default(),
            100,
        )
        .await?;
        // Expiration rewrote `repo`.
        let before_discard = icechunk_2_keys(&up).await?;
        let names = |keys: &BTreeSet<(String, u64)>| {
            keys.iter().map(|(key, _)| key.clone()).collect::<BTreeSet<_>>()
        };
        assert!(names(&before_conversion).is_subset(&names(&before_discard)));

        let (history, found, mut generations) = survey_now(&up).await?;
        assert_eq!(
            found.stale.iter().map(|s| &s.snapshot).collect::<Vec<_>>(),
            vec![&tip]
        );
        let err = convert_pending(&up, &history, &found, &mut generations)
            .await
            .expect_err("stale");
        assert!(
            matches!(err.kind(), MigrationErrorKind::StaleConversion { stale: 1, .. }),
            "{err}"
        );

        assert!(discard_converted(&up).await? > 0);
        assert_eq!(icechunk_2_keys(&up).await?, before_discard);
        let left: Vec<String> = stored(&up)
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| is_icechunk_3_key(key))
            .collect();
        assert!(left.is_empty(), "{left:?}");

        let (history, found, mut generations) = survey_now(&up).await?;
        assert_eq!(found.converted, 0);
        assert_eq!(found.pending.len(), history.len());
        convert_pending(&up, &history, &found, &mut generations).await?;
        assert_all_converted(&up).await?;
        assert_eq!(icechunk_2_keys(&up).await?, before_discard);
        Ok(())
    }

    #[tokio_test]
    async fn discard_refuses_after_the_switch() -> TestResult {
        let up = fresh().await?;
        commit_group(&up.repo, "main", "/g").await?;
        convert_in_order(&up).await?;
        let ctx = up.repo.storage_context();
        let RepoObject::V2 { info, version } =
            read_repo_object(up.repo.storage().as_ref(), &ctx).await?
        else {
            return Err("not an Icechunk 2 repo object".into());
        };
        replace_repo_object(up.repo.storage().as_ref(), &ctx, &info, &version, 3).await?;
        let before = stored(&up).await?;
        assert!(before.iter().any(|(key, _)| is_icechunk_3_key(key)));
        let err = discard_converted(&up).await.expect_err("refused");
        assert!(err.to_string().contains("already switched"), "{err}");
        assert_eq!(stored(&up).await?, before);
        assert!(!History::read(&up).await?.ordered().is_empty());
        Ok(())
    }

    /// Every converted snapshot's records, each with its refs, in history order.
    type ConvertedState =
        Vec<(SnapshotId, BTreeMap<Path, (NodeRecord, BTreeMap<Vec<u32>, ChunkPayload>)>)>;

    async fn converted_state(up: &Upgrade) -> TestResult<ConvertedState> {
        let mut out = Vec::new();
        for entry in History::read(up).await?.ordered() {
            let snap = up.v3.fetch_snapshot_v3(&entry.id).await?;
            let mut nodes = BTreeMap::new();
            for rec in existing_descendants(&up.v3, &snap, &Path::root()).await? {
                let refs = match &rec.body {
                    RecordBody::Array(_) => {
                        existing_chunks(&up.v3, &snap, rec.clone())
                            .map_ok(|(c, p)| (c.0, p))
                            .try_collect()
                            .await?
                    }
                    RecordBody::Group => BTreeMap::new(),
                };
                nodes.insert(rec.path()?, (rec, refs));
            }
            out.push((entry.id.clone(), nodes));
        }
        Ok(out)
    }

    fn bulk_config(root_budget: Option<u64>) -> RepositoryConfig {
        RepositoryConfig {
            // Puts above 96 never stay in a record.
            ic3: Some(Ic3Config {
                in_record_refs_max_bytes: Some(96),
                root_budget_bytes: root_budget,
                ..Default::default()
            }),
            manifest: Some(ManifestConfig {
                splitting: Some(ManifestSplittingConfig::with_size(7)),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// Sets every chunk of `coords` of `path` to an inline ref tagged `tag`.
    async fn set_chunks(
        s: &mut crate::session::Session,
        path: &str,
        coords: impl IntoIterator<Item = Vec<u32>>,
        tag: u32,
    ) -> TestResult {
        for c in coords {
            let n = c.iter().fold(tag, |acc, &x| acc.wrapping_mul(31).wrapping_add(x));
            s.set_chunk_ref(Path::new(path)?, ChunkIndices(c), Some(inline(n))).await?;
        }
        Ok(())
    }

    fn grid(rows: u32, cols: u32) -> impl Iterator<Item = Vec<u32>> {
        (0..rows).flat_map(move |r| (0..cols).map(move |c| vec![r, c]))
    }

    /// Arrays born big and small, growing past the in-record limit, changed in the
    /// tree, deleted and re-created, created empty and filled later.
    async fn bulk_history(repo: &Repository) -> TestResult {
        commit_group(repo, "main", "/").await?;
        let mut s = repo.writable_session("main").await?;
        s.add_array(Path::new("/a")?, shape(&[300]), None, array_json()).await?;
        set_chunks(&mut s, "/a", (0..300).map(|i| vec![i]), 1).await?;
        s.add_array(Path::new("/tiny")?, shape(&[300]), None, array_json()).await?;
        set_chunks(&mut s, "/tiny", (0..3).map(|i| vec![i]), 2).await?;
        s.add_array(Path::new("/m")?, shape(&[30, 12]), None, array_json()).await?;
        set_chunks(&mut s, "/m", grid(30, 12), 3).await?;
        s.add_array(Path::new("/e")?, shape(&[300]), None, array_json()).await?;
        s.commit("born").execute().await?;

        let mut s = repo.writable_session("main").await?;
        s.add_array(Path::new("/b")?, shape(&[500]), None, array_json()).await?;
        set_chunks(&mut s, "/b", (0..500).map(|i| vec![i]), 4).await?;
        set_chunks(&mut s, "/tiny", (3..200).map(|i| vec![i]), 5).await?;
        set_chunks(&mut s, "/a", (0..10).map(|i| vec![i]), 6).await?;
        s.delete_chunks(&Path::new("/a")?, (290..300).map(|i| ChunkIndices(vec![i])))
            .await?;
        s.add_array(Path::new("/c")?, shape(&[300]), None, array_json()).await?;
        set_chunks(&mut s, "/c", (0..50).map(|i| vec![i]), 7).await?;
        s.commit("grown").execute().await?;

        let mut s = repo.writable_session("main").await?;
        s.delete_array(Path::new("/m")?).await?;
        s.add_array(Path::new("/m")?, shape(&[30, 12]), None, array_json()).await?;
        set_chunks(&mut s, "/m", grid(20, 12), 8).await?;
        set_chunks(&mut s, "/e", (0..300).map(|i| vec![i]), 9).await?;
        s.commit("renewed").execute().await?;
        Ok(())
    }

    #[tokio_test]
    async fn bulk_builds_convert_as_copy_on_write_does() -> TestResult {
        for root_budget in [None, Some(128)] {
            let repo =
                v2_repo(new_in_memory_storage().await?, bulk_config(root_budget)).await?;
            bulk_history(&repo).await?;
            let run =
                async |chunk: usize,
                       group_bytes: u64,
                       budget: u64|
                       -> TestResult<(ConvertedState, ArrayPaths, u64)> {
                    let mut up = upgrade(repo.reopen(None, None).await?);
                    up.bulk_chunk_refs = chunk;
                    up.bulk_group_bytes = group_bytes;
                    up.progress.start_phase(Phase::Convert, 0, 0);
                    discard_converted(&up).await?;
                    let (_, paths) =
                        convert_with_budget(&up, &Budget::new(budget), budget == 0)
                            .await?;
                    assert_all_converted(&up).await?;
                    Ok((
                        converted_state(&up).await?,
                        paths,
                        up.progress.refs_done_overall(),
                    ))
                };
            let (cow, paths, read) = run(usize::MAX, u64::MAX, u64::MAX).await?;
            assert_eq!(paths, ArrayPaths::default());
            // Precomputed deltas; streamed ones in groups of about 15 manifests, of
            // 105 refs in a one-dimensional array: some of them leaves, the last ones
            // not; groups of one manifest or band each, none of them leaves; groups
            // that cut bands of `/m`, which falls back.
            let (some, one) = (4 << 20, 300 << 10);
            for (group_bytes, budget, leaves) in
                [(some, u64::MAX, true), (some, 0, true), (one, 0, false), (1, 0, false)]
            {
                let (bulk, paths, bulk_read) = run(8, group_bytes, budget).await?;
                let case =
                    format!("group bytes {group_bytes}, budget {budget}: {paths:?}");
                assert_eq!(bulk, cow, "{case}");
                assert_eq!(bulk_read, read, "{case}");
                assert!(paths.bulk > 0, "{case}");
                assert_eq!(paths.leaves > 0, leaves, "{case}");
                assert_eq!(paths.read_ahead > 0, budget == 0, "{case}");
            }
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_failed_bulk_upload_fails_the_conversion_and_a_rerun_finishes() -> TestResult
    {
        let (storage, recorder) = recorded_storage().await;
        let repo = v2_repo(Arc::clone(&storage), bulk_config(Some(128))).await?;
        bulk_history(&repo).await?;
        let mut up = upgrade(Repository::open(Arc::clone(&storage)).execute().await?);
        up.bulk_chunk_refs = 8;
        recorder.arm(Fault { req: Req::Put, prefix: "chunk-refs", after: None });
        let (history, found, mut generations) = survey_now(&up).await?;
        let err = convert_pending(&up, &history, &found, &mut generations)
            .await
            .expect_err("an injected failure");
        assert!(err.to_string().contains("injected failure"), "{err}");

        let mut up = upgrade(Repository::open(storage).execute().await?);
        up.bulk_chunk_refs = 8;
        let (history, found, mut generations) = survey_now(&up).await?;
        assert!(!found.pending.is_empty());
        assert!(found.converted > 0, "the run converted some snapshots first");
        let stats = pipeline(&up, &history, &found, &mut generations).await?;
        assert!(stats.arrays.bulk > 0, "{stats:?}");
        assert_all_converted(&up).await
    }

    #[tokio_test]
    async fn a_failed_discard_keeps_the_converted_initial_snapshot() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        // A small root budget: the conversion writes pages.
        let ic3 = Ic3Config {
            in_record_refs_max_bytes: Some(96),
            root_budget_bytes: Some(128),
            ..Default::default()
        };
        let config = RepositoryConfig { ic3: Some(ic3), ..Default::default() };
        let up = upgrade(v2_repo(storage, config).await?);
        commit_chunks(&up.repo, "main", "/a", 100, 0..100).await?;
        commit_group(&up.repo, "main", "/g").await?;
        convert_in_order(&up).await?;
        let keys = stored(&up).await?;
        assert!(keys.iter().any(|(key, _)| key.starts_with("chunk-refs/")), "{keys:?}");
        recorder.arm(Fault { req: Req::Delete, prefix: "chunk-refs", after: None });
        let err = discard_converted(&up).await.expect_err("a failed delete");
        assert!(matches!(err.kind(), MigrationErrorKind::DiscardFailed { .. }), "{err}");
        let text = err.to_string();
        assert!(text.contains("chunk-refs/"), "{text}");
        assert!(text.contains("still a working Icechunk 2 repository"), "{text}");
        let initial = snapshot_path(&Snapshot::INITIAL_SNAPSHOT_ID);
        let snapshots: Vec<String> = stored(&up)
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| key.starts_with("snapshots/") && is_icechunk_3_key(key))
            .collect();
        assert_eq!(snapshots, vec![initial]);

        assert!(discard_converted(&up).await? > 0);
        assert!(!stored(&up).await?.iter().any(|(key, _)| is_icechunk_3_key(key)));
        Ok(())
    }
}
