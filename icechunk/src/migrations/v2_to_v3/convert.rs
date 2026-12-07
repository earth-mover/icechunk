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

use super::{
    Generations, Stored, Upgrade, fail_if_stale,
    history::{History, fetch_v2_snapshot},
    nodes::{NodeChange, compare_nodes},
    other,
    plan::Survey,
    refs::{ArrayRefs, RefChange, change_bytes, manifest_sizes, side},
    repo_object::{RepoObject, read_repo_object},
};
use crate::{
    asset_manager::{AssetManager, ConvertedWrite},
    format::{
        ManifestId, NodeId, Path, SnapshotId,
        snapshot::{NodeData, NodeSnapshot, Snapshot, SnapshotInfo},
        v3::{
            fields::split_doc,
            ids::{SNAPSHOTS_DIR, converted_node_id, v2_node_id_of},
            page::SnapshotData,
            record::{NodeRecord, RecordBody},
        },
    },
    ic3::{
        V3ResultExt as _,
        convert::{ConvertWriter, ConvertedInfo},
        malformed,
        pages::PageDir,
        read::existing_records,
        snapshot::SnapshotV3,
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
    /// Per entry of `nodes`, its ref changes in key order; `None`: read by `apply`.
    refs: Option<Vec<Vec<RefChange>>>,
    refs_read: u64,
    _held: Reservation,
}

impl Prepared {
    /// The delta didn't fit the budget: `apply` reads its refs.
    pub(crate) fn streamed(&self) -> bool {
        self.refs.is_none()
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

/// The ref changes of `change` to read, if its refs may change.
fn array_refs(
    snapshot: &SnapshotId,
    sizes: &Arc<HashMap<ManifestId, u64>>,
    change: &NodeChange,
) -> Option<ArrayRefs> {
    let (old, new) = match change {
        NodeChange::New(new) => (None, new),
        NodeChange::Changed { old, new, refs: true, .. } => (side(old), new),
        _ => return None,
    };
    let s = side(new)?;
    Some(ArrayRefs::new(
        snapshot.clone(),
        new.path.clone(),
        new.id.clone(),
        old,
        s,
        Arc::clone(sizes),
    ))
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
    let mut refs_read = 0u64;
    let mut all = Vec::with_capacity(nodes.len());
    let mut fits = true;
    'nodes: for change in &nodes {
        let Some(mut array) = array_refs(id, &sizes, change) else {
            all.push(Vec::new());
            continue;
        };
        let mut changes = Vec::new();
        while let Some(slice) = array.next_slice(up).await.map_err(damaged(id))? {
            if !held.grow(slice.iter().map(change_bytes).sum()) {
                fits = false;
                break 'nodes;
            }
            changes.extend(slice);
        }
        refs_read += array.read;
        changes.sort_by(|a, b| a.0.cmp(&b.0));
        all.push(changes);
    }
    let (refs, held, refs_read) = if fits {
        (Some(all), held, refs_read)
    } else {
        drop(all);
        drop(held);
        (None, budget.reserve(), 0)
    };
    Ok(Prepared { entry, generation, sizes, nodes, refs, refs_read, _held: held })
}

/// Ref changes of one array, computed ahead or read now.
enum Changes {
    None,
    Ready(Vec<RefChange>),
    Read(Box<ArrayRefs>),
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

async fn write_node(
    up: &Upgrade,
    w: &mut ConvertWriter,
    snapshot: &SnapshotId,
    node: NodeSnapshot,
    id: NodeId,
    old: Option<NodeRecord>,
    changes: Changes,
) -> MigrationResult<u64> {
    let doc = split_doc(&node.user_data).map_err(|e| {
        MigrationError::capture(MigrationErrorKind::InvalidNodeMetadata {
            snapshot: snapshot.clone(),
            path: node.path.to_string(),
            reason: e.to_string(),
            repo_replaced: false,
        })
    })?;
    let NodeData::Array { shape, dimension_names, .. } = node.node_data else {
        w.put_group(&node.path, id, doc);
        return Ok(0);
    };
    let old = old.and_then(|rec| match rec.body {
        RecordBody::Array(meta) => Some(meta),
        RecordBody::Group => None,
    });
    let mut array = w.array(node.path, id, doc, shape, dimension_names, old);
    let mut read = 0;
    match changes {
        Changes::None => {}
        Changes::Ready(changes) => {
            for (coords, payload) in changes {
                array.change(coords, payload).await.inject()?;
            }
        }
        Changes::Read(mut refs) => {
            while let Some(slice) =
                refs.next_slice(up).await.map_err(damaged(snapshot))?
            {
                for (coords, payload) in slice {
                    array.change(coords, payload).await.inject()?;
                }
            }
            read = refs.read;
        }
    }
    array.finish().await.inject()?;
    Ok(read)
}

/// Applies `prepared` to `parent`, S's parent's converted snapshot (the empty
/// snapshot for a root), and writes the trees' pages. Not the snapshot object.
pub(crate) async fn apply(
    up: &Upgrade,
    prepared: Prepared,
    parent: Arc<SnapshotV3>,
) -> MigrationResult<SnapshotData> {
    let Prepared { entry, generation, sizes, nodes, refs, refs_read, .. } = prepared;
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
    let streamed = refs.is_none();
    let mut ready = refs.map(Vec::into_iter);
    let mut read = refs_read;
    for change in nodes {
        let changes = match ready.as_mut().and_then(Iterator::next) {
            Some(changes) => Changes::Ready(changes),
            None if streamed => match array_refs(&entry.id, &sizes, &change) {
                Some(refs) => Changes::Read(Box::new(refs)),
                None => Changes::None,
            },
            None => Changes::None,
        };
        match change {
            NodeChange::Deleted(node) => {
                let old = take_record(&mut records, &entry, &node)?;
                w.delete_node(&node.path);
                w.delete_refs(&old).await.inject()?;
            }
            NodeChange::New(node) => {
                let v2 = node.id.v2_bytes().ok_or_else(|| {
                    malformed(format!("node {} is not an Icechunk 2 id", node.id))
                        .inject::<MigrationErrorKind>()
                })?;
                let id = converted_node_id(w.node_generation(), v2).or_repo().inject()?;
                read +=
                    write_node(up, &mut w, &entry.id, node, id, None, changes).await?;
            }
            NodeChange::Changed { old, new, moved, .. } => {
                let rec = take_record(&mut records, &entry, &old)?;
                if moved {
                    w.delete_node(&old.path);
                }
                let id = rec.id.clone();
                read += write_node(up, &mut w, &entry.id, new, id, Some(rec), changes)
                    .await?;
            }
        }
    }
    let data = w.finish().await.inject()?;
    up.progress.add_refs(read);
    Ok(data)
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
}

impl PipelineStats {
    fn count(&mut self, prepared: &Prepared) {
        if prepared.streamed() {
            self.streamed += 1;
        } else {
            self.precomputed += 1;
        }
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
        let data = apply(up, p, empty_base()?).await?;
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
                let data = apply(up, p, parent).await?;
                Ok::<_, MigrationError>((id, generation, data))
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
                let (id, generation, data) = done?;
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
        Budget, PipelineStats, apply, convert_pending, discard_converted, empty_base,
        pipeline, prepare, write_converted,
    };
    use crate::{
        Repository, RepositoryConfig,
        config::Ic3Config,
        format::{
            ChunkIndices, IcechunkFormatError, NodeId, Path, SnapshotId,
            format_constants::SpecVersionBin,
            manifest::ChunkPayload,
            repo_info::UpdateType,
            snapshot::{NodeData, NodeSnapshot, Snapshot, SnapshotInfo},
            v3::{
                ids::{SNAPSHOTS_DIR, snapshot_path, v2_node_id_of},
                record::{RecordBody, RecordRefs},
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
        convert_with_budget(up, &Budget::new(u64::MAX), false).await
    }

    async fn convert_with_budget(
        up: &Upgrade,
        budget: &Arc<Budget>,
        streamed: bool,
    ) -> TestResult<Generations> {
        let history = History::read(up).await?;
        let mut generations = Generations::new();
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
            let data = apply(up, prepared, parent).await?;
            write_converted(Arc::clone(&up.v3), data).await?;
            generations.insert(id.clone(), generation);
        }
        Ok(generations)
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
            None,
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
            || ["nodes/", "chunk-refs/", "catalog/", "indexes/", "repo.d/"]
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
            None,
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
