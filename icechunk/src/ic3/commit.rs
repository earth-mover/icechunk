//! A commit (format design §11.1, §11.2): the session's changes become copy-on-write
//! mutations of the base snapshot's node tree and chunk-refs tree, index trees for
//! the indexes it creates, and one delta per index it has entries for (N§8.4), then
//! a new snapshot.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
};

use chrono::{DateTime, SubsecRound as _, Utc};
use futures::{future::try_join_all, try_join};
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    V3ResultExt as _,
    cow::{self, Mutation, UpdateFn},
    index::{
        IndexDefinition, IndexOp, btree_data,
        delta::{DeltaEntry, delta_entries, merge_newest_wins, tier_plan, write_delta},
        ensure_indexes_supported,
        maintain::{IndexOrigin, build_indexes_except, def_entries, plan_index_ops},
    },
    invalid, malformed,
    pack::TreePolicy,
    read::{self, in_grid, key_order_coords, record_refs},
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::ic3::{InvalidInput, invalid_input};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    change_set::{ArrayData, ChangeSet, ChunkTable, MoveTracker, MovedTo},
    format::{
        NodeId, Path, SnapshotId,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, NodeData, NodeSnapshot, SnapshotProperties},
        timestamp_after,
        v3::{
            fields::{Doc, split_doc},
            ids::{CommitStamp, IndexId, is_handle, new_snapshot_id, node_id},
            keys::{chunk_refs_key, chunk_refs_range, node_key},
            page::{
                BTreeDeltaData, BTreeIndexData, IndexData, IndexEntryData, SnapshotData,
                SnapshotKind,
            },
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
            refs::packed_block_size,
        },
    },
    repository::{RepositoryResult, session_to_repository_error},
    session::{CommitMethod, SessionError, SessionResult},
};

#[derive(Debug)]
pub struct CommitRequest<'a> {
    pub am: &'a Arc<AssetManager>,
    pub config: &'a RepositoryConfig,
    pub base: &'a SnapshotId,
    /// An amend replaces `base`: the new snapshot gets `base`'s parent.
    pub method: CommitMethod,
    pub change_set: &'a ChangeSet,
    pub message: &'a str,
    pub properties: SnapshotProperties,
    pub kind: SnapshotKind,
}

#[derive(Debug)]
pub struct CommitResult {
    /// The stored snapshot.
    pub snapshot: Arc<SnapshotV3>,
    /// Handle → node id, for every new node that held a handle.
    pub assigned: HashMap<NodeId, NodeId>,
}

#[cfg(test)]
tokio::task_local! {
    /// The salt of every commit stamp `write_snapshot` draws in this task, so tests
    /// can make two snapshots' stamps collide.
    pub(crate) static FIXED_SALT: u128;
}

fn commit_stamp(generation: u64) -> RepositoryResult<CommitStamp> {
    #[cfg(test)]
    if let Ok(salt) = FIXED_SALT.try_with(|salt| *salt) {
        return CommitStamp::new(generation, salt).or_repo();
    }
    CommitStamp::random(generation).or_repo()
}

/// Writes the pages and the snapshot of a commit on `req.base`; the repo info is
/// left to the caller.
pub async fn write_snapshot(req: CommitRequest<'_>) -> SessionResult<CommitResult> {
    let CommitRequest { am, config, base, method, change_set, message, properties, kind } =
        req;

    let base = am.fetch_snapshot_v3(base).await.inject()?;
    ensure_indexes_supported(&base)?;
    let stamp = commit_stamp(base.data.generation).inject()?;
    let generation = base
        .data
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid("snapshot generation overflow"))
        .inject()?;

    let max_bytes = config.ic3().in_record_refs_max_bytes();
    let mut refs_muts = Vec::new();
    let (mut muts, assigned) = match change_set {
        ChangeSet::Rearrange(moves) => {
            (move_mutations(am, &base, moves).await?, HashMap::new())
        }
        ChangeSet::Edit(_) => {
            node_mutations(change_set, &stamp, max_bytes, &mut refs_muts)?
        }
    };
    existing_array_mutations(
        am,
        &base,
        change_set,
        &stamp,
        max_bytes,
        &mut muts,
        &mut refs_muts,
    )
    .await?;
    let reader = TreeReader::new(Arc::clone(am), &base);
    let indexes = IndexPlan::new(&base, change_set.index_ops(), &[], &[], &stamp)?;
    let muts = muts.into_values().collect();
    let captured = if !indexes.has_defs() {
        cow::capture(&reader, TreeSel::Nodes, muts).await?
    } else {
        cow::capture_with_new(&reader, TreeSel::Nodes, muts).await?
    };
    let index_entries = indexes.entries(captured.old(), captured.new_entries())?;
    let replaced: Vec<Vec<u8>> = match indexes.creates() {
        true => captured.old().iter().map(|(k, _)| k.clone()).collect(),
        false => Vec::new(),
    };
    refs_muts.extend(deleted_array_ranges(change_set, captured.old()));
    let refs_muts = in_key_order(refs_muts)?;

    let node_policy = TreePolicy::for_tree(config.ic3(), TreeSel::Nodes);
    let refs_policy = TreePolicy::for_tree(config.ic3(), TreeSel::ChunkRefs);
    let chunk_refs = async {
        if refs_muts.is_empty() {
            return Ok(base.data.chunk_refs.clone());
        }
        cow::apply(&reader, am, TreeSel::ChunkRefs, refs_muts, &refs_policy)
            .await
            .map(|outcome| outcome.root)
    };
    let (nodes, chunk_refs, indexes) = try_join!(
        cow::finish(am, captured, &node_policy),
        chunk_refs,
        indexes.write(&reader, am, config, index_entries, &replaced)
    )?;

    let flushed_at = flushed_after(&[&base]);
    let metadata = stored_metadata(&properties).inject()?;
    let data = SnapshotData {
        id: new_snapshot_id(flushed_at).or_repo().inject()?,
        flushed_at,
        message: message.to_string(),
        metadata,
        kind,
        generation,
        parent_id: match method {
            CommitMethod::NewCommit => Some(base.id().clone()),
            CommitMethod::Amend => base.data.parent_id.clone(),
        },
        nodes: nodes.root,
        chunk_refs,
        indexes,
    };
    let snapshot = am.write_snapshot_v3(&data).await.inject()?;
    Ok(CommitResult { snapshot, assigned })
}

/// Writes a snapshot with the content of `tip` and the parent `onto`; the repo info is
/// left to the caller.
pub async fn write_squash_snapshot(
    am: &Arc<AssetManager>,
    tip: &SnapshotId,
    onto: &SnapshotId,
    message: &str,
    properties: &SnapshotProperties,
) -> RepositoryResult<Arc<SnapshotV3>> {
    let tip = am.fetch_snapshot_v3(tip).await?;
    ensure_indexes_supported(&tip).map_err(session_to_repository_error)?;
    // ic[impl squash.result.generation]
    let generation = tip
        .data
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid("snapshot generation overflow"))?;
    // ic[impl squash.result.timestamp]
    let flushed_at = flushed_after(&[&tip]);
    let data = SnapshotData {
        // ic[impl squash.result.new-id]
        id: new_snapshot_id(flushed_at).or_repo()?,
        flushed_at,
        // ic[impl squash.result.message]
        message: message.to_string(),
        metadata: stored_metadata(properties)?,
        kind: SnapshotKind::Commit,
        generation,
        parent_id: Some(onto.clone()),
        // ic[impl squash.result.content]
        nodes: tip.data.nodes.clone(),
        chunk_refs: tip.data.chunk_refs.clone(),
        indexes: tip.data.indexes.clone(),
    };
    am.write_snapshot_v3(&data).await
}

/// Now, truncated to µs, but strictly after every snapshot of `after`: see
/// [`timestamp_after`].
pub(super) fn flushed_after(after: &[&SnapshotV3]) -> DateTime<Utc> {
    let now = Utc::now().trunc_subsecs(6);
    after
        .iter()
        .map(|s| s.data.flushed_at)
        .max()
        .map_or(now, |parent| timestamp_after(now, parent))
}

/// Property names and their JSON-encoded values, as a snapshot stores them.
pub(super) fn stored_metadata(
    properties: &SnapshotProperties,
) -> RepositoryResult<Vec<(String, Vec<u8>)>> {
    properties
        .iter()
        .map(|(name, value)| {
            serde_json::to_vec(value)
                .map(|json| (name.clone(), json))
                .map_err(|e| invalid(format!("metadata {name}: {e}")))
        })
        .collect()
}

/// The base's indexes after the commit's index operations (N§8.7).
pub(super) struct IndexPlan {
    /// By id: each definition and, for one kept from the base, its data there.
    defs: Vec<(IndexId, IndexDefinition, Option<Kept>)>,
}

/// A base index kept by the commit, possibly under another id.
struct Kept {
    /// Its position in the base's `indexes`.
    base_pos: usize,
    data: BTreeIndexData,
}

/// One commit's delta entries per index, sorted by key.
pub(super) type IndexEntries = BTreeMap<IndexId, Vec<DeltaEntry>>;

impl IndexPlan {
    /// Creates get the id `stamp ‖ n`, `n` counting the commit's creates.
    /// `adopted`: indexes created with a given id (a merge carrying a source index).
    /// `aliases`: `(base id, new id)`, a base index and its deltas kept under a new id.
    pub(super) fn new(
        base: &SnapshotV3,
        ops: &[IndexOp],
        adopted: &[(IndexId, IndexDefinition)],
        aliases: &[(IndexId, IndexId)],
        stamp: &CommitStamp,
    ) -> SessionResult<Self> {
        let alias: HashMap<IndexId, IndexId> = aliases.iter().copied().collect();
        let new_id = |id: IndexId| alias.get(&id).copied().unwrap_or(id);
        let base_defs = base
            .data
            .indexes
            .iter()
            .map(|i| Ok((i.def.id, IndexDefinition::from_data(&i.def)?)))
            .collect::<SessionResult<Vec<_>>>()?;
        let base_pos: HashMap<IndexId, usize> = base
            .data
            .indexes
            .iter()
            .enumerate()
            .map(|(pos, i)| (i.def.id, pos))
            .collect();
        let kept = |id: IndexId| {
            let pos = *base_pos
                .get(&id)
                .ok_or_else(|| invalid(format!("no base index {id:?}")))
                .inject()?;
            let data = btree_data(base, pos)?.clone();
            Ok::<_, SessionError>(Kept { base_pos: pos, data })
        };
        let mut defs = plan_index_ops(&base_defs, ops)?
            .into_iter()
            .map(|(origin, def)| match origin {
                IndexOrigin::Existing(id) => Ok((new_id(id), def, Some(kept(id)?))),
                IndexOrigin::Created(n) => Ok((IndexId::new(stamp, n), def, None)),
            })
            .collect::<SessionResult<Vec<_>>>()?;
        // adopted definitions come from a stored snapshot, not from the caller
        for (id, def) in adopted {
            if let Err(e) = def.validate() {
                return Err(malformed(format!("the adopted index {:?}: {e}", def.name)))
                    .inject();
            }
            if defs.iter().any(|(i, d, _)| i == id || d.name == def.name) {
                return Err(invalid(format!(
                    "the adopted index {:?} ({id:?}) collides with an existing one",
                    def.name
                )))
                .inject();
            }
            defs.push((*id, def.clone(), None));
        }
        defs.sort_by_key(|(id, _, _)| *id);
        Ok(Self { defs })
    }

    pub(super) fn creates(&self) -> bool {
        self.defs.iter().any(|(_, _, kept)| kept.is_none())
    }

    pub(super) fn has_defs(&self) -> bool {
        !self.defs.is_empty()
    }

    /// The delta entries of the node records the commit replaced (`old`) and put
    /// (`new`), both in key order: per index, a tombstone for each old key the new
    /// record lacks and a put for each new key the old record lacks. Strict
    /// definitions are enforced on the new records.
    pub(super) fn entries(
        &self,
        old: &[(Vec<u8>, NodeRecord)],
        new: &[(Vec<u8>, NodeRecord)],
    ) -> SessionResult<IndexEntries> {
        let mut out = IndexEntries::new();
        if self.defs.is_empty() {
            return Ok(out);
        }
        let keys_of = |rec: Option<&NodeRecord>, path: &Path, strict: bool| {
            let mut keys = BTreeSet::new();
            if let Some(rec) = rec {
                for (id, def, _) in &self.defs {
                    def_entries(def, rec, path, strict, |k| {
                        keys.insert((*id, k));
                    })?;
                }
            }
            Ok::<_, SessionError>(keys)
        };
        let (mut old, mut new) = (old.iter().peekable(), new.iter().peekable());
        loop {
            let key = match (old.peek(), new.peek()) {
                (Some((o, _)), Some((n, _))) => o.min(n),
                (Some((k, _)), None) | (None, Some((k, _))) => k,
                (None, None) => break,
            };
            let o = old.next_if(|(k, _)| k == key).map(|(_, r)| r);
            let n = new.next_if(|(k, _)| k == key).map(|(_, r)| r);
            let Some(path) = o.or(n).map(NodeRecord::path) else { break };
            let path = path.or_repo().inject()?;
            let (before, after) = (keys_of(o, &path, false)?, keys_of(n, &path, true)?);
            for (id, key) in before.difference(&after) {
                out.entry(*id)
                    .or_default()
                    .push(DeltaEntry { key: key.clone(), put: false });
            }
            for (id, key) in after.difference(&before) {
                out.entry(*id)
                    .or_default()
                    .push(DeltaEntry { key: key.clone(), put: true });
            }
        }
        out.values_mut().for_each(|entries| entries.sort_unstable());
        Ok(out)
    }

    /// The snapshot's indexes, building the created ones from the base's node tree.
    /// Per index with entries, they become a delta at the tier of the plan over that
    /// index's deltas, merged with the deltas the plan consumes (N§8.4); the other
    /// indexes keep their deltas. `replaced`: the sorted keys of the records the
    /// commit replaces or deletes, which a build doesn't check against `strict`.
    pub(super) async fn write(
        self,
        reader: &TreeReader<'_>,
        am: &AssetManager,
        config: &RepositoryConfig,
        mut entries: IndexEntries,
        replaced: &[Vec<u8>],
    ) -> SessionResult<Vec<IndexEntryData>> {
        let cfg = config.ic3();
        let index_policy = TreePolicy::for_tree(cfg, TreeSel::Index(0));
        let delta_policy =
            TreePolicy::for_tree(cfg, TreeSel::Delta { index: 0, delta: 0 });
        let defs = self.defs;
        let built = async {
            let created: Vec<(IndexId, &IndexDefinition)> = defs
                .iter()
                .filter(|(_, _, kept)| kept.is_none())
                .map(|(id, def, _)| (*id, def))
                .collect();
            build_indexes_except(reader, am, &created, &index_policy, replaced).await
        };
        let deltas = try_join_all(defs.iter().map(|(id, _, kept)| {
            let mine = entries.remove(id).filter(|e| !e.is_empty());
            let (base_pos, old) = match kept {
                Some(k) => (Some(k.base_pos), k.data.deltas.as_slice()),
                None => (None, &[][..]),
            };
            let delta_policy = &delta_policy;
            async move {
                let Some(mine) = mine else { return Ok(old.to_vec()) };
                let plan = tier_plan(old, cfg.delta_fanout(), cfg.delta_tiers());
                let reads = plan.consumed.iter().map(|&delta| async move {
                    let index = base_pos
                        .ok_or_else(|| invalid("a created index consumes a delta"))
                        .inject()?;
                    let tree = TreeSel::Delta { index, delta };
                    delta_entries(reader, tree, Vec::new(), None).await
                });
                // oldest first, then the commit's own entries
                let mut inputs = try_join_all(reads).await?;
                inputs.push(mine);
                let new = write_delta(
                    am,
                    merge_newest_wins(inputs)?,
                    plan.tier,
                    delta_policy,
                    cfg.delta_root_budget_bytes(),
                )
                .await?;
                let consumed: HashSet<usize> = plan.consumed.into_iter().collect();
                Ok::<_, SessionError>(
                    old.iter()
                        .enumerate()
                        .filter(|(i, _)| !consumed.contains(i))
                        .map(|(_, d)| d.clone())
                        .chain(new)
                        .collect::<Vec<BTreeDeltaData>>(),
                )
            }
        }));
        let (built, deltas) = try_join!(built, deltas)?;
        let mut built = built.into_iter();
        defs.into_iter()
            .zip(deltas)
            .map(|((id, def, kept), deltas)| {
                let tree = match kept {
                    Some(k) => k.data.tree,
                    None => built
                        .next()
                        .ok_or_else(|| invalid("an index build returned no tree"))
                        .inject()?,
                };
                Ok(IndexEntryData {
                    def: def.to_data(id),
                    data: IndexData::BTree(BTreeIndexData { tree, deltas }),
                })
            })
            .collect()
    }
}

type NodeMuts = BTreeMap<Vec<u8>, Mutation<NodeRecord>>;

/// Node-tree mutations of deleted nodes, new nodes and updated groups, by key, and
/// the ids given to handles: `node_id(stamp, i)` with `i` counting the handles in
/// node-key order. New arrays placed in the tree add their refs to `refs_muts`.
fn node_mutations(
    change_set: &ChangeSet,
    stamp: &CommitStamp,
    max_bytes: u64,
    refs_muts: &mut Vec<Mutation<ChunkPayload>>,
) -> SessionResult<(NodeMuts, HashMap<NodeId, NodeId>)> {
    let mut muts = NodeMuts::new();
    for (path, _) in change_set.deleted_groups().chain(change_set.deleted_arrays()) {
        let key = node_key(path);
        muts.insert(key.clone(), Mutation::Delete(key));
    }

    let mut new_nodes: Vec<(Vec<u8>, NodeSnapshot)> =
        change_set.new_nodes_iterator().map(|n| (node_key(&n.path), n)).collect();
    new_nodes.sort_by(|a, b| a.0.cmp(&b.0));
    let mut assigned = HashMap::new();
    let mut handles = 0u32;
    for (key, node) in new_nodes {
        let id = if is_handle(&node.id) {
            let id = node_id(stamp, handles);
            handles = handles
                .checked_add(1)
                .ok_or_else(|| invalid("too many new nodes in one commit"))
                .inject()?;
            assigned.insert(node.id.clone(), id.clone());
            id
        } else {
            node.id.clone()
        };
        let doc = parse_doc(&node.path, &node.user_data)?;
        let body = match node.node_data {
            NodeData::Group => RecordBody::Group,
            NodeData::Array { shape, dimension_names, .. } => {
                let written: BTreeMap<Vec<u32>, ChunkPayload> = change_set
                    .array_manifest(&node.id)
                    .into_iter()
                    .flatten()
                    .filter(|(coords, _)| in_grid(&shape, &coords.0))
                    .filter_map(|(coords, payload)| {
                        Some((coords.0.clone(), payload.clone()?))
                    })
                    .collect();
                let refs_stamp = (!written.is_empty()).then_some(*stamp);
                let refs = match place(written, &shape, None, max_bytes)? {
                    Placed::InRecord(refs) => refs,
                    Placed::InTree(refs) => {
                        tree_puts(&id, None, refs, refs_muts)?;
                        RecordRefs::InTree
                    }
                };
                RecordBody::Array(ArrayMeta {
                    shape,
                    dimension_names,
                    key_order: None,
                    refs_stamp,
                    refs,
                })
            }
        };
        let rec = NodeRecord { key: key.clone(), id, doc, body };
        // replaces the delete of a node deleted and created again at this path
        muts.insert(key.clone(), Mutation::Put(key, rec));
    }

    for id in change_set.updated_groups() {
        let (path, definition) = change_set
            .updated_path(id)
            .zip(change_set.get_updated_group(id))
            .ok_or_else(|| invalid(format!("updated group {id} has no path")))
            .inject()?;
        let doc = parse_doc(path, definition)?;
        let update = existing_update(path, id, move |old| match old.body {
            RecordBody::Group => Some(NodeRecord { doc, ..old }),
            RecordBody::Array(_) => None,
        });
        insert_new_key(&mut muts, path, Mutation::Update(node_key(path), update))?;
    }
    Ok((muts, assigned))
}

/// Node-tree mutations of a rearrange session: each moved record deleted at its old
/// key and put, as it is, at its new one. Fails instead of replacing a node that isn't
/// moving away, or of putting two moved records at one key.
// FIXME(ic3): holds the records of the moved subtrees in memory
async fn move_mutations(
    am: &Arc<AssetManager>,
    base: &SnapshotV3,
    moves: &MoveTracker,
) -> SessionResult<NodeMuts> {
    let mut moved = Vec::new();
    for rec in read::subtrees(am, base, moves.original_roots()).await? {
        let path = rec.path().or_repo().inject()?;
        match moves.moved_to(&path) {
            MovedTo::To(p) if *p != path => {
                let p = p.into_owned();
                moved.push((rec.key.clone(), NodeRecord { key: node_key(&p), ..rec }, p));
            }
            MovedTo::To(_) | MovedTo::NotMoved(_) => {}
            MovedTo::Overwritten => {
                return Err(invalid(format!(
                    "{path}: a node of the snapshot under the destination of a move"
                )))
                .inject();
            }
        }
    }
    let vacated: HashSet<Vec<u8>> = moved.iter().map(|(old, _, _)| old.clone()).collect();
    let mut muts: NodeMuts =
        vacated.iter().map(|old| (old.clone(), Mutation::Delete(old.clone()))).collect();
    let mut filled = HashSet::new();
    for (_, rec, path) in moved {
        let key = rec.key.clone();
        if !filled.insert(key.clone()) {
            return Err(invalid(format!("two nodes of the snapshot moved to {path}")))
                .inject();
        }
        // a key both vacated and filled keeps the put
        let mutation = match vacated.contains(&key) {
            true => Mutation::Put(key.clone(), rec),
            false => Mutation::Update(key.clone(), insert_absent(path, rec)),
        };
        muts.insert(key, mutation);
    }
    Ok(muts)
}

/// An update that puts `rec`, moved to `path`, where the tree has no record.
fn insert_absent(path: Path, rec: NodeRecord) -> UpdateFn<NodeRecord> {
    Box::new(move |old| match old {
        None => Ok(Some(rec)),
        Some(old) => Err(invalid(format!(
            "a move to {path} would replace node {} of the snapshot",
            old.id
        )))
        .inject(),
    })
}

/// An existing array with new metadata, chunk changes or both.
struct ArrayChange<'a> {
    id: &'a NodeId,
    path: &'a Path,
    metadata: Option<&'a ArrayData>,
    chunks: Option<&'a ChunkTable>,
}

/// Puts of the existing arrays' new records, and their chunk-refs mutations. The old
/// records are read first, in one descent: the change set's chunk tables are then
/// merged without copying them into the update closures of a capture.
async fn existing_array_mutations(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    change_set: &ChangeSet,
    stamp: &CommitStamp,
    max_bytes: u64,
    muts: &mut NodeMuts,
    refs_muts: &mut Vec<Mutation<ChunkPayload>>,
) -> SessionResult<()> {
    let new_ids: HashSet<&NodeId> =
        change_set.new_arrays().map(|(_, id, _)| id).collect();
    let ids: HashSet<&NodeId> = change_set
        .updated_arrays()
        .chain(change_set.arrays_with_chunk_changes().filter(|id| !new_ids.contains(id)))
        .collect();
    let mut changes = Vec::new();
    for id in ids {
        let metadata = change_set.get_updated_array(id);
        let chunks = change_set.array_manifest(id).filter(|t| !t.is_empty());
        if metadata.is_none() && chunks.is_none() {
            continue;
        }
        let path = change_set
            .updated_path(id)
            .ok_or_else(|| invalid(format!("updated array {id} has no path")))
            .inject()?;
        changes.push(ArrayChange { id, path, metadata, chunks });
    }
    if changes.is_empty() {
        return Ok(());
    }

    let paths: Vec<Path> = changes.iter().map(|c| c.path.clone()).collect();
    let olds = read::existing_records(am, snap, &paths).await?;
    let olds: Vec<NodeRecord> = olds
        .into_iter()
        .zip(&changes)
        .map(|(old, c)| match old {
            Some(old @ NodeRecord { body: RecordBody::Array(_), .. })
                if old.id == *c.id =>
            {
                Ok(old)
            }
            _ => Err(invalid(format!(
                "the base snapshot has no array {} at {}",
                c.id, c.path
            ))),
        })
        .collect::<Result<_, _>>()
        .inject()?;

    // R19: a shrink deletes the in-tree refs outside the new grid
    let stale = try_join_all(changes.iter().zip(&olds).map(|(c, old)| async move {
        let RecordBody::Array(meta) = &old.body else { return Ok(Vec::new()) };
        let shape = c.metadata.map_or(&meta.shape, |d| &d.shape);
        if matches!(meta.refs, RecordRefs::InTree) && shrinks(&meta.shape, shape) {
            read::out_of_grid_keys(am, snap, &old.id, meta.key_order.as_deref(), shape)
                .await
        } else {
            Ok(Vec::new())
        }
    }))
    .await?;

    for ((change, old), stale) in changes.into_iter().zip(olds).zip(stale) {
        let path = change.path;
        let rec = change.apply(old, stale, stamp, max_bytes, refs_muts)?;
        insert_new_key(muts, path, Mutation::Put(rec.key.clone(), rec))?;
    }
    Ok(())
}

/// Whether some chunk coordinates of `old` are outside `new`'s grid.
pub(super) fn shrinks(old: &ArrayShape, new: &ArrayShape) -> bool {
    old.len() != new.len() || old.num_chunks().zip(new.num_chunks()).any(|(o, n)| n < o)
}

impl ArrayChange<'_> {
    /// The new record of the array, from its old one. `stale` are the keys of its
    /// in-tree refs outside the new grid.
    fn apply(
        self,
        old: NodeRecord,
        stale: Vec<Vec<u8>>,
        stamp: &CommitStamp,
        max_bytes: u64,
        refs_muts: &mut Vec<Mutation<ChunkPayload>>,
    ) -> SessionResult<NodeRecord> {
        let RecordBody::Array(meta) = old.body else {
            return Err(invalid(format!("{} is not an array", self.path))).inject();
        };
        let (doc, shape, dimension_names) = match self.metadata {
            Some(data) => (
                parse_doc(self.path, &data.user_data)?,
                data.shape.clone(),
                data.dimension_names.clone(),
            ),
            None => (old.doc, meta.shape.clone(), meta.dimension_names.clone()),
        };
        // FIXME(ic3): a `key_order` (no API sets one yet) must be rewritten when ndim
        // changes; `chunk_refs_key` and `check_array_meta` reject it otherwise.
        let order = meta.key_order.as_deref();
        let (refs, refs_stamp) = match &meta.refs {
            // In-tree placement is sticky, even if the refs would fit the record again.
            RecordRefs::InTree => {
                let mut deleted_outside = HashSet::new();
                for (coords, payload) in self.chunks.into_iter().flatten() {
                    let key =
                        chunk_refs_key(&old.id, &coords.0, order).or_repo().inject()?;
                    let inside = in_grid(&shape, &coords.0);
                    match payload.as_ref().filter(|_| inside) {
                        Some(p) => refs_muts.push(Mutation::Put(key, p.clone())),
                        None => {
                            if !inside && !stale.is_empty() {
                                deleted_outside.insert(key.clone());
                            }
                            refs_muts.push(Mutation::Delete(key));
                        }
                    }
                }
                let changed = self.chunks.is_some() || !stale.is_empty();
                refs_muts.extend(
                    stale
                        .into_iter()
                        .filter(|key| !deleted_outside.contains(key))
                        .map(Mutation::Delete),
                );
                let refs_stamp = if changed { Some(*stamp) } else { meta.refs_stamp };
                (RecordRefs::InTree, refs_stamp)
            }
            _ if self.chunks.is_none() && shape == meta.shape => {
                (meta.refs.clone(), meta.refs_stamp)
            }
            _ => {
                let mut refs: BTreeMap<Vec<u32>, ChunkPayload> =
                    record_refs(&meta).into_iter().collect();
                for (coords, payload) in self.chunks.into_iter().flatten() {
                    match payload {
                        Some(p) => refs.insert(coords.0.clone(), p.clone()),
                        None => refs.remove(&coords.0),
                    };
                }
                let before = refs.len();
                refs.retain(|coords, _| in_grid(&shape, coords));
                let changed = self.chunks.is_some() || refs.len() != before;
                let refs_stamp = if changed { Some(*stamp) } else { meta.refs_stamp };
                match place(refs, &shape, order, max_bytes)? {
                    Placed::InRecord(refs) => (refs, refs_stamp),
                    Placed::InTree(refs) => {
                        tree_puts(&old.id, order, refs, refs_muts)?;
                        (RecordRefs::InTree, refs_stamp)
                    }
                }
            }
        };
        let meta = ArrayMeta {
            shape,
            dimension_names,
            key_order: meta.key_order,
            refs_stamp,
            refs,
        };
        Ok(NodeRecord { key: old.key, id: old.id, doc, body: RecordBody::Array(meta) })
    }
}

pub(super) enum Placed {
    InRecord(RecordRefs),
    /// In key order.
    InTree(Vec<(Vec<u32>, ChunkPayload)>),
}

/// Where an array's refs go (P6, P18): its record when their packed block fits
/// `max_bytes`, dense when every chunk of the grid has a ref; else the tree.
pub(super) fn place(
    refs: BTreeMap<Vec<u32>, ChunkPayload>,
    shape: &ArrayShape,
    key_order: Option<&[u8]>,
    max_bytes: u64,
) -> SessionResult<Placed> {
    let mut refs: Vec<(Vec<u32>, ChunkPayload)> = refs.into_iter().collect();
    if key_order.is_some() {
        refs.sort_by_cached_key(|(coords, _)| key_order_coords(coords, key_order));
    }
    if refs.is_empty() {
        return Ok(Placed::InRecord(RecordRefs::Sparse(refs)));
    }
    // every packed ref takes at least one byte
    if refs.len() as u64 > max_bytes {
        return Ok(Placed::InTree(refs));
    }
    let payloads: Vec<&ChunkPayload> = refs.iter().map(|(_, p)| p).collect();
    if packed_block_size(&payloads).or_repo().inject()? as u64 > max_bytes {
        return Ok(Placed::InTree(refs));
    }
    let grid = shape.num_chunks().try_fold(1u64, |acc, n| acc.checked_mul(n.into()));
    if grid == Some(refs.len() as u64) {
        Ok(Placed::InRecord(RecordRefs::Dense(
            refs.into_iter().map(|(_, p)| p).collect(),
        )))
    } else {
        Ok(Placed::InRecord(RecordRefs::Sparse(refs)))
    }
}

/// Puts of an array's refs under its node id.
fn tree_puts(
    id: &NodeId,
    key_order: Option<&[u8]>,
    refs: Vec<(Vec<u32>, ChunkPayload)>,
    refs_muts: &mut Vec<Mutation<ChunkPayload>>,
) -> SessionResult<()> {
    refs_muts.reserve(refs.len());
    for (coords, payload) in refs {
        let key = chunk_refs_key(id, &coords, key_order).or_repo().inject()?;
        refs_muts.push(Mutation::Put(key, payload));
    }
    Ok(())
}

/// The delete-range of every deleted array whose old record (from the node-tree
/// capture) has its refs in the tree.
fn deleted_array_ranges(
    change_set: &ChangeSet,
    old_records: &[(Vec<u8>, NodeRecord)],
) -> Vec<Mutation<ChunkPayload>> {
    let deleted: HashSet<&NodeId> =
        change_set.deleted_arrays().map(|(_, id)| id).collect();
    old_records
        .iter()
        .filter(|(_, old)| {
            deleted.contains(&old.id)
                && matches!(
                    &old.body,
                    RecordBody::Array(ArrayMeta { refs: RecordRefs::InTree, .. })
                )
        })
        .map(|(_, old)| {
            let (lo, hi) = chunk_refs_range(&old.id);
            Mutation::DeleteRange(lo, hi)
        })
        .collect()
}

/// Sorted by key, sorted in place; two mutations of one key are an error.
pub(super) fn in_key_order(
    mut muts: Vec<Mutation<ChunkPayload>>,
) -> SessionResult<Vec<Mutation<ChunkPayload>>> {
    muts.sort_unstable_by(|a, b| a.key().cmp(b.key()));
    if let Some(w) = muts.windows(2).find(|w| w[0].key() == w[1].key()) {
        return Err(invalid(format!("two chunk-refs mutations of {:?}", w[0].key())))
            .inject();
    }
    Ok(muts)
}

fn parse_doc(path: &Path, user_data: &[u8]) -> SessionResult<Doc> {
    split_doc(user_data).or_else(|e| {
        invalid_input(InvalidInput::Metadata {
            path: path.clone(),
            message: e.to_string(),
        })
    })
}

/// An update of the record of node `id` at `path`; `replace` returns `None` when the
/// stored node has the wrong type.
fn existing_update(
    path: &Path,
    id: &NodeId,
    replace: impl FnOnce(NodeRecord) -> Option<NodeRecord> + Send + 'static,
) -> UpdateFn<NodeRecord> {
    let (path, id) = (path.clone(), id.clone());
    Box::new(move |old| {
        let mismatch = || {
            invalid(format!("the base snapshot has no node {id} of this type at {path}"))
        };
        match old {
            Some(old) if old.id == id => replace(old).map(Some).ok_or_else(mismatch),
            _ => Err(mismatch()),
        }
        .inject()
    })
}

/// Adds the mutation of an existing node, whose key must carry no other mutation.
fn insert_new_key(
    muts: &mut NodeMuts,
    path: &Path,
    mutation: Mutation<NodeRecord>,
) -> SessionResult<()> {
    let key = mutation.key().to_vec();
    if muts.contains_key(&key) {
        return Err(invalid(format!("{path} is both updated and replaced"))).inject();
    }
    muts.insert(key, mutation);
    Ok(())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::{
        Repository,
        format::{
            IcechunkFormatErrorKind, format_constants::SpecVersionBin,
            snapshot::NodeType, v3::V3Error,
        },
        new_in_memory_storage,
        repository::{RepositoryErrorKind, VersionInfo},
        session::SessionErrorKind,
    };

    /// A coarse clock, such as `Date.now()` in the browser, or a parent from a machine
    /// whose clock is ahead, can leave now not after the parent: the new snapshot goes
    /// one microsecond after the newest of them.
    #[tokio::test]
    async fn flushed_after_a_parent_ahead_of_the_clock()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(storage)
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let am = repo.asset_manager();
        let tip = am.fetch_snapshot_v3(&repo.lookup_branch("main").await?).await?;
        let ahead = |secs| -> Result<_, Box<dyn std::error::Error>> {
            let mut data = tip.data.clone();
            data.id = SnapshotId::random();
            data.flushed_at =
                Utc::now().trunc_subsecs(6) + chrono::TimeDelta::seconds(secs);
            Ok(data)
        };
        let near = am.write_snapshot_v3(&ahead(5)?).await?;
        let far = am.write_snapshot_v3(&ahead(10)?).await?;
        let one_us = chrono::TimeDelta::microseconds(1);
        assert_eq!(flushed_after(&[&near]), near.data.flushed_at + one_us);
        assert_eq!(flushed_after(&[&far, &near]), far.data.flushed_at + one_us);

        let now = Utc::now();
        let after_tip = flushed_after(&[&tip]);
        assert!(after_tip > tip.data.flushed_at && after_tip >= now.trunc_subsecs(6));
        Ok(())
    }

    /// A move onto a node of the base, which `Session::move_node` refuses, fails the
    /// commit instead of replacing the node.
    #[tokio::test]
    async fn a_move_never_replaces_a_node() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(storage)
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let mut session = repo.writable_session("main").await?;
        for p in ["/", "/a", "/b"] {
            session.add_group(Path::new(p)?, Bytes::from_static(b"{}")).await?;
        }
        let base = session.commit("tree").execute().await?;
        let a = repo
            .readonly_session(&VersionInfo::SnapshotId(base.clone()))
            .await?
            .get_node(&Path::new("/a")?)
            .await?;
        let mut moves = MoveTracker::default();
        moves.record(
            Path::new("/a")?,
            Path::new("/b")?,
            std::iter::empty(),
            &a.id,
            NodeType::Group,
        );
        let err = write_snapshot(CommitRequest {
            am: repo.asset_manager(),
            config: repo.config(),
            base: &base,
            method: CommitMethod::NewCommit,
            change_set: &ChangeSet::Rearrange(moves),
            message: "overwrite",
            properties: SnapshotProperties::default(),
            kind: SnapshotKind::Commit,
        })
        .await
        .expect_err("a move onto /b");
        match err.kind {
            SessionErrorKind::RepositoryError(RepositoryErrorKind::FormatError(
                IcechunkFormatErrorKind::V3(V3Error::Invalid(m)),
            )) => assert!(m.contains("a move to /b would replace node"), "{m}"),
            other => panic!("invalid data expected, got {other:?}"),
        }
        Ok(())
    }
}
