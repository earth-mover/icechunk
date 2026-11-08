//! A commit (format design §11.1, §11.2): the session's changes become copy-on-write
//! mutations of the base snapshot's node tree and chunk-refs tree, then a new
//! snapshot.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use chrono::{SubsecRound as _, Utc};
use futures::{future::try_join_all, try_join};
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    V3ResultExt as _,
    cow::{self, Mutation, UpdateFn},
    invalid,
    pack::TreePolicy,
    read::{self, in_grid, key_order_coords, record_refs},
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    change_set::{ArrayData, ChangeSet, ChunkTable},
    format::{
        NodeId, Path, SnapshotId,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, NodeData, NodeSnapshot, SnapshotProperties},
        v3::{
            fields::{Doc, split_doc},
            ids::{CommitStamp, is_handle, node_id},
            keys::{chunk_refs_key, chunk_refs_range, node_key},
            page::{SnapshotData, SnapshotKind},
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
            refs::packed_block_size,
        },
    },
    session::{SessionError, SessionErrorKind, SessionResult},
};

#[derive(Debug)]
pub struct CommitRequest<'a> {
    pub am: &'a Arc<AssetManager>,
    pub config: &'a RepositoryConfig,
    pub base: &'a SnapshotId,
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

fn unsupported<T>(operation: &str) -> SessionResult<T> {
    Err(SessionError::capture(SessionErrorKind::Unsupported(operation.to_string())))
}

/// Writes the pages and the snapshot of a commit on `req.base`; the repo info is
/// left to the caller.
pub async fn write_snapshot(req: CommitRequest<'_>) -> SessionResult<CommitResult> {
    let CommitRequest { am, config, base, change_set, message, properties, kind } = req;
    if matches!(change_set, ChangeSet::Rearrange(_)) {
        return unsupported("moving nodes");
    }

    let base = am.fetch_snapshot_v3(base).await.inject()?;
    let stamp = CommitStamp::random(base.data.generation).or_repo().inject()?;
    let generation = base
        .data
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid("snapshot generation overflow"))
        .inject()?;

    let max_bytes = config.ic3().in_record_refs_max_bytes();
    let mut refs_muts = Vec::new();
    let (mut muts, assigned) =
        node_mutations(change_set, &stamp, max_bytes, &mut refs_muts)?;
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
    let captured =
        cow::capture(&reader, TreeSel::Nodes, muts.into_values().collect()).await?;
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
    let (nodes, chunk_refs) =
        try_join!(cow::finish(am, captured, &node_policy), chunk_refs)?;

    // FIXME(ic3): clock-drift check (IC2 fails beyond 600 s against the object
    // store's clock) not implemented.
    let flushed_at = Utc::now().trunc_subsecs(6);
    if flushed_at <= base.data.flushed_at {
        return Err(SessionError::capture(
            SessionErrorKind::InvalidSnapshotTimestampOrdering {
                parent: base.data.flushed_at,
                child: flushed_at,
            },
        ));
    }
    let metadata = properties
        .iter()
        .map(|(name, value)| {
            serde_json::to_vec(value)
                .map(|json| (name.clone(), json))
                .map_err(|e| invalid(format!("metadata {name}: {e}")))
        })
        .collect::<Result<_, _>>()
        .inject()?;
    let data = SnapshotData {
        id: SnapshotId::random(),
        flushed_at,
        message: message.to_string(),
        metadata,
        kind,
        generation,
        nodes: nodes.root,
        chunk_refs,
        indexes: base.data.indexes.clone(),
        deltas: base.data.deltas.clone(),
    };
    let snapshot = am.write_snapshot_v3(&data).await.inject()?;
    Ok(CommitResult { snapshot, assigned })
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
fn shrinks(old: &ArrayShape, new: &ArrayShape) -> bool {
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

enum Placed {
    InRecord(RecordRefs),
    /// In key order.
    InTree(Vec<(Vec<u32>, ChunkPayload)>),
}

/// Where an array's refs go (P6, P18): its record when their packed block fits
/// `max_bytes`, dense when every chunk of the grid has a ref; else the tree.
fn place(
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
fn in_key_order(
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
    split_doc(user_data).map_err(|e| invalid(format!("metadata of {path}: {e}"))).inject()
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
