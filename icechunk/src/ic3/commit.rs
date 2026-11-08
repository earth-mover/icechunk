//! A commit (format design §11.1, §11.2): the session's changes become copy-on-write
//! mutations of the base snapshot's node tree and chunk-refs tree, then a new
//! snapshot.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
};

use chrono::{SubsecRound as _, Utc};
use futures::try_join;
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    V3ResultExt as _,
    cow::{self, Mutation, UpdateFn},
    invalid,
    pack::TreePolicy,
    read::{in_grid, key_order_coords, record_refs},
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    change_set::{ChangeSet, ChunkTable},
    format::{
        NodeId, Path, SnapshotId,
        manifest::ChunkPayload,
        snapshot::{
            ArrayShape, DimensionName, NodeData, NodeSnapshot, SnapshotProperties,
        },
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
    let NodeMutations { muts, assigned, mut tree_refs, sink } =
        node_mutations(change_set, &stamp, max_bytes)?;
    let reader = TreeReader::new(Arc::clone(am), &base);
    let captured = cow::capture(&reader, TreeSel::Nodes, muts).await?;
    tree_refs.extend(std::mem::take(
        &mut *sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
    ));
    let refs_muts = chunk_refs_mutations(change_set, captured.old(), tree_refs)?;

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

/// Chunk refs bound for the chunk-refs tree: `Some` puts, `None` deletes.
#[derive(Debug)]
struct TreeRefs {
    id: NodeId,
    key_order: Option<Vec<u8>>,
    refs: Vec<(Vec<u32>, Option<ChunkPayload>)>,
}

/// Filled by the update closures, which see the old records during the capture.
type TreeRefsSink = Arc<Mutex<Vec<TreeRefs>>>;

struct NodeMutations {
    /// In key order.
    muts: Vec<Mutation<NodeRecord>>,
    /// Handle → node id.
    assigned: HashMap<NodeId, NodeId>,
    /// Of new arrays placed in the tree.
    tree_refs: Vec<TreeRefs>,
    /// Of updated arrays with refs in the tree, or moving there.
    sink: TreeRefsSink,
}

/// Node-tree mutations in key order, and the ids given to handles: `node_id(stamp, i)`
/// with `i` counting the handles in node-key order.
fn node_mutations(
    change_set: &ChangeSet,
    stamp: &CommitStamp,
    max_bytes: u64,
) -> SessionResult<NodeMutations> {
    let mut muts: BTreeMap<Vec<u8>, Mutation<NodeRecord>> = BTreeMap::new();
    for (path, _) in change_set.deleted_groups().chain(change_set.deleted_arrays()) {
        let key = node_key(path);
        muts.insert(key.clone(), Mutation::Delete(key));
    }

    let mut new_nodes: Vec<(Vec<u8>, NodeSnapshot)> =
        change_set.new_nodes_iterator().map(|n| (node_key(&n.path), n)).collect();
    new_nodes.sort_by(|a, b| a.0.cmp(&b.0));
    let mut assigned = HashMap::new();
    let mut tree_refs = Vec::new();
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
                    .filter_map(|(coords, payload)| {
                        Some((coords.0.clone(), payload.clone()?))
                            .filter(|(c, _)| in_grid(&shape, c))
                    })
                    .collect();
                let refs_stamp = (!written.is_empty()).then_some(*stamp);
                let refs = match place(written, &shape, None, max_bytes)? {
                    Placed::InRecord(refs) => refs,
                    Placed::InTree(refs) => {
                        tree_refs.push(TreeRefs {
                            id: id.clone(),
                            key_order: None,
                            refs: refs.into_iter().map(|(c, p)| (c, Some(p))).collect(),
                        });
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

    let sink = TreeRefsSink::default();
    let new_ids: HashSet<&NodeId> =
        change_set.new_arrays().map(|(_, id, _)| id).collect();
    let updated: HashSet<&NodeId> = change_set
        .updated_arrays()
        .chain(change_set.arrays_with_chunk_changes().filter(|id| !new_ids.contains(id)))
        .collect();
    for id in updated {
        let path = change_set
            .updated_path(id)
            .ok_or_else(|| invalid(format!("updated array {id} has no path")))
            .inject()?;
        let metadata = change_set
            .get_updated_array(id)
            .map(|data| {
                let doc = parse_doc(path, &data.user_data)?;
                Ok::<_, SessionError>((
                    doc,
                    data.shape.clone(),
                    data.dimension_names.clone(),
                ))
            })
            .transpose()?;
        let chunks = change_set.array_manifest(id).filter(|t| !t.is_empty()).cloned();
        if metadata.is_none() && chunks.is_none() {
            continue;
        }
        let change = ArrayChange {
            id: id.clone(),
            metadata,
            chunks,
            stamp: *stamp,
            max_bytes,
            sink: Arc::clone(&sink),
        };
        let update = existing_update(path, id, move |old| change.apply(old));
        insert_update(&mut muts, path, update)?;
    }
    for id in change_set.updated_groups() {
        let (path, definition) = change_set
            .updated_path(id)
            .zip(change_set.get_updated_group(id))
            .ok_or_else(|| invalid(format!("updated group {id} has no path")))
            .inject()?;
        let doc = parse_doc(path, definition)?;
        let update = existing_update(path, id, move |old| match old.body {
            RecordBody::Group => Ok(Some(NodeRecord { doc, ..old })),
            RecordBody::Array(_) => Ok(None),
        });
        insert_update(&mut muts, path, update)?;
    }
    Ok(NodeMutations { muts: muts.into_values().collect(), assigned, tree_refs, sink })
}

/// The changes of an existing array, applied to its old record.
struct ArrayChange {
    id: NodeId,
    metadata: Option<(Doc, ArrayShape, Option<Vec<DimensionName>>)>,
    chunks: Option<ChunkTable>,
    stamp: CommitStamp,
    max_bytes: u64,
    sink: TreeRefsSink,
}

impl ArrayChange {
    /// `None` when the old record is not an array.
    fn apply(self, old: NodeRecord) -> SessionResult<Option<NodeRecord>> {
        let ArrayChange { id, metadata, chunks, stamp, max_bytes, sink } = self;
        let RecordBody::Array(meta) = old.body else {
            return Ok(None);
        };
        let (doc, shape, dimension_names) = match metadata {
            Some(m) => m,
            None => (old.doc, meta.shape.clone(), meta.dimension_names.clone()),
        };
        let to_tree = |key_order: Option<Vec<u8>>, refs| {
            let tree_refs = TreeRefs { id, key_order, refs };
            sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(tree_refs);
        };
        let (refs, refs_stamp) = match (&meta.refs, chunks) {
            (RecordRefs::InTree, None) => (RecordRefs::InTree, meta.refs_stamp),
            // In-tree placement is sticky. FIXME(ic3): refs outside a shrunk grid stay
            // in the tree; reads filter them by the current shape, but a later grow
            // exposes them again (test_ic3::regrow_after_shrink).
            (RecordRefs::InTree, Some(table)) => {
                let refs = table
                    .into_iter()
                    .map(|(coords, payload)| {
                        let payload = payload.filter(|_| in_grid(&shape, &coords.0));
                        (coords.0, payload)
                    })
                    .collect();
                to_tree(meta.key_order.clone(), refs);
                (RecordRefs::InTree, Some(stamp))
            }
            (_, None) if shape == meta.shape => (meta.refs.clone(), meta.refs_stamp),
            (_, chunks) => {
                let mut refs: BTreeMap<Vec<u32>, ChunkPayload> =
                    record_refs(&meta).into_iter().collect();
                let has_chunks = chunks.is_some();
                for (coords, payload) in chunks.into_iter().flatten() {
                    match payload {
                        Some(p) => refs.insert(coords.0, p),
                        None => refs.remove(&coords.0),
                    };
                }
                let before = refs.len();
                refs.retain(|coords, _| in_grid(&shape, coords));
                let refs_stamp = match has_chunks || refs.len() != before {
                    true => Some(stamp),
                    false => meta.refs_stamp,
                };
                match place(refs, &shape, meta.key_order.as_deref(), max_bytes)? {
                    Placed::InRecord(refs) => (refs, refs_stamp),
                    Placed::InTree(refs) => {
                        let refs = refs.into_iter().map(|(c, p)| (c, Some(p))).collect();
                        to_tree(meta.key_order.clone(), refs);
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
        Ok(Some(NodeRecord { doc, body: RecordBody::Array(meta), ..old }))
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

/// Chunk-refs mutations in key order: the refs of `tree_refs`, and the delete-range
/// of every deleted array whose old record (from the node-tree capture) has its refs
/// in the tree.
fn chunk_refs_mutations(
    change_set: &ChangeSet,
    old_records: &[(Vec<u8>, NodeRecord)],
    tree_refs: Vec<TreeRefs>,
) -> SessionResult<Vec<Mutation<ChunkPayload>>> {
    let mut muts: BTreeMap<Vec<u8>, Mutation<ChunkPayload>> = BTreeMap::new();
    let mut insert = |key: Vec<u8>, m: Mutation<ChunkPayload>| match muts.insert(key, m) {
        None => Ok(()),
        Some(m) => Err(invalid(format!("two chunk-refs mutations of {:?}", m.key()))),
    };
    let deleted: HashSet<&NodeId> =
        change_set.deleted_arrays().map(|(_, id)| id).collect();
    for (_, old) in old_records {
        if deleted.contains(&old.id)
            && let RecordBody::Array(ArrayMeta { refs: RecordRefs::InTree, .. }) =
                &old.body
        {
            let (lo, hi) = chunk_refs_range(&old.id);
            insert(lo.clone(), Mutation::DeleteRange(lo, hi)).inject()?;
        }
    }
    for TreeRefs { id, key_order, refs } in tree_refs {
        for (coords, payload) in refs {
            let key =
                chunk_refs_key(&id, &coords, key_order.as_deref()).or_repo().inject()?;
            let m = match payload {
                Some(p) => Mutation::Put(key.clone(), p),
                None => Mutation::Delete(key.clone()),
            };
            insert(key, m).inject()?;
        }
    }
    Ok(muts.into_values().collect())
}

fn parse_doc(path: &Path, user_data: &[u8]) -> SessionResult<Doc> {
    split_doc(user_data).map_err(|e| invalid(format!("metadata of {path}: {e}"))).inject()
}

/// An update of the record of node `id` at `path`; `replace` returns `None` when the
/// stored node has the wrong type.
fn existing_update(
    path: &Path,
    id: &NodeId,
    replace: impl FnOnce(NodeRecord) -> SessionResult<Option<NodeRecord>> + Send + 'static,
) -> UpdateFn<NodeRecord> {
    let (path, id) = (path.clone(), id.clone());
    Box::new(move |old| {
        let mismatch = || {
            invalid(format!("the base snapshot has no node {id} of this type at {path}"))
        };
        match old {
            Some(old) if old.id == id => replace(old)?.map(Some).ok_or_else(mismatch),
            _ => Err(mismatch()),
        }
        .inject()
    })
}

fn insert_update(
    muts: &mut BTreeMap<Vec<u8>, Mutation<NodeRecord>>,
    path: &Path,
    update: UpdateFn<NodeRecord>,
) -> SessionResult<()> {
    let key = node_key(path);
    if muts.contains_key(&key) {
        return Err(invalid(format!("{path} is both updated and replaced"))).inject();
    }
    muts.insert(key.clone(), Mutation::Update(key, update));
    Ok(())
}
