//! A commit (format design §11.1, §11.2): the session's changes become copy-on-write
//! mutations of the base snapshot's node tree, then a new snapshot.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use chrono::{SubsecRound as _, Utc};
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    V3ResultExt as _,
    cow::{self, Mutation, UpdateFn},
    invalid,
    pack::TreePolicy,
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    change_set::ChangeSet,
    format::{
        NodeId, Path, SnapshotId,
        snapshot::{NodeData, NodeSnapshot, SnapshotProperties},
        v3::{
            fields::{Doc, split_doc},
            ids::{CommitStamp, is_handle, node_id},
            keys::node_key,
            page::{SnapshotData, SnapshotKind},
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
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
    // FIXME(ic3): chunk changes (Task 8).
    if change_set.changed_chunks().any(|(_, mut coords)| coords.next().is_some()) {
        return unsupported("committing chunks");
    }

    let base = am.fetch_snapshot_v3(base).await.inject()?;
    let stamp = CommitStamp::random(base.data.generation).or_repo().inject()?;
    let generation = base
        .data
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid("snapshot generation overflow"))
        .inject()?;

    let (muts, assigned) = node_mutations(change_set, &stamp)?;
    let reader = TreeReader::new(Arc::clone(am), &base);
    let policy = TreePolicy::for_tree(config.ic3(), TreeSel::Nodes);
    let nodes = cow::apply(&reader, am, TreeSel::Nodes, muts, &policy).await?;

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
        chunk_refs: base.data.chunk_refs.clone(),
        indexes: base.data.indexes.clone(),
        deltas: base.data.deltas.clone(),
    };
    let snapshot = am.write_snapshot_v3(&data).await.inject()?;
    Ok(CommitResult { snapshot, assigned })
}

type NodeMutations = (Vec<Mutation<NodeRecord>>, HashMap<NodeId, NodeId>);

/// Node-tree mutations in key order, and the ids given to handles: `node_id(stamp, i)`
/// with `i` counting the handles in node-key order.
fn node_mutations(
    change_set: &ChangeSet,
    stamp: &CommitStamp,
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
                RecordBody::Array(ArrayMeta {
                    shape,
                    dimension_names,
                    key_order: None,
                    refs_stamp: None,
                    refs: RecordRefs::Sparse(Vec::new()),
                })
            }
        };
        let rec = NodeRecord { key: key.clone(), id, doc, body };
        // replaces the delete of a node deleted and created again at this path
        muts.insert(key.clone(), Mutation::Put(key, rec));
    }

    for id in change_set.updated_arrays() {
        let (path, data) = change_set
            .updated_path(id)
            .zip(change_set.get_updated_array(id))
            .ok_or_else(|| invalid(format!("updated array {id} has no path")))
            .inject()?;
        let doc = parse_doc(path, &data.user_data)?;
        let (shape, dimension_names) = (data.shape.clone(), data.dimension_names.clone());
        let update = existing_update(path, id, move |old| match old.body {
            RecordBody::Array(meta) => Some(NodeRecord {
                doc,
                body: RecordBody::Array(ArrayMeta { shape, dimension_names, ..meta }),
                ..old
            }),
            RecordBody::Group => None,
        });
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
            RecordBody::Group => Some(NodeRecord { doc, ..old }),
            RecordBody::Array(_) => None,
        });
        insert_update(&mut muts, path, update)?;
    }
    Ok((muts.into_values().collect(), assigned))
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
