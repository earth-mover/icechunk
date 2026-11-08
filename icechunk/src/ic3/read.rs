//! Node reads from the node tree (format design §9.2): one record by path, a group's
//! descendants and a group's children, as range scans of the node keys. Chunk refs
//! (§9.3) by the array's placement: dense or sparse in its record, or in the
//! chunk-refs tree.

use std::sync::Arc;

use async_stream::try_stream;
use bytes::Bytes;
use futures::{Stream, TryStreamExt as _, try_join};
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    V3ResultExt as _, invalid, malformed, snapshot::SnapshotV3, tree::TreeReader,
};
use crate::{
    asset_manager::AssetManager,
    format::{
        ChunkIndices, NodeId, Path,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, NodeData, NodeSnapshot},
        v3::{
            keys::{
                children_prefix, chunk_refs_key, chunk_refs_range, group_prefix,
                node_key, prefix_successor, split_chunk_refs_key,
            },
            page::LeafEntries,
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::snapshot::TreeSel,
    session::SessionResult,
};

/// The dimensions from most to least significant in key order; C order for `None`.
fn key_dims(ndim: usize, order: Option<&[u8]>) -> Vec<usize> {
    match order {
        None => (0..ndim).collect(),
        Some(order) => order.iter().map(|&d| d as usize).collect(),
    }
}

/// `coords` permuted into key order: comparing these compares keys.
pub(crate) fn key_order_coords(coords: &[u32], order: Option<&[u8]>) -> Vec<u32> {
    key_dims(coords.len(), order).into_iter().map(|d| coords[d]).collect()
}

/// Whether `coords` is a chunk of `shape`'s grid.
pub(crate) fn in_grid(shape: &ArrayShape, coords: &[u32]) -> bool {
    coords.len() == shape.len() && shape.valid_chunk_coord(&ChunkIndices(coords.to_vec()))
}

/// The position of `coords` among the chunks of the grid, in key order.
fn dense_position(meta: &ArrayMeta, coords: &[u32]) -> Option<usize> {
    let counts: Vec<u32> = meta.shape.num_chunks().collect();
    key_dims(counts.len(), meta.key_order.as_deref())
        .into_iter()
        .try_fold(0usize, |pos, d| {
            pos.checked_mul(counts[d] as usize)?.checked_add(coords[d] as usize)
        })
}

/// The coordinates of the chunk at `pos` in the grid, in key order.
fn dense_coords(meta: &ArrayMeta, mut pos: usize) -> Vec<u32> {
    let counts: Vec<u32> = meta.shape.num_chunks().collect();
    let mut coords = vec![0; counts.len()];
    for d in key_dims(counts.len(), meta.key_order.as_deref()).into_iter().rev() {
        let n = counts[d].max(1) as usize;
        coords[d] = (pos % n) as u32;
        pos /= n;
    }
    coords
}

/// The refs in the record with their coordinates, in key order; empty for in-tree
/// refs.
pub(crate) fn record_refs(meta: &ArrayMeta) -> Vec<(Vec<u32>, ChunkPayload)> {
    match &meta.refs {
        RecordRefs::InTree => Vec::new(),
        RecordRefs::Dense(refs) => refs
            .iter()
            .enumerate()
            .map(|(pos, r)| (dense_coords(meta, pos), r.clone()))
            .collect(),
        RecordRefs::Sparse(refs) => refs.clone(),
    }
}

fn array_meta(rec: &NodeRecord) -> SessionResult<&ArrayMeta> {
    match &rec.body {
        RecordBody::Array(meta) => Ok(meta),
        RecordBody::Group => {
            Err(invalid(format!("chunk refs of group {:?}", rec.key))).inject()
        }
    }
}

/// The ref of the chunk at `coords` of an existing array; `None` outside the
/// record's grid, where stale in-tree refs may remain.
pub async fn existing_chunk_ref(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    rec: &NodeRecord,
    coords: &ChunkIndices,
) -> SessionResult<Option<ChunkPayload>> {
    let meta = array_meta(rec)?;
    let coords = coords.0.as_slice();
    if !in_grid(&meta.shape, coords) {
        return Ok(None);
    }
    match &meta.refs {
        RecordRefs::Dense(refs) => {
            Ok(dense_position(meta, coords).and_then(|pos| refs.get(pos)).cloned())
        }
        RecordRefs::Sparse(refs) => {
            let order = meta.key_order.as_deref();
            let target = key_order_coords(coords, order);
            Ok(refs
                .binary_search_by(|(c, _)| key_order_coords(c, order).cmp(&target))
                .ok()
                .map(|i| refs[i].1.clone()))
        }
        RecordRefs::InTree => {
            let key = chunk_refs_key(&rec.id, coords, meta.key_order.as_deref())
                .or_repo()
                .inject()?;
            let reader = TreeReader::new(Arc::clone(am), snap);
            match reader.find(TreeSel::ChunkRefs, &key).await.inject()? {
                Some((leaf, i)) => Ok(Some(leaf.chunk_ref(i).inject()?)),
                None => Ok(None),
            }
        }
    }
}

/// [`existing_chunk_ref`] for many coordinates, with one `find_many` per tree level
/// for in-tree refs.
pub async fn existing_chunk_refs(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    rec: &NodeRecord,
    coords: &[&ChunkIndices],
) -> SessionResult<Vec<Option<ChunkPayload>>> {
    let meta = array_meta(rec)?;
    let order = meta.key_order.as_deref();
    let mut out = vec![None; coords.len()];
    match &meta.refs {
        RecordRefs::Dense(refs) => {
            for (o, c) in out.iter_mut().zip(coords) {
                if in_grid(&meta.shape, &c.0) {
                    *o =
                        dense_position(meta, &c.0).and_then(|pos| refs.get(pos)).cloned();
                }
            }
        }
        RecordRefs::Sparse(refs) => {
            for (o, c) in out.iter_mut().zip(coords) {
                if in_grid(&meta.shape, &c.0) {
                    let target = key_order_coords(&c.0, order);
                    *o = refs
                        .binary_search_by(|(rc, _)| {
                            key_order_coords(rc, order).cmp(&target)
                        })
                        .ok()
                        .map(|i| refs[i].1.clone());
                }
            }
        }
        RecordRefs::InTree => {
            let mut keyed = Vec::with_capacity(coords.len());
            for (i, c) in coords.iter().enumerate() {
                if in_grid(&meta.shape, &c.0) {
                    let key = chunk_refs_key(&rec.id, &c.0, order).or_repo().inject()?;
                    keyed.push((key, i));
                }
            }
            keyed.sort_unstable();
            let mut keys: Vec<Vec<u8>> = keyed.iter().map(|(k, _)| k.clone()).collect();
            keys.dedup();
            let reader = TreeReader::new(Arc::clone(am), snap);
            let found = reader.find_many(TreeSel::ChunkRefs, &keys).await.inject()?;
            let mut payloads = Vec::with_capacity(found.len());
            for f in found {
                payloads.push(match f {
                    Some((leaf, i)) => Some(leaf.chunk_ref(i).inject()?),
                    None => None,
                });
            }
            let mut k = 0;
            for (key, i) in keyed {
                while keys[k] != key {
                    k += 1;
                }
                out[i] = payloads[k].clone();
            }
        }
    }
    Ok(out)
}

/// Every ref of an existing array in key order, inside the record's grid only.
pub fn existing_chunks<'a>(
    am: &'a Arc<AssetManager>,
    snap: &'a SnapshotV3,
    rec: NodeRecord,
) -> impl Stream<Item = SessionResult<(ChunkIndices, ChunkPayload)>> + 'a {
    try_stream! {
        let meta = array_meta(&rec)?;
        if !matches!(meta.refs, RecordRefs::InTree) {
            for (coords, payload) in record_refs(meta) {
                if in_grid(&meta.shape, &coords) {
                    yield (ChunkIndices(coords), payload);
                }
            }
        } else {
            let ndim = meta.shape.len();
            let order = meta.key_order.as_deref();
            // keys of another length are stale refs from before a change of ndim
            let key_len = rec.id.0.len() + 4 * ndim;
            let (lo, hi) = chunk_refs_range(&rec.id);
            let reader = TreeReader::new(Arc::clone(am), snap);
            let mut leaves = std::pin::pin!(reader.scan(TreeSel::ChunkRefs, lo, Some(hi)));
            while let Some((leaf, range)) = leaves.try_next().await.inject()? {
                let entries = match leaf.entries().inject()? {
                    LeafEntries::ChunkRefs(entries) => entries,
                    other => {
                        let kind = other.kind();
                        Err::<(), _>(malformed(format!("a {kind:?} in a chunk-refs scan")))
                            .inject()?;
                        Vec::new()
                    }
                };
                for (key, payload) in entries.into_iter().take(range.end).skip(range.start) {
                    if key.len() != key_len {
                        continue;
                    }
                    let (_, coords) =
                        split_chunk_refs_key(&key, ndim, order).or_repo().inject()?;
                    if in_grid(&meta.shape, &coords) {
                        yield (ChunkIndices(coords), payload);
                    }
                }
            }
        }
    }
}

/// The chunk-refs keys of array `id` outside `shape`'s grid, keys of another
/// number of dimensions included: the refs a shrink leaves behind. Scans the
/// array's whole range.
pub(crate) async fn out_of_grid_keys(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    id: &NodeId,
    key_order: Option<&[u8]>,
    shape: &ArrayShape,
) -> SessionResult<Vec<Vec<u8>>> {
    let ndim = shape.len();
    let key_len = id.0.len() + 4 * ndim;
    let (lo, hi) = chunk_refs_range(id);
    let reader = TreeReader::new(Arc::clone(am), snap);
    let mut leaves = std::pin::pin!(reader.scan(TreeSel::ChunkRefs, lo, Some(hi)));
    let mut out = Vec::new();
    while let Some((leaf, range)) = leaves.try_next().await.inject()? {
        for key in leaf.keys_in(range).inject()? {
            let outside = key.len() != key_len || {
                let (_, coords) =
                    split_chunk_refs_key(&key, ndim, key_order).or_repo().inject()?;
                !in_grid(shape, &coords)
            };
            if outside {
                out.push(key);
            }
        }
    }
    Ok(out)
}

pub async fn existing_record(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    path: &Path,
) -> SessionResult<Option<NodeRecord>> {
    let reader = TreeReader::new(Arc::clone(am), snap);
    match reader.find(TreeSel::Nodes, &node_key(path)).await.inject()? {
        Some((leaf, i)) => Ok(Some(leaf.node_record(i).inject()?)),
        None => Ok(None),
    }
}

/// The records at `paths`, in one descent; `None` for an absent path.
pub async fn existing_records(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    paths: &[Path],
) -> SessionResult<Vec<Option<NodeRecord>>> {
    let mut keys: Vec<(Vec<u8>, usize)> =
        paths.iter().enumerate().map(|(i, p)| (node_key(p), i)).collect();
    keys.sort();
    let sorted: Vec<Vec<u8>> = keys.iter().map(|(k, _)| k.clone()).collect();
    let reader = TreeReader::new(Arc::clone(am), snap);
    let found = reader.find_many(TreeSel::Nodes, &sorted).await.inject()?;
    let mut out = vec![None; paths.len()];
    for ((_, i), hit) in keys.into_iter().zip(found) {
        if let Some((leaf, pos)) = hit {
            out[i] = Some(leaf.node_record(pos).inject()?);
        }
    }
    Ok(out)
}

/// `user_data` is the reassembled `zarr.json`; arrays have no manifests.
pub fn record_to_node(rec: &NodeRecord) -> SessionResult<NodeSnapshot> {
    let node_data = match &rec.body {
        RecordBody::Group => NodeData::Group,
        RecordBody::Array(meta) => NodeData::Array {
            shape: meta.shape.clone(),
            dimension_names: meta.dimension_names.clone(),
            manifests: Vec::new(),
        },
    };
    Ok(NodeSnapshot {
        id: rec.id.clone(),
        path: rec.path().or_repo().inject()?,
        user_data: Bytes::from(rec.zarr_json()),
        node_data,
    })
}

/// The group itself (if present) followed by every node under it: the keys with
/// prefix `E(group)`.
pub async fn existing_descendants(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    group: &Path,
) -> SessionResult<Vec<NodeRecord>> {
    let prefix = group_prefix(group);
    if prefix.is_empty() {
        // `key(/)` is empty, so the root record leads the whole-tree scan
        return scan_records(am, snap, prefix).await;
    }
    let (itself, below) =
        try_join!(existing_record(am, snap, group), scan_records(am, snap, prefix))?;
    Ok(itself.into_iter().chain(below).collect())
}

/// The keys with prefix `E(group) ‖ 00 01`, in name order.
pub async fn existing_children(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    group: &Path,
) -> SessionResult<Vec<NodeRecord>> {
    scan_records(am, snap, children_prefix(group)).await
}

// FIXME(ic3): stream the records instead of collecting them (P5).
async fn scan_records(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    prefix: Vec<u8>,
) -> SessionResult<Vec<NodeRecord>> {
    let hi = prefix_successor(&prefix);
    let reader = TreeReader::new(Arc::clone(am), snap);
    let mut leaves = std::pin::pin!(reader.scan(TreeSel::Nodes, prefix, hi));
    let mut out = Vec::new();
    while let Some((leaf, range)) = leaves.try_next().await.inject()? {
        for i in range {
            out.push(leaf.node_record(i).inject()?);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use itertools::Itertools as _;

    use super::*;
    use crate::{
        RepositoryConfig, Storage,
        format::{
            SnapshotId,
            snapshot::{ArrayShape, DimensionName},
            v3::{
                fields::split_doc,
                ids::{CommitStamp, node_id},
                page::{LeafEntries, SnapshotData},
                record::{ArrayMeta, RecordRefs},
            },
        },
        ic3::{
            pack::build_tree,
            test_utils::{metered_manager, tiny_policy},
        },
        session::{Session, SessionErrorKind},
        storage::Settings,
        virtual_chunks::VirtualChunkResolver,
    };

    fn record(path: &str, index: u32, array: bool) -> NodeRecord {
        let path = Path::new(path).unwrap();
        let node_type = if array { "array" } else { "group" };
        let json = format!(
            r#"{{"zarr_format":3,"node_type":"{node_type}","attributes":{{"path":"{path}"}}}}"#
        );
        let body = if array {
            RecordBody::Array(ArrayMeta {
                shape: ArrayShape::new([(10, 2), (4, 1)]).unwrap(),
                dimension_names: Some(vec![
                    DimensionName::Name("t".to_string()),
                    DimensionName::NotSpecified,
                ]),
                key_order: None,
                refs_stamp: None,
                refs: RecordRefs::Sparse(Vec::new()),
            })
        } else {
            RecordBody::Group
        };
        NodeRecord {
            key: node_key(&path),
            id: node_id(&CommitStamp::new(0, 7).unwrap(), index),
            doc: split_doc(json.as_bytes()).unwrap(),
            body,
        }
    }

    /// Sorted, with duplicates kept.
    fn paths<'a>(nodes: impl IntoIterator<Item = &'a NodeSnapshot>) -> Vec<String> {
        nodes.into_iter().map(|n| n.path.to_string()).sorted().collect()
    }

    fn sorted<const N: usize>(paths: [&str; N]) -> Vec<String> {
        paths.into_iter().map(String::from).sorted().collect()
    }

    /// Session reads over a hand-built node tree, embedded and paged.
    #[tokio::test]
    async fn session_reads_the_node_tree() -> Result<(), Box<dyn std::error::Error>> {
        for root_budget in [1 << 20, 64] {
            let (storage, am) = metered_manager().await;
            let am = Arc::new(am);
            let mut records = vec![
                record("/", 0, false),
                record("/a", 1, false),
                record("/a/b", 2, false),
                record("/a/x", 3, true),
                record("/a/b/y", 4, true),
            ];
            records.sort_by(|a, b| a.key.cmp(&b.key));
            let policy = tiny_policy(64, 64, root_budget);
            let nodes = build_tree(
                &am,
                TreeSel::Nodes,
                LeafEntries::Node(records.clone()),
                &policy,
            )
            .await?;
            assert_eq!(nodes.height > 0, root_budget == 64);
            let data =
                SnapshotData { id: SnapshotId::random(), nodes, ..SnapshotV3::initial() };
            let snap = am.write_snapshot_v3(&data).await?;

            let storage: Arc<dyn Storage + Send + Sync> = storage;
            let resolver = VirtualChunkResolver::new(
                std::iter::empty(),
                HashMap::new(),
                Settings::default(),
            );
            let session = Session::create_readonly_session(
                RepositoryConfig::default(),
                Settings::default(),
                storage,
                Arc::clone(&am),
                Arc::new(resolver),
                snap.id().clone(),
            );

            for rec in &records {
                let node = session.get_node(&rec.path()?).await?;
                assert_eq!(node, record_to_node(rec)?);
                assert_eq!(node.id, rec.id);
                let json: serde_json::Value = serde_json::from_slice(&node.user_data)?;
                assert_eq!(json["attributes"]["path"], node.path.to_string());
                match (&node.node_data, &rec.body) {
                    (NodeData::Group, RecordBody::Group) => {}
                    (
                        NodeData::Array { shape, dimension_names, manifests },
                        RecordBody::Array(meta),
                    ) => {
                        assert_eq!(shape, &meta.shape);
                        assert_eq!(dimension_names, &meta.dimension_names);
                        assert!(manifests.is_empty());
                    }
                    other => panic!("node type mismatch {other:?}"),
                }
            }

            let a = Path::new("/a")?;
            let listed: Vec<_> =
                session.list_nodes(&a).await?.collect::<Result<_, _>>()?;
            assert_eq!(paths(&listed), sorted(["/a", "/a/b", "/a/x", "/a/b/y"]));
            let all: Vec<_> =
                session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
            assert_eq!(all.len(), records.len());
            assert_eq!(
                paths(&session.list_children(&a).await?),
                sorted(["/a/b", "/a/x"])
            );
            assert_eq!(
                paths(&session.list_children(&Path::root()).await?),
                sorted(["/a"])
            );
            assert!(session.list_children(&Path::new("/a/x")?).await?.is_empty());

            for missing in ["/b", "/a/b/z", "/a/x/y"] {
                let err = session.get_node(&Path::new(missing)?).await.unwrap_err();
                assert!(
                    matches!(err.kind, SessionErrorKind::NodeNotFound { .. }),
                    "{missing}: {err}"
                );
            }
        }
        Ok(())
    }
}
