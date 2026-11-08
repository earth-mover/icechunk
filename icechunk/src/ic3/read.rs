//! Node reads from the node tree (format design §9.2): one record by path, a group's
//! descendants and a group's children, as range scans of the node keys.

use std::sync::Arc;

use bytes::Bytes;
use futures::{TryStreamExt as _, try_join};
use icechunk_types::error::ICResultCtxExt as _;

use super::{V3ResultExt as _, snapshot::SnapshotV3, tree::TreeReader};
use crate::{
    asset_manager::AssetManager,
    format::{
        Path,
        snapshot::{NodeData, NodeSnapshot},
        v3::{
            keys::{children_prefix, group_prefix, node_key, prefix_successor},
            record::{NodeRecord, RecordBody},
        },
    },
    ic3::snapshot::TreeSel,
    session::SessionResult,
};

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
