//! Comparing the nodes of two Icechunk 2 snapshots.

use std::collections::{HashMap, HashSet};

use icechunk_types::error::ICResultCtxExt as _;

use crate::{
    format::{
        NodeId, Path, SnapshotId,
        snapshot::{NodeData, NodeSnapshot},
    },
    ic3::malformed,
    migrations::MigrationResult,
};

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum NodeChange {
    /// In S only.
    New(NodeSnapshot),
    /// In P only.
    Deleted(NodeSnapshot),
    /// In both, with another path, metadata or manifest list or shape.
    Changed { old: NodeSnapshot, new: NodeSnapshot, moved: bool, refs: bool },
}

impl NodeChange {
    /// The path in S, or in P for a deleted node.
    pub(crate) fn path(&self) -> &Path {
        match self {
            NodeChange::New(node) | NodeChange::Deleted(node) => &node.path,
            NodeChange::Changed { new, .. } => &new.path,
        }
    }
}

fn kind(node: &NodeSnapshot) -> &'static str {
    match node.node_data {
        NodeData::Group => "a group",
        NodeData::Array { .. } => "an array",
    }
}

/// The node changes from `parent` (P) to `child` (S), matched by Icechunk 2 node id,
/// sorted by path. Unchanged nodes are left out.
pub(crate) fn compare_nodes(
    snapshot: &SnapshotId,
    parent: Vec<NodeSnapshot>,
    child: Vec<NodeSnapshot>,
) -> MigrationResult<Vec<NodeChange>> {
    let twice = |id: &NodeId| {
        Err(malformed(format!(
            "snapshot {snapshot} or its parent lists node id {id} twice"
        )))
        .inject()
    };
    let mut old: HashMap<NodeId, NodeSnapshot> = HashMap::with_capacity(parent.len());
    for node in parent {
        if let Some(dup) = old.insert(node.id.clone(), node) {
            return twice(&dup.id);
        }
    }
    let mut seen = HashSet::with_capacity(child.len());
    let mut changes = Vec::new();
    for new in child {
        if !seen.insert(new.id.clone()) {
            return twice(&new.id);
        }
        let Some(prev) = old.remove(&new.id) else {
            changes.push(NodeChange::New(new));
            continue;
        };
        let refs = match (&prev.node_data, &new.node_data) {
            (NodeData::Group, NodeData::Group) => false,
            (
                NodeData::Array { shape: a, manifests: ma, .. },
                NodeData::Array { shape: b, manifests: mb, .. },
            ) => a != b || ma != mb,
            _ => {
                return Err(malformed(format!(
                    "node {} is {} in the parent of snapshot {snapshot} and {} in it",
                    new.id,
                    kind(&prev),
                    kind(&new)
                )))
                .inject();
            }
        };
        let moved = prev.path != new.path;
        if moved || refs || prev != new {
            changes.push(NodeChange::Changed { old: prev, new, moved, refs });
        }
    }
    changes.extend(old.into_values().map(NodeChange::Deleted));
    changes.sort_by(|a, b| a.path().cmp(b.path()));
    Ok(changes)
}

#[cfg(test)]
mod tests {
    use std::slice;

    use bytes::Bytes;

    use super::{NodeChange, compare_nodes};
    use crate::format::{
        ManifestId, NodeId, Path, SnapshotId,
        manifest::{ManifestExtents, ManifestRef},
        snapshot::{ArrayShape, NodeData, NodeSnapshot},
    };

    fn group(path: &str) -> NodeSnapshot {
        NodeSnapshot {
            id: NodeId::random_v2(),
            path: Path::new(path).unwrap(),
            user_data: Bytes::from_static(b"{}"),
            node_data: NodeData::Group,
        }
    }

    fn array(path: &str, manifests: Vec<ManifestRef>) -> NodeSnapshot {
        NodeSnapshot {
            id: NodeId::random_v2(),
            path: Path::new(path).unwrap(),
            user_data: Bytes::from_static(b"{}"),
            node_data: NodeData::Array {
                shape: ArrayShape::new([(4, 4)]).unwrap(),
                dimension_names: None,
                manifests,
            },
        }
    }

    fn manifest() -> ManifestRef {
        ManifestRef {
            object_id: ManifestId::random(),
            extents: ManifestExtents::new(&[0], &[4]),
        }
    }

    fn moved(node: &NodeSnapshot, path: &str) -> NodeSnapshot {
        NodeSnapshot { path: Path::new(path).unwrap(), ..node.clone() }
    }

    fn compare(p: &[NodeSnapshot], s: &[NodeSnapshot]) -> Vec<NodeChange> {
        compare_nodes(&SnapshotId::random(), p.to_vec(), s.to_vec()).unwrap()
    }

    #[test]
    fn unchanged_nodes_are_left_out() {
        let nodes = [group("/"), array("/a", vec![manifest()])];
        assert!(compare(&nodes, &nodes).is_empty());
    }

    #[test]
    fn new_and_deleted_nodes() {
        let (a, b) = (group("/a"), group("/b"));
        assert_eq!(
            compare(slice::from_ref(&a), slice::from_ref(&b)),
            vec![NodeChange::Deleted(a), NodeChange::New(b)]
        );
    }

    #[test]
    fn a_move_and_a_swap_keep_the_ids() {
        let (a, b, g) = (array("/a", vec![manifest()]), array("/b", vec![]), group("/g"));
        let changes = compare(
            &[a.clone(), b.clone(), g.clone()],
            &[moved(&a, "/b"), moved(&b, "/a"), moved(&g, "/h")],
        );
        assert_eq!(
            changes,
            vec![
                NodeChange::Changed {
                    old: b.clone(),
                    new: moved(&b, "/a"),
                    moved: true,
                    refs: false
                },
                NodeChange::Changed {
                    old: a.clone(),
                    new: moved(&a, "/b"),
                    moved: true,
                    refs: false
                },
                NodeChange::Changed {
                    old: g.clone(),
                    new: moved(&g, "/h"),
                    moved: true,
                    refs: false
                },
            ]
        );
    }

    #[test]
    fn a_delete_and_recreate_is_two_changes() {
        let (old, new) = (array("/a", vec![manifest()]), array("/a", vec![manifest()]));
        let changes = compare(slice::from_ref(&old), slice::from_ref(&new));
        assert_eq!(changes.len(), 2);
        assert!(changes.contains(&NodeChange::Deleted(old)));
        assert!(changes.contains(&NodeChange::New(new)));
    }

    #[test]
    fn metadata_manifests_and_shape() {
        let a = array("/a", vec![manifest()]);
        let attrs =
            NodeSnapshot { user_data: Bytes::from_static(b"{\"x\":1}"), ..a.clone() };
        let mut rewritten = a.clone();
        if let NodeData::Array { manifests, .. } = &mut rewritten.node_data {
            *manifests = vec![manifest()];
        }
        let mut resized = a.clone();
        if let NodeData::Array { shape, .. } = &mut resized.node_data {
            *shape = ArrayShape::new([(8, 8)]).unwrap();
        }
        let refs_of =
            |new: &NodeSnapshot| match compare(slice::from_ref(&a), slice::from_ref(new))
                .as_slice()
            {
                [NodeChange::Changed { moved: false, refs, .. }] => *refs,
                other => panic!("{other:?}"),
            };
        assert!(!refs_of(&attrs));
        assert!(refs_of(&rewritten));
        assert!(refs_of(&resized));
    }

    #[test]
    fn a_damaged_snapshot_is_an_error() {
        let a = group("/a");
        let twice = compare_nodes(
            &SnapshotId::random(),
            vec![],
            vec![a.clone(), moved(&a, "/b")],
        );
        assert!(twice.is_err());
        let as_array =
            NodeSnapshot { node_data: array("/a", vec![]).node_data, ..a.clone() };
        assert!(compare_nodes(&SnapshotId::random(), vec![a], vec![as_array]).is_err());
    }
}
