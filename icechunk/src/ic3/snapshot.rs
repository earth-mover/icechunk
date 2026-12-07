//! An Icechunk 3 snapshot in memory: every tree root, index definition and delta.

use chrono::{SubsecRound as _, Utc};

use super::{V3ResultExt as _, pages::PageDir};
use crate::{
    format::{
        SnapshotId,
        snapshot::{Snapshot, SnapshotInfo, SnapshotProperties},
        v3::{
            V3Error, V3Result,
            page::{
                BTreeIndexData, IndexDefData, LeafEntries, LeafOrInternal, ObjectKind,
                SnapshotData, SnapshotKind, TreeRootData,
            },
        },
    },
    repository::RepositoryResult,
};

#[derive(Debug)]
pub struct SnapshotV3 {
    pub data: SnapshotData,
    /// `data.metadata` parsed.
    metadata: SnapshotProperties,
}

/// A tree of a snapshot or of the repo info.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TreeSel {
    Nodes,
    ChunkRefs,
    /// The base tree of the index at this position in `SnapshotData::indexes`.
    Index(usize),
    /// Delta `delta` of the index at position `index`.
    Delta {
        index: usize,
        delta: usize,
    },
    CatalogSnapshots,
    CatalogOps,
}

impl TreeSel {
    pub fn dir(&self) -> PageDir {
        match self {
            TreeSel::Nodes => PageDir::Nodes,
            TreeSel::ChunkRefs => PageDir::ChunkRefs,
            TreeSel::Index(_) => PageDir::IndexBase,
            TreeSel::Delta { .. } => PageDir::IndexDelta,
            TreeSel::CatalogSnapshots => PageDir::CatalogSnapshots,
            TreeSel::CatalogOps => PageDir::CatalogOps,
        }
    }

    pub fn leaf_kind(&self) -> ObjectKind {
        match self {
            TreeSel::Nodes => ObjectKind::NodeLeaf,
            TreeSel::ChunkRefs => ObjectKind::ChunkRefsLeaf,
            TreeSel::Index(_) => ObjectKind::BTreeLeaf,
            TreeSel::Delta { .. } => ObjectKind::BTreeDeltaLeaf,
            TreeSel::CatalogSnapshots | TreeSel::CatalogOps => ObjectKind::RecordLeaf,
        }
    }

    /// An embedded leaf without entries: the root of an empty tree.
    pub fn empty_leaf(&self) -> LeafEntries {
        match self {
            TreeSel::Nodes => LeafEntries::Node(Vec::new()),
            TreeSel::ChunkRefs => LeafEntries::ChunkRefs(Vec::new()),
            TreeSel::Index(_) => LeafEntries::BTree(Vec::new()),
            TreeSel::Delta { .. } => LeafEntries::BTreeDelta(Vec::new()),
            TreeSel::CatalogSnapshots | TreeSel::CatalogOps => {
                LeafEntries::Record(Vec::new())
            }
        }
    }

    pub fn empty_root(&self) -> TreeRootData {
        TreeRootData {
            height: 0,
            root: LeafOrInternal::Leaf(self.empty_leaf()),
            entry_count: 0,
            object_count: 0,
            stored_bytes: 0,
        }
    }
}

impl SnapshotV3 {
    /// Checks what the snapshot codec leaves unchecked: metadata values are JSON.
    pub fn new(data: SnapshotData) -> V3Result<Self> {
        let metadata = data
            .metadata
            .iter()
            .map(|(name, json)| {
                serde_json::from_slice(json)
                    .map(|v| (name.clone(), v))
                    .map_err(|e| V3Error::Malformed(format!("metadata {name}: {e}")))
            })
            .collect::<V3Result<_>>()?;
        Ok(SnapshotV3 { data, metadata })
    }

    /// The repository's first snapshot (P9).
    pub fn initial() -> SnapshotData {
        SnapshotData {
            id: Snapshot::INITIAL_SNAPSHOT_ID,
            flushed_at: Utc::now().trunc_subsecs(6),
            message: Snapshot::INITIAL_COMMIT_MESSAGE.to_string(),
            metadata: Vec::new(),
            kind: SnapshotKind::Commit,
            generation: 0,
            parent_id: None,
            nodes: TreeSel::Nodes.empty_root(),
            chunk_refs: TreeSel::ChunkRefs.empty_root(),
            indexes: Vec::new(),
        }
    }

    pub fn id(&self) -> &SnapshotId {
        &self.data.id
    }

    pub fn metadata(&self) -> &SnapshotProperties {
        &self.metadata
    }

    pub fn root(&self, tree: TreeSel) -> Option<&TreeRootData> {
        match tree {
            TreeSel::Nodes => Some(&self.data.nodes),
            TreeSel::ChunkRefs => Some(&self.data.chunk_refs),
            TreeSel::Index(i) => self.btree(i).map(|b| &b.tree),
            TreeSel::Delta { index, delta } => {
                self.btree(index)?.deltas.get(delta).map(|d| &d.tree)
            }
            TreeSel::CatalogSnapshots | TreeSel::CatalogOps => None,
        }
    }

    pub fn btree(&self, index: usize) -> Option<&BTreeIndexData> {
        self.data.indexes.get(index)?.data.btree()
    }

    pub(crate) fn existing_root(&self, tree: TreeSel) -> RepositoryResult<&TreeRootData> {
        self.root(tree)
            .ok_or_else(|| V3Error::Invalid(format!("no tree {tree:?} in the snapshot")))
            .or_repo()
    }

    pub fn index_by_name(&self, name: &str) -> Option<(usize, &IndexDefData)> {
        self.data
            .indexes
            .iter()
            .enumerate()
            .find(|(_, i)| i.def.name == name)
            .map(|(pos, i)| (pos, &i.def))
    }

    /// The parent is not stored in the snapshot.
    pub fn info(&self, parent: Option<SnapshotId>) -> SnapshotInfo {
        SnapshotInfo {
            id: self.data.id.clone(),
            parent_id: parent,
            flushed_at: self.data.flushed_at,
            message: self.data.message.clone(),
            metadata: self.metadata.clone(),
            pruned_ancestor_tx_logs: Vec::new(),
            merge_source: None,
        }
    }
}
