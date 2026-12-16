//! Icechunk 3 snapshots.

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;

use super::{
    KeyStyle, ObjectInspect, Stored, TreeRootInspect, hex, key_json, require_v3,
    tree_root,
};
use crate::{
    asset_manager::AssetManager,
    format::{
        SnapshotId,
        snapshot::SnapshotProperties,
        v3::{
            ids::snapshot_path,
            page::{
                IndexData, IndexEntryData, ObjectKind, SnapshotKind, decode_snapshot,
            },
            values::ValueType,
        },
    },
    ic3::{
        V3ResultExt as _,
        index::def::{IndexDefinition, IndexKind},
        snapshot::SnapshotV3,
    },
    inspect::to_json,
    repository::RepositoryResult,
};

#[derive(Debug, Serialize)]
struct DeltaInspect {
    id: String,
    tier: u8,
    puts: u64,
    tombstones: u64,
    min_key: Value,
    max_key: Value,
    tree: TreeRootInspect,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum IndexTreeInspect {
    Tree(Box<TreeRootInspect>),
    /// `"unsupported"` for a kind this library can't read.
    Unsupported(&'static str),
}

#[derive(Debug, Serialize)]
struct IndexInspect {
    id: String,
    name: String,
    kind: String,
    kind_version: u8,
    /// JSON, or the raw text if it isn't.
    definition: Value,
    tree: IndexTreeInspect,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    deltas: Vec<DeltaInspect>,
}

#[derive(Debug, Serialize)]
struct SnapshotV3Inspect {
    id: String,
    #[serde(flatten)]
    object: ObjectInspect,
    flushed_at: DateTime<Utc>,
    commit_message: String,
    #[serde(skip_serializing_if = "SnapshotProperties::is_empty")]
    metadata: SnapshotProperties,
    kind: &'static str,
    generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_id: Option<String>,
    nodes_tree: TreeRootInspect,
    chunk_refs_tree: TreeRootInspect,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    indexes: Vec<IndexInspect>,
}

fn value_type(entry: &IndexEntryData) -> Option<ValueType> {
    match IndexDefinition::from_data(&entry.def).ok()?.kind {
        IndexKind::BTree(b) => Some(b.value_type),
    }
}

fn index(entry: &IndexEntryData, full: bool) -> RepositoryResult<IndexInspect> {
    let style = KeyStyle::Index(value_type(entry));
    let definition = serde_json::from_slice(&entry.def.definition).unwrap_or_else(|_| {
        Value::String(String::from_utf8_lossy(&entry.def.definition).into_owned())
    });
    let (tree, deltas) = match &entry.data {
        IndexData::BTree(b) => (
            IndexTreeInspect::Tree(Box::new(tree_root(&b.tree, style, full)?)),
            b.deltas
                .iter()
                .map(|d| {
                    Ok(DeltaInspect {
                        id: d.id.to_string(),
                        tier: d.tier,
                        puts: d.puts,
                        tombstones: d.tombstones,
                        min_key: key_json(style, &d.min_key),
                        max_key: key_json(style, &d.max_key),
                        tree: tree_root(&d.tree, style, full)?,
                    })
                })
                .collect::<RepositoryResult<_>>()?,
        ),
        IndexData::Unsupported => {
            (IndexTreeInspect::Unsupported("unsupported"), Vec::new())
        }
    };
    Ok(IndexInspect {
        id: hex(&entry.def.id.0),
        name: entry.def.name.clone(),
        kind: entry.def.kind.clone(),
        kind_version: entry.def.kind_version,
        definition,
        tree,
        deltas,
    })
}

pub(crate) async fn snapshot_v3_json(
    am: &AssetManager,
    id: &SnapshotId,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    require_v3(am, "inspecting an Icechunk 3 snapshot")?;
    let stored = Stored::read(am, snapshot_path(id)).await?;
    let snap = SnapshotV3::new(
        decode_snapshot(&stored.payload(am, ObjectKind::Snapshot)?).or_repo()?,
    )
    .or_repo()?;
    let d = &snap.data;
    let out = SnapshotV3Inspect {
        id: d.id.to_string(),
        object: stored.object(),
        flushed_at: d.flushed_at,
        commit_message: d.message.clone(),
        metadata: snap.metadata().clone(),
        kind: match d.kind {
            SnapshotKind::Commit => "commit",
            SnapshotKind::Maintenance => "maintenance",
        },
        generation: d.generation,
        parent_id: d.parent_id.as_ref().map(ToString::to_string),
        nodes_tree: tree_root(&d.nodes, KeyStyle::Node, full)?,
        chunk_refs_tree: tree_root(&d.chunk_refs, KeyStyle::ChunkRefs, full)?,
        indexes: d
            .indexes
            .iter()
            .map(|e| index(e, full))
            .collect::<RepositoryResult<_>>()?,
    };
    to_json(&out, pretty)
}
