//! Inspection of Icechunk 3 objects. Each function reads one stored object and shows
//! only what it holds, for people to read.

mod index;
mod pages;
mod repo_info;
mod snapshot;
#[cfg(test)]
mod tests;

pub use index::{index_delta_page_json, index_page_json};
pub use pages::{
    catalog_ops_page_json, catalog_snapshots_page_json, chunk_refs_page_json,
    node_page_json,
};
pub(crate) use repo_info::repo_info_v3_json;
pub use repo_info::{catalog_created_json, recent_json};
pub(crate) use snapshot::snapshot_v3_json;

use std::collections::BTreeMap;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};

use super::{FileHeaderInspect, UpdateTypeInspect, shape_json};
use crate::{
    asset_manager::AssetManager,
    format::{
        SnapshotId,
        format_constants::{FileHeader, FileTypeBin, SpecVersionBin, parse_file_header},
        manifest::{Checksum, ChunkPayload},
        snapshot::SnapshotProperties,
        v3::{
            ids::{NODE_ID_LEN, chunk_name},
            keys::{path_from_node_key, split_chunk_refs_key},
            page::{
                ChildRef, LeafEntries, LeafOrInternal, ObjectKind, TreeRootData,
                decode_object,
            },
            record::{NodeRecord, RecordBody, RecordRefs},
            repo_info::{Op, SnapshotEntry, op_version_of, snapshot_id_of},
            values::{IndexValue, ValueType, split_index_key},
        },
    },
    ic3::{V3ResultExt as _, invalid},
    repository::{RepositoryResult, requires_spec_version_3},
};
use icechunk_types::error::ICResultCtxExt as _;

pub(crate) const DEFAULT_ENTRIES: usize = 20;

pub(crate) fn require_v3(am: &AssetManager, operation: &str) -> RepositoryResult<()> {
    match am.spec_version() {
        v if v >= SpecVersionBin::V3 => Ok(()),
        v => requires_spec_version_3(operation, v),
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Fields every stored IC3 object reports.
#[derive(Debug, Serialize)]
pub(crate) struct ObjectInspect {
    pub(crate) path: String,
    pub(crate) stored_bytes: u64,
    pub(crate) header: FileHeaderInspect,
}

/// One stored object, read with one GET.
#[derive(Debug)]
pub(crate) struct Stored {
    pub(crate) path: String,
    pub(crate) file_type: FileTypeBin,
    header: FileHeader,
    bytes: Bytes,
}

impl Stored {
    pub(crate) async fn read(am: &AssetManager, path: String) -> RepositoryResult<Self> {
        let bytes = am.get_ic3_object(&path).await?;
        let header = parse_file_header(&bytes).inject()?;
        Ok(Self { path, file_type: header.file_type, header, bytes })
    }

    pub(crate) fn object(&self) -> ObjectInspect {
        ObjectInspect {
            path: self.path.clone(),
            stored_bytes: self.bytes.len() as u64,
            header: self.header.clone().into(),
        }
    }

    pub(crate) fn payload(
        &self,
        am: &AssetManager,
        kind: ObjectKind,
    ) -> RepositoryResult<Vec<u8>> {
        decode_object(kind, &self.bytes, am.ic3_decoded_cap()).or_repo()
    }
}

/// How the keys of a tree read.
#[derive(Clone, Copy, Debug)]
pub(crate) enum KeyStyle {
    Node,
    ChunkRefs,
    Snapshot,
    Op,
    /// The value type, if known.
    Index(Option<ValueType>),
}

pub(crate) fn key_json(style: KeyStyle, key: &[u8]) -> Value {
    let decoded = match style {
        KeyStyle::Node => path_from_node_key(key).ok().map(|p| json!(p.to_string())),
        KeyStyle::ChunkRefs => chunk_refs_key_json(key),
        KeyStyle::Snapshot => snapshot_id_of(key).ok().map(|id| json!(id.to_string())),
        KeyStyle::Op => op_version_of(key).ok().map(|v| json!(v)),
        KeyStyle::Index(Some(vt)) => {
            split_index_key(vt, key).ok().and_then(|(value, node_key)| {
                let path = path_from_node_key(node_key).ok()?;
                Some(json!({
                    "value": value.as_ref().map_or(json!("missing"), index_value_json),
                    "path": path.to_string(),
                }))
            })
        }
        KeyStyle::Index(None) => None,
    };
    decoded.unwrap_or_else(|| json!(hex(key)))
}

fn chunk_refs_key_json(key: &[u8]) -> Option<Value> {
    let coords = key.len().checked_sub(NODE_ID_LEN)?;
    if coords % 4 != 0 {
        return None;
    }
    let (id, coords) = split_chunk_refs_key(key, coords / 4, None).ok()?;
    Some(json!({"node_id": id.to_display_string(), "coords": coords}))
}

pub(crate) fn index_value_json(value: &IndexValue) -> Value {
    match value {
        IndexValue::Int64(v) => json!(v),
        IndexValue::Float64(v) if v.is_finite() => json!(v),
        IndexValue::Float64(v) => json!(v.to_string()),
        IndexValue::Timestamp { secs, nanos } => DateTime::from_timestamp(*secs, *nanos)
            .map_or_else(
                || json!(format!("{secs}s {nanos}ns")),
                |t| json!(t.to_rfc3339()),
            ),
        IndexValue::Bool(v) => json!(v),
        IndexValue::String(v) => json!(v),
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct Listing<T> {
    pub(crate) num_entries: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) first_key: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_key: Option<Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) entries: Vec<T>,
    pub(crate) entries_truncated: bool,
}

/// `len` entries; the first `DEFAULT_ENTRIES` of them, or all with `full`.
pub(crate) fn listing<T>(
    len: usize,
    full: bool,
    style: KeyStyle,
    key: impl Fn(usize) -> Option<Vec<u8>>,
    entry: impl FnMut(usize) -> RepositoryResult<T>,
) -> RepositoryResult<Listing<T>> {
    let shown = if full { len } else { len.min(DEFAULT_ENTRIES) };
    let key_at =
        |i: usize| (i < len).then(|| key(i)).flatten().map(|k| key_json(style, &k));
    Ok(Listing {
        num_entries: len as u64,
        first_key: key_at(0),
        last_key: len.checked_sub(1).and_then(key_at),
        entries: (0..shown).map(entry).collect::<RepositoryResult<_>>()?,
        entries_truncated: shown < len,
    })
}

#[derive(Debug, Serialize)]
pub(crate) struct ChildInspect {
    pub(crate) page_id: String,
    pub(crate) first_key: Value,
    pub(crate) entries: u64,
    pub(crate) stored_bytes: u64,
    pub(crate) objects: u64,
}

pub(crate) fn children(
    children: &[ChildRef],
    style: KeyStyle,
    full: bool,
) -> RepositoryResult<Listing<ChildInspect>> {
    listing(
        children.len(),
        full,
        style,
        |i| children.get(i).map(|c| c.first_key.clone()),
        |i| {
            let c = children
                .get(i)
                .ok_or_else(|| invalid(format!("child {i} of {}", children.len())))?;
            Ok(ChildInspect {
                page_id: c.id.to_string(),
                first_key: key_json(style, &c.first_key),
                entries: c.entries,
                stored_bytes: c.stored_bytes,
                objects: c.objects,
            })
        },
    )
}

#[derive(Debug, Serialize)]
pub(crate) struct LeafInspect {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) payload_counts: BTreeMap<&'static str, u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) puts: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tombstones: Option<u64>,
    #[serde(flatten)]
    pub(crate) listing: Listing<Value>,
}

pub(crate) fn leaf_inspect(
    style: KeyStyle,
    leaf: &LeafEntries,
    full: bool,
) -> RepositoryResult<LeafInspect> {
    let key = |i: usize| leaf.key(i).map(<[u8]>::to_vec);
    let mut out = LeafInspect {
        payload_counts: BTreeMap::new(),
        puts: None,
        tombstones: None,
        listing: listing(leaf.len(), full, style, key, |i| {
            leaf_entry_json(style, leaf, i)
        })?,
    };
    match leaf {
        LeafEntries::ChunkRefs(refs) => {
            for (_, payload) in refs {
                *out.payload_counts.entry(payload_kind(payload)).or_default() += 1;
            }
        }
        LeafEntries::BTreeDelta(ops) => {
            let puts = ops.iter().filter(|(_, put)| *put).count() as u64;
            out.puts = Some(puts);
            out.tombstones = Some(ops.len() as u64 - puts);
        }
        LeafEntries::Node(_) | LeafEntries::BTree(_) | LeafEntries::Record(_) => {}
    }
    Ok(out)
}

fn leaf_entry_json(
    style: KeyStyle,
    leaf: &LeafEntries,
    i: usize,
) -> RepositoryResult<Value> {
    let missing = || invalid(format!("leaf entry {i} of {}", leaf.len()));
    let value = match leaf {
        LeafEntries::Node(records) => {
            to_value(&node_record(records.get(i).ok_or_else(missing)?)?)
        }
        LeafEntries::ChunkRefs(refs) => {
            let (key, payload) = refs.get(i).ok_or_else(missing)?;
            json!({"key": key_json(KeyStyle::ChunkRefs, key), "payload": payload_json(payload)})
        }
        LeafEntries::BTree(keys) => key_json(style, keys.get(i).ok_or_else(missing)?),
        LeafEntries::BTreeDelta(ops) => {
            let (key, put) = ops.get(i).ok_or_else(missing)?;
            json!({"key": key_json(style, key), "op": if *put { "put" } else { "tombstone" }})
        }
        LeafEntries::Record(records) => {
            let (key, value) = records.get(i).ok_or_else(missing)?;
            match style {
                KeyStyle::Snapshot => to_value(&SnapshotEntryInspect::new(
                    &snapshot_id_of(key).or_repo()?,
                    SnapshotEntry::decode(value).or_repo()?,
                )),
                KeyStyle::Op => to_value(&OpInspect::new(
                    op_version_of(key).or_repo()?,
                    Op::decode(value).or_repo()?,
                )),
                KeyStyle::Node | KeyStyle::ChunkRefs | KeyStyle::Index(_) => {
                    json!({"key": key_json(style, key), "value": hex(value)})
                }
            }
        }
    };
    Ok(value)
}

fn to_value(v: &impl Serialize) -> Value {
    serde_json::to_value(v).unwrap_or_else(|e| json!(format!("unserializable: {e}")))
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum RefsInspect {
    InTree,
    Dense { num_refs: usize },
    Sparse { num_refs: usize },
}

#[derive(Debug, Serialize)]
struct NodeRecordInspect {
    path: String,
    id: String,
    node_type: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    shape: Option<Vec<super::DimensionShapeInspect>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refs: Option<RefsInspect>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refs_stamp: Option<String>,
    /// The node's zarr.json.
    doc: Value,
}

fn node_record(rec: &NodeRecord) -> RepositoryResult<NodeRecordInspect> {
    let zarr_json = rec.zarr_json();
    let doc = serde_json::from_slice(&zarr_json)
        .unwrap_or_else(|_| json!(String::from_utf8_lossy(&zarr_json)));
    let mut out = NodeRecordInspect {
        path: rec.path().or_repo()?.to_string(),
        id: rec.id.to_display_string(),
        node_type: "group",
        shape: None,
        refs: None,
        refs_stamp: None,
        doc,
    };
    if let RecordBody::Array(meta) = &rec.body {
        out.node_type = "array";
        out.shape = Some(shape_json(&meta.shape, meta.dimension_names.as_deref()));
        out.refs = Some(match &meta.refs {
            RecordRefs::InTree => RefsInspect::InTree,
            RecordRefs::Dense(v) => RefsInspect::Dense { num_refs: v.len() },
            RecordRefs::Sparse(v) => RefsInspect::Sparse { num_refs: v.len() },
        });
        out.refs_stamp = meta.refs_stamp.as_ref().map(|s| hex(&s.0));
    }
    Ok(out)
}

fn payload_kind(p: &ChunkPayload) -> &'static str {
    match p {
        ChunkPayload::Inline(_) => "inline",
        ChunkPayload::Native(_) => "native",
        ChunkPayload::Ref(_) => "ref",
        ChunkPayload::Virtual(_) => "virtual",
        _ => "unknown",
    }
}

pub(crate) fn payload_json(p: &ChunkPayload) -> Value {
    match p {
        ChunkPayload::Inline(b) => json!({"kind": "inline", "length": b.len()}),
        ChunkPayload::Native(r) => json!({
            "kind": "native", "chunk": chunk_name(&r.writer, r.seq),
            "writer": hex(&r.writer.0), "seq": r.seq,
            "offset": r.offset, "length": r.length,
        }),
        ChunkPayload::Ref(r) => json!({
            "kind": "ref", "chunk_id": r.id.to_string(), "offset": r.offset, "length": r.length,
        }),
        ChunkPayload::Virtual(r) => {
            let mut v = json!({
                "kind": "virtual", "location": r.location.url(),
                "offset": r.offset, "length": r.length,
            });
            match &r.checksum {
                Some(Checksum::ETag(etag)) => v["checksum"] = json!({"etag": etag.0}),
                Some(Checksum::LastModified(s)) => {
                    let at = DateTime::<Utc>::from_timestamp(i64::from(s.0), 0)
                        .map_or(json!(s.0), |t| json!(t.to_rfc3339()));
                    v["checksum"] = json!({"last_modified": at});
                }
                None => {}
            }
            v
        }
        _ => json!({"kind": "unknown"}),
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct SnapshotEntryInspect {
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    merge_source: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    merged_ancestors: Vec<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    history_may_be_missing: bool,
    generation: u64,
    flushed_at: DateTime<Utc>,
    message: String,
    #[serde(skip_serializing_if = "SnapshotProperties::is_empty")]
    metadata: SnapshotProperties,
}

impl SnapshotEntryInspect {
    pub(crate) fn new(id: &SnapshotId, e: SnapshotEntry) -> Self {
        Self {
            id: id.to_string(),
            parent_id: e.parent_id.map(|p| p.to_string()),
            merge_source: e.merge_source.map(|p| p.to_string()),
            merged_ancestors: e
                .merged_ancestors
                .iter()
                .map(ToString::to_string)
                .collect(),
            history_may_be_missing: e.history_may_be_missing,
            generation: e.generation,
            flushed_at: e.flushed_at,
            message: e.message,
            metadata: e.metadata,
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct OpInspect {
    version: u64,
    updated_at: DateTime<Utc>,
    update_type: UpdateTypeInspect,
}

impl OpInspect {
    pub(crate) fn new(version: u64, op: Op) -> Self {
        Self { version, updated_at: op.updated_at, update_type: op.update_type.into() }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RootInspect {
    /// A leaf stored inside the parent object.
    EmbeddedLeaf(LeafInspect),
    Internal {
        level: u8,
        children: Listing<ChildInspect>,
    },
}

#[derive(Debug, Serialize)]
pub(crate) struct TreeRootInspect {
    pub(crate) height: u8,
    pub(crate) entry_count: u64,
    pub(crate) object_count: u64,
    pub(crate) stored_bytes: u64,
    #[serde(flatten)]
    pub(crate) root: RootInspect,
}

pub(crate) fn tree_root(
    root: &TreeRootData,
    style: KeyStyle,
    full: bool,
) -> RepositoryResult<TreeRootInspect> {
    Ok(TreeRootInspect {
        height: root.height,
        entry_count: root.entry_count,
        object_count: root.object_count,
        stored_bytes: root.stored_bytes,
        root: match &root.root {
            LeafOrInternal::Leaf(leaf) => {
                RootInspect::EmbeddedLeaf(leaf_inspect(style, leaf, full)?)
            }
            LeafOrInternal::Internal { level, children: c } => RootInspect::Internal {
                level: *level,
                children: children(c, style, full)?,
            },
        },
    })
}
