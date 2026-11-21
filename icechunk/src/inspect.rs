//! Debugging utilities for examining repository state.
//!
//! Provides [`snapshot_json`] and [`repo_info_json`] for serializing
//! repository information to JSON.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use itertools::Itertools as _;
use serde::{Deserialize, Serialize};

use crate::{
    asset_manager::AssetManager,
    format::{
        IcechunkFormatError, IcechunkFormatErrorKind, ManifestId, SnapshotId,
        format_constants::{
            self, CompressionAlgorithmBin, FileHeader, FileTypeBin, SpecVersionBin,
        },
        manifest::{ChunkPayload, ManifestRef},
        repo_info::UpdateType,
        snapshot::{
            DimensionName, ManifestFileInfo, NodeData, NodeSnapshot, NodeType,
            SnapshotProperties,
        },
        transaction_log::TransactionLog,
    },
    repository::{
        RepositoryError, RepositoryErrorKind, RepositoryResult, unsupported_in_ic3,
    },
    storage::StorageErrorKind,
};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};

/// The binary header of the inspected metadata file: who wrote it and how.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct FileHeaderInspect {
    /// Full implementation string in the header, e.g. `ic-2.1.0`.
    pub(crate) written_by: String,
    pub(crate) app_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) app_version: Option<String>,
    pub(crate) spec_version: String,
    pub(crate) file_type: String,
    pub(crate) compression: String,
}

impl From<FileHeader> for FileHeaderInspect {
    fn from(value: FileHeader) -> Self {
        use format_constants::{
            ICECHUNK_COMPRESSION_ZSTD, ICECHUNK_FILE_TYPE_MANIFEST,
            ICECHUNK_FILE_TYPE_REPO_INFO, ICECHUNK_FILE_TYPE_SNAPSHOT,
            ICECHUNK_FILE_TYPE_TRANSACTION_LOG,
        };
        Self {
            written_by: value.impl_name,
            app_name: value.app_name,
            app_version: value.app_version,
            spec_version: value.spec_version.to_string(),
            file_type: match value.file_type {
                FileTypeBin::Snapshot => ICECHUNK_FILE_TYPE_SNAPSHOT,
                FileTypeBin::Manifest => ICECHUNK_FILE_TYPE_MANIFEST,
                FileTypeBin::TransactionLog => ICECHUNK_FILE_TYPE_TRANSACTION_LOG,
                FileTypeBin::RepoInfo => ICECHUNK_FILE_TYPE_REPO_INFO,
                FileTypeBin::Attributes => "attributes",
                FileTypeBin::Chunk => "chunk",
                FileTypeBin::V3NodeLeaf => "node-leaf",
                FileTypeBin::V3ChunkRefsLeaf => "chunk-refs-leaf",
                FileTypeBin::V3IndexLeaf => "index-leaf",
                FileTypeBin::V3DeltaLeaf => "delta-leaf",
                FileTypeBin::V3Internal => "internal-page",
            }
            .to_string(),
            compression: match value.compression {
                CompressionAlgorithmBin::Zstd => ICECHUNK_COMPRESSION_ZSTD,
            }
            .to_string(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ManifestFileInfoInspect {
    pub(crate) id: String,
    pub(crate) size_bytes: u64,
    pub(crate) num_chunk_refs: u32,
}

impl From<ManifestFileInfo> for ManifestFileInfoInspect {
    fn from(value: ManifestFileInfo) -> Self {
        Self {
            id: value.id.to_string(),
            size_bytes: value.size_bytes,
            num_chunk_refs: value.num_chunk_refs,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ManifestRefInspect {
    pub(crate) id: String,
    pub(crate) extents: Vec<(u32, u32)>,
}

impl From<ManifestRef> for ManifestRefInspect {
    fn from(value: ManifestRef) -> Self {
        Self {
            id: value.object_id.to_string(),
            extents: value.extents.iter().map(|r| (r.start, r.end)).collect(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct DimensionShapeInspect {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    pub(crate) array_length: u64,
    pub(crate) num_chunks: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct NodeSnapshotInspect {
    pub(crate) id: String,
    pub(crate) path: String,
    pub(crate) node_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) shape: Option<Vec<DimensionShapeInspect>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) manifest_refs: Option<Vec<ManifestRefInspect>>,
}

impl From<NodeSnapshot> for NodeSnapshotInspect {
    fn from(value: NodeSnapshot) -> Self {
        Self {
            id: value.id.to_display_string(),
            path: value.path.to_string(),
            node_type: match value.node_type() {
                NodeType::Group => "group".to_string(),
                NodeType::Array => "array".to_string(),
            },
            shape: match &value.node_data {
                NodeData::Array { shape, dimension_names, .. } => {
                    let names: Vec<Option<String>> = match dimension_names {
                        Some(names) => names
                            .iter()
                            .map(|n| match n {
                                DimensionName::Name(n) => Some(n.clone()),
                                DimensionName::NotSpecified => None,
                            })
                            .collect(),
                        None => vec![None; shape.len()],
                    };
                    let dims = shape
                        .iter()
                        .zip(names)
                        .map(|(dim, name)| DimensionShapeInspect {
                            name,
                            array_length: dim.array_length(),
                            num_chunks: dim.num_chunks(),
                        })
                        .collect();
                    Some(dims)
                }
                NodeData::Group => None,
            },
            manifest_refs: match value.node_data {
                NodeData::Array { manifests, .. } => {
                    let ms = manifests.into_iter().map(|m| m.into()).collect();
                    Some(ms)
                }
                NodeData::Group => None,
            },
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SnapshotInfoInspect {
    // TODO: add fields
    //path: String,
    //size_bytes: u64,
    pub(crate) id: String,
    pub(crate) header: FileHeaderInspect,
    pub(crate) flushed_at: DateTime<Utc>,
    pub(crate) commit_message: String,
    pub(crate) metadata: SnapshotProperties,

    pub(crate) manifests: Vec<ManifestFileInfoInspect>,
    pub(crate) nodes: Vec<NodeSnapshotInspect>,
}

pub(crate) async fn inspect_snapshot(
    asset_manager: &AssetManager,
    id: &SnapshotId,
) -> RepositoryResult<SnapshotInfoInspect> {
    if asset_manager.spec_version() >= SpecVersionBin::V3 {
        return unsupported_in_ic3("inspecting snapshots");
    }
    let snap = asset_manager.fetch_snapshot(id).await?;
    let header = asset_manager.fetch_snapshot_header(id).await?;
    let res = SnapshotInfoInspect {
        id: snap.id().to_string(),
        header: header.into(),
        flushed_at: snap.flushed_at().inject()?,
        commit_message: snap.message(),
        metadata: snap.metadata().inject()?,
        manifests: snap.manifest_files().map_ok(|f| f.into()).try_collect().inject()?,
        nodes: snap.iter().map_ok(|n| n.into()).try_collect().inject()?,
    };

    Ok(res)
}

pub async fn snapshot_json(
    asset_manager: &AssetManager,
    id: &SnapshotId,
    pretty: bool,
) -> RepositoryResult<String> {
    let info = inspect_snapshot(asset_manager, id).await?;
    let res = if pretty {
        serde_json::to_string_pretty(&info)
    } else {
        serde_json::to_string(&info)
    }
    .map_err(|e| RepositoryErrorKind::Other(e.to_string()))
    .capture()?;
    Ok(res)
}

#[derive(Debug, Serialize, Deserialize)]
struct UpdateTypeInspect {
    #[serde(rename = "type")]
    type_name: String,
    #[serde(flatten)]
    details: serde_json::Value,
}

impl From<UpdateType> for UpdateTypeInspect {
    fn from(value: UpdateType) -> Self {
        match value {
            UpdateType::RepoInitializedUpdate => Self {
                type_name: "RepoInitializedUpdate".into(),
                details: serde_json::json!({}),
            },
            UpdateType::RepoMigratedUpdate { from_version, to_version } => Self {
                type_name: "RepoMigratedUpdate".into(),
                details: serde_json::json!({
                    "from_version": from_version.to_string(),
                    "to_version": to_version.to_string(),
                }),
            },
            UpdateType::RepoStatusChangedUpdate { status } => Self {
                type_name: "RepoStatusChangedUpdate".into(),
                details: serde_json::json!({ "status": status }),
            },
            UpdateType::ConfigChangedUpdate => Self {
                type_name: "ConfigChangedUpdate".into(),
                details: serde_json::json!({}),
            },
            UpdateType::MetadataChangedUpdate => Self {
                type_name: "MetadataChangedUpdate".into(),
                details: serde_json::json!({}),
            },
            UpdateType::TagCreatedUpdate { name } => Self {
                type_name: "TagCreatedUpdate".into(),
                details: serde_json::json!({ "name": name }),
            },
            UpdateType::TagDeletedUpdate { name, previous_snap_id } => Self {
                type_name: "TagDeletedUpdate".into(),
                details: serde_json::json!({
                    "name": name,
                    "previous_snap_id": previous_snap_id.to_string(),
                }),
            },
            UpdateType::BranchCreatedUpdate { name } => Self {
                type_name: "BranchCreatedUpdate".into(),
                details: serde_json::json!({ "name": name }),
            },
            UpdateType::BranchDeletedUpdate { name, previous_snap_id } => Self {
                type_name: "BranchDeletedUpdate".into(),
                details: serde_json::json!({
                    "name": name,
                    "previous_snap_id": previous_snap_id.to_string(),
                }),
            },
            UpdateType::BranchResetUpdate { name, previous_snap_id } => Self {
                type_name: "BranchResetUpdate".into(),
                details: serde_json::json!({
                    "name": name,
                    "previous_snap_id": previous_snap_id.to_string(),
                }),
            },
            UpdateType::NewCommitUpdate { branch, new_snap_id } => Self {
                type_name: "NewCommitUpdate".into(),
                details: serde_json::json!({
                    "branch": branch,
                    "new_snap_id": new_snap_id.to_string(),
                }),
            },
            UpdateType::CommitAmendedUpdate { branch, previous_snap_id, new_snap_id } => {
                Self {
                    type_name: "CommitAmendedUpdate".into(),
                    details: serde_json::json!({
                        "branch": branch,
                        "previous_snap_id": previous_snap_id.to_string(),
                        "new_snap_id": new_snap_id.to_string(),
                    }),
                }
            }
            UpdateType::BranchMergedUpdate { branch, new_snap_id, source_snap_id } => {
                Self {
                    type_name: "BranchMergedUpdate".into(),
                    details: serde_json::json!({
                        "branch": branch,
                        "new_snap_id": new_snap_id.to_string(),
                        "source_snap_id": source_snap_id.to_string(),
                    }),
                }
            }
            UpdateType::NewDetachedSnapshotUpdate { new_snap_id } => Self {
                type_name: "NewDetachedSnapshotUpdate".into(),
                details: serde_json::json!({
                    "new_snap_id": new_snap_id.to_string(),
                }),
            },
            UpdateType::GCRanUpdate => {
                Self { type_name: "GCRanUpdate".into(), details: serde_json::json!({}) }
            }
            UpdateType::ExpirationRanUpdate => Self {
                type_name: "ExpirationRanUpdate".into(),
                details: serde_json::json!({}),
            },
            UpdateType::FeatureFlagChanged { id, new_value } => Self {
                type_name: "FeatureFlagChanged".into(),
                details: serde_json::json!({"id": id, "new_value": new_value}),
            },
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct UpdateInspect {
    update_type: UpdateTypeInspect,
    updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    backup_path: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct RepoInfoSnapshotInspect {
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_id: Option<String>,
    flushed_at: DateTime<Utc>,
    message: String,
    metadata: SnapshotProperties,
}

#[derive(Debug, Serialize, Deserialize)]
struct RepoInfoInspect {
    header: FileHeaderInspect,
    spec_version: String,
    branches: BTreeMap<String, String>,
    tags: BTreeMap<String, String>,
    deleted_tags: Vec<String>,
    snapshots: Vec<RepoInfoSnapshotInspect>,
    metadata: SnapshotProperties,
    latest_updates: Vec<UpdateInspect>,
    #[serde(skip_serializing_if = "Option::is_none")]
    repo_before_updates: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    writer_features: Vec<String>,
    /// As stored: the gate, with the repository's own status in `underlying`,
    /// when there are writer features.
    status: serde_json::Value,
}

async fn inspect_repo_info(
    asset_manager: &AssetManager,
) -> RepositoryResult<RepoInfoInspect> {
    if asset_manager.spec_version() >= SpecVersionBin::V3 {
        return unsupported_in_ic3("inspecting the repo info");
    }
    let (info, _) = asset_manager.fetch_repo_info().await?;
    let header = asset_manager.fetch_repo_info_header().await?;

    let branches = info
        .branches()
        .inject()?
        .map(|(branch, snapshot)| (branch.to_string(), snapshot.to_string()))
        .collect::<BTreeMap<_, _>>();

    let tags = info
        .tags()
        .inject()?
        .map(|(tag, snapshot)| (tag.to_string(), snapshot.to_string()))
        .collect::<BTreeMap<_, _>>();

    let deleted_tags =
        info.deleted_tags().inject()?.map(|s| s.to_string()).collect::<Vec<_>>();

    let snapshots = info
        .all_snapshots()
        .inject()?
        .map_ok(|snap| RepoInfoSnapshotInspect {
            id: snap.id.to_string(),
            parent_id: snap.parent_id.map(|x| x.to_string()),
            flushed_at: snap.flushed_at,
            message: snap.message,
            metadata: snap.metadata,
        })
        .collect::<Result<Vec<RepoInfoSnapshotInspect>, _>>()
        .inject()?;

    let latest_updates = info
        .latest_updates()
        .inject()?
        .map_ok(|(update_type, at, path)| UpdateInspect {
            update_type: update_type.into(),
            updated_at: at,
            backup_path: path.map(|x| x.to_string()),
        })
        .collect::<Result<Vec<UpdateInspect>, _>>()
        .inject()?;

    Ok(RepoInfoInspect {
        header: header.into(),
        spec_version: info.spec_version().inject()?.to_string(),
        branches,
        tags,
        deleted_tags,
        snapshots,
        metadata: info.metadata().inject()?,
        latest_updates,
        repo_before_updates: info.repo_before_updates().inject()?.map(|x| x.to_string()),
        writer_features: info
            .raw_writer_features()
            .inject()?
            .into_iter()
            .map(|name| name.as_str().to_string())
            .collect(),
        status: serde_json::to_value(info.raw_status().inject()?)
            .map_err(|e| RepositoryErrorKind::Other(e.to_string()))
            .capture()?,
    })
}

pub async fn repo_info_json(
    asset_manager: &AssetManager,
    pretty: bool,
) -> RepositoryResult<String> {
    let info = inspect_repo_info(asset_manager).await?;
    let res = if pretty {
        serde_json::to_string_pretty(&info)
    } else {
        serde_json::to_string(&info)
    }
    .map_err(|e| RepositoryErrorKind::Other(e.to_string()))
    .capture()?;
    Ok(res)
}

#[derive(Debug, Serialize, Deserialize)]
struct ArrayManifestInspect {
    node_id: String,
    num_chunk_refs: usize,
    num_inline: usize,
    num_native: usize,
    num_virtual: usize,
}

#[derive(Debug, Serialize, Deserialize)]
struct ManifestVirtualChunksCompressionInspect {
    uses_location_compression: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    dictionary_size_bytes: Option<usize>,
    num_compressed_refs: usize,
}

#[derive(Debug, Serialize, Deserialize)]
struct ManifestInspect {
    id: String,
    header: FileHeaderInspect,
    size_bytes: usize,
    num_arrays: usize,
    total_chunk_refs: usize,
    total_inline: usize,
    total_native: usize,
    total_virtual: usize,
    arrays: Vec<ArrayManifestInspect>,
    compression: ManifestVirtualChunksCompressionInspect,
}

async fn inspect_manifest(
    asset_manager: &AssetManager,
    manifest_id: &ManifestId,
) -> RepositoryResult<ManifestInspect> {
    if asset_manager.spec_version() >= SpecVersionBin::V3 {
        return unsupported_in_ic3("inspecting manifests");
    }
    let manifest = asset_manager.fetch_manifest_without_node(manifest_id).await?;
    let header = asset_manager.fetch_manifest_header(manifest_id).await?;
    let node_ids: Vec<_> = manifest.arrays().collect();
    let mut arrays = Vec::with_capacity(node_ids.len());
    for node_id in node_ids {
        let (mut num_inline, mut num_native, mut num_virtual) = (0, 0, 0);
        let node_id_str = node_id.to_display_string();
        for payload in Arc::clone(&manifest).iter(node_id).inject()? {
            match payload.inject()? {
                (_, ChunkPayload::Inline(_)) => num_inline += 1,
                (_, ChunkPayload::Ref(_)) => num_native += 1,
                (_, ChunkPayload::Virtual(_)) => num_virtual += 1,
                (_, _) => {}
            }
        }
        arrays.push(ArrayManifestInspect {
            node_id: node_id_str,
            num_chunk_refs: num_inline + num_native + num_virtual,
            num_inline,
            num_native,
            num_virtual,
        });
    }
    let (total_inline, total_native, total_virtual) =
        arrays.iter().fold((0, 0, 0), |(i, n, v), a| {
            (i + a.num_inline, n + a.num_native, v + a.num_virtual)
        });
    let compression = ManifestVirtualChunksCompressionInspect {
        uses_location_compression: manifest.uses_location_compression(),
        dictionary_size_bytes: manifest.location_dictionary_size(),
        num_compressed_refs: manifest.num_compressed_refs(),
    };
    Ok(ManifestInspect {
        id: manifest.id().to_string(),
        header: header.into(),
        size_bytes: manifest.bytes().len(),
        num_arrays: arrays.len(),
        total_chunk_refs: total_inline + total_native + total_virtual,
        total_inline,
        total_native,
        total_virtual,
        arrays,
        compression,
    })
}

pub async fn manifest_json(
    asset_manager: &AssetManager,
    manifest_id: &ManifestId,
    pretty: bool,
) -> RepositoryResult<String> {
    let info = inspect_manifest(asset_manager, manifest_id).await?;
    let res = if pretty {
        serde_json::to_string_pretty(&info)
    } else {
        serde_json::to_string(&info)
    }
    .map_err(|e| RepositoryErrorKind::Other(e.to_string()))
    .capture()?;
    Ok(res)
}

#[derive(Debug, Serialize, Deserialize)]
struct MoveInspect {
    from: String,
    to: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct UpdatedChunksInspect {
    node_id: String,
    chunks: Vec<Vec<u32>>,
}

/// Marks a [`TransactionLogInspect`] that is not a single on-disk log but a
/// synthetic merge, because the snapshot's ancestry was collapsed by expiration.
#[derive(Debug, Serialize, Deserialize)]
struct SyntheticCompositeInspect {
    note: String,
    /// Pruned-ancestor transaction logs merged into this view, oldest first.
    merged_pruned_ancestor_tx_logs: Vec<String>,
    /// Referenced pruned-ancestor logs absent from storage, so skipped. Expected
    /// only when an older GC (predating pruned-log retention) deleted them.
    missing_tx_logs: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct TransactionLogInspect {
    /// Header of the snapshot's own transaction log file. When
    /// `synthetic_composite` is set, the merged pruned-ancestor logs have
    /// headers of their own, which are not reported here.
    header: FileHeaderInspect,
    new_groups: Vec<String>,
    new_arrays: Vec<String>,
    deleted_groups: Vec<String>,
    deleted_arrays: Vec<String>,
    updated_groups: Vec<String>,
    updated_arrays: Vec<String>,
    updated_chunks: Vec<UpdatedChunksInspect>,
    moved_nodes: Vec<MoveInspect>,
    #[serde(skip_serializing_if = "Option::is_none")]
    synthetic_composite: Option<SyntheticCompositeInspect>,
}

/// Pure transform of a single transaction log into its inspect representation.
///
/// `header` is passed in because the merged view of a collapsed ancestry has no
/// single file of its own; the caller decides which file's header describes it.
fn inspect_transaction_log(
    tx: &TransactionLog,
    header: FileHeaderInspect,
) -> RepositoryResult<TransactionLogInspect> {
    Ok(TransactionLogInspect {
        header,
        new_groups: tx.new_groups().map(|id| id.to_display_string()).collect(),
        new_arrays: tx.new_arrays().map(|id| id.to_display_string()).collect(),
        deleted_groups: tx.deleted_groups().map(|id| id.to_display_string()).collect(),
        deleted_arrays: tx.deleted_arrays().map(|id| id.to_display_string()).collect(),
        updated_groups: tx.updated_groups().map(|id| id.to_display_string()).collect(),
        updated_arrays: tx.updated_arrays().map(|id| id.to_display_string()).collect(),
        updated_chunks: tx
            .updated_chunks()
            .map(|(node_id, chunks)| UpdatedChunksInspect {
                node_id: node_id.to_display_string(),
                chunks: chunks.map(|c| c.0.clone()).collect(),
            })
            .collect(),
        moved_nodes: tx
            .moves()
            .map(|m| {
                let m = m.inject()?;
                Ok(MoveInspect { from: m.from.to_string(), to: m.to.to_string() })
            })
            .try_collect()?,
        synthetic_composite: None,
    })
}

/// The transaction-log ids of ancestors expiration pruned from under `id`.
/// Returns empty if the snapshot id is not found, because it means it was
/// itself expired, so its transaction log has no pruned children
/// (they were moved already)
async fn pruned_ancestor_tx_logs(
    asset_manager: &AssetManager,
    id: &SnapshotId,
) -> RepositoryResult<Vec<SnapshotId>> {
    if asset_manager.spec_version() <= SpecVersionBin::V1 {
        return Ok(Vec::new());
    }
    let (repo_info, _) = asset_manager.fetch_repo_info().await?;
    match repo_info.find_snapshot(id) {
        Ok(si) => Ok(si.pruned_ancestor_tx_logs),
        Err(IcechunkFormatError {
            kind: IcechunkFormatErrorKind::SnapshotIdNotFound { .. },
            ..
        }) => Ok(Vec::new()),
        Err(e) => Err(e.inject()),
    }
}

async fn inspect_snapshot_tx_logs(
    asset_manager: &AssetManager,
    id: &SnapshotId,
) -> RepositoryResult<TransactionLogInspect> {
    if asset_manager.spec_version() >= SpecVersionBin::V3 {
        return unsupported_in_ic3("inspecting transaction logs");
    }
    let own = asset_manager.fetch_transaction_log(id).await?;
    let header: FileHeaderInspect =
        asset_manager.fetch_transaction_log_header(id).await?.into();
    let pruned_ids = pruned_ancestor_tx_logs(asset_manager, id).await?;
    if pruned_ids.is_empty() {
        return inspect_transaction_log(&own, header);
    }

    let mut pruned_logs = Vec::with_capacity(pruned_ids.len());
    let mut merged_ids = Vec::new();
    let mut missing = Vec::new();
    // TODO: performance, concurrency opportunity here, we are fetching sequentially
    for pruned_id in &pruned_ids {
        match asset_manager.fetch_transaction_log(pruned_id).await {
            Ok(log) => {
                pruned_logs.push(log);
                merged_ids.push(pruned_id.to_string());
            }
            Err(RepositoryError {
                kind: RepositoryErrorKind::StorageError(StorageErrorKind::ObjectNotFound),
                ..
            }) => {
                tracing::warn!(
                    snapshot_id = %pruned_id,
                    "Transaction log of an expiration-pruned ancestor is missing \
                     (likely deleted by an older Icechunk GC); the composite log view \
                     will be incomplete"
                );
                missing.push(pruned_id.to_string());
            }
            Err(e) => return Err(e),
        }
    }

    // pruned logs oldest first, then this snapshot's own log
    let to_merge = pruned_logs.iter().map(Arc::as_ref).chain([own.as_ref()]);
    // FIXME: this can (and will for large repos with expiration) blow the tx log buffer limit
    let merged = TransactionLog::merge(id, to_merge).inject()?;
    let mut info = inspect_transaction_log(&merged, header)?;
    info.synthetic_composite = Some(SyntheticCompositeInspect {
        note: "Synthetic composite: this snapshot's ancestry was collapsed by \
               expiration; the log below merges its pruned-ancestor logs with its \
               own log. `header` describes this snapshot's own log only."
            .to_string(),
        merged_pruned_ancestor_tx_logs: merged_ids,
        missing_tx_logs: missing,
    });
    Ok(info)
}

pub async fn transaction_log_json(
    asset_manager: &AssetManager,
    id: &SnapshotId,
    pretty: bool,
) -> RepositoryResult<String> {
    let info = inspect_snapshot_tx_logs(asset_manager, id).await?;
    let res = if pretty {
        serde_json::to_string_pretty(&info)
    } else {
        serde_json::to_string(&info)
    }
    .map_err(|e| RepositoryErrorKind::Other(e.to_string()))
    .capture()?;
    Ok(res)
}

#[cfg(all(test, feature = "object-store-fs"))]
mod tests {
    use super::*;
    use crate::{ObjectStorage, Repository, repository::VersionInfo};
    use futures::{StreamExt as _, TryStreamExt as _};
    use std::{path::PathBuf, sync::Arc};

    #[icechunk_macros::tokio_test]
    async fn test_print_snapshot() -> Result<(), Box<dyn std::error::Error>> {
        let st = Arc::new(
            ObjectStorage::new_local_filesystem(&PathBuf::from(
                "../icechunk-python/tests/data/split-repo-v2",
            ))
            .await?,
        );
        let repo = Repository::open(st).execute().await?;
        let snap_id = repo
            .ancestry(&VersionInfo::BranchTipRef("main".to_string()))
            .await?
            .boxed()
            .try_next()
            .await?
            .unwrap()
            .id;

        let json = snapshot_json(repo.asset_manager(), &snap_id, true).await?;
        let info: SnapshotInfoInspect = serde_json::from_str(json.as_str())?;
        assert!(info.id == snap_id.to_string());
        assert_eq!(info.header.app_name, "ic");
        assert!(info.header.app_version.is_some());
        assert_eq!(info.header.spec_version, SpecVersionBin::V2.to_string());
        assert_eq!(info.header.file_type, "snapshot");

        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn test_inspect_repo_info() -> Result<(), Box<dyn std::error::Error>> {
        let st = Arc::new(
            ObjectStorage::new_local_filesystem(&PathBuf::from(
                "../icechunk-python/tests/data/split-repo-v2",
            ))
            .await?,
        );
        let repo = Repository::open(st).execute().await?;

        let json = repo_info_json(repo.asset_manager(), true).await?;
        let info: RepoInfoInspect = serde_json::from_str(json.as_str())?;
        assert!(info.branches.contains_key("main"));
        assert!(!info.snapshots.is_empty());
        assert_eq!(info.header.file_type, "repo-info");
        assert_eq!(info.header.app_name, "ic");
        assert_eq!(
            info.header.written_by,
            format!("ic-{}", info.header.app_version.as_deref().unwrap_or_default())
        );

        // compact mode has no newlines
        let compact = repo_info_json(repo.asset_manager(), false).await?;
        assert!(!compact.contains('\n'));

        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn test_inspect_repo_info_shows_writer_features_and_both_statuses()
    -> Result<(), Box<dyn std::error::Error>> {
        // FIXME(ic3): pinned to spec version 2: inspect is not supported in ic3
        use crate::format::{
            repo_info::{RepoAvailability, RepoInfo, RepoStatus},
            snapshot::{Snapshot, SnapshotInfo},
            writer_features::WriterFeature,
        };

        let storage = crate::new_in_memory_storage().await?;
        let manager = AssetManager::new_no_cache(
            storage,
            Default::default(),
            SpecVersionBin::V2,
            1,
            100,
        );
        let initial = Snapshot::initial(SpecVersionBin::V2)?;
        let repo_info = RepoInfo::initial(
            SpecVersionBin::V2,
            SnapshotInfo::from_snapshot_file(&initial)?,
            100,
            None::<&()>,
            None,
            &[WriterFeature::FilesystemLayoutV1],
        )
        .set_status(
            SpecVersionBin::V2,
            &RepoStatus {
                availability: RepoAvailability::ReadOnly,
                set_at: Utc::now(),
                limited_availability_reason: Some("maintenance".to_string()),
            },
            Some(("backup", 100)),
        )?;
        manager.create_repo_info(Arc::new(repo_info)).await?;

        let json: serde_json::Value =
            serde_json::from_str(&repo_info_json(&manager, true).await?)?;
        assert_eq!(json["writer_features"], serde_json::json!(["filesystem-layout-v1"]));
        let gate = &json["status"];
        assert_eq!(gate["availability"], "ReadOnly");
        assert!(
            gate["limited_availability_reason"]
                .as_str()
                .is_some_and(|r| r.contains("filesystem-layout-v1"))
        );
        assert_eq!(gate["underlying"]["availability"], "ReadOnly");
        assert_eq!(gate["underlying"]["limited_availability_reason"], "maintenance");
        assert_eq!(gate["underlying"]["set_at"], gate["set_at"]);
        let entry = &json["latest_updates"][0]["update_type"];
        assert_eq!(entry["type"], "RepoStatusChangedUpdate");
        assert_eq!(&entry["status"], gate);
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn test_inspect_repo_info_shows_the_raw_availability()
    -> Result<(), Box<dyn std::error::Error>> {
        // FIXME(ic3): pinned to spec version 2: inspect is not supported in ic3
        use crate::format::{
            flatbuffers::generated,
            repo_info::{RepoAvailability, RepoInfo, StoredRepoStatus},
            snapshot::{Snapshot, SnapshotInfo},
        };

        for (raw, shown) in [(2, serde_json::json!("Offline")), (9, serde_json::json!(9))]
        {
            let storage = crate::new_in_memory_storage().await?;
            let manager = AssetManager::new_no_cache(
                storage,
                Default::default(),
                SpecVersionBin::V2,
                1,
                100,
            );
            let initial = Snapshot::initial(SpecVersionBin::V2)?;
            let repo_info = RepoInfo::initial(
                SpecVersionBin::V2,
                SnapshotInfo::from_snapshot_file(&initial)?,
                100,
                None::<&()>,
                None,
                &[],
            )
            .with_raw_header_for_tests(
                vec![],
                StoredRepoStatus::for_tests(
                    generated::RepoAvailability(raw),
                    Utc::now(),
                    None,
                    None,
                ),
            )?;
            assert_eq!(repo_info.status()?.availability, RepoAvailability::ReadOnly);
            manager.create_repo_info(Arc::new(repo_info)).await?;

            let json: serde_json::Value =
                serde_json::from_str(&repo_info_json(&manager, true).await?)?;
            assert_eq!(json["status"]["availability"], shown);
        }
        Ok(())
    }
}
