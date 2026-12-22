//! Repo info versions, `recent` and `catalog/created`.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::Value;

use super::{
    KeyStyle, Listing, ObjectInspect, OpInspect, SnapshotEntryInspect, Stored,
    TreeRootInspect, listing, require_v3, tree_root,
};
use crate::{
    asset_manager::AssetManager,
    feature_flags::find_flag_by_id,
    format::{
        snapshot::SnapshotProperties,
        v3::{
            ids::{CATALOG_CREATED, RECENT, catalog_root_path},
            page::ObjectKind,
            repo_info::{RepoInfoData, decode_repo_info, op_key, snapshot_key},
        },
    },
    ic3::{
        V3ResultExt as _,
        catalog::store::{Created, version_of},
        invalid, malformed,
    },
    inspect::to_json,
    repository::{RepositoryErrorKind, RepositoryResult},
};
use icechunk_types::ICResultExt as _;

#[derive(Debug, Serialize)]
struct RepoInfoV3Inspect {
    #[serde(flatten)]
    object: ObjectInspect,
    version: u64,
    token: String,
    change_id: String,
    base_token: String,
    spec_version: String,
    status: Value,
    #[serde(skip_serializing_if = "SnapshotProperties::is_empty")]
    metadata: SnapshotProperties,
    config_present: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    enabled_feature_flags: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    disabled_feature_flags: Vec<String>,
    branches: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    tags: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    deleted_tags: Vec<String>,
    snapshots: Listing<SnapshotEntryInspect>,
    latest_updates: Listing<OpInspect>,
    snapshot_tree: TreeRootInspect,
    ops_tree: TreeRootInspect,
}

fn flag_name(id: u16) -> String {
    find_flag_by_id(id)
        .map_or_else(|_| format!("unknown flag {id}"), |(name, _)| name.to_string())
}

fn render(
    stored: &Stored,
    version: u64,
    data: RepoInfoData,
    full: bool,
) -> RepositoryResult<RepoInfoV3Inspect> {
    let object = stored.object();
    let snapshots: Vec<_> = data.snapshots.into_iter().collect();
    // newest op first, as IC2's latest_updates
    let ops: Vec<_> = data.ops.into_iter().rev().collect();
    Ok(RepoInfoV3Inspect {
        version,
        token: data.token.to_string(),
        change_id: data.change_id.to_string(),
        base_token: data.base_token.to_string(),
        spec_version: object.header.spec_version.clone(),
        status: serde_json::to_value(&data.status)
            .map_err(|e| RepositoryErrorKind::Other(e.to_string()))
            .capture()?,
        metadata: data.metadata,
        config_present: data.config.is_some(),
        enabled_feature_flags: data
            .enabled_feature_flags
            .into_iter()
            .map(flag_name)
            .collect(),
        disabled_feature_flags: data
            .disabled_feature_flags
            .into_iter()
            .map(flag_name)
            .collect(),
        branches: data.branches.into_iter().map(|(k, v)| (k, v.to_string())).collect(),
        tags: data.tags.into_iter().map(|(k, v)| (k, v.to_string())).collect(),
        deleted_tags: data.deleted_tags.into_iter().collect(),
        snapshots: listing(
            snapshots.len(),
            full,
            KeyStyle::Snapshot,
            |i| snapshots.get(i).map(|(id, _)| snapshot_key(id)),
            |i| {
                let (id, entry) = snapshots.get(i).ok_or_else(|| {
                    invalid(format!("snapshot {i} of {}", snapshots.len()))
                })?;
                Ok(SnapshotEntryInspect::new(id, entry.clone()))
            },
        )?,
        latest_updates: listing(
            ops.len(),
            full,
            KeyStyle::Op,
            |i| ops.get(i).map(|(v, _)| op_key(*v)),
            |i| {
                let (v, op) = ops
                    .get(i)
                    .ok_or_else(|| invalid(format!("op {i} of {}", ops.len())))?;
                Ok(OpInspect::new(*v, op.clone()))
            },
        )?,
        snapshot_tree: tree_root(&data.snapshot_tree, KeyStyle::Snapshot, full)?,
        ops_tree: tree_root(&data.ops_tree, KeyStyle::Op, full)?,
        object,
    })
}

/// The object at `path` and the version it holds: the key of its newest op.
async fn read_repo_info(
    am: &AssetManager,
    path: String,
) -> RepositoryResult<(Stored, u64, RepoInfoData)> {
    let stored = Stored::read(am, path).await?;
    let data = decode_repo_info(&stored.payload(am, ObjectKind::RepoInfo)?).or_repo()?;
    let version = version_of(&data)
        .ok_or_else(|| malformed(format!("{} holds no ops", stored.path)))?;
    Ok((stored, version, data))
}

pub(crate) async fn repo_info_v3_json(
    am: &AssetManager,
    version: Option<u64>,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    let n = match version {
        Some(n) => n,
        None => am.fetch_current_repo_info_v3_as_reader().await?.n,
    };
    let (stored, held, data) = read_repo_info(am, catalog_root_path(n)).await?;
    to_json(&render(&stored, held, data, full)?, pretty)
}

pub async fn recent_json(
    am: &AssetManager,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    require_v3(am, "inspecting recent")?;
    let (stored, n, data) = read_repo_info(am, RECENT.to_string()).await?;
    to_json(&render(&stored, n, data, full)?, pretty)
}

#[derive(Debug, Serialize)]
struct CreatedInspect {
    path: &'static str,
    stored_bytes: u64,
    first_version: u64,
    token: String,
}

pub async fn catalog_created_json(
    am: &AssetManager,
    pretty: bool,
) -> RepositoryResult<String> {
    require_v3(am, "inspecting catalog/created")?;
    let bytes = am.get_ic3_object(CATALOG_CREATED).await?;
    let created = Created::decode(&bytes)?;
    to_json(
        &CreatedInspect {
            path: CATALOG_CREATED,
            stored_bytes: bytes.len() as u64,
            first_version: created.n,
            token: created.token.to_string(),
        },
        pretty,
    )
}
