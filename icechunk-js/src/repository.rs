use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use icechunk::Freshness;
use icechunk::config::{Credentials, RepositoryConfig};
use icechunk::diff::Diff;
use icechunk::feature_flags::FeatureFlag;
use icechunk::format::format_constants::SpecVersionBin;
use icechunk::format::snapshot::SnapshotInfo;
use icechunk::format::v3::page::PageId;
use icechunk::format::{ManifestId, SnapshotId};
use icechunk::inspect::v3::{
    catalog_created_json, catalog_ops_page_json, catalog_snapshots_page_json,
    chunk_refs_page_json, index_delta_page_json, index_page_json, node_page_json,
    recent_json,
};
use icechunk::inspect::{
    manifest_json, repo_info_json, snapshot_json, transaction_log_json,
};
use icechunk::repository::{Repository, VersionInfo};
#[cfg(not(browser))]
use napi_derive::napi;
#[cfg(not(browser))]
use tokio::sync::RwLock;

use crate::config::JsRepositoryConfig;
#[cfg(not(browser))]
use crate::config::JsStorageSettings;
#[cfg(not(browser))]
use crate::diff::{DiffData, JsDiff};
#[cfg(not(browser))]
use crate::errors::IntoNapiResult;
use crate::errors::chain_message;
#[cfg(not(browser))]
use crate::session::JsSession;
#[cfg(not(browser))]
use crate::storage::JsStorage;

#[cfg(not(browser))]
use crate::storage::JsCredentials;

#[cfg(browser)]
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JsCredentials {
    /// WASM currently supports only { type: 'HttpAccess' }.
    pub r#type: String,
}

pub(crate) fn convert_config(
    config: Option<JsRepositoryConfig>,
) -> Result<Option<RepositoryConfig>, String> {
    config.map(RepositoryConfig::try_from).transpose()
}

pub(crate) fn convert_spec_version(
    spec_version: Option<u32>,
) -> Result<Option<SpecVersionBin>, String> {
    spec_version
        .map(|v| SpecVersionBin::try_from(v as u8).map_err(|e| chain_message(&e)))
        .transpose()
}

pub(crate) fn parse_freshness(freshness: Option<&str>) -> Result<Freshness, String> {
    match freshness {
        None | Some("current") => Ok(Freshness::Current),
        Some("recent") => Ok(Freshness::Recent),
        Some(other) => {
            Err(format!("freshness must be \"current\" or \"recent\", not {other:?}"))
        }
    }
}

pub(crate) fn parse_snapshot_id(id: &str) -> Result<SnapshotId, String> {
    SnapshotId::try_from(id).map_err(|e| e.to_string())
}

pub(crate) fn convert_credentials(
    creds: Option<HashMap<String, Option<JsCredentials>>>,
) -> Result<HashMap<String, Option<Credentials>>, String> {
    #[cfg(not(browser))]
    {
        Ok(creds
            .map(|c| c.into_iter().map(|(k, v)| (k, v.map(|c| c.into()))).collect())
            .unwrap_or_default())
    }
    #[cfg(browser)]
    {
        creds
            .unwrap_or_default()
            .into_iter()
            .map(|(prefix, value)| {
                let credential = value
                    .map(|credential| {
                        if credential.r#type == "HttpAccess" {
                            Ok(Credentials::HttpAccess)
                        } else {
                            Err("WASM virtual chunks support only HttpAccess credentials"
                                .to_string())
                        }
                    })
                    .transpose()?;
                Ok((prefix, credential))
            })
            .collect()
    }
}

#[cfg_attr(not(browser), napi(object))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
pub struct ReadonlySessionOptions {
    pub branch: Option<String>,
    pub tag: Option<String>,
    pub snapshot_id: Option<String>,
}

#[cfg_attr(not(browser), napi(object, js_name = "VersionOptions"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
pub struct JsVersionOptions {
    pub branch: Option<String>,
    pub tag: Option<String>,
    pub snapshot_id: Option<String>,
}

/// The version named by a snapshot id, tag or branch, in that order of precedence.
fn version_info(
    snapshot_id: Option<String>,
    tag: Option<String>,
    branch: Option<String>,
) -> Result<Option<VersionInfo>, String> {
    Ok(if let Some(snap) = snapshot_id {
        Some(VersionInfo::SnapshotId(parse_snapshot_id(&snap)?))
    } else if let Some(tag) = tag {
        Some(VersionInfo::TagRef(tag))
    } else {
        branch.map(VersionInfo::BranchTipRef)
    })
}

pub(crate) fn version_options_to_version_info(
    opts: JsVersionOptions,
) -> Result<VersionInfo, String> {
    version_info(opts.snapshot_id, opts.tag, opts.branch)?
        .ok_or_else(|| "One of branch, tag, or snapshot_id must be provided".to_string())
}

/// The version a read-only session opens: defaults to the tip of `main`.
pub(crate) fn readonly_session_version(
    options: Option<ReadonlySessionOptions>,
) -> Result<VersionInfo, String> {
    let version = match options {
        Some(opts) => version_info(opts.snapshot_id, opts.tag, opts.branch)?,
        None => None,
    };
    Ok(version.unwrap_or_else(|| VersionInfo::BranchTipRef("main".to_string())))
}

/// The `(from, to)` versions of a diff.
pub(crate) fn diff_versions(
    options: JsDiffOptions,
) -> Result<(VersionInfo, VersionInfo), String> {
    let from =
        version_info(options.from_snapshot_id, options.from_tag, options.from_branch)?
            .ok_or(
                "One of from_branch, from_tag, or from_snapshot_id must be provided",
            )?;
    let to = version_info(options.to_snapshot_id, options.to_tag, options.to_branch)?
        .ok_or("One of to_branch, to_tag, or to_snapshot_id must be provided")?;
    Ok((from, to))
}

#[cfg_attr(not(browser), napi(object, js_name = "SnapshotInfo"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
pub struct JsSnapshotInfo {
    pub id: String,
    pub parent_id: Option<String>,
    pub written_at: String,
    pub message: String,
    pub metadata: serde_json::Value,
}

impl From<SnapshotInfo> for JsSnapshotInfo {
    fn from(info: SnapshotInfo) -> Self {
        let metadata: serde_json::Map<String, serde_json::Value> =
            info.metadata.into_iter().collect();
        Self {
            id: info.id.to_string(),
            parent_id: info.parent_id.map(|id| id.to_string()),
            written_at: info.flushed_at.to_rfc3339(),
            message: info.message,
            metadata: serde_json::Value::Object(metadata),
        }
    }
}

#[cfg_attr(not(browser), napi(object, js_name = "DiffResult"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
pub struct JsDiffResult {
    pub new_groups: Vec<String>,
    pub new_arrays: Vec<String>,
    pub deleted_groups: Vec<String>,
    pub deleted_arrays: Vec<String>,
    pub updated_groups: Vec<String>,
    pub updated_arrays: Vec<String>,
    pub updated_chunks: serde_json::Value,
    pub moved_nodes: Vec<JsMovedNode>,
}

#[cfg_attr(not(browser), napi(object, js_name = "MovedNode"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[derive(Clone)]
pub struct JsMovedNode {
    pub from: String,
    pub to: String,
}

impl From<Diff> for JsDiffResult {
    fn from(diff: Diff) -> Self {
        let updated_chunks: BTreeMap<String, Vec<Vec<u32>>> = diff
            .updated_chunks
            .into_iter()
            .map(|(k, v)| {
                let path = k.to_string();
                let indices = v.into_iter().map(|idx| idx.0).collect();
                (path, indices)
            })
            .collect();
        let moved_nodes = diff
            .moved_nodes
            .into_iter()
            .map(|m| JsMovedNode { from: m.from.to_string(), to: m.to.to_string() })
            .collect();
        Self {
            new_groups: diff.new_groups.into_iter().map(|p| p.to_string()).collect(),
            new_arrays: diff.new_arrays.into_iter().map(|p| p.to_string()).collect(),
            deleted_groups: diff
                .deleted_groups
                .into_iter()
                .map(|p| p.to_string())
                .collect(),
            deleted_arrays: diff
                .deleted_arrays
                .into_iter()
                .map(|p| p.to_string())
                .collect(),
            updated_groups: diff
                .updated_groups
                .into_iter()
                .map(|p| p.to_string())
                .collect(),
            updated_arrays: diff
                .updated_arrays
                .into_iter()
                .map(|p| p.to_string())
                .collect(),
            updated_chunks: serde_json::to_value(updated_chunks).unwrap_or_default(),
            moved_nodes,
        }
    }
}

#[cfg_attr(not(browser), napi(object, js_name = "FeatureFlag"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
pub struct JsFeatureFlag {
    pub id: u32,
    pub name: String,
    pub default_enabled: bool,
    pub setting: Option<bool>,
    pub enabled: bool,
}

impl From<FeatureFlag> for JsFeatureFlag {
    fn from(flag: FeatureFlag) -> Self {
        Self {
            id: flag.id() as u32,
            name: flag.name().to_string(),
            default_enabled: flag.default_enabled(),
            setting: flag.setting(),
            enabled: flag.enabled(),
        }
    }
}

#[cfg_attr(not(browser), napi(object, js_name = "DiffOptions"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
pub struct JsDiffOptions {
    pub from_branch: Option<String>,
    pub from_tag: Option<String>,
    pub from_snapshot_id: Option<String>,
    pub to_branch: Option<String>,
    pub to_tag: Option<String>,
    pub to_snapshot_id: Option<String>,
}

/// Options of `Repository.compactIndexes`.
#[cfg_attr(not(browser), napi(object, js_name = "CompactIndexesOptions"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
pub struct JsCompactIndexesOptions {
    /// Which deltas to fold: `"all"` (the default) leaves no deltas, so queries
    /// read only the index trees; `"top_tier"` folds only the top tier, which
    /// commits never merge, and keeps the smaller, lower-tier deltas.
    #[cfg_attr(not(browser), napi(ts_type = "'all' | 'top_tier'"))]
    pub scope: Option<String>,
    /// The names of the indexes to compact, all of them by default. A name the
    /// branch doesn't have is an error.
    pub indexes: Option<Vec<String>>,
}

impl JsCompactIndexesOptions {
    pub(crate) async fn compact(
        options: Option<Self>,
        repo: &Repository,
        branch: &str,
    ) -> Result<Option<String>, String> {
        let options = options.unwrap_or(Self { scope: None, indexes: None });
        let scope = crate::indexes::parse_compaction_scope(options.scope.as_deref())?;
        let names: Option<Vec<&str>> =
            options.indexes.as_ref().map(|v| v.iter().map(String::as_str).collect());
        let id = repo
            .compact_indexes(branch, scope, names.as_deref())
            .await
            .map_err(|e| crate::errors::chain_message(&e))?;
        Ok(id.map(|id| id.to_string()))
    }
}

/// Options of the `Repository.inspect*` methods that list entries.
#[cfg_attr(not(browser), napi(object, js_name = "InspectOptions"))]
#[cfg_attr(browser, derive(serde::Deserialize), serde(rename_all = "camelCase"))]
#[derive(Default)]
pub struct JsInspectOptions {
    /// List every entry. By default only the first 20 entries of each list are
    /// shown; the summary (`num_entries`, `first_key`, `last_key`) always covers
    /// all of them. Spec version 2 always lists everything.
    pub full: Option<bool>,
}

/// Options of `Repository.inspectRepoInfo`.
#[cfg_attr(not(browser), napi(object, js_name = "InspectRepoInfoOptions"))]
#[cfg_attr(browser, derive(serde::Deserialize), serde(rename_all = "camelCase"))]
#[derive(Default)]
pub struct JsInspectRepoInfoOptions {
    /// Spec version 3 only: the repo info version to inspect, the latest by default.
    pub version: Option<i64>,
    /// As in `InspectOptions`.
    pub full: Option<bool>,
}

/// Options of `Repository.inspectIndexPage` and `Repository.inspectIndexDeltaPage`.
#[cfg_attr(not(browser), napi(object, js_name = "InspectIndexPageOptions"))]
#[cfg_attr(browser, derive(serde::Deserialize), serde(rename_all = "camelCase"))]
#[derive(Default)]
pub struct JsInspectIndexPageOptions {
    /// A snapshot that holds the index. With `indexName`, keys are shown as values
    /// and paths; without, as hex. Pass both or neither.
    pub snapshot_id: Option<String>,
    /// The index's name in `snapshotId`.
    pub index_name: Option<String>,
    /// As in `InspectOptions`.
    pub full: Option<bool>,
}

pub(crate) enum PageTree {
    Nodes,
    ChunkRefs,
    CatalogSnapshots,
    CatalogOps,
}

/// One `Repository.inspect*` call, its arguments checked.
pub(crate) enum Inspect {
    Snapshot(SnapshotId, bool),
    RepoInfo(Option<u64>, bool),
    Manifest(ManifestId),
    TransactionLog(SnapshotId),
    Recent(bool),
    CatalogCreated,
    Page(PageTree, PageId, bool),
    IndexPage {
        delta: bool,
        id: PageId,
        context: Option<(SnapshotId, String)>,
        full: bool,
    },
}

fn parse_page_id(id: &str) -> Result<PageId, String> {
    PageId::try_from(id).map_err(|e| e.to_string())
}

fn full(options: Option<JsInspectOptions>) -> bool {
    options.and_then(|o| o.full).unwrap_or(false)
}

impl Inspect {
    pub(crate) fn snapshot(
        id: &str,
        options: Option<JsInspectOptions>,
    ) -> Result<Self, String> {
        Ok(Self::Snapshot(parse_snapshot_id(id)?, full(options)))
    }

    pub(crate) fn repo_info(
        options: Option<JsInspectRepoInfoOptions>,
    ) -> Result<Self, String> {
        let JsInspectRepoInfoOptions { version, full } = options.unwrap_or_default();
        let version = version
            .map(|v| {
                u64::try_from(v)
                    .map_err(|_| format!("version must not be negative, not {v}"))
            })
            .transpose()?;
        Ok(Self::RepoInfo(version, full.unwrap_or(false)))
    }

    pub(crate) fn manifest(id: &str) -> Result<Self, String> {
        Ok(Self::Manifest(ManifestId::try_from(id).map_err(|e| e.to_string())?))
    }

    pub(crate) fn transaction_log(id: &str) -> Result<Self, String> {
        Ok(Self::TransactionLog(parse_snapshot_id(id)?))
    }

    pub(crate) fn recent(options: Option<JsInspectOptions>) -> Self {
        Self::Recent(full(options))
    }

    pub(crate) fn page(
        tree: PageTree,
        id: &str,
        options: Option<JsInspectOptions>,
    ) -> Result<Self, String> {
        Ok(Self::Page(tree, parse_page_id(id)?, full(options)))
    }

    /// A page of an index's base tree, or of one of its deltas if `delta`.
    pub(crate) fn index_page(
        delta: bool,
        id: &str,
        options: Option<JsInspectIndexPageOptions>,
    ) -> Result<Self, String> {
        let JsInspectIndexPageOptions { snapshot_id, index_name, full } =
            options.unwrap_or_default();
        let context = match (snapshot_id, index_name) {
            (Some(snapshot_id), Some(index_name)) => {
                Some((parse_snapshot_id(&snapshot_id)?, index_name))
            }
            (None, None) => None,
            _ => return Err("pass both snapshotId and indexName, or neither".to_string()),
        };
        Ok(Self::IndexPage {
            delta,
            id: parse_page_id(id)?,
            context,
            full: full.unwrap_or(false),
        })
    }

    pub(crate) async fn run(
        self,
        repo: &tokio::sync::RwLock<Repository>,
    ) -> Result<serde_json::Value, String> {
        let repo = repo.read().await;
        let am = repo.asset_manager();
        let json = match self {
            Self::Snapshot(id, full) => snapshot_json(am, &id, full, false).await,
            Self::RepoInfo(version, full) => {
                repo_info_json(am, version, full, false).await
            }
            Self::Manifest(id) => manifest_json(am, &id, false).await,
            Self::TransactionLog(id) => transaction_log_json(am, &id, false).await,
            Self::Recent(full) => recent_json(am, full, false).await,
            Self::CatalogCreated => catalog_created_json(am, false).await,
            Self::Page(PageTree::Nodes, id, full) => {
                node_page_json(am, &id, full, false).await
            }
            Self::Page(PageTree::ChunkRefs, id, full) => {
                chunk_refs_page_json(am, &id, full, false).await
            }
            Self::Page(PageTree::CatalogSnapshots, id, full) => {
                catalog_snapshots_page_json(am, &id, full, false).await
            }
            Self::Page(PageTree::CatalogOps, id, full) => {
                catalog_ops_page_json(am, &id, full, false).await
            }
            Self::IndexPage { delta: false, id, context, full } => {
                index_page_json(am, &id, context, full, false).await
            }
            Self::IndexPage { delta: true, id, context, full } => {
                index_delta_page_json(am, &id, context, full, false).await
            }
        }
        .map_err(|e| chain_message(&e))?;
        let mut value = serde_json::from_str(&json).map_err(|e| e.to_string())?;
        unsafe_integers_to_strings(&mut value);
        Ok(value)
    }
}

/// `Number.MAX_SAFE_INTEGER`
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// Replace the integers a JS number can't hold exactly with their decimal strings.
fn unsafe_integers_to_strings(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Number(n) => {
            let magnitude = n.as_u64().or_else(|| n.as_i64().map(i64::unsigned_abs));
            if magnitude.is_some_and(|m| m > MAX_SAFE_INTEGER) {
                *value = serde_json::Value::String(n.to_string());
            }
        }
        serde_json::Value::Array(items) => {
            items.iter_mut().for_each(unsafe_integers_to_strings)
        }
        serde_json::Value::Object(map) => {
            map.values_mut().for_each(unsafe_integers_to_strings)
        }
        _ => {}
    }
}

#[cfg_attr(not(browser), napi(js_name = "Repository"))]
#[cfg_attr(browser, wasm_bindgen::prelude::wasm_bindgen(js_name = Repository))]
pub struct JsRepository(pub(crate) Arc<tokio::sync::RwLock<Repository>>);

#[cfg(not(browser))]
#[napi]
impl JsRepository {
    /// Register an HTTP virtual-chunk callback before creating read sessions.
    /// Callbacks use the error-first convention, like Storage.newCustom.
    #[napi(
        ts_args_type = "callback: (err: null, request: HttpVirtualChunkRequest) => Promise<HttpVirtualChunkResponse>"
    )]
    pub async fn set_http_virtual_chunk_fetcher(
        &self,
        callback: napi::threadsafe_function::ThreadsafeFunction<
            crate::virtual_chunks::JsHttpVirtualChunkRequest,
            napi::bindgen_prelude::Promise<
                crate::virtual_chunks::JsHttpVirtualChunkResponse,
            >,
        >,
    ) -> napi::Result<()> {
        let fetcher =
            Arc::new(crate::virtual_chunks::JsHttpVirtualChunkFetcher(callback));
        let mut repo = self.0.write().await;
        #[expect(
            deprecated,
            reason = "the JS API is not deprecated; it uses the core shim"
        )]
        repo.set_http_virtual_chunk_fetcher(fetcher);
        Ok(())
    }

    /// Read the virtual chunks of the container with `urlPrefix` from `storage`
    /// instead of the container's configured backend, in sessions created after
    /// this call. A chunk at `{urlPrefix}{path}` is read as `path` from the
    /// storage, so any Storage works: `Storage.newCustom(...)`, fetch storage,
    /// or a native backend. The container must still be authorized in
    /// `authorizeVirtualChunkAccess` (any credential value, or `null`).
    /// Not persisted or serialized.
    #[napi]
    pub async fn set_virtual_chunk_storage(
        &self,
        url_prefix: String,
        storage: &JsStorage,
    ) -> napi::Result<()> {
        self.0
            .write()
            .await
            .set_virtual_chunk_storage(&url_prefix, Arc::clone(&storage.storage))
            .map_napi_err()
    }

    #[napi(factory)]
    pub async fn create(
        storage: &JsStorage,
        config: Option<JsRepositoryConfig>,
        spec_version: Option<u32>,
        authorize_virtual_chunk_access: Option<HashMap<String, Option<JsCredentials>>>,
        check_clean_root: Option<bool>,
    ) -> napi::Result<JsRepository> {
        let config = convert_config(config).map_err(napi::Error::from_reason)?;
        let version =
            convert_spec_version(spec_version).map_err(napi::Error::from_reason)?;
        let creds = convert_credentials(authorize_virtual_chunk_access)
            .map_err(napi::Error::from_reason)?;
        let builder = Repository::create(Arc::clone(&storage.storage))
            .authorize_virtual_chunk_access(creds)
            .check_clean_root(check_clean_root.unwrap_or(true));
        let builder = match config {
            Some(c) => builder.config(c),
            None => builder,
        };
        let builder = match version {
            Some(v) => builder.spec_version(v),
            None => builder,
        };
        let repo = builder.execute().await.map_napi_err()?;
        Ok(JsRepository(Arc::new(RwLock::new(repo))))
    }

    #[napi(factory)]
    pub async fn open(
        storage: &JsStorage,
        config: Option<JsRepositoryConfig>,
        authorize_virtual_chunk_access: Option<HashMap<String, Option<JsCredentials>>>,
        #[napi(ts_arg_type = "'current' | 'recent' | undefined | null")]
        freshness: Option<String>,
    ) -> napi::Result<JsRepository> {
        let config = convert_config(config).map_err(napi::Error::from_reason)?;
        let creds = convert_credentials(authorize_virtual_chunk_access)
            .map_err(napi::Error::from_reason)?;
        let freshness =
            parse_freshness(freshness.as_deref()).map_err(napi::Error::from_reason)?;
        let builder = Repository::open(Arc::clone(&storage.storage))
            .authorize_virtual_chunk_access(creds)
            .freshness(freshness);
        let builder = match config {
            Some(c) => builder.config(c),
            None => builder,
        };
        let repo = builder.execute().await.map_napi_err()?;
        Ok(JsRepository(Arc::new(RwLock::new(repo))))
    }

    #[napi(factory)]
    pub async fn open_or_create(
        storage: &JsStorage,
        config: Option<JsRepositoryConfig>,
        spec_version: Option<u32>,
        authorize_virtual_chunk_access: Option<HashMap<String, Option<JsCredentials>>>,
        check_clean_root: Option<bool>,
        #[napi(ts_arg_type = "'current' | 'recent' | undefined | null")]
        freshness: Option<String>,
    ) -> napi::Result<JsRepository> {
        let config = convert_config(config).map_err(napi::Error::from_reason)?;
        let version =
            convert_spec_version(spec_version).map_err(napi::Error::from_reason)?;
        let creds = convert_credentials(authorize_virtual_chunk_access)
            .map_err(napi::Error::from_reason)?;
        let freshness =
            parse_freshness(freshness.as_deref()).map_err(napi::Error::from_reason)?;
        let builder = Repository::open_or_create(Arc::clone(&storage.storage))
            .authorize_virtual_chunk_access(creds)
            .check_clean_root(check_clean_root.unwrap_or(true))
            .freshness(freshness);
        let builder = match config {
            Some(c) => builder.config(c),
            None => builder,
        };
        let builder = match version {
            Some(v) => builder.spec_version(v),
            None => builder,
        };
        let repo = builder.execute().await.map_napi_err()?;
        Ok(JsRepository(Arc::new(RwLock::new(repo))))
    }

    #[napi]
    pub async fn exists(
        storage: &JsStorage,
        storage_settings: Option<JsStorageSettings>,
    ) -> napi::Result<bool> {
        let settings = storage_settings.map(|s| s.into());
        Repository::exists(Arc::clone(&storage.storage), settings).await.map_napi_err()
    }

    #[napi]
    pub async fn readonly_session(
        &self,
        options: Option<ReadonlySessionOptions>,
    ) -> napi::Result<JsSession> {
        let version =
            readonly_session_version(options).map_err(napi::Error::from_reason)?;

        let repo = self.0.read().await;
        let session = repo.readonly_session(&version).await.map_napi_err()?;
        Ok(JsSession::new(session))
    }

    #[napi]
    pub async fn writable_session(&self, branch: String) -> napi::Result<JsSession> {
        let repo = self.0.read().await;
        let session = repo.writable_session(&branch).await.map_napi_err()?;
        Ok(JsSession::new(session))
    }

    #[napi]
    pub async fn list_branches(&self) -> napi::Result<Vec<String>> {
        let repo = self.0.read().await;
        let branches = repo.list_branches().await.map_napi_err()?;
        Ok(branches.into_iter().collect())
    }

    #[napi]
    pub async fn create_branch(
        &self,
        name: String,
        snapshot_id: String,
    ) -> napi::Result<()> {
        let id = parse_snapshot_id(&snapshot_id).map_err(napi::Error::from_reason)?;
        let repo = self.0.read().await;
        repo.create_branch(&name, &id).await.map_napi_err()
    }

    #[napi]
    pub async fn list_tags(&self) -> napi::Result<Vec<String>> {
        let repo = self.0.read().await;
        let tags = repo.list_tags().await.map_napi_err()?;
        Ok(tags.into_iter().collect())
    }

    #[napi]
    pub async fn create_tag(
        &self,
        name: String,
        snapshot_id: String,
    ) -> napi::Result<()> {
        let id = parse_snapshot_id(&snapshot_id).map_err(napi::Error::from_reason)?;
        let repo = self.0.read().await;
        repo.create_tag(&name, &id).await.map_napi_err()
    }

    #[napi]
    pub async fn lookup_manifest_files(
        &self,
        snapshot_id: String,
    ) -> napi::Result<Vec<JsManifestFileInfo>> {
        let id = parse_snapshot_id(&snapshot_id).map_err(napi::Error::from_reason)?;
        let repo = self.0.read().await;
        let files = repo.lookup_manifest_files(&id).await.map_napi_err()?;
        Ok(files.map(JsManifestFileInfo::from).collect())
    }

    // --- Branch operations ---

    #[napi]
    pub async fn lookup_branch(&self, branch: String) -> napi::Result<String> {
        let repo = self.0.read().await;
        let tip = repo.lookup_branch(&branch).await.map_napi_err()?;
        Ok(tip.to_string())
    }

    #[napi]
    pub async fn reset_branch(
        &self,
        branch: String,
        to_snapshot_id: String,
        from_snapshot_id: Option<String>,
    ) -> napi::Result<()> {
        let to_id =
            parse_snapshot_id(&to_snapshot_id).map_err(napi::Error::from_reason)?;
        let from_id = from_snapshot_id
            .map(|s| parse_snapshot_id(&s).map_err(napi::Error::from_reason))
            .transpose()?;
        let repo = self.0.read().await;
        repo.reset_branch(&branch, &to_id, from_id.as_ref()).await.map_napi_err()
    }

    #[napi]
    pub async fn delete_branch(&self, branch: String) -> napi::Result<()> {
        let repo = self.0.read().await;
        repo.delete_branch(&branch).await.map_napi_err()
    }

    // --- Tag operations ---

    #[napi]
    pub async fn lookup_tag(&self, tag: String) -> napi::Result<String> {
        let repo = self.0.read().await;
        let id = repo.lookup_tag(&tag).await.map_napi_err()?;
        Ok(id.to_string())
    }

    #[napi]
    pub async fn delete_tag(&self, tag: String) -> napi::Result<()> {
        let repo = self.0.read().await;
        repo.delete_tag(&tag).await.map_napi_err()
    }

    // --- Snapshot operations ---

    #[napi]
    pub async fn lookup_snapshot(
        &self,
        snapshot_id: String,
    ) -> napi::Result<JsSnapshotInfo> {
        let id = parse_snapshot_id(&snapshot_id).map_err(napi::Error::from_reason)?;
        let repo = self.0.read().await;
        let info = repo.lookup_snapshot(&id).await.map_napi_err()?;
        Ok(info.into())
    }

    #[napi]
    pub async fn fetch_spec_version(
        storage: &JsStorage,
        storage_settings: Option<JsStorageSettings>,
    ) -> napi::Result<Option<u32>> {
        let settings = storage_settings.map(|s| s.into());
        let detected =
            Repository::fetch_spec_version(Arc::clone(&storage.storage), settings)
                .await
                .map_napi_err()?;
        Ok(detected.map(|d| d.spec_version() as u32))
    }

    // --- Config operations ---

    #[napi]
    pub async fn fetch_config(
        storage: &JsStorage,
    ) -> napi::Result<Option<JsRepositoryConfig>> {
        let res = Repository::fetch_config(Arc::clone(&storage.storage))
            .await
            .map_napi_err()?;
        match res {
            Some((config, _version_info)) => Ok(Some(config.into())),
            None => Ok(None),
        }
    }

    #[napi]
    pub async fn save_config(&self) -> napi::Result<()> {
        let repo = self.0.read().await;
        repo.save_config().await.map_napi_err()?;
        Ok(())
    }

    #[napi(getter)]
    pub fn config(&self) -> JsRepositoryConfig {
        self.0.blocking_read().config().clone().into()
    }

    #[napi(getter)]
    pub fn spec_version(&self) -> u32 {
        self.0.blocking_read().spec_version() as u32
    }

    // --- Indexes ---

    /// Fold the index deltas of a branch's tip into the index trees (spec version 3
    /// repositories only). The result is a maintenance snapshot on the branch with
    /// the same nodes and chunks as the tip: its id, or `null` when the options
    /// select no delta.
    #[napi]
    pub async fn compact_indexes(
        &self,
        branch: String,
        options: Option<JsCompactIndexesOptions>,
    ) -> napi::Result<Option<String>> {
        let repo = self.0.read().await;
        JsCompactIndexesOptions::compact(options, &repo, &branch)
            .await
            .map_err(napi::Error::from_reason)
    }

    // --- Inspect ---

    /// The contents of a snapshot, as stored. On spec version 3: `nodes_tree`,
    /// `chunk_refs_tree` and each index's `tree` and `deltas` are tree roots, an
    /// embedded leaf or an internal root whose `children` give the page ids for
    /// the `inspect*Page` methods. For people to read: the shape may change in any
    /// release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_snapshot(
        &self,
        snapshot_id: String,
        options: Option<JsInspectOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::snapshot(&snapshot_id, options)).await
    }

    /// The top-level repository metadata, as stored: branches, tags, snapshots and
    /// the latest updates. On spec version 3, `version` picks an older repo info
    /// version, and `snapshot_tree` and `ops_tree` give the page ids for
    /// `inspectCatalogSnapshotsPage` and `inspectCatalogOpsPage`. Every inspect
    /// result but `catalog/created` has a `header` describing the binary header of
    /// the file it read. For people to read: the shape may change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_repo_info(
        &self,
        options: Option<JsInspectRepoInfoOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::repo_info(options)).await
    }

    /// The contents of a manifest, as stored. Spec version 2 only. For people to
    /// read: the shape may change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_manifest(
        &self,
        manifest_id: String,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::manifest(&manifest_id)).await
    }

    /// The contents of a snapshot's transaction log, as stored. Spec version 2
    /// only. For people to read: the shape may change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_transaction_log(
        &self,
        snapshot_id: String,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::transaction_log(&snapshot_id)).await
    }

    /// The contents of the `recent` copy of the repo info, as stored, with the
    /// shape of `inspectRepoInfo`. Spec version 3 only. For people to read: the
    /// shape may change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_recent(
        &self,
        options: Option<JsInspectOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Ok(Inspect::recent(options))).await
    }

    /// The contents of `catalog/created`, the repository's creation marker:
    /// `path`, `stored_bytes`, `first_version` and `token`. Spec version 3 only.
    /// For people to read: the shape may change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_catalog_created(&self) -> napi::Result<serde_json::Value> {
        self.inspect(Ok(Inspect::CatalogCreated)).await
    }

    /// One page of a snapshot's node tree, as stored: `page_id`, `tree`, `path`,
    /// `stored_bytes`, `header` and `leaf` or `internal`. Spec version 3 only. For
    /// people to read: the shape may change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_node_page(
        &self,
        page_id: String,
        options: Option<JsInspectOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::page(PageTree::Nodes, &page_id, options)).await
    }

    /// One page of a snapshot's chunk-refs tree, as stored, shaped like
    /// `inspectNodePage`. Spec version 3 only. For people to read: the shape may
    /// change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_chunk_refs_page(
        &self,
        page_id: String,
        options: Option<JsInspectOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::page(PageTree::ChunkRefs, &page_id, options)).await
    }

    /// One page of an index's base tree, as stored, shaped like `inspectNodePage`.
    /// Spec version 3 only. Pass both `snapshotId` and `indexName` to show keys as
    /// values and paths, or neither for hex. For people to read: the shape may
    /// change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_index_page(
        &self,
        page_id: String,
        options: Option<JsInspectIndexPageOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::index_page(false, &page_id, options)).await
    }

    /// One page of an index delta's tree, as stored, like `inspectIndexPage`; its
    /// leaves also count `puts` and `tombstones`. Spec version 3 only. For people
    /// to read: the shape may change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_index_delta_page(
        &self,
        page_id: String,
        options: Option<JsInspectIndexPageOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::index_page(true, &page_id, options)).await
    }

    /// One page of the repo info's snapshot tree, as stored, shaped like
    /// `inspectNodePage`. Spec version 3 only. For people to read: the shape may
    /// change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_catalog_snapshots_page(
        &self,
        page_id: String,
        options: Option<JsInspectOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::page(PageTree::CatalogSnapshots, &page_id, options)).await
    }

    /// One page of the repo info's ops tree, as stored, shaped like
    /// `inspectNodePage`. Spec version 3 only. For people to read: the shape may
    /// change in any release.
    /// Integers beyond `Number.MAX_SAFE_INTEGER` are returned as decimal strings.
    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn inspect_catalog_ops_page(
        &self,
        page_id: String,
        options: Option<JsInspectOptions>,
    ) -> napi::Result<serde_json::Value> {
        self.inspect(Inspect::page(PageTree::CatalogOps, &page_id, options)).await
    }

    // --- Diff ---

    /// The changes from version `from` to version `to`. On spec version 3
    /// repositories `from` and `to` can be any two versions, and chunk coordinates
    /// are read only when asked for, with `Diff.updatedChunksOf`; on earlier ones
    /// `from` must be an ancestor of `to`.
    #[napi]
    pub async fn diff(&self, options: JsDiffOptions) -> napi::Result<JsDiff> {
        let (from, to) = diff_versions(options).map_err(napi::Error::from_reason)?;
        let repo = self.0.read().await;
        let diff = DiffData::new(&repo, &from, &to).await.map_napi_err()?;
        Ok(JsDiff(Arc::new(diff)))
    }

    // --- Feature flags ---

    #[napi]
    pub async fn feature_flags(&self) -> napi::Result<Vec<JsFeatureFlag>> {
        let repo = self.0.read().await;
        let flags = repo.feature_flags().await.map_napi_err()?;
        Ok(flags.map(JsFeatureFlag::from).collect())
    }

    #[napi]
    pub async fn enabled_feature_flags(&self) -> napi::Result<Vec<JsFeatureFlag>> {
        let repo = self.0.read().await;
        let flags = repo.enabled_feature_flags().await.map_napi_err()?;
        Ok(flags.map(JsFeatureFlag::from).collect())
    }

    #[napi]
    pub async fn disabled_feature_flags(&self) -> napi::Result<Vec<JsFeatureFlag>> {
        let repo = self.0.read().await;
        let flags = repo.disabled_feature_flags().await.map_napi_err()?;
        Ok(flags.map(JsFeatureFlag::from).collect())
    }

    /// Icechunk before 2.4.0 ignores every flag except `move_node`, `create_tag`
    /// and `delete_tag`, so disabling another flag doesn't stop writers using an
    /// older Icechunk. To stop every writer, set the status to read-only (with
    /// Python or Rust) instead.
    #[napi]
    pub async fn set_feature_flag(
        &self,
        name: String,
        setting: Option<bool>,
    ) -> napi::Result<()> {
        let repo = self.0.read().await;
        repo.set_feature_flag(&name, setting).await.map_napi_err()
    }

    // --- Session ---

    #[napi]
    pub async fn rearrange_session(&self, branch: String) -> napi::Result<JsSession> {
        let repo = self.0.read().await;
        let session = repo.rearrange_session(&branch).await.map_napi_err()?;
        Ok(JsSession::new(session))
    }

    // --- Ancestry ---

    #[napi]
    pub async fn ancestry(
        &self,
        options: JsVersionOptions,
    ) -> napi::Result<Vec<JsSnapshotInfo>> {
        use futures::TryStreamExt;
        let version =
            version_options_to_version_info(options).map_err(napi::Error::from_reason)?;
        let repo = self.0.read().await;
        let stream = repo.ancestry(&version).await.map_napi_err()?;
        let snapshots: Vec<SnapshotInfo> = stream.try_collect().await.map_napi_err()?;
        Ok(snapshots.into_iter().map(JsSnapshotInfo::from).collect())
    }
}

#[cfg(not(browser))]
impl JsRepository {
    async fn inspect(
        &self,
        inspect: Result<Inspect, String>,
    ) -> napi::Result<serde_json::Value> {
        let inspect = inspect.map_err(napi::Error::from_reason)?;
        inspect.run(&self.0).await.map_err(napi::Error::from_reason)
    }
}

#[cfg_attr(not(browser), napi(object, js_name = "ManifestFileInfo"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
pub struct JsManifestFileInfo {
    pub id: String,
    pub size_bytes: i64,
    pub num_chunk_refs: u32,
}

impl From<icechunk::format::snapshot::ManifestFileInfo> for JsManifestFileInfo {
    fn from(f: icechunk::format::snapshot::ManifestFileInfo) -> Self {
        Self {
            id: f.id.to_string(),
            size_bytes: f.size_bytes as i64,
            num_chunk_refs: f.num_chunk_refs,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::unsafe_integers_to_strings;

    #[test]
    fn unsafe_integers_become_decimal_strings() {
        let safe = (1i64 << 53) - 1;
        let mut value = json!({
            "safe": [safe, -safe, 0, 1.5, 1e300, "text", null, true],
            "unsafe": [safe + 1, -safe - 1, i64::MIN, u64::MAX],
            "nested": {"key": {"value": 1_700_000_000_000_000_001i64, "path": "/g"}},
        });
        unsafe_integers_to_strings(&mut value);
        assert_eq!(
            value,
            json!({
                "safe": [safe, -safe, 0, 1.5, 1e300, "text", null, true],
                "unsafe": [
                    "9007199254740992",
                    "-9007199254740992",
                    "-9223372036854775808",
                    "18446744073709551615",
                ],
                "nested": {"key": {"value": "1700000000000000001", "path": "/g"}},
            })
        );
    }
}
