//! Typed I/O layer for Icechunk assets.
//!
//! Sits between [`crate::session::Session`] and [`Storage`], handling serialization
//! and caching. While [`Storage`] provides generic object store operations (bytes
//! in/out), this module works with typed Icechunk assets: snapshots, manifests,
//! transaction logs, and chunks.

use async_stream::try_stream;
use backon::{BackoffBuilder as _, ConstantBuilder, ExponentialBuilder, Retryable as _};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt as _, TryStreamExt as _, stream::BoxStream};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};
use itertools::Itertools as _;
use quick_cache::{Weighter, sync::Cache};
use serde::{Deserialize, Serialize};
use std::sync::{LazyLock, RwLock};
use std::{
    hash::Hash,
    num::NonZeroU16,
    ops::Range,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[expect(clippy::unwrap_used)]
static RETRYABLE_ERROR: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
        "(?i)StreamingError|streaming error|DispatchFailure|ConnectorError|IncompleteMessage|connection reset",
    )
    .unwrap()
});
use tokio::{
    io::{AsyncBufRead, AsyncReadExt as _},
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tracing::{Instrument as _, debug, instrument, trace, warn};

use crate::compat::MaybeSend;
use crate::format::repo_info::RepoAvailability;
use crate::rt::JoinError;
use crate::storage::GetModifiedResult;
use crate::{
    RepositoryConfig, Storage, StorageError,
    config::{CachingConfig, Ic3Config, RepoUpdateRetryConfig},
    format::{
        CHUNKS_FILE_PATH, CONFIG_FILE_PATH, ChunkId, ChunkOffset, IcechunkFormatError,
        IcechunkFormatErrorKind, MANIFESTS_FILE_PATH, ManifestId, OVERWRITTEN_FILES_PATH,
        Path, REPO_INFO_FILE_PATH, SNAPSHOTS_FILE_PATH, SnapshotId,
        TRANSACTION_LOGS_FILE_PATH,
        envelope::{compress_with_header, decompress_frame},
        format_constants::{
            self, FileHeader, FileTypeBin, SpecVersionBin, parse_file_header,
        },
        manifest::{Manifest, NativeChunkRef},
        repo_info::RepoInfo,
        repo_info_file,
        serializers::{
            deserialize_manifest, deserialize_snapshot, deserialize_transaction_log,
        },
        snapshot::{Snapshot, SnapshotInfo},
        transaction_log::TransactionLog,
        v3::{
            V3Error,
            ids::{SNAPSHOTS_DIR, WriterId, chunk_name, fanout_path},
            page::{
                ObjectKind, Page, PageId, SnapshotData, decode_object, decode_snapshot,
                encode_object, encode_snapshot,
            },
        },
        writer_features::{FeatureName, min_version, missing_features},
    },
    ic3::{
        V3ResultExt as _, invalid,
        pages::{Decoded, PageCache, PageDir, StoredPage},
        repo_d::{self, RepoDVersion},
        snapshot::SnapshotV3,
    },
    private,
    repository::{
        RepositoryError, RepositoryErrorKind, RepositoryResult, unsupported_in_ic3,
    },
    storage::{
        self, Attribution, AttributionLabels, ListInfo, PutCondition, RequestAttribution,
        StorageContext, StorageErrorKind, StorageWriterFeatures, VersionInfo,
        VersionedUpdateResult, WriteHint, listing,
    },
};

/// A cached chunk byte range: an Icechunk 2 chunk by id, or an Icechunk 3 native
/// chunk by writer and seq.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ChunkCacheKey {
    V2(ChunkId, Range<ChunkOffset>),
    Native(WriterId, u64, Range<ChunkOffset>),
}

/// Reads and writes Icechunk assets with caching and concurrency control.
#[derive(Debug, Serialize, Deserialize)]
#[serde(from = "AssetManagerSerializer")]
pub struct AssetManager {
    storage: Arc<dyn Storage + Send + Sync>,
    storage_settings: storage::Settings,
    spec_version: SpecVersionBin,
    num_snapshot_nodes: u64,
    num_chunk_refs: u64,
    num_transaction_changes: u64,
    num_bytes_attributes: u64,
    num_bytes_chunks: u64,
    compression_level: u8,

    max_concurrent_requests: u16,
    max_concurrent_decodes: u16,

    #[serde(default = "_default_true")]
    use_repo_info_cache: bool,

    #[serde(skip)]
    manifest_cache_size_warned: AtomicBool,
    #[serde(skip)]
    snapshot_cache_size_warned: AtomicBool,

    #[serde(skip)]
    snapshot_cache: Arc<Cache<SnapshotId, Arc<Snapshot>, FileWeighter>>,
    #[serde(skip)]
    manifest_cache: Arc<Cache<ManifestId, Arc<Manifest>, FileWeighter>>,
    #[serde(skip)]
    transactions_cache: Arc<Cache<SnapshotId, Arc<TransactionLog>, FileWeighter>>,
    #[serde(skip)]
    chunk_cache: Arc<Cache<ChunkCacheKey, Bytes, FileWeighter>>,

    #[serde(skip)]
    request_semaphore: Arc<Semaphore>,
    #[serde(skip)]
    decode_semaphore: Arc<Semaphore>,

    #[serde(skip)]
    repo_cache: RwLock<Option<(Arc<RepoInfo>, VersionInfo)>>,
    /// The repo info cache of spec version 3, with the raw bytes for backups.
    #[serde(skip)]
    repo_d_cache: RwLock<Option<RepoDVersion>>,

    #[serde(default)]
    attribution: Attribution,
    /// Rendered from `attribution` at construction.
    #[serde(skip)]
    attribution_labels: AttributionLabels,

    #[serde(default)]
    ic3_config: Ic3Config,
    #[serde(default = "default_num_bytes_metadata_pages")]
    num_bytes_metadata_pages: u64,
    #[serde(default = "default_num_bytes_decoded_metadata_pages")]
    num_bytes_decoded_metadata_pages: u64,
    /// Sized by `num_bytes_metadata_pages` and `num_bytes_decoded_metadata_pages`.
    #[serde(skip)]
    ic3_pages: PageCache,
}

fn default_num_bytes_metadata_pages() -> u64 {
    CachingConfig::default().num_bytes_metadata_pages()
}

fn default_num_bytes_decoded_metadata_pages() -> u64 {
    CachingConfig::default().num_bytes_decoded_metadata_pages()
}

const fn _default_true() -> bool {
    true
}

impl private::Sealed for AssetManager {}

#[derive(Debug, Deserialize)]
struct AssetManagerSerializer {
    storage: Arc<dyn Storage + Send + Sync>,
    storage_settings: storage::Settings,
    spec_version: SpecVersionBin,
    num_snapshot_nodes: u64,
    num_chunk_refs: u64,
    num_transaction_changes: u64,
    num_bytes_attributes: u64,
    num_bytes_chunks: u64,
    compression_level: u8,
    max_concurrent_requests: u16,
    #[serde(default = "crate::config::default_max_concurrent_decodes")]
    max_concurrent_decodes: u16,
    use_repo_info_cache: bool,
    #[serde(default)]
    attribution: Attribution,
    #[serde(default)]
    ic3_config: Ic3Config,
    #[serde(default = "default_num_bytes_metadata_pages")]
    num_bytes_metadata_pages: u64,
    #[serde(default = "default_num_bytes_decoded_metadata_pages")]
    num_bytes_decoded_metadata_pages: u64,
}

impl From<AssetManagerSerializer> for AssetManager {
    fn from(value: AssetManagerSerializer) -> Self {
        AssetManager::new(
            value.storage,
            value.storage_settings,
            value.spec_version,
            value.num_snapshot_nodes,
            value.num_chunk_refs,
            value.num_transaction_changes,
            value.num_bytes_attributes,
            value.num_bytes_chunks,
            value.compression_level,
            value.max_concurrent_requests,
            value.max_concurrent_decodes,
            value.use_repo_info_cache,
        )
        .with_attribution(value.attribution)
        .with_ic3_config(value.ic3_config)
        .with_metadata_page_cache(
            value.num_bytes_metadata_pages,
            value.num_bytes_decoded_metadata_pages,
        )
    }
}

impl AssetManager {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        storage: Arc<dyn Storage + Send + Sync>,
        storage_settings: storage::Settings,
        spec_version: SpecVersionBin,
        num_snapshot_nodes: u64,
        num_chunk_refs: u64,
        num_transaction_changes: u64,
        num_bytes_attributes: u64,
        num_bytes_chunks: u64,
        compression_level: u8,
        max_concurrent_requests: u16,
        max_concurrent_decodes: u16,
        use_repo_info_cache: bool,
    ) -> Self {
        Self {
            num_snapshot_nodes,
            num_chunk_refs,
            num_transaction_changes,
            num_bytes_attributes,
            num_bytes_chunks,
            num_bytes_metadata_pages: default_num_bytes_metadata_pages(),
            num_bytes_decoded_metadata_pages: default_num_bytes_decoded_metadata_pages(),
            compression_level,
            max_concurrent_requests,
            max_concurrent_decodes,
            storage,
            storage_settings,
            spec_version,
            snapshot_cache: Arc::new(Cache::with_weighter(
                1,
                num_snapshot_nodes,
                FileWeighter,
            )),
            manifest_cache: Arc::new(Cache::with_weighter(
                1,
                num_chunk_refs,
                FileWeighter,
            )),
            transactions_cache: Arc::new(Cache::with_weighter(
                0,
                num_transaction_changes,
                FileWeighter,
            )),
            chunk_cache: Arc::new(Cache::with_weighter(
                0,
                num_bytes_chunks,
                FileWeighter,
            )),
            snapshot_cache_size_warned: AtomicBool::new(false),
            manifest_cache_size_warned: AtomicBool::new(false),
            request_semaphore: Arc::new(Semaphore::new(max_concurrent_requests as usize)),
            decode_semaphore: Arc::new(Semaphore::new(max_concurrent_decodes as usize)),
            repo_cache: RwLock::new(None),
            repo_d_cache: RwLock::new(None),
            use_repo_info_cache,
            attribution: Attribution::default(),
            attribution_labels: AttributionLabels::default(),
            ic3_pages: PageCache::new(
                default_num_bytes_metadata_pages(),
                default_num_bytes_decoded_metadata_pages(),
            ),
            ic3_config: Ic3Config::default(),
        }
    }

    /// Seeds the spec version 3 repo-info cache with the version an open just read.
    pub(crate) fn with_repo_d_version(mut self, latest: RepoDVersion) -> Self {
        self.repo_d_cache = RwLock::new(Some(latest));
        self
    }

    /// Icechunk 3 writer and operation parameters.
    pub fn with_ic3_config(mut self, config: Ic3Config) -> Self {
        self.ic3_config = config;
        self
    }

    /// Replaces the spec version 3 page cache with an empty one of these sizes.
    pub fn with_metadata_page_cache(
        mut self,
        num_bytes_metadata_pages: u64,
        num_bytes_decoded_metadata_pages: u64,
    ) -> Self {
        self.num_bytes_metadata_pages = num_bytes_metadata_pages;
        self.num_bytes_decoded_metadata_pages = num_bytes_decoded_metadata_pages;
        self.ic3_pages =
            PageCache::new(num_bytes_metadata_pages, num_bytes_decoded_metadata_pages);
        self
    }

    pub fn ic3_config(&self) -> &Ic3Config {
        &self.ic3_config
    }

    pub fn with_attribution(mut self, attribution: Attribution) -> Self {
        self.attribution_labels = AttributionLabels::from(&attribution);
        self.attribution = attribution;
        self
    }

    pub fn attribution(&self) -> &Attribution {
        &self.attribution
    }

    pub fn attribution_labels(&self) -> &AttributionLabels {
        &self.attribution_labels
    }

    pub fn new_no_cache(
        storage: Arc<dyn Storage + Send + Sync>,
        storage_settings: storage::Settings,
        spec_version: SpecVersionBin,
        compression_level: u8,
        max_concurrent_requests: u16,
    ) -> Self {
        Self::new(
            storage,
            storage_settings,
            spec_version,
            0,
            0,
            0,
            0,
            0,
            compression_level,
            max_concurrent_requests,
            crate::config::default_max_concurrent_decodes(),
            false,
        )
        .with_metadata_page_cache(0, 0)
    }

    pub fn new_with_config(
        storage: Arc<dyn Storage + Send + Sync>,
        storage_settings: storage::Settings,
        spec_version: SpecVersionBin,
        config: &CachingConfig,
        compression_level: u8,
        max_concurrent_requests: u16,
        max_concurrent_decodes: u16,
    ) -> Self {
        Self::new(
            storage,
            storage_settings,
            spec_version,
            config.num_snapshot_nodes(),
            config.num_chunk_refs(),
            config.num_transaction_changes(),
            config.num_bytes_attributes(),
            config.num_bytes_chunks(),
            compression_level,
            max_concurrent_requests,
            max_concurrent_decodes,
            true,
        )
        .with_metadata_page_cache(
            config.num_bytes_metadata_pages(),
            config.num_bytes_decoded_metadata_pages(),
        )
    }

    pub fn clone_for_spec_version(&self, spec_version: SpecVersionBin) -> Self {
        Self::new(
            Arc::clone(&self.storage),
            self.storage_settings.clone(),
            spec_version,
            self.num_snapshot_nodes,
            self.num_chunk_refs,
            self.num_transaction_changes,
            self.num_bytes_attributes,
            self.num_bytes_chunks,
            self.compression_level,
            self.max_concurrent_requests,
            self.max_concurrent_decodes,
            true,
        )
        .with_attribution(self.attribution.clone())
        .with_ic3_config(self.ic3_config)
        .with_metadata_page_cache(
            self.num_bytes_metadata_pages,
            self.num_bytes_decoded_metadata_pages,
        )
    }

    pub fn spec_version(&self) -> SpecVersionBin {
        self.spec_version
    }

    pub fn remove_cached_snapshot(&self, snapshot_id: &SnapshotId) {
        self.snapshot_cache.remove(snapshot_id);
    }

    pub fn remove_cached_manifest(&self, manifest_id: &ManifestId) {
        self.manifest_cache.remove(manifest_id);
    }

    pub fn remove_cached_tx_log(&self, snapshot_id: &SnapshotId) {
        self.transactions_cache.remove(snapshot_id);
    }

    pub fn clear_chunk_cache(&self) {
        self.chunk_cache.clear();
    }

    pub fn clear_manifest_cache(&self) {
        self.manifest_cache.clear();
    }

    pub fn clear_snapshot_cache(&self) {
        self.snapshot_cache.clear();
    }

    #[instrument(skip_all)]
    pub async fn fetch_config(
        &self,
    ) -> RepositoryResult<Option<(RepositoryConfig, VersionInfo)>> {
        match self
            .storage
            .get_object_conditional(&self.storage_context(), CONFIG_FILE_PATH, None)
            .await
        {
            Ok(GetModifiedResult::Modified { mut data, new_version }) => {
                let mut bytes = Vec::with_capacity(1_024);
                data.read_to_end(&mut bytes).await.capture()?;
                let config = serde_yaml_ng::from_slice(bytes.as_slice()).capture()?;
                Ok(Some((config, new_version)))
            }
            Ok(GetModifiedResult::OnLatestVersion) => Err(icechunk_storage::other_error(
                "backend returned \"on latest version\" for a conditional get without a previous version",
            )
            .inject()),
            Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => Ok(None),
            Err(e) => Err(e.inject()),
        }
    }

    pub async fn try_update_config(
        &self,
        config: &RepositoryConfig,
        previous_version: &VersionInfo,
        backup_path: Option<&str>,
    ) -> RepositoryResult<Option<VersionInfo>> {
        let bytes = Bytes::from(serde_yaml_ng::to_string(config).capture()?);
        let content_type = Some("application/yaml");
        if let Some(backup_path) = backup_path {
            let backup_path = format!("{OVERWRITTEN_FILES_PATH}/{backup_path}");
            match self
                .storage
                .copy_object(
                    &self.storage_context(),
                    CONFIG_FILE_PATH,
                    backup_path.as_str(),
                    content_type,
                    previous_version,
                )
                .await
                .inject()?
            {
                VersionedUpdateResult::Updated { .. } => {}
                VersionedUpdateResult::NotOnLatestVersion => return Ok(None),
            }
        }
        // IC1 config versions use `for_creation()` as "doesn't exist yet".
        let condition = if previous_version.is_create() {
            PutCondition::Create
        } else {
            PutCondition::IfVersion(previous_version)
        };
        match self
            .storage
            .put_object_conditional(
                &self.storage_context(),
                CONFIG_FILE_PATH,
                bytes,
                content_type,
                Vec::new(),
                condition,
            )
            .await
            .inject()?
        {
            VersionedUpdateResult::Updated { new_version } => Ok(Some(new_version)),
            VersionedUpdateResult::NotOnLatestVersion => Ok(None),
        }
    }

    #[instrument(skip(self, manifest))]
    pub async fn write_manifest(
        &self,
        array: &str,
        manifest: Arc<Manifest>,
    ) -> RepositoryResult<u64> {
        let manifest_c = Arc::clone(&manifest);
        let res = write_new_manifest(
            manifest_c,
            self.spec_version(),
            self.compression_level,
            self.storage.as_ref(),
            &self.node_context(&self.storage_settings, array, None),
            &self.request_semaphore,
        )
        .await?;
        self.warn_if_manifest_cache_small(manifest.as_ref());
        self.manifest_cache.insert(manifest.id().clone(), manifest);
        Ok(res)
    }

    pub async fn fetch_manifest(
        &self,
        array: &str,
        manifest_id: &ManifestId,
        manifest_size: u64,
    ) -> RepositoryResult<Arc<Manifest>> {
        self.fetch_manifest_for(Some(array), manifest_id, manifest_size).await
    }

    /// For tooling that has a manifest id but no node: carries the labels but
    /// no array.
    pub async fn fetch_manifest_without_node(
        &self,
        manifest_id: &ManifestId,
    ) -> RepositoryResult<Arc<Manifest>> {
        self.fetch_manifest_for(None, manifest_id, 0).await
    }

    /// `array` labels the request.
    async fn fetch_manifest_for(
        &self,
        array: Option<&str>,
        manifest_id: &ManifestId,
        manifest_size: u64,
    ) -> RepositoryResult<Arc<Manifest>> {
        let manifest = get_or_fill(&self.manifest_cache, manifest_id, || {
            let fill = self.fill_context();
            let (id, array) = (manifest_id.clone(), array.map(str::to_string));
            async move || {
                let ctx = fill.storage_context(array.as_deref(), None);
                let (manifest, _header) = fetch_manifest(
                    &id,
                    manifest_size,
                    fill.storage.as_ref(),
                    &ctx,
                    &fill.request_semaphore,
                    &fill.decode_semaphore,
                )
                .await?;
                Ok(manifest)
            }
        })
        .await
        .capture()??;
        self.warn_if_manifest_cache_small(manifest.as_ref());
        Ok(manifest)
    }

    fn warn_if_manifest_cache_small(&self, manifest: &Manifest) {
        let manifest_weight = manifest.len();
        let capacity = self.num_chunk_refs;
        // TODO: we may need a config to silence this warning
        if manifest_weight as u64 > capacity / 2
            && !self.manifest_cache_size_warned.load(Ordering::Relaxed)
        {
            warn!(
                "A manifest with {manifest_weight} chunk references is being loaded into the cache that can only keep {capacity} references. Consider increasing the size of the manifest cache using the num_chunk_refs field in CachingConfig"
            );
            self.manifest_cache_size_warned.store(true, Ordering::Relaxed);
        }
    }

    fn warn_if_snapshot_cache_small(&self, snap: &Snapshot) {
        let snap_weight = snap.len();
        let capacity = self.num_snapshot_nodes;
        // TODO: we may need a config to silence this warning
        if snap_weight as u64 > capacity / 5
            && !self.snapshot_cache_size_warned.load(Ordering::Relaxed)
        {
            warn!(
                "A snapshot with {snap_weight} nodes is being loaded into the cache that can only keep {capacity} nodes. Consider increasing the size of the snapshot cache using the num_snapshot_nodes field in CachingConfig"
            );
            self.snapshot_cache_size_warned.store(true, Ordering::Relaxed);
        }
    }

    pub async fn fetch_manifest_unknown_size(
        &self,
        array: &str,
        manifest_id: &ManifestId,
    ) -> RepositoryResult<Arc<Manifest>> {
        self.fetch_manifest(array, manifest_id, 0).await
    }

    /// Compressed manifest bytes straight from storage: no cache, no
    /// request or decode semaphore. For bulk traversals that own their
    /// own concurrency limits.
    #[instrument(skip(self))]
    pub async fn fetch_manifest_bytes(
        &self,
        manifest_id: &ManifestId,
        size_bytes: u64,
    ) -> RepositoryResult<Vec<u8>> {
        debug!(%manifest_id, size_bytes, "Downloading manifest");
        let path = format!("{MANIFESTS_FILE_PATH}/{manifest_id}");
        let range = 0..size_bytes;
        let range = if size_bytes > 0 { Some(&range) } else { None };
        let read = self
            .storage
            .get_object(&self.storage_context(), path.as_str(), range)
            .await
            .inject()?;
        read_all(read, size_bytes).await
    }

    pub fn max_concurrent_decodes(&self) -> u16 {
        self.max_concurrent_decodes
    }

    #[instrument(skip(self, snapshot))]
    pub async fn write_snapshot(
        &self,
        snapshot: Arc<Snapshot>,
        hint: WriteHint,
    ) -> RepositoryResult<()> {
        self.put_snapshot(snapshot, PutMode::Overwrite(hint)).await?;
        Ok(())
    }

    /// Writes `snapshot` only if no snapshot file has its id, and returns the
    /// snapshot stored under that id: `snapshot`, or the existing one read
    /// back.
    #[instrument(skip(self, snapshot))]
    pub async fn create_snapshot(
        &self,
        snapshot: Arc<Snapshot>,
    ) -> RepositoryResult<Arc<Snapshot>> {
        let id = snapshot.id();
        match self.put_snapshot(Arc::clone(&snapshot), PutMode::Create).await? {
            PutOutcome::Written => Ok(snapshot),
            PutOutcome::Exists => self.fetch_snapshot(&id).await,
        }
    }

    async fn put_snapshot(
        &self,
        snapshot: Arc<Snapshot>,
        mode: PutMode,
    ) -> RepositoryResult<PutOutcome> {
        let outcome = write_new_snapshot(
            Arc::clone(&snapshot),
            self.spec_version(),
            self.compression_level,
            self.storage.as_ref(),
            &self.storage_context(),
            &self.request_semaphore,
            mode,
        )
        .await?;
        if outcome == PutOutcome::Written {
            let snapshot_id = snapshot.id().clone();
            self.warn_if_snapshot_cache_small(snapshot.as_ref());
            // This line is critical for expiration:
            // When we edit snapshots in place, we need the cache to return the new version
            self.snapshot_cache.insert(snapshot_id, snapshot);
        }
        Ok(outcome)
    }

    pub async fn fetch_snapshot(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<Arc<Snapshot>> {
        let snapshot = get_or_fill(&self.snapshot_cache, snapshot_id, || {
            let fill = self.fill_context();
            let id = snapshot_id.clone();
            async move || {
                let (snapshot, _header) = fetch_snapshot(
                    &id,
                    fill.storage.as_ref(),
                    &fill.storage_context(None, None),
                    &fill.request_semaphore,
                    &fill.decode_semaphore,
                )
                .await?;
                Ok(snapshot)
            }
        })
        .await
        .capture()??;
        self.warn_if_snapshot_cache_small(snapshot.as_ref());
        Ok(snapshot)
    }

    #[instrument(skip(self, log))]
    pub async fn write_transaction_log(
        &self,
        transaction_id: SnapshotId,
        log: Arc<TransactionLog>,
        hint: WriteHint,
    ) -> RepositoryResult<()> {
        self.put_transaction_log(transaction_id, log, PutMode::Overwrite(hint)).await?;
        Ok(())
    }

    /// Writes `log` only if no transaction log file has this id; an existing
    /// one is kept.
    #[instrument(skip(self, log))]
    pub async fn create_transaction_log(
        &self,
        transaction_id: SnapshotId,
        log: Arc<TransactionLog>,
    ) -> RepositoryResult<()> {
        self.put_transaction_log(transaction_id, log, PutMode::Create).await?;
        Ok(())
    }

    async fn put_transaction_log(
        &self,
        transaction_id: SnapshotId,
        log: Arc<TransactionLog>,
        mode: PutMode,
    ) -> RepositoryResult<PutOutcome> {
        let outcome = write_new_tx_log(
            transaction_id.clone(),
            Arc::clone(&log),
            self.spec_version(),
            self.compression_level,
            self.storage.as_ref(),
            &self.storage_context(),
            &self.request_semaphore,
            mode,
        )
        .await?;
        if outcome == PutOutcome::Written {
            self.transactions_cache.insert(transaction_id, log);
        }
        Ok(outcome)
    }

    pub async fn fetch_transaction_log(
        &self,
        transaction_id: &SnapshotId,
    ) -> RepositoryResult<Arc<TransactionLog>> {
        get_or_fill(&self.transactions_cache, transaction_id, || {
            let fill = self.fill_context();
            let id = transaction_id.clone();
            async move || {
                let (transaction, _header) = fetch_transaction_log(
                    &id,
                    fill.storage.as_ref(),
                    &fill.storage_context(None, None),
                    &fill.request_semaphore,
                    &fill.decode_semaphore,
                )
                .await?;
                Ok(transaction)
            }
        })
        .await
        .capture()?
    }

    #[instrument(skip(self))]
    pub async fn fetch_repo_info(
        &self,
    ) -> RepositoryResult<(Arc<RepoInfo>, VersionInfo)> {
        self.fail_unless_spec_at_least(SpecVersionBin::V2)?;
        if self.spec_version >= SpecVersionBin::V3 {
            let (latest, _) = self.fetch_repo_d_latest().await?;
            return Ok((latest.info, repo_d::version_info(latest.n)));
        }

        let repo_cache = if self.use_repo_info_cache {
            // Cloning here so lock is immediately released
            self.repo_cache
                .read()
                .map_err(|_| RepositoryErrorKind::PoisonLock)
                .capture()?
                .clone()
        } else {
            None
        };

        trace!(
            "Fetching repo info {} cache",
            if repo_cache.is_some() { "with" } else { "without" }
        );

        match fetch_repo_info_from_path(
            self.storage.as_ref(),
            &self.storage_context(),
            REPO_INFO_FILE_PATH,
            repo_cache.as_ref().map(|(_, info)| info),
            &self.decode_semaphore,
        )
        .await
        {
            Ok(Some((repo_info, version_info, _header))) => {
                if self.use_repo_info_cache {
                    trace!(
                        "Repo info cache wasn't latest, updating from {} to {}",
                        repo_cache
                            .map(|(_, old)| old.to_string())
                            .unwrap_or_else(|| "none".to_string()),
                        version_info
                    );
                    let mut repo_cache = self
                        .repo_cache
                        .write()
                        .map_err(|_| RepositoryErrorKind::PoisonLock)
                        .capture()?;
                    *repo_cache = Some((Arc::clone(&repo_info), version_info.clone()));
                }

                return Ok((repo_info, version_info));
            }
            Ok(None) => {
                if self.use_repo_info_cache {
                    trace!("Reusing cached repo info object since it's latest version");
                    #[expect(clippy::expect_used)]
                    return Ok(repo_cache.expect(
                        "Logic bug in fetch_repo_info, repo_cache should exist here",
                    ));
                } else {
                    // It is very surprising to get to this branch:
                    // - repo info cache is not being used
                    // - but when conditionally retrieving the repo info
                    //   without a version, which should fetch and return
                    //   the repo info, we got back a result saying it
                    //   didn't change!
                    // This is very much panic or unreachable territory...
                    unreachable!()
                }
            }
            Err(e) => return Err(e),
        }
    }

    pub fn fail_unless_spec_at_least(
        &self,
        minimum_spec_version: SpecVersionBin,
    ) -> RepositoryResult<()> {
        if self.spec_version() < minimum_spec_version {
            Err(RepositoryError::capture(RepositoryErrorKind::BadRepoVersion {
                minimum_spec_version,
            }))
        } else {
            Ok(())
        }
    }

    #[instrument(skip(self))]
    pub async fn fetch_repo_info_backup(
        &self,
        file_name: &str,
    ) -> RepositoryResult<(Arc<RepoInfo>, VersionInfo)> {
        fetch_repo_info_backup(
            self.storage.as_ref(),
            &self.storage_context(),
            file_name,
            &self.decode_semaphore,
        )
        .await
    }

    /// Read-only inspection: fetch just the [`FileHeader`] of the metadata file at
    /// `path` with a cheap range GET of the first few bytes.
    ///
    /// This is a pure inspection primitive: it reports whatever file type it finds
    /// in the header and does **not** assert that the type matches the path. The
    /// per-type wrappers ([`Self::fetch_snapshot_header`] etc.) only build the path.
    #[instrument(skip(self))]
    pub async fn fetch_header(&self, path: &str) -> RepositoryResult<FileHeader> {
        let len = format_constants::ICECHUNK_FILE_HEADER_LEN;
        let range = 0u64..(len as u64);
        let _permit = self.request_semaphore.acquire().await.capture()?;
        let read = self
            .storage
            .get_object(&self.storage_context(), path, Some(&range))
            .await
            .inject()?;
        let bytes = async_reader_to_bytes(read, len).await.capture()?;
        parse_file_header(&bytes).inject()
    }

    pub async fn fetch_repo_info_header(&self) -> RepositoryResult<FileHeader> {
        self.fetch_header(REPO_INFO_FILE_PATH).await
    }

    pub async fn fetch_repo_info_backup_header(
        &self,
        file_name: &str,
    ) -> RepositoryResult<FileHeader> {
        self.fetch_header(&format!("{OVERWRITTEN_FILES_PATH}/{file_name}")).await
    }

    pub async fn fetch_snapshot_header(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<FileHeader> {
        self.fetch_header(&format!("{SNAPSHOTS_FILE_PATH}/{snapshot_id}")).await
    }

    pub async fn fetch_manifest_header(
        &self,
        manifest_id: &ManifestId,
    ) -> RepositoryResult<FileHeader> {
        self.fetch_header(&format!("{MANIFESTS_FILE_PATH}/{manifest_id}")).await
    }

    pub async fn fetch_transaction_log_header(
        &self,
        transaction_id: &SnapshotId,
    ) -> RepositoryResult<FileHeader> {
        self.fetch_header(&format!("{TRANSACTION_LOGS_FILE_PATH}/{transaction_id}")).await
    }

    /// Fetch a snapshot together with its [`FileHeader`].
    ///
    /// Notice that unlike [`Self::fetch_snapshot`], this bypasses the value cache
    /// and always performs a fresh download+decode.
    pub async fn fetch_snapshot_with_header(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<(Arc<Snapshot>, FileHeader)> {
        // TODO: widen the cache to store the FileHeader so we can serve from cache
        fetch_snapshot(
            snapshot_id,
            self.storage.as_ref(),
            &self.storage_context(),
            &self.request_semaphore,
            &self.decode_semaphore,
        )
        .await
    }

    /// Fetch a manifest together with its [`FileHeader`].
    ///
    /// Notice that unlike [`Self::fetch_manifest`], this bypasses the value cache
    /// and always performs a fresh download+decode.
    pub async fn fetch_manifest_with_header(
        &self,
        manifest_id: &ManifestId,
        manifest_size: u64,
    ) -> RepositoryResult<(Arc<Manifest>, FileHeader)> {
        // TODO: widen the cache to store the FileHeader so we can serve from cache
        fetch_manifest(
            manifest_id,
            manifest_size,
            self.storage.as_ref(),
            &self.storage_context(),
            &self.request_semaphore,
            &self.decode_semaphore,
        )
        .await
    }

    /// Fetch a transaction log together with its [`FileHeader`].
    ///
    /// Notice that unlike [`Self::fetch_transaction_log`], this bypasses the value
    /// cache and always performs a fresh download+decode.
    pub async fn fetch_transaction_log_with_header(
        &self,
        transaction_id: &SnapshotId,
    ) -> RepositoryResult<(Arc<TransactionLog>, FileHeader)> {
        // TODO: widen the cache to store the FileHeader so we can serve from cache
        fetch_transaction_log(
            transaction_id,
            self.storage.as_ref(),
            &self.storage_context(),
            &self.request_semaphore,
            &self.decode_semaphore,
        )
        .await
    }

    /// Fetch the repo info together with its [`FileHeader`].
    ///
    /// Notice that unlike [`Self::fetch_repo_info`], this bypasses the repo info
    /// cache and always performs a fresh download+decode.
    pub async fn fetch_repo_info_with_header(
        &self,
    ) -> RepositoryResult<(Arc<RepoInfo>, VersionInfo, FileHeader)> {
        self.fail_unless_spec_at_least(SpecVersionBin::V2)?;
        // TODO: widen the cache to store the FileHeader so we can serve from cache
        let fetched = fetch_repo_info_from_path(
            self.storage.as_ref(),
            &self.storage_context(),
            REPO_INFO_FILE_PATH,
            None,
            &self.decode_semaphore,
        )
        .await?;
        // unreachable: we get either the object or a not-found error above.
        #[expect(clippy::expect_used)]
        Ok(fetched
            .expect("repo info must be present when fetched with no previous version"))
    }

    /// Fetch a repo info backup together with its [`FileHeader`].
    ///
    /// Like [`Self::fetch_repo_info_backup`], this is uncached and always performs
    /// a fresh download+decode.
    pub async fn fetch_repo_info_backup_with_header(
        &self,
        file_name: &str,
    ) -> RepositoryResult<(Arc<RepoInfo>, VersionInfo, FileHeader)> {
        let fetched = fetch_repo_info_from_path(
            self.storage.as_ref(),
            &self.storage_context(),
            format!("{OVERWRITTEN_FILES_PATH}/{file_name}").as_str(),
            None,
            &self.decode_semaphore,
        )
        .await?;
        // unreachable: we get either the object or a not-found error above.
        #[expect(clippy::expect_used)]
        Ok(fetched
            .expect("repo info must be present when fetched with no previous version"))
    }

    pub async fn write_repo_info(
        &self,
        info: Arc<RepoInfo>,
        condition: PutCondition<'_>,
        backup_path: Option<&str>,
    ) -> RepositoryResult<VersionInfo> {
        if self.spec_version >= SpecVersionBin::V3 {
            return match condition {
                PutCondition::Create => self.create_repo_d(info).await,
                // FIXME(ic3): no caller writes a V3 repo info by version yet
                PutCondition::IfVersion(_) => {
                    unsupported_in_ic3("writing repo info by version")
                }
            };
        }
        let new_version = write_repo_info(
            Arc::clone(&info),
            self.spec_version(),
            condition,
            self.compression_level,
            backup_path,
            self.storage.as_ref(),
            &self.storage_context(),
            None,
        )
        .await?;

        if self.use_repo_info_cache {
            {
                *self
                    .repo_cache
                    .write()
                    .map_err(|_| RepositoryErrorKind::PoisonLock)
                    .capture()? = Some((info, new_version.clone()));
            }
        }

        Ok(new_version)
    }

    /// The checks before a modification, against the repo info it replaces:
    /// the storage implements every listed writer feature, every feature the
    /// storage requires is listed, the shape is well formed and, unless the
    /// modification only changes the status, the status is `Online`.
    /// `error_prefix` starts the error message when the status isn't `Online`.
    pub async fn ensure_modifiable(
        &self,
        repo_info: &RepoInfo,
        modification: Modification,
        error_prefix: Option<&str>,
    ) -> RepositoryResult<()> {
        let features = self.storage.writer_features().await.inject()?;
        check_modifiable(repo_info, &features, modification, error_prefix)
    }

    #[instrument(skip(self, info))]
    pub async fn create_repo_info(
        &self,
        info: Arc<RepoInfo>,
    ) -> RepositoryResult<VersionInfo> {
        self.write_repo_info(info, PutCondition::Create, None).await
    }

    #[instrument(skip(self, retries, update))]
    pub async fn update_repo_info(
        &self,
        retries: &RepoUpdateRetryConfig,
        update: impl FnMut(
            Arc<RepoInfo>,
            &str,
            VersionInfo,
        ) -> RepositoryResult<Arc<RepoInfo>>,
    ) -> RepositoryResult<VersionInfo> {
        self.update_repo_info_internal(retries, update, Modification::Any).await
    }

    /// For changes of the status alone: skips the check that the status is
    /// `Online`. The writer-feature and shape checks still apply.
    ///
    /// # Safety
    ///
    /// `update` must change only the status.
    #[expect(unsafe_code)]
    #[instrument(skip(self, retries, update))]
    pub async unsafe fn update_repo_info_unchecked(
        &self,
        retries: &RepoUpdateRetryConfig,
        update: impl FnMut(
            Arc<RepoInfo>,
            &str,
            VersionInfo,
        ) -> RepositoryResult<Arc<RepoInfo>>,
    ) -> RepositoryResult<VersionInfo> {
        self.update_repo_info_internal(retries, update, Modification::StatusOnly).await
    }

    #[instrument(skip(self, retries, update))]
    async fn update_repo_info_internal(
        &self,
        retries: &RepoUpdateRetryConfig,
        mut update: impl FnMut(
            Arc<RepoInfo>,
            &str,
            VersionInfo,
        ) -> RepositoryResult<Arc<RepoInfo>>,
        modification: Modification,
    ) -> RepositoryResult<VersionInfo> {
        let storage_features = self.storage.writer_features().await.inject()?;
        let retry_settings = retries.retries();
        let max_attempts = retry_settings.max_tries().get() as usize;
        let max_retries = max_attempts - 1;

        // The first few retries are immediate (no delay) since brief contention
        // typically resolves within one or two attempts. After that, we switch to
        // exponential backoff with jitter.
        let immediate_retries = max_retries.min(5);
        let const_backoff = ConstantBuilder::new()
            .with_delay(Duration::ZERO)
            .with_max_times(immediate_retries)
            .build();
        let exp_backoff = ExponentialBuilder::new()
            .with_min_delay(Duration::from_millis(
                retry_settings.initial_backoff_ms() as u64
            ))
            .with_max_delay(Duration::from_millis(retry_settings.max_backoff_ms() as u64))
            .with_max_times(max_retries - immediate_retries)
            .with_jitter()
            .build();
        let mut backoff = const_backoff.chain(exp_backoff);

        let mut attempts: u64 = 1;
        loop {
            if self.spec_version >= SpecVersionBin::V3 {
                trace!(attempts, "Attempting to write the next repo.d version");
                if let Some(new_version) = self
                    .try_repo_d_update(&storage_features, modification, &mut update)
                    .await?
                {
                    debug!(attempts, "Repo info object updated successfully");
                    return Ok(new_version);
                }
                let delay = backoff
                    .next()
                    .ok_or(RepositoryErrorKind::RepoUpdateAttemptsLimit(
                        max_attempts as u64,
                    ))
                    .capture()?;
                debug!(attempts, ?delay, "Repo info updated concurrently, retrying...");
                crate::rt::sleep(delay).await;
                attempts += 1;
                continue;
            }
            let (repo_info, repo_version) = self.fetch_repo_info().await?;
            check_modifiable(&repo_info, &storage_features, modification, None)?;
            let backup_path = self.backup_path_for_repo_info();
            let new_repo = update(repo_info, backup_path.as_str(), repo_version.clone())?;
            trace!(attempts, "Attempting to update repo object");
            match write_repo_info(
                Arc::clone(&new_repo),
                self.spec_version(),
                PutCondition::IfVersion(&repo_version),
                self.compression_level,
                Some(backup_path.as_str()),
                self.storage.as_ref(),
                &self.storage_context(),
                None,
            )
            .await
            {
                Ok(new_version) => {
                    debug!(attempts, "Repo info object updated successfully");
                    if self.use_repo_info_cache {
                        *self
                            .repo_cache
                            .write()
                            .map_err(|_| RepositoryErrorKind::PoisonLock)
                            .capture()? = Some((new_repo, new_version.clone()));
                    }
                    return Ok(new_version);
                }
                Err(RepositoryError {
                    kind: RepositoryErrorKind::RepoInfoUpdated,
                    ..
                }) => {
                    // A conflict means our cached version is stale; with backends
                    // whose listing lags (FilesystemStorage answers
                    // `OnLatestVersion` for an older version), keeping it could loop.
                    if self.use_repo_info_cache {
                        *self
                            .repo_cache
                            .write()
                            .map_err(|_| RepositoryErrorKind::PoisonLock)
                            .capture()? = None;
                    }
                    let delay = backoff
                        .next()
                        .ok_or(RepositoryErrorKind::RepoUpdateAttemptsLimit(
                            max_attempts as u64,
                        ))
                        .capture()?;
                    debug!(
                        attempts,
                        ?delay,
                        "Repo info updated concurrently, retrying..."
                    );
                    crate::rt::sleep(delay).await;
                    attempts += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn cached_repo_d(&self) -> RepositoryResult<Option<RepoDVersion>> {
        if !self.use_repo_info_cache {
            return Ok(None);
        }
        Ok(self
            .repo_d_cache
            .read()
            .map_err(|_| RepositoryErrorKind::PoisonLock)
            .capture()?
            .clone())
    }

    fn set_repo_d_cache(&self, version: Option<RepoDVersion>) -> RepositoryResult<()> {
        if self.use_repo_info_cache {
            *self
                .repo_d_cache
                .write()
                .map_err(|_| RepositoryErrorKind::PoisonLock)
                .capture()? = version;
        }
        Ok(())
    }

    /// The spec version 3 repo info this manager read or wrote last, without a
    /// request; `None` below spec version 3 or before the first read.
    pub(crate) fn last_seen_repo_d_info(
        &self,
    ) -> RepositoryResult<Option<Arc<RepoInfo>>> {
        Ok(self.cached_repo_d()?.map(|latest| latest.info))
    }

    /// The latest `repo.d/` version and the listing it came from.
    pub(crate) async fn fetch_repo_d_latest(
        &self,
    ) -> RepositoryResult<(RepoDVersion, Vec<u64>)> {
        let cached = self.cached_repo_d()?;
        let (latest, listed) = repo_d::fetch_latest_listed(
            self.storage.as_ref(),
            &self.storage_context(),
            &self.decode_semaphore,
            cached.as_ref(),
        )
        .await?;
        self.set_repo_d_cache(Some(latest.clone()))?;
        Ok((latest, listed))
    }

    /// The first `repo.d/` version, numbered with the creation time in
    /// milliseconds; fails if `repo.d/` holds a version.
    async fn create_repo_d(&self, info: Arc<RepoInfo>) -> RepositoryResult<VersionInfo> {
        let (buffer, _) = prepare_repo_info(
            Arc::clone(&info),
            self.spec_version,
            self.compression_level,
            self.storage.as_ref(),
        )
        .await?;
        let n = u64::try_from(Utc::now().timestamp_millis())
            .map_err(|_| invalid("the clock is before 1970"))?;
        let raw = Bytes::from(buffer);
        repo_d::create_first(
            self.storage.as_ref(),
            &self.storage_context(),
            n,
            raw.clone(),
            &self.decode_semaphore,
        )
        .await?;
        self.set_repo_d_cache(Some(RepoDVersion { n, info, raw }))?;
        Ok(repo_d::version_info(n))
    }

    /// Writes `info` as the version after `base`, backing `base` up to
    /// `overwritten/<backup_path>` first.
    async fn write_repo_d_after(
        &self,
        base: &RepoDVersion,
        info: Arc<RepoInfo>,
        backup_path: &str,
    ) -> RepositoryResult<VersionInfo> {
        let (buffer, _) = prepare_repo_info(
            Arc::clone(&info),
            self.spec_version,
            self.compression_level,
            self.storage.as_ref(),
        )
        .await?;
        let n = base
            .n
            .checked_add(1)
            .ok_or_else(|| invalid("repo.d/ version numbers are exhausted"))?;
        let raw = Bytes::from(buffer);
        repo_d::write_version(
            self.storage.as_ref(),
            &self.storage_context(),
            n,
            raw.clone(),
            Some((backup_path, base.raw.clone())),
            &self.decode_semaphore,
        )
        .await?;
        self.set_repo_d_cache(Some(RepoDVersion { n, info, raw }))?;
        Ok(repo_d::version_info(n))
    }

    /// Deletes the listed `repo.d/` versions below `below` in the background: the
    /// change doesn't wait for its tidy-up, which is best effort.
    fn spawn_tidy(&self, below: u64, listed: Vec<u64>) {
        if !listed.iter().any(|n| *n < below) {
            return;
        }
        let storage = Arc::clone(&self.storage);
        let settings = self.storage_settings.clone();
        let labels = self.attribution_labels.clone();
        crate::rt::spawn(
            async move {
                let ctx = StorageContext::without_node(&settings, &labels);
                repo_d::tidy(storage.as_ref(), &ctx, below, &listed).await;
            }
            .in_current_span(),
        );
    }

    /// One attempt of the update loop on `repo.d/`: `None` if another change
    /// wrote the next version first.
    async fn try_repo_d_update(
        &self,
        storage_features: &StorageWriterFeatures,
        modification: Modification,
        update: &mut impl FnMut(
            Arc<RepoInfo>,
            &str,
            VersionInfo,
        ) -> RepositoryResult<Arc<RepoInfo>>,
    ) -> RepositoryResult<Option<VersionInfo>> {
        let (base, listed) = self.fetch_repo_d_latest().await?;
        check_modifiable(&base.info, storage_features, modification, None)?;
        let backup_path = self.backup_path_for_repo_info();
        let new_repo = update(
            Arc::clone(&base.info),
            backup_path.as_str(),
            repo_d::version_info(base.n),
        )?;
        match self.write_repo_d_after(&base, new_repo, backup_path.as_str()).await {
            Ok(new_version) => {
                self.spawn_tidy(base.n + 1, listed);
                Ok(Some(new_version))
            }
            Err(RepositoryError {
                kind: RepositoryErrorKind::RepoInfoUpdated, ..
            }) => {
                self.set_repo_d_cache(None)?;
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    #[instrument(skip(self, bytes))]
    pub async fn write_chunk(
        &self,
        array: &str,
        chunk: &[u32],
        chunk_id: ChunkId,
        bytes: Bytes,
    ) -> RepositoryResult<()> {
        trace!(%chunk_id, size_bytes=bytes.len(), "Writing chunk");
        if !self.storage.can_write().await.inject()? {
            return Err(RepositoryErrorKind::ReadonlyStorage(
                "Cannot write chunk".to_string(),
            ))
            .capture();
        }

        let path = format!("{CHUNKS_FILE_PATH}/{chunk_id}");
        let _permit = self.request_semaphore.acquire().await.capture()?;
        let settings = storage::Settings {
            storage_class: self.storage_settings.chunks_storage_class().cloned(),
            ..self.storage_settings.clone()
        };
        let ctx = self.node_context(&settings, array, Some(chunk));
        // we don't pre-populate the chunk cache, there are too many of them for this to be useful
        self.storage
            .put_object(
                &ctx,
                path.as_str(),
                bytes,
                None,
                Default::default(),
                WriteHint::NewObject,
            )
            .await
            .inject()?;
        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn fetch_chunk(
        &self,
        array: &str,
        chunk: &[u32],
        chunk_id: &ChunkId,
        range: &Range<ChunkOffset>,
    ) -> RepositoryResult<Bytes> {
        let key = ChunkCacheKey::V2(chunk_id.clone(), range.clone());
        trace!(%chunk_id, ?range, "Fetching chunk");
        let path = format!("{CHUNKS_FILE_PATH}/{chunk_id}");
        self.fetch_chunk_by_key(key, &path, array, chunk, range).await
    }

    /// Writes a native chunk at its computed key `chunks/{xx}/{yy}/{chunk_name}`.
    #[instrument(skip(self, bytes))]
    pub async fn write_native_chunk(
        &self,
        writer: &WriterId,
        seq: u64,
        array: &str,
        chunk: &[u32],
        bytes: Bytes,
    ) -> RepositoryResult<()> {
        trace!(seq, size_bytes = bytes.len(), "Writing native chunk");
        if !self.storage.can_write().await.inject()? {
            return Err(RepositoryErrorKind::ReadonlyStorage(
                "Cannot write chunk".to_string(),
            ))
            .capture();
        }
        let path = fanout_path(CHUNKS_FILE_PATH, &chunk_name(writer, seq));
        let _permit = self.request_semaphore.acquire().await.capture()?;
        let settings = storage::Settings {
            storage_class: self.storage_settings.chunks_storage_class().cloned(),
            ..self.storage_settings.clone()
        };
        let ctx = self.node_context(&settings, array, Some(chunk));
        self.storage
            .put_object(
                &ctx,
                path.as_str(),
                bytes,
                None,
                Default::default(),
                WriteHint::NewObject,
            )
            .await
            .inject()?;
        Ok(())
    }

    /// `range` is absolute in the chunk object, as for [`Self::fetch_chunk`].
    #[instrument(skip(self))]
    pub async fn fetch_native_chunk(
        &self,
        r: &NativeChunkRef,
        range: &Range<ChunkOffset>,
        array: &str,
        chunk: &[u32],
    ) -> RepositoryResult<Bytes> {
        let key = ChunkCacheKey::Native(r.writer, r.seq, range.clone());
        let path = fanout_path(CHUNKS_FILE_PATH, &chunk_name(&r.writer, r.seq));
        self.fetch_chunk_by_key(key, &path, array, chunk, range).await
    }

    async fn fetch_chunk_by_key(
        &self,
        key: ChunkCacheKey,
        path: &str,
        array: &str,
        chunk: &[u32],
        range: &Range<ChunkOffset>,
    ) -> RepositoryResult<Bytes> {
        get_or_fill(&self.chunk_cache, &key, || {
            let fill = self.fill_context();
            let (path, array) = (path.to_string(), array.to_string());
            let (chunk, range) = (chunk.to_vec(), range.clone());
            async move || {
                trace!(path, ?range, "Downloading chunk");
                let retries = fill.settings.retries();
                let retry = (|| async {
                    let permit = fill.request_semaphore.acquire().await.capture()?;
                    let ctx = fill.storage_context(Some(&array), Some(&chunk));
                    let read = fill
                        .storage
                        .get_object(&ctx, &path, Some(&range))
                        .await
                        .inject()?;
                    let bytes_result =
                        async_reader_to_bytes(read, (range.end - range.start) as usize)
                            .await
                            .capture();
                    drop(permit);
                    bytes_result
                })
                .retry(
                    ExponentialBuilder::new()
                        .with_max_times(retries.max_tries().get().into())
                        .with_min_delay(Duration::from_millis(
                            retries.initial_backoff_ms().into(),
                        ))
                        .with_max_delay(Duration::from_millis(
                            retries.max_backoff_ms().into(),
                        )),
                );
                // the fill runs in its own task, so its sleeps must be `Send` where tasks are
                let retry = retry.sleep(crate::rt::sleep);
                retry
                    .when(|e| RETRYABLE_ERROR.is_match(&format!("{e:?}")))
                    .notify(|err, duration| {
                        debug!(
                            ?err,
                            "retrying on streaming/connection error after {duration:?}"
                        );
                    })
                    .await
            }
        })
        .await
        .capture()?
    }

    #[instrument(skip(self))]
    pub async fn get_snapshot_last_modified(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<DateTime<Utc>> {
        debug!(%snapshot_id, "Getting snapshot timestamp");
        let path = format!("{SNAPSHOTS_FILE_PATH}/{snapshot_id}");
        let _permit = self.request_semaphore.acquire().await.capture()?;
        self.storage
            .get_object_last_modified(&self.storage_context(), path.as_str())
            .await
            .inject()
    }

    #[instrument(skip(self))]
    pub async fn fetch_snapshot_info(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<SnapshotInfo> {
        let snapshot = self.fetch_snapshot(snapshot_id).await?;
        let info = SnapshotInfo::from_snapshot_file(snapshot.as_ref()).inject()?;
        Ok(info)
    }

    #[instrument(skip(self))]
    pub async fn list_chunks(
        &self,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<ListInfo<ChunkId>>>> {
        self.list_chunks_with_concurrency(listing::default_list_concurrency()).await
    }

    #[instrument(skip(self))]
    pub async fn list_chunks_with_concurrency(
        &self,
        concurrency: NonZeroU16,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<ListInfo<ChunkId>>>> {
        self.list_object_ids(CHUNKS_FILE_PATH, concurrency).await
    }

    #[instrument(skip(self))]
    pub async fn list_manifests(
        &self,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<ListInfo<ManifestId>>>> {
        self.list_manifests_with_concurrency(listing::default_list_concurrency()).await
    }

    #[instrument(skip(self))]
    pub async fn list_manifests_with_concurrency(
        &self,
        concurrency: NonZeroU16,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<ListInfo<ManifestId>>>> {
        self.list_object_ids(MANIFESTS_FILE_PATH, concurrency).await
    }

    #[instrument(skip(self))]
    pub async fn list_snapshots(
        &self,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<ListInfo<SnapshotId>>>> {
        self.list_snapshots_with_concurrency(listing::default_list_concurrency()).await
    }

    #[instrument(skip(self))]
    pub async fn list_snapshots_with_concurrency(
        &self,
        concurrency: NonZeroU16,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<ListInfo<SnapshotId>>>> {
        self.list_object_ids(SNAPSHOTS_FILE_PATH, concurrency).await
    }

    #[instrument(skip(self))]
    pub async fn list_transaction_logs(
        &self,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<ListInfo<SnapshotId>>>> {
        self.list_transaction_logs_with_concurrency(listing::default_list_concurrency())
            .await
    }

    #[instrument(skip(self))]
    pub async fn list_transaction_logs_with_concurrency(
        &self,
        concurrency: NonZeroU16,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<ListInfo<SnapshotId>>>> {
        self.list_object_ids(TRANSACTION_LOGS_FILE_PATH, concurrency).await
    }

    async fn list_object_ids<'a, Id>(
        &'a self,
        prefix: &str,
        concurrency: NonZeroU16,
    ) -> RepositoryResult<BoxStream<'a, RepositoryResult<ListInfo<Id>>>>
    where
        Id: listing::ListedId + Send + std::fmt::Debug + 'static,
    {
        listing::list_object_ids(
            &self.storage,
            &self.storage_context(),
            prefix,
            concurrency,
        )
        .await
    }

    pub async fn can_write_to_storage(&self) -> RepositoryResult<bool> {
        self.storage.can_write().await.inject()
    }

    pub async fn list_overwritten_objects(
        &self,
    ) -> RepositoryResult<BoxStream<'_, RepositoryResult<String>>> {
        let stream = self
            .storage
            .list_objects(&self.storage_context(), OVERWRITTEN_FILES_PATH)
            .await
            .inject()?
            .map_ok(|li| li.id)
            .map(|r| r.inject())
            .boxed();
        Ok(stream)
    }

    pub fn backup_path_for_config(&self) -> String {
        repo_info_file::new_backup_path_of(CONFIG_FILE_PATH)
    }

    pub fn backup_path_for_repo_info(&self) -> String {
        repo_info_file::new_backup_path()
    }

    pub fn storage(&self) -> &Arc<dyn Storage + Send + Sync> {
        &self.storage
    }

    pub fn storage_settings(&self) -> &storage::Settings {
        &self.storage_settings
    }

    /// Context for a request about no particular node.
    pub fn storage_context(&self) -> StorageContext<'_> {
        StorageContext::without_node(&self.storage_settings, &self.attribution_labels)
    }

    fn node_context<'a>(
        &'a self,
        settings: &'a storage::Settings,
        array: &'a str,
        chunk: Option<&'a [u32]>,
    ) -> StorageContext<'a> {
        StorageContext::new(
            settings,
            RequestAttribution {
                labels: &self.attribution_labels,
                array: Some(array),
                chunk,
            },
        )
    }

    fn fill_context(&self) -> FillContext {
        FillContext {
            storage: Arc::clone(&self.storage),
            settings: self.storage_settings.clone(),
            labels: self.attribution_labels.clone(),
            request_semaphore: Arc::clone(&self.request_semaphore),
            decode_semaphore: Arc::clone(&self.decode_semaphore),
        }
    }

    #[deprecated(
        since = "2.0.0",
        note = "Shouldn't be necessary after 2.0, only to support Icechunk 1 repos"
    )]
    pub async fn snapshot_ancestry_v1(
        self: Arc<Self>,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<impl Stream<Item = RepositoryResult<Arc<Snapshot>>> + use<>>
    {
        let mut this = self.fetch_snapshot(snapshot_id).await?;
        let stream = try_stream! {
            yield Arc::clone(&this);
            #[expect(deprecated)]
            while let Some(parent) = this.parent_id() {
                let snap = self.fetch_snapshot(&parent).await?;
                yield Arc::clone(&snap);
                this = snap;
            }
        };
        Ok(stream)
    }
}

/// Any `FlatBuffers` buffer is below 2 GiB.
// FIXME(ic3): a snapshot cap derived from the root budgets and index count.
const SNAPSHOT_V3_DECODED_CAP: usize = (1 << 31) - 1;

/// Readers accept pages up to this decoded size whatever the local writer config.
const IC3_MIN_READ_CAP: u64 = 16 << 20;

/// The decode permit of a blocking task, see
/// [`AssetManager::run_blocking_with_permit`].
pub(crate) struct DecodePermit {
    semaphore: Arc<Semaphore>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl DecodePermit {
    fn acquire(&mut self) -> Result<(), tokio::sync::AcquireError> {
        // in the browser the work runs inline on the only thread: see `decode_blocking`
        #[cfg(not(any(
            feature = "shuttle",
            all(target_family = "wasm", target_os = "unknown")
        )))]
        {
            self._permit = Some(futures::executor::block_on(
                Arc::clone(&self.semaphore).acquire_owned(),
            )?);
        }
        Ok(())
    }

    /// Runs the blocking `f` without holding the permit.
    pub(crate) fn released<T>(
        &mut self,
        f: impl FnOnce() -> T,
    ) -> Result<T, tokio::sync::AcquireError> {
        self._permit = None;
        let out = f();
        self.acquire()?;
        Ok(out)
    }
}

fn ic3_object_metadata() -> Vec<(String, String)> {
    use format_constants::*;
    vec![
        (
            LATEST_ICECHUNK_FORMAT_VERSION_METADATA_KEY.to_string(),
            (SpecVersionBin::V3 as u8).to_string(),
        ),
        (ICECHUNK_CLIENT_NAME_METADATA_KEY.to_string(), ICECHUNK_CLIENT_NAME.to_string()),
        (
            ICECHUNK_COMPRESSION_METADATA_KEY.to_string(),
            ICECHUNK_COMPRESSION_ZSTD.to_string(),
        ),
    ]
}

/// Icechunk 3 objects: pages through the two-tier page cache, and snapshots.
impl AssetManager {
    fn ic3_decoded_cap(&self) -> usize {
        let cap = self.ic3_config.decoded_cap_bytes().max(IC3_MIN_READ_CAP);
        usize::try_from(cap).unwrap_or(usize::MAX)
    }

    /// Like [`AssetManager::run_blocking`], handing `f` the decode permit so it can
    /// release it while it blocks on something else.
    pub(crate) async fn run_blocking_with_permit<T, F>(&self, f: F) -> RepositoryResult<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut DecodePermit) -> RepositoryResult<T> + Send + 'static,
    {
        let semaphore = Arc::clone(&self.decode_semaphore);
        let span = tracing::Span::current();
        crate::rt::spawn_blocking(move || -> RepositoryResult<T> {
            let _entered = span.entered();
            let mut permit = DecodePermit { semaphore, _permit: None };
            permit.acquire().capture()?;
            f(&mut permit)
        })
        .await
        .capture()?
    }

    /// Runs CPU-bound `f` on a blocking thread under the decode semaphore (P8).
    pub(crate) async fn run_blocking<T, F>(&self, f: F) -> RepositoryResult<T>
    where
        T: Send + 'static,
        F: FnOnce() -> RepositoryResult<T> + Send + 'static,
    {
        decode_blocking(Arc::clone(&self.decode_semaphore), f).await
    }

    fn ic3_put_settings(&self) -> storage::Settings {
        storage::Settings {
            storage_class: self.storage_settings.metadata_storage_class().cloned(),
            ..self.storage_settings.clone()
        }
    }

    /// Decoded tier, then compressed tier, then storage. Decoding runs on a blocking
    /// thread.
    pub async fn fetch_ic3_page(
        &self,
        dir: PageDir,
        kind: ObjectKind,
        id: &PageId,
    ) -> RepositoryResult<Arc<Page>> {
        Ok(self.fetch_ic3_page_sized(dir, kind, id).await?.0)
    }

    /// [`AssetManager::fetch_ic3_page`] with the page's stored length.
    #[instrument(skip(self))]
    pub async fn fetch_ic3_page_sized(
        &self,
        dir: PageDir,
        kind: ObjectKind,
        id: &PageId,
    ) -> RepositoryResult<(Arc<Page>, u64)> {
        let decoded = get_or_fill(&self.ic3_pages.decoded, id, || {
            let fill = self.fill_context();
            let compressed = Arc::clone(&self.ic3_pages.compressed);
            let cap = self.ic3_decoded_cap();
            let page_id = id.clone();
            async move || {
                let stored = match compressed.get(&page_id) {
                    Some(stored) => stored,
                    None => {
                        let stored = fill.get_ic3_object(&dir.path(&page_id)).await?;
                        compressed.insert(page_id, stored.clone());
                        stored
                    }
                };
                let stored_len = stored.len() as u64;
                let page = decode_blocking(fill.decode_semaphore, move || {
                    let payload = decode_object(kind, &stored, cap).or_repo()?;
                    Page::decode(kind, payload).or_repo()
                })
                .await?;
                Ok(Decoded::Page(Arc::new(page), stored_len))
            }
        })
        .await
        .capture()??;
        match decoded {
            Decoded::Page(page, len) if page.kind() == kind => Ok((page, len)),
            Decoded::Page(page, _) => Err(V3Error::Malformed(format!(
                "page {id} is a {:?}, not a {kind:?}",
                page.kind()
            )))
            .or_repo(),
            Decoded::Snapshot(..) => {
                Err(V3Error::Malformed(format!("{id} is a snapshot, not a page")))
                    .or_repo()
            }
        }
    }

    /// Compresses `payload` and uploads it under a random id.
    pub async fn write_ic3_page(
        &self,
        dir: PageDir,
        kind: ObjectKind,
        payload: Vec<u8>,
    ) -> RepositoryResult<StoredPage> {
        let level = self.ic3_config.zstd_level();
        let stored = self
            .run_blocking(move || encode_object(kind, &payload, level).or_repo())
            .await?;
        self.write_ic3_encoded_page(dir, stored).await
    }

    /// Uploads an object that `encode_object` produced, under a random id.
    pub async fn write_ic3_encoded_page(
        &self,
        dir: PageDir,
        stored: Vec<u8>,
    ) -> RepositoryResult<StoredPage> {
        let id = PageId::random();
        let stored = Bytes::from(stored);
        let stored_len = stored.len() as u64;
        let settings = self.ic3_put_settings();
        let ctx = StorageContext::new(&settings, self.storage_context().attribution);
        {
            let _permit = self.request_semaphore.acquire().await.capture()?;
            self.storage
                .put_object(
                    &ctx,
                    &dir.path(&id),
                    stored.clone(),
                    None,
                    ic3_object_metadata(),
                    WriteHint::NewObject,
                )
                .await
                .inject()?;
        }
        self.ic3_pages.compressed.insert(id.clone(), stored);
        Ok(StoredPage { id, stored_len })
    }

    #[instrument(skip(self))]
    pub async fn fetch_snapshot_v3(
        &self,
        id: &SnapshotId,
    ) -> RepositoryResult<Arc<SnapshotV3>> {
        let decoded = get_or_fill(&self.ic3_pages.decoded, id, || {
            let fill = self.fill_context();
            let snap_id = id.clone();
            async move || {
                let stored = fill
                    .get_ic3_object(&fanout_path(SNAPSHOTS_DIR, &snap_id.to_string()))
                    .await?;
                let (snap, len) = decode_blocking(fill.decode_semaphore, move || {
                    let payload = decode_object(
                        ObjectKind::Snapshot,
                        &stored,
                        SNAPSHOT_V3_DECODED_CAP,
                    )
                    .or_repo()?;
                    let snap = SnapshotV3::new(decode_snapshot(&payload).or_repo()?)
                        .or_repo()?;
                    Ok((snap, payload.len() as u64))
                })
                .await?;
                if snap.id() != &snap_id {
                    return Err(V3Error::Malformed(format!(
                        "snapshot {snap_id} holds the id {}",
                        snap.id()
                    )))
                    .or_repo();
                }
                Ok(Decoded::Snapshot(Arc::new(snap), len))
            }
        })
        .await
        .capture()??;
        match decoded {
            Decoded::Snapshot(snap, _) => Ok(snap),
            Decoded::Page(..) => {
                Err(V3Error::Malformed(format!("{id} is a page, not a snapshot")))
                    .or_repo()
            }
        }
    }

    /// Writes the snapshot only if no object has its id, and returns the snapshot
    /// stored under that id: this one, or the existing one read back.
    #[instrument(skip_all, fields(id = %snap.id))]
    pub async fn write_snapshot_v3(
        &self,
        snap: &SnapshotData,
    ) -> RepositoryResult<Arc<SnapshotV3>> {
        if !self.storage.can_write().await.inject()? {
            return Err(RepositoryErrorKind::ReadonlyStorage(
                "Cannot write snapshot".to_string(),
            ))
            .capture();
        }
        let level = self.ic3_config.zstd_level();
        let data = snap.clone();
        let (snap, stored, len) = self
            .run_blocking(move || {
                // Checked first, so that what is written can be read back.
                let snap = SnapshotV3::new(data).or_repo()?;
                let payload = encode_snapshot(&snap.data).or_repo()?;
                let stored =
                    encode_object(ObjectKind::Snapshot, &payload, level).or_repo()?;
                Ok((snap, stored, payload.len() as u64))
            })
            .await?;
        let path = fanout_path(SNAPSHOTS_DIR, &snap.id().to_string());
        let settings = self.ic3_put_settings();
        let ctx = StorageContext::new(&settings, self.storage_context().attribution);
        let outcome = {
            let _permit = self.request_semaphore.acquire().await.capture()?;
            put_metadata_file(
                self.storage.as_ref(),
                &ctx,
                &path,
                stored,
                ic3_object_metadata(),
                PutMode::Create,
            )
            .await?
        };
        match outcome {
            PutOutcome::Written => {
                let snap = Arc::new(snap);
                let decoded = Decoded::Snapshot(Arc::clone(&snap), len);
                self.ic3_pages.decoded.insert(snap.id().clone(), decoded);
                Ok(snap)
            }
            PutOutcome::Exists => self.fetch_snapshot_v3(snap.id()).await,
        }
    }

    pub fn clear_ic3_page_cache(&self) {
        self.ic3_pages.clear();
    }
}

/// The `array` attribution of requests about the node at `path`.
pub(crate) fn array_label(path: &Path) -> &str {
    path.as_str().trim_start_matches('/')
}

/// Starting buffer capacity for objects without a known size, to avoid a few
/// initial reallocations while `read_to_end` grows the buffer.
const DEFAULT_PREALLOC_HINT: usize = 8192;

/// Validates that `header.file_type` matches the expected `file_type`.
fn check_file_type(header: &FileHeader, file_type: FileTypeBin) -> RepositoryResult<()> {
    if header.file_type != file_type {
        return Err(RepositoryErrorKind::FormatError(
            IcechunkFormatErrorKind::InvalidFileType {
                expected: file_type,
                got: header.file_type as u8,
            },
        ))
        .capture();
    }
    Ok(())
}

async fn write_new_manifest(
    new_manifest: Arc<Manifest>,
    spec_version: SpecVersionBin,
    compression_level: u8,
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    semaphore: &Semaphore,
) -> RepositoryResult<u64> {
    if !storage.can_write().await.inject()? {
        return Err(RepositoryErrorKind::ReadonlyStorage(
            "Cannot write manifest".to_string(),
        ))
        .capture();
    }
    use format_constants::*;
    let metadata = vec![
        (
            LATEST_ICECHUNK_FORMAT_VERSION_METADATA_KEY.to_string(),
            (spec_version as u8).to_string(),
        ),
        (ICECHUNK_CLIENT_NAME_METADATA_KEY.to_string(), ICECHUNK_CLIENT_NAME.to_string()),
        (
            ICECHUNK_FILE_TYPE_METADATA_KEY.to_string(),
            ICECHUNK_FILE_TYPE_MANIFEST.to_string(),
        ),
        (
            ICECHUNK_COMPRESSION_METADATA_KEY.to_string(),
            ICECHUNK_COMPRESSION_ZSTD.to_string(),
        ),
    ];

    let id = new_manifest.id().clone();

    // TODO: we should compress only when the manifest reaches a certain size
    // but then, we would need to include metadata to know if it's compressed or not
    let buffer = compress_with_header(
        new_manifest.bytes(),
        spec_version,
        FileTypeBin::Manifest,
        compression_level,
    )
    .inject()?;

    let len = buffer.len() as u64;
    debug!(%id, size_bytes=len, "Writing manifest");
    let path = format!("{MANIFESTS_FILE_PATH}/{id}");
    let settings = storage::Settings {
        storage_class: ctx.settings.metadata_storage_class().cloned(),
        ..ctx.settings.clone()
    };
    let ctx = StorageContext::new(&settings, ctx.attribution);

    let _permit = semaphore.acquire().await.capture()?;
    storage
        .put_object(
            &ctx,
            path.as_str(),
            buffer.into(),
            None,
            metadata,
            WriteHint::NewObject,
        )
        .await
        .inject()?;
    Ok(len)
}

#[instrument(skip(storage, ctx, semaphore, decode_semaphore))]
async fn fetch_manifest(
    manifest_id: &ManifestId,
    manifest_size: u64,
    storage: &(dyn Storage + Send),
    ctx: &StorageContext<'_>,
    semaphore: &Semaphore,
    decode_semaphore: &Arc<Semaphore>,
) -> RepositoryResult<(Arc<Manifest>, FileHeader)> {
    debug!(%manifest_id, "Downloading manifest");

    let path = format!("{MANIFESTS_FILE_PATH}/{manifest_id}");
    let range = 0..manifest_size;
    let range = if manifest_size > 0 { Some(&range) } else { None };
    let _permit = semaphore.acquire().await.capture()?;

    let read = storage.get_object(ctx, path.as_str(), range).await.inject()?;
    fetch_and_decode(
        read,
        manifest_size,
        FileTypeBin::Manifest,
        Arc::clone(decode_semaphore),
        |spec_version, buffer| deserialize_manifest(spec_version, buffer).map(Arc::new),
    )
    .await
}

/// Read a whole object into memory, preallocating `size_hint` bytes.
pub(crate) async fn read_all(
    mut read: Pin<Box<dyn AsyncBufRead + Send>>,
    size_hint: u64,
) -> RepositoryResult<Vec<u8>> {
    let mut bytes = Vec::with_capacity(size_hint as usize);
    read.read_to_end(&mut bytes).await.capture()?;
    Ok(bytes)
}

/// Parse the icechunk file header and check that it announces `file_type`.
/// Parsing rejects every compression but Zstd.
pub(crate) fn checked_header(
    compressed: &[u8],
    file_type: FileTypeBin,
) -> RepositoryResult<FileHeader> {
    let header = parse_file_header(compressed).inject()?;
    check_file_type(&header, file_type)?;
    Ok(header)
}

/// Decompress the body that follows a [`checked_header`] and deserialize it.
/// `decoded_size_hint` sizes the buffer when the frame does not declare its
/// size. CPU bound: the caller runs this on a blocking thread.
fn decode_body<T, F>(
    header: &FileHeader,
    compressed: &[u8],
    decoded_size_hint: Option<usize>,
    deserialize: F,
) -> RepositoryResult<T>
where
    F: FnOnce(SpecVersionBin, Vec<u8>) -> Result<T, IcechunkFormatError>,
{
    let decompressed = decompress_frame(
        &compressed[format_constants::ICECHUNK_FILE_HEADER_LEN..],
        decoded_size_hint,
    )
    .capture()?;
    deserialize(header.spec_version, decompressed).inject()
}

/// Decode the compressed bytes of a manifest file, as written by
/// `write_manifest`. The caller runs this on a blocking thread.
/// `decoded_size_hint` sizes the buffer when the frame does not declare its size.
pub fn decode_manifest(
    compressed: &[u8],
    decoded_size_hint: Option<usize>,
) -> RepositoryResult<Manifest> {
    let header = checked_header(compressed, FileTypeBin::Manifest)?;
    decode_body(&header, compressed, decoded_size_hint, deserialize_manifest)
}

/// Read compressed bytes (async IO), then decompress+deserialize on a gated blocking thread.
///
/// Returns the deserialized value together with the parsed [`FileHeader`].
async fn fetch_and_decode<T, F>(
    read: Pin<Box<dyn AsyncBufRead + Send>>,
    compressed_size_hint: u64,
    file_type: FileTypeBin,
    decode_semaphore: Arc<Semaphore>,
    deserialize: F,
) -> RepositoryResult<(T, FileHeader)>
where
    T: Send + 'static,
    F: FnOnce(SpecVersionBin, Vec<u8>) -> Result<T, IcechunkFormatError> + Send + 'static,
{
    let compressed = read_all(read, compressed_size_hint).await?;
    // the caller's `#[instrument]` span carries which asset this is
    debug!(?file_type, size_bytes = compressed.len(), "Downloaded asset");

    // on the async task: fail fast (no permit) and keep span ancestry on header errors
    let header = checked_header(&compressed, file_type)?;

    decode_blocking(decode_semaphore, move || {
        let value = decode_body(&header, &compressed, None, deserialize)?;
        Ok((value, header))
    })
    .await
}

/// What a cache fill reads storage with, owned so that the fill can run in its own
/// task.
struct FillContext {
    storage: Arc<dyn Storage + Send + Sync>,
    settings: storage::Settings,
    labels: AttributionLabels,
    request_semaphore: Arc<Semaphore>,
    decode_semaphore: Arc<Semaphore>,
}

impl FillContext {
    fn storage_context<'a>(
        &'a self,
        array: Option<&'a str>,
        chunk: Option<&'a [u32]>,
    ) -> StorageContext<'a> {
        StorageContext::new(
            &self.settings,
            RequestAttribution { labels: &self.labels, array, chunk },
        )
    }

    async fn get_ic3_object(&self, path: &str) -> RepositoryResult<Bytes> {
        let _permit = self.request_semaphore.acquire().await.capture()?;
        let read = self
            .storage
            .get_object(&self.storage_context(None, None), path, None)
            .await
            .inject()?;
        Ok(read_all(read, DEFAULT_PREALLOC_HINT as u64).await?.into())
    }
}

/// The value of `key` in `cache`, computed on a miss by the fill `mk_fill` makes. On a
/// miss the lookup and the fill run in their own task, which owns the key's guard:
/// other readers of the key wait for the guard, and must not depend on whether the
/// caller that started the fill is still polled. The task finishes the fill even if
/// the caller is dropped. A fill must not wait for the guard of another key.
pub(crate) async fn get_or_fill<K, V, W, E, M, F, Fut>(
    cache: &Arc<Cache<K, V, W>>,
    key: &K,
    mk_fill: M,
) -> Result<Result<V, E>, JoinError>
where
    M: FnOnce() -> F,
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    W: Weighter<K, V> + Clone + Send + Sync + 'static,
    E: Send + 'static,
    F: FnOnce() -> Fut + MaybeSend + 'static,
    Fut: Future<Output = Result<V, E>> + MaybeSend + 'static,
{
    if let Some(value) = cache.get(key) {
        return Ok(Ok(value));
    }
    let (cache, key, fill) = (Arc::clone(cache), key.clone(), mk_fill());
    let lookup = async move {
        match cache.get_value_or_guard_async(&key).await {
            Ok(value) => Ok(value),
            Err(guard) => {
                let value = fill().await?;
                let _fail_is_ok = guard.insert(value.clone());
                Ok(value)
            }
        }
    };
    crate::rt::spawn(lookup.instrument(tracing::Span::current())).await
}

/// Run the CPU bound `decode` on a blocking thread, gated by `decode_semaphore`.
pub(crate) async fn decode_blocking<T, F>(
    #[cfg_attr(
        any(feature = "shuttle", all(target_family = "wasm", target_os = "unknown")),
        expect(unused)
    )]
    decode_semaphore: Arc<Semaphore>,
    decode: F,
) -> RepositoryResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> RepositoryResult<T> + Send + 'static,
{
    // keep error span ancestry on the blocking thread
    let span = tracing::Span::current();
    crate::rt::spawn_blocking(move || -> RepositoryResult<T> {
        let _entered = span.entered();
        // Acquired here, not on the async task: an unpolled async waiter never takes the permit it is handed.
        // release on decode completion, not on cancelled-future drop
        // In the browser the decode runs inline on the only thread, so decodes
        // never overlap and waiting for a permit would park, which panics there.
        #[cfg(not(any(
            feature = "shuttle",
            all(target_family = "wasm", target_os = "unknown")
        )))]
        let _decode_permit =
            futures::executor::block_on(decode_semaphore.acquire()).capture()?;
        decode()
    })
    .await
    .capture()?
}

/// The same object layout, with a frame that does not declare its decoded
/// size: what every writer before the frame size was recorded produced.
/// Test only.
#[cfg(test)]
pub(crate) fn compress_without_content_size(
    data: &[u8],
    spec_version: SpecVersionBin,
    file_type: FileTypeBin,
    compression_level: u8,
) -> RepositoryResult<Vec<u8>> {
    use crate::format::{
        envelope::binary_file_header, format_constants::CompressionAlgorithmBin,
    };
    use std::io::Write as _;
    let mut buffer =
        binary_file_header(spec_version, file_type, CompressionAlgorithmBin::Zstd);
    let mut encoder =
        zstd::stream::write::Encoder::new(&mut buffer, i32::from(compression_level))
            .capture()?;
    encoder.write_all(data).capture()?;
    encoder.finish().capture()?;
    Ok(buffer)
}

async fn write_new_snapshot(
    new_snapshot: Arc<Snapshot>,
    spec_version: SpecVersionBin,
    compression_level: u8,
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    semaphore: &Semaphore,
    mode: PutMode,
) -> RepositoryResult<PutOutcome> {
    if !storage.can_write().await.inject()? {
        return Err(RepositoryErrorKind::ReadonlyStorage(
            "Cannot write snapshot".to_string(),
        ))
        .capture();
    }
    use format_constants::*;
    let metadata = vec![
        (
            LATEST_ICECHUNK_FORMAT_VERSION_METADATA_KEY.to_string(),
            (spec_version as u8).to_string(),
        ),
        (ICECHUNK_CLIENT_NAME_METADATA_KEY.to_string(), ICECHUNK_CLIENT_NAME.to_string()),
        (
            ICECHUNK_FILE_TYPE_METADATA_KEY.to_string(),
            ICECHUNK_FILE_TYPE_SNAPSHOT.to_string(),
        ),
        (
            ICECHUNK_COMPRESSION_METADATA_KEY.to_string(),
            ICECHUNK_COMPRESSION_ZSTD.to_string(),
        ),
    ];

    let id = new_snapshot.id().clone();
    let buffer = compress_with_header(
        new_snapshot.bytes(),
        spec_version,
        FileTypeBin::Snapshot,
        compression_level,
    )
    .inject()?;

    debug!(%id, size_bytes=buffer.len(), "Writing snapshot");
    let path = format!("{SNAPSHOTS_FILE_PATH}/{id}");
    let settings = storage::Settings {
        storage_class: ctx.settings.metadata_storage_class().cloned(),
        ..ctx.settings.clone()
    };
    let ctx = StorageContext::new(&settings, ctx.attribution);
    let _permit = semaphore.acquire().await.capture()?;
    put_metadata_file(storage, &ctx, path.as_str(), buffer, metadata, mode).await
}

#[instrument(skip(storage, ctx, semaphore, decode_semaphore))]
async fn fetch_snapshot(
    snapshot_id: &SnapshotId,
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    semaphore: &Semaphore,
    decode_semaphore: &Arc<Semaphore>,
) -> RepositoryResult<(Arc<Snapshot>, FileHeader)> {
    debug!(%snapshot_id, "Downloading snapshot");
    let _permit = semaphore.acquire().await.capture()?;

    let path = format!("{SNAPSHOTS_FILE_PATH}/{snapshot_id}");
    let read = storage.get_object(ctx, path.as_str(), None).await.inject()?;
    fetch_and_decode(
        read,
        DEFAULT_PREALLOC_HINT as u64,
        FileTypeBin::Snapshot,
        Arc::clone(decode_semaphore),
        |spec_version, buffer| deserialize_snapshot(spec_version, buffer).map(Arc::new),
    )
    .await
}

#[expect(clippy::too_many_arguments)]
async fn write_new_tx_log(
    transaction_id: SnapshotId,
    new_log: Arc<TransactionLog>,
    spec_version: SpecVersionBin,
    compression_level: u8,
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    semaphore: &Semaphore,
    mode: PutMode,
) -> RepositoryResult<PutOutcome> {
    if !storage.can_write().await.inject()? {
        return Err(RepositoryErrorKind::ReadonlyStorage(
            "Cannot write transaction log".to_string(),
        ))
        .capture();
    }
    use format_constants::*;
    let metadata = vec![
        (
            LATEST_ICECHUNK_FORMAT_VERSION_METADATA_KEY.to_string(),
            (spec_version as u8).to_string(),
        ),
        (ICECHUNK_CLIENT_NAME_METADATA_KEY.to_string(), ICECHUNK_CLIENT_NAME.to_string()),
        (
            ICECHUNK_FILE_TYPE_METADATA_KEY.to_string(),
            ICECHUNK_FILE_TYPE_TRANSACTION_LOG.to_string(),
        ),
        (
            ICECHUNK_COMPRESSION_METADATA_KEY.to_string(),
            ICECHUNK_COMPRESSION_ZSTD.to_string(),
        ),
    ];

    let buffer = compress_with_header(
        new_log.bytes(),
        spec_version,
        FileTypeBin::TransactionLog,
        compression_level,
    )
    .inject()?;

    debug!(%transaction_id, size_bytes=buffer.len(), "Writing transaction log");
    let path = format!("{TRANSACTION_LOGS_FILE_PATH}/{transaction_id}");
    let settings = storage::Settings {
        storage_class: ctx.settings.metadata_storage_class().cloned(),
        ..ctx.settings.clone()
    };
    let ctx = StorageContext::new(&settings, ctx.attribution);

    let _permit = semaphore.acquire().await.capture()?;
    put_metadata_file(storage, &ctx, path.as_str(), buffer, metadata, mode).await
}

/// How a snapshot or transaction log file is written.
#[derive(Debug, Clone, Copy)]
enum PutMode {
    Overwrite(WriteHint),
    /// Only if no object has the name. Storages whose settings disable
    /// conditional creates write unconditionally.
    Create,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PutOutcome {
    Written,
    /// Another writer created the name first (only with [`PutMode::Create`]).
    Exists,
}

async fn put_metadata_file(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    path: &str,
    buffer: Vec<u8>,
    metadata: Vec<(String, String)>,
    mode: PutMode,
) -> RepositoryResult<PutOutcome> {
    match mode {
        PutMode::Overwrite(hint) => {
            storage
                .put_object(ctx, path, buffer.into(), None, metadata, hint)
                .await
                .inject()?;
            Ok(PutOutcome::Written)
        }
        PutMode::Create => {
            match storage
                .put_object_conditional(
                    ctx,
                    path,
                    buffer.into(),
                    None,
                    metadata,
                    PutCondition::Create,
                )
                .await
                .inject()?
            {
                VersionedUpdateResult::Updated { .. } => Ok(PutOutcome::Written),
                VersionedUpdateResult::NotOnLatestVersion => Ok(PutOutcome::Exists),
            }
        }
    }
}

#[instrument(skip(storage, ctx, semaphore, decode_semaphore))]
async fn fetch_transaction_log(
    transaction_id: &SnapshotId,
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    semaphore: &Semaphore,
    decode_semaphore: &Arc<Semaphore>,
) -> RepositoryResult<(Arc<TransactionLog>, FileHeader)> {
    debug!(%transaction_id, "Downloading transaction log");
    let path = format!("{TRANSACTION_LOGS_FILE_PATH}/{transaction_id}");
    let _permit = semaphore.acquire().await.capture()?;
    let read = storage.get_object(ctx, path.as_str(), None).await.inject()?;
    fetch_and_decode(
        read,
        DEFAULT_PREALLOC_HINT as u64,
        FileTypeBin::TransactionLog,
        Arc::clone(decode_semaphore),
        |spec_version, buffer| {
            deserialize_transaction_log(spec_version, buffer).map(Arc::new)
        },
    )
    .await
}

pub(crate) async fn prepare_repo_info(
    info: Arc<RepoInfo>,
    spec_version: SpecVersionBin,
    compression_level: u8,
    storage: &(dyn Storage + Send + Sync),
) -> RepositoryResult<(Vec<u8>, Vec<(String, String)>)> {
    if !storage.can_write().await.inject()? {
        return Err(RepositoryErrorKind::ReadonlyStorage(
            "Cannot write repo info".to_string(),
        ))
        .capture();
    }
    let buffer =
        repo_info_file::encode(&info, spec_version, compression_level).inject()?;

    Ok((buffer, repo_info_metadata(spec_version)))
}

/// The object metadata of a repo info file.
pub(crate) fn repo_info_metadata(spec_version: SpecVersionBin) -> Vec<(String, String)> {
    use format_constants::*;
    vec![
        (
            LATEST_ICECHUNK_FORMAT_VERSION_METADATA_KEY.to_string(),
            (spec_version as u8).to_string(),
        ),
        (ICECHUNK_CLIENT_NAME_METADATA_KEY.to_string(), ICECHUNK_CLIENT_NAME.to_string()),
        (
            ICECHUNK_FILE_TYPE_METADATA_KEY.to_string(),
            ICECHUNK_FILE_TYPE_REPO_INFO.to_string(),
        ),
        (
            ICECHUNK_COMPRESSION_METADATA_KEY.to_string(),
            ICECHUNK_COMPRESSION_ZSTD.to_string(),
        ),
    ]
}

/// What a modification changes, for the checks before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Modification {
    /// Anything other than the status alone.
    Any,
    /// The status alone.
    StatusOnly,
}

/// See [`AssetManager::ensure_modifiable`].
pub fn check_modifiable(
    repo_info: &RepoInfo,
    storage_features: &StorageWriterFeatures,
    modification: Modification,
    error_prefix: Option<&str>,
) -> RepositoryResult<()> {
    let listed = repo_info.writer_features().inject()?;
    let missing = missing_features(&listed, storage_features.iter().copied());
    if let Some(min_version) = min_version(&missing) {
        return Err(RepositoryError::capture(RepositoryErrorKind::StorageError(
            StorageErrorKind::MissingWriterFeatures { missing, min_version },
        )));
    }

    let unlisted: Vec<_> = storage_features
        .iter()
        .filter(|feature| !listed.contains(&FeatureName::from(**feature)))
        .collect();
    if !unlisted.is_empty() {
        return Err(RepositoryError::capture(RepositoryErrorKind::StorageError(
            StorageErrorKind::LayoutConversionInProgress(format!(
                "the repo info doesn't list {}, which this storage requires",
                unlisted.iter().join(", ")
            )),
        )));
    }

    repo_info.check_writable_shape().inject()?;

    if modification == Modification::Any {
        let status = repo_info.status().inject()?;
        if status.availability != RepoAvailability::Online {
            let reason = match error_prefix {
                Some(prefix) => format!("{prefix}; {}", status.error_msg()),
                None => status.error_msg(),
            };
            return Err(RepositoryError::capture(
                RepositoryErrorKind::ReadonlyRepository(reason),
            ));
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
pub async fn write_repo_info(
    info: Arc<RepoInfo>,
    spec_version: SpecVersionBin,
    condition: PutCondition<'_>,
    compression_level: u8,
    backup_path: Option<&str>,
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    path: Option<&str>,
) -> RepositoryResult<VersionInfo> {
    let (buffer, metadata) =
        prepare_repo_info(info, spec_version, compression_level, storage).await?;

    debug!(size_bytes = buffer.len(), "Writing repo info");

    let repo_file_path = path.unwrap_or(REPO_INFO_FILE_PATH);
    // A create has no previous object to back up.
    if let (Some(backup_path), PutCondition::IfVersion(version)) =
        (backup_path, condition)
    {
        let backup_path = format!("{OVERWRITTEN_FILES_PATH}/{backup_path}");
        match storage
            .copy_object(ctx, repo_file_path, backup_path.as_str(), None, version)
            .await
            .inject()?
        {
            VersionedUpdateResult::Updated { .. } => {}
            VersionedUpdateResult::NotOnLatestVersion => {
                return Err(RepositoryError::capture(
                    RepositoryErrorKind::RepoInfoUpdated,
                ));
            }
        }
    }

    match storage
        .put_object_conditional(
            ctx,
            repo_file_path,
            buffer.into(),
            None,
            metadata,
            condition,
        )
        .await
        .inject()?
    {
        VersionedUpdateResult::Updated { new_version } => Ok(new_version),
        VersionedUpdateResult::NotOnLatestVersion => {
            Err(RepositoryError::capture(RepositoryErrorKind::RepoInfoUpdated))
        }
    }
}

/// Unconditionally overwrite repo info, bypassing version checks and backups.
///
/// # Safety
/// This is not memory-unsafe, but it bypasses the optimistic concurrency
/// control that `write_repo_info` provides. Concurrent writers can silently
/// clobber each other.
#[expect(unsafe_code)]
pub async unsafe fn force_write_repo_info(
    info: Arc<RepoInfo>,
    spec_version: SpecVersionBin,
    compression_level: u8,
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    path: Option<&str>,
) -> RepositoryResult<()> {
    let (buffer, metadata) =
        prepare_repo_info(info, spec_version, compression_level, storage).await?;

    debug!(size_bytes = buffer.len(), "Force-writing repo info");

    let repo_file_path = path.unwrap_or(REPO_INFO_FILE_PATH);

    storage
        .put_object(ctx, repo_file_path, buffer.into(), None, metadata, WriteHint::Atomic)
        .await
        .inject()
}

#[instrument(skip_all)]
pub async fn fetch_repo_info(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    decode_semaphore: &Arc<Semaphore>,
) -> RepositoryResult<(Arc<RepoInfo>, VersionInfo)> {
    fetch_repo_info_from_path(storage, ctx, REPO_INFO_FILE_PATH, None, decode_semaphore)
        .await
        .map(|fetched| {
            // Since we didn't give a previous version, there must be a result here
            #[expect(clippy::expect_used)]
            let (info, version, _header) =
                fetched.expect("Logic bug, must have a repo_info here");
            (info, version)
        })
}

#[instrument(skip_all)]
async fn fetch_repo_info_backup(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    file_name: &str,
    decode_semaphore: &Arc<Semaphore>,
) -> RepositoryResult<(Arc<RepoInfo>, VersionInfo)> {
    fetch_repo_info_from_path(
        storage,
        ctx,
        format!("{OVERWRITTEN_FILES_PATH}/{file_name}").as_str(),
        None,
        decode_semaphore,
    )
    .await
    .map(|fetched| {
        // Since we didn't give a previous version, there must be a result here
        #[expect(clippy::expect_used)]
        let (info, version, _header) =
            fetched.expect("Logic bug, must have a repo_info here");
        (info, version)
    })
}

#[instrument(skip_all)]
pub async fn fetch_repo_info_from_path(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    path: &str,
    previous_version: Option<&VersionInfo>,
    decode_semaphore: &Arc<Semaphore>,
) -> RepositoryResult<Option<(Arc<RepoInfo>, VersionInfo, FileHeader)>> {
    debug!("Downloading repo info");
    match storage.get_object_conditional(ctx, path, previous_version).await {
        Ok(GetModifiedResult::Modified { data, new_version }) => {
            let bytes = read_all(data, DEFAULT_PREALLOC_HINT as u64).await?;
            debug!(size_bytes = bytes.len(), "Downloaded repo info");
            // on the async task: fail fast (no permit), and name the filesystem format
            let header = checked_header(&bytes, FileTypeBin::RepoInfo)?;
            let repo_info = decode_blocking(Arc::clone(decode_semaphore), move || {
                repo_info_file::decode(&bytes).inject()
            })
            .await?;
            Ok(Some((Arc::new(repo_info), new_version, header)))
        }
        Ok(GetModifiedResult::OnLatestVersion) => Ok(None),
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => {
            Err(RepositoryError::capture(RepositoryErrorKind::RepositoryDoesntExist))
        }
        Err(e) => Err(e.inject()),
    }
}

#[derive(Debug, Clone)]
struct FileWeighter;

impl Weighter<ManifestId, Arc<Manifest>> for FileWeighter {
    fn weight(&self, _: &ManifestId, val: &Arc<Manifest>) -> u64 {
        val.len() as u64
    }
}

impl Weighter<SnapshotId, Arc<Snapshot>> for FileWeighter {
    fn weight(&self, _: &SnapshotId, val: &Arc<Snapshot>) -> u64 {
        val.len() as u64
    }
}

impl Weighter<ChunkCacheKey, Bytes> for FileWeighter {
    fn weight(&self, _: &ChunkCacheKey, val: &Bytes) -> u64 {
        val.len() as u64
    }
}

impl Weighter<SnapshotId, Arc<TransactionLog>> for FileWeighter {
    fn weight(&self, _: &SnapshotId, val: &Arc<TransactionLog>) -> u64 {
        val.len() as u64
    }
}

pub async fn async_reader_to_bytes(
    mut read: impl AsyncBufRead + Unpin,
    expected_size: usize,
) -> Result<Bytes, std::io::Error> {
    // add some extra space to the buffer to optimize conversion to bytes
    let mut buffer = Vec::with_capacity(expected_size + 16);
    tokio::io::copy(&mut read, &mut buffer).await?;
    Ok(buffer.into())
}

#[cfg(test)]
// FIXME(ic3): pinned to spec version 2: these tests exercise spec 2 snapshots,
// manifests and the `repo` object.
mod test {

    use icechunk_macros::tokio_test;
    use itertools::assert_equal;

    use super::*;
    use crate::{
        Repository,
        config::ManifestVirtualChunkLocationCompressionConfig,
        format::{
            ChunkIndices, NodeId, Path,
            envelope::{binary_file_header, frame_content_size},
            format_constants::CompressionAlgorithmBin,
            manifest::{ChunkInfo, ChunkPayload, LocationCompressionConfig},
            snapshot::ArrayShape,
            v3::{
                fields::split_doc,
                keys::node_key,
                page::{LeafEntries, build_leaf},
                record::{NodeRecord, RecordBody},
            },
        },
        storage::{
            Storage,
            intercepting::{Intercept, InterceptingStorage},
            latency::LatencyStorage,
            logging::LoggingStorage,
            new_in_memory_storage,
        },
    };

    /// A repo info file header with its file type and compression bytes replaced.
    fn repo_info_header_with(file_type: u8, compression: u8) -> Vec<u8> {
        let mut bytes = binary_file_header(
            SpecVersionBin::V2,
            FileTypeBin::RepoInfo,
            CompressionAlgorithmBin::Zstd,
        );
        bytes[format_constants::ICECHUNK_FILE_TYPE_OFFSET] = file_type;
        bytes[format_constants::ICECHUNK_COMPRESSION_OFFSET] = compression;
        bytes
    }

    #[icechunk_macros::test]
    fn checked_header_rejects_file_type_7() {
        let err = checked_header(&repo_info_header_with(7, 1), FileTypeBin::RepoInfo)
            .expect_err("7 is not a file type");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::FormatError(
                    IcechunkFormatErrorKind::UnknownFileType { got: 7 }
                )
            ),
            "{err}"
        );
    }

    #[icechunk_macros::test]
    fn checked_header_rejects_compression_0() {
        let err = checked_header(&repo_info_header_with(6, 0), FileTypeBin::RepoInfo)
            .expect_err("0 is not a compression");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::FormatError(
                    IcechunkFormatErrorKind::InvalidCompressionAlgorithm
                )
            ),
            "{err}"
        );
    }

    /// A manifest of one inline chunk ref.
    async fn one_chunk_manifest() -> Result<Manifest, Box<dyn std::error::Error>> {
        Ok(Manifest::from_iter(
            &ManifestId::random(),
            vec![ChunkInfo {
                node: NodeId::random_v2(),
                coord: ChunkIndices(vec![0]),
                payload: ChunkPayload::Inline("hello".into()),
            }],
            None,
        )
        .await?
        .ok_or("manifest is empty")?)
    }

    #[tokio_test]
    async fn metadata_page_cache_sizes_survive_serialization_and_spec_changes()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let caching = CachingConfig {
            num_bytes_metadata_pages: Some(1 << 20),
            num_bytes_decoded_metadata_pages: Some(0),
            ..CachingConfig::default()
        };
        let am = AssetManager::new_with_config(
            storage,
            storage::Settings::default(),
            SpecVersionBin::V3,
            &caching,
            1,
            100,
            8,
        );
        let sizes = |am: &AssetManager| {
            (
                am.num_bytes_metadata_pages,
                am.num_bytes_decoded_metadata_pages,
                am.ic3_pages.compressed.capacity(),
                am.ic3_pages.decoded.capacity(),
            )
        };
        let expected = (1 << 20, 0, 1 << 20, 0);
        assert_eq!(sizes(&am), expected);

        let bytes = rmp_serde::to_vec(&am)?;
        let back: AssetManager = rmp_serde::from_slice(&bytes)?;
        assert_eq!(sizes(&back), expected);

        assert_eq!(sizes(&am.clone_for_spec_version(SpecVersionBin::V2)), expected);
        Ok(())
    }

    #[tokio_test]
    async fn compressed_objects_declare_their_decoded_size_and_still_stream()
    -> Result<(), Box<dyn std::error::Error>> {
        let manifest = one_chunk_manifest().await?;
        let spec_version = SpecVersionBin::V2;
        let bytes = compress_with_header(
            manifest.bytes(),
            spec_version,
            FileTypeBin::Manifest,
            3,
        )?;
        let header_len = format_constants::ICECHUNK_FILE_HEADER_LEN;
        assert_eq!(
            &bytes[..header_len],
            binary_file_header(
                spec_version,
                FileTypeBin::Manifest,
                CompressionAlgorithmBin::Zstd
            )
            .as_slice()
        );
        let frame = &bytes[header_len..];
        assert_eq!(frame_content_size(frame), Some(manifest.bytes().len() as u64));
        // frame header descriptor: no content checksum and no dictionary id,
        // the same settings a single-shot frame of the same data carries
        let bulk = zstd::bulk::compress(manifest.bytes(), 3)?;
        assert_eq!(frame[4] & 0x04, 0, "a content checksum appeared");
        assert_eq!(frame[4] & 0x04, bulk[4] & 0x04);
        assert_eq!(frame[4] & 0x03, bulk[4] & 0x03);
        // the streaming path a reader that ignores the declared size takes
        let mut streamed = Vec::new();
        zstd::stream::copy_decode(frame, &mut streamed)?;
        assert_eq!(streamed.as_slice(), manifest.bytes());
        let decoded = decode_manifest(&bytes, None)?;
        assert_eq!(decoded.id(), manifest.id());
        assert_eq!(decoded.bytes(), manifest.bytes());
        Ok(())
    }

    #[test]
    fn an_empty_frame_is_not_a_manifest() -> Result<(), Box<dyn std::error::Error>> {
        let mut bytes = binary_file_header(
            SpecVersionBin::V2,
            FileTypeBin::Manifest,
            CompressionAlgorithmBin::Zstd,
        );
        bytes.extend_from_slice(&zstd::bulk::compress(b"", 3)?);
        let frame = &bytes[format_constants::ICECHUNK_FILE_HEADER_LEN..];
        assert_eq!(frame_content_size(frame), Some(0));
        assert!(decompress_frame(frame, None)?.is_empty());
        let err = decode_manifest(&bytes, None)
            .err()
            .ok_or("nothing decodes to an empty manifest")?;
        assert!(matches!(err.kind, RepositoryErrorKind::FormatError(_)), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn written_objects_record_their_decompressed_size()
    -> Result<(), Box<dyn std::error::Error>> {
        // a manifest written through the normal path must carry a frame content size
        let (repo, snap_id) = repo_with_one_manifest().await?;
        let am = repo.asset_manager();
        let snapshot = am.fetch_snapshot(&snap_id).await?;
        let info = snapshot.manifest_files().next().expect("a manifest")?;
        let bytes = am.fetch_manifest_bytes(&info.id, info.size_bytes).await?;
        let frame = &bytes[format_constants::ICECHUNK_FILE_HEADER_LEN..];
        let declared =
            frame_content_size(frame).ok_or("writer must record the content size")?;
        let manifest = decode_manifest(&bytes, None)?;
        assert_eq!(declared as usize, manifest.bytes().len());
        Ok(())
    }

    #[tokio_test]
    async fn test_caching_caches() -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let settings = storage::Settings::default();
        let manager = AssetManager::new_no_cache(
            Arc::clone(&backend),
            settings.clone(),
            SpecVersionBin::V2,
            1,
            100,
        );

        let node1 = NodeId::random_v2();
        let node2 = NodeId::random_v2();
        let ci1 = ChunkInfo {
            node: node1.clone(),
            coord: ChunkIndices(vec![0]),
            payload: ChunkPayload::Inline(Bytes::copy_from_slice(b"a")),
        };
        let ci2 = ChunkInfo {
            node: node2.clone(),
            coord: ChunkIndices(vec![1]),
            payload: ChunkPayload::Inline(Bytes::copy_from_slice(b"b")),
        };
        let pre_existing_manifest =
            Manifest::from_iter(&ManifestId::random(), vec![ci1].into_iter(), None)
                .await?
                .unwrap();
        let pre_existing_manifest = Arc::new(pre_existing_manifest);
        let pre_existing_id = pre_existing_manifest.id();
        let pre_size =
            manager.write_manifest("a", Arc::clone(&pre_existing_manifest)).await?;

        let logging = Arc::new(LoggingStorage::new(Arc::clone(&backend)));
        let logging_c = Arc::clone(&logging);
        let logging_c: Arc<dyn Storage + Send + Sync> = logging_c;
        let caching = AssetManager::new_with_config(
            Arc::clone(&logging_c),
            settings,
            SpecVersionBin::V2,
            &CachingConfig::default(),
            1,
            100,
            8,
        );

        let compression: LocationCompressionConfig =
            (&ManifestVirtualChunkLocationCompressionConfig::default()).into();
        let manifest = Arc::new(
            Manifest::from_iter(
                &ManifestId::random(),
                vec![ci2.clone()].into_iter(),
                Some(&compression),
            )
            .await?
            .unwrap(),
        );
        let id = manifest.id();
        let size = caching.write_manifest("a", Arc::clone(&manifest)).await?;

        let fetched = caching.fetch_manifest("a", &id, size).await?;
        assert_eq!(fetched.len(), 1);
        assert_equal(
            fetched.iter(node2.clone()).unwrap().map(|x| x.unwrap()),
            [(ci2.coord.clone(), ci2.payload.clone())],
        );

        // fetch again
        caching.fetch_manifest("a", &id, size).await?;
        // when we insert we cache, so no fetches
        assert_eq!(
            logging.fetch_operations(),
            vec![("put_object".to_string(), format!("{MANIFESTS_FILE_PATH}/{id}"))]
        );

        // first time it sees an ID it calls the backend
        caching.fetch_manifest("a", &pre_existing_id, pre_size).await?;
        assert_eq!(
            logging.fetch_operations(),
            vec![
                ("put_object".to_string(), format!("{MANIFESTS_FILE_PATH}/{id}")),
                (
                    "get_object_range".to_string(),
                    format!("{MANIFESTS_FILE_PATH}/{pre_existing_id}")
                )
            ]
        );

        // only calls backend once
        caching.fetch_manifest("a", &pre_existing_id, pre_size).await?;
        assert_eq!(
            logging.fetch_operations(),
            vec![
                ("put_object".to_string(), format!("{MANIFESTS_FILE_PATH}/{id}")),
                (
                    "get_object_range".to_string(),
                    format!("{MANIFESTS_FILE_PATH}/{pre_existing_id}")
                )
            ]
        );

        // other values still cached
        caching.fetch_manifest("a", &id, size).await?;
        assert_eq!(
            logging.fetch_operations(),
            vec![
                ("put_object".to_string(), format!("{MANIFESTS_FILE_PATH}/{id}")),
                (
                    "get_object_range".to_string(),
                    format!("{MANIFESTS_FILE_PATH}/{pre_existing_id}")
                )
            ]
        );
        Ok(())
    }

    #[tokio_test]
    async fn test_caching_storage_has_limit() -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let settings = storage::Settings::default();
        let manager = AssetManager::new_no_cache(
            Arc::clone(&backend),
            settings.clone(),
            SpecVersionBin::V2,
            1,
            100,
        );

        let ci1 = ChunkInfo {
            node: NodeId::random_v2(),
            coord: ChunkIndices(vec![]),
            payload: ChunkPayload::Inline(Bytes::copy_from_slice(b"a")),
        };
        let ci2 = ChunkInfo { node: NodeId::random_v2(), ..ci1.clone() };
        let ci3 = ChunkInfo { node: NodeId::random_v2(), ..ci1.clone() };
        let ci4 = ChunkInfo { node: NodeId::random_v2(), ..ci1.clone() };
        let ci5 = ChunkInfo { node: NodeId::random_v2(), ..ci1.clone() };
        let ci6 = ChunkInfo { node: NodeId::random_v2(), ..ci1.clone() };
        let ci7 = ChunkInfo { node: NodeId::random_v2(), ..ci1.clone() };
        let ci8 = ChunkInfo { node: NodeId::random_v2(), ..ci1.clone() };
        let ci9 = ChunkInfo { node: NodeId::random_v2(), ..ci1.clone() };

        let manifest1 = Arc::new(
            Manifest::from_iter(&ManifestId::random(), vec![ci1, ci2, ci3], None)
                .await?
                .unwrap(),
        );
        let id1 = manifest1.id();
        let size1 = manager.write_manifest("a", Arc::clone(&manifest1)).await?;
        let compression2: LocationCompressionConfig =
            (&ManifestVirtualChunkLocationCompressionConfig::default()).into();
        let manifest2 = Arc::new(
            Manifest::from_iter(
                &ManifestId::random(),
                vec![ci4, ci5, ci6],
                Some(&compression2),
            )
            .await?
            .unwrap(),
        );
        let id2 = manifest2.id();
        let size2 = manager.write_manifest("a", Arc::clone(&manifest2)).await?;
        let manifest3 = Arc::new(
            Manifest::from_iter(&ManifestId::random(), vec![ci7, ci8, ci9], None)
                .await?
                .unwrap(),
        );
        let id3 = manifest3.id();
        let size3 = manager.write_manifest("a", Arc::clone(&manifest3)).await?;

        let logging = Arc::new(LoggingStorage::new(Arc::clone(&backend)));
        let logging_c = Arc::clone(&logging);
        let logging_c: Arc<dyn Storage + Send + Sync> = logging_c;
        let caching = AssetManager::new_with_config(
            logging_c,
            settings,
            SpecVersionBin::V2,
            // the cache can only fit 6 refs.
            &CachingConfig {
                num_snapshot_nodes: Some(0),
                num_chunk_refs: Some(7),
                num_transaction_changes: Some(0),
                num_bytes_attributes: Some(0),
                num_bytes_chunks: Some(0),
                ..CachingConfig::default()
            },
            1,
            100,
            8,
        );

        // we keep asking for all 3 items, but the cache can only fit 2
        for _ in 0..20 {
            caching.fetch_manifest("a", &id1, size1).await?;
            caching.fetch_manifest("a", &id2, size2).await?;
            caching.fetch_manifest("a", &id3, size3).await?;
        }
        // after the initial warming requests, we only request the file that doesn't fit in the cache
        assert_eq!(logging.fetch_operations()[10..].iter().unique().count(), 1);

        Ok(())
    }

    #[tokio_test]
    async fn test_dont_fetch_asset_twice() -> Result<(), Box<dyn std::error::Error>> {
        // Test that two concurrent requests for the same manifest doesn't generate two
        // object_store requests, one of them must wait
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let settings = storage::Settings::default();
        let manager = Arc::new(AssetManager::new_no_cache(
            Arc::clone(&storage),
            settings.clone(),
            SpecVersionBin::V2,
            1,
            100,
        ));

        // some reasonable size so it takes some time to parse
        let manifest = Manifest::from_iter(
            &ManifestId::random(),
            (0..5_000).map(|_| ChunkInfo {
                node: NodeId::random_v2(),
                coord: ChunkIndices(Vec::from([rand::random(), rand::random()])),
                payload: ChunkPayload::Inline("hello".into()),
            }),
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let manifest_id = manifest.id().clone();
        let size = manager.write_manifest("a", Arc::new(manifest)).await?;

        let logging = Arc::new(LoggingStorage::new(Arc::clone(&storage)));
        let logging_c = Arc::clone(&logging);
        let logging_c: Arc<dyn Storage + Send + Sync> = logging_c;
        let manager = Arc::new(AssetManager::new_with_config(
            Arc::clone(&logging_c),
            settings,
            SpecVersionBin::V2,
            &CachingConfig::default(),
            1,
            100,
            8,
        ));

        let manager_c = Arc::new(manager);
        let manager_cc = Arc::clone(&manager_c);
        let manifest_id_c = manifest_id.clone();

        let res1 = tokio::task::spawn(async move {
            manager_c.fetch_manifest("a", &manifest_id_c, size).await
        });
        let res2 = tokio::task::spawn(async move {
            manager_cc.fetch_manifest("a", &manifest_id, size).await
        });

        assert!(res1.await?.is_ok());
        assert!(res2.await?.is_ok());
        assert_eq!(logging.fetch_operations().len(), 1);
        Ok(())
    }

    #[tokio_test]
    async fn test_repo_info_caching_no_cache() -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let settings = storage::Settings::default();
        let manager = AssetManager::new_no_cache(
            Arc::clone(&backend),
            settings.clone(),
            SpecVersionBin::V2,
            1,
            100,
        );
        let initial = Snapshot::initial(SpecVersionBin::V2).unwrap();
        let repo_info = Arc::new(RepoInfo::initial(
            SpecVersionBin::V2,
            SnapshotInfo::from_snapshot_file(&initial)?,
            100,
            None::<&()>,
            None,
            &[],
        ));
        manager.create_repo_info(Arc::clone(&repo_info)).await?;

        assert!(!manager.use_repo_info_cache);
        assert_eq!(*manager.repo_cache.read().unwrap(), None);

        let (fetched_repo_info, _) = manager.fetch_repo_info().await?;

        assert!(!manager.use_repo_info_cache);
        assert_eq!(*manager.repo_cache.read().unwrap(), None);

        assert_eq!(Arc::clone(&repo_info), fetched_repo_info);

        Ok(())
    }

    #[tokio_test]
    async fn test_repo_info_caching_with_cache() -> Result<(), Box<dyn std::error::Error>>
    {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let settings = storage::Settings::default();
        let manager = AssetManager::new_with_config(
            Arc::clone(&backend),
            settings.clone(),
            SpecVersionBin::V2,
            &CachingConfig::default(),
            1,
            100,
            8,
        );
        let initial = Snapshot::initial(SpecVersionBin::V2).unwrap();
        let repo_info = Arc::new(RepoInfo::initial(
            SpecVersionBin::V2,
            SnapshotInfo::from_snapshot_file(&initial)?,
            100,
            None::<&()>,
            None,
            &[],
        ));
        let new_version = manager.create_repo_info(Arc::clone(&repo_info)).await?;

        let cached = Some((Arc::clone(&repo_info), new_version.clone()));

        assert!(manager.use_repo_info_cache);
        assert_eq!(*manager.repo_cache.read().unwrap(), cached);

        let (fetched_repo_info, version) = manager.fetch_repo_info().await?;

        assert!(manager.use_repo_info_cache);
        assert_eq!(*manager.repo_cache.read().unwrap(), cached);

        assert_eq!(Arc::clone(&repo_info), fetched_repo_info);
        assert_eq!(new_version, version);

        Ok(())
    }

    /// Calls `update_repo_info` with `max_tries`, letting a rival writer update
    /// the repo info under it during each of its first `conflicts` attempts.
    /// Returns how many attempts it made and how it ended.
    async fn update_with_conflicts(
        max_tries: u16,
        conflicts: usize,
    ) -> Result<(usize, RepositoryResult<VersionInfo>), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let new_manager = || {
            AssetManager::new_no_cache(
                Arc::clone(&backend),
                storage::Settings::default(),
                SpecVersionBin::V2,
                1,
                100,
            )
        };
        let (manager, rival) = (new_manager(), new_manager());
        let initial = Snapshot::initial(SpecVersionBin::V2)?;
        manager
            .create_repo_info(Arc::new(RepoInfo::initial(
                SpecVersionBin::V2,
                SnapshotInfo::from_snapshot_file(&initial)?,
                100,
                None::<&()>,
                None,
                &[],
            )))
            .await?;

        let retries = RepoUpdateRetryConfig {
            default: Some(storage::RetriesSettings {
                max_tries: NonZeroU16::new(max_tries),
                initial_backoff_ms: Some(1),
                max_backoff_ms: Some(1),
            }),
        };
        // the update closure is sync, so the rival writes from its own runtime
        let rival_update = || {
            std::thread::scope(|s| {
                s.spawn(|| {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("a runtime for the rival writer")
                        .block_on(rival.update_repo_info(
                            &RepoUpdateRetryConfig::default(),
                            |repo_info, _, _| Ok(repo_info),
                        ))
                })
                .join()
                .expect("the rival writer must not panic")
            })
        };
        let mut attempts = 0;
        let res = manager
            .update_repo_info(&retries, |repo_info, _, _| {
                attempts += 1;
                if attempts <= conflicts {
                    rival_update()?;
                }
                Ok(repo_info)
            })
            .await;
        Ok((attempts, res))
    }

    #[tokio_test]
    async fn test_update_repo_info_makes_at_most_max_tries_attempts()
    -> Result<(), Box<dyn std::error::Error>> {
        // 8 goes past the immediate retries into exponential backoff
        for max_tries in [1, 2, 6, 8] {
            let (attempts, res) = update_with_conflicts(max_tries, usize::MAX).await?;
            assert_eq!(attempts, max_tries as usize);
            let err = res.expect_err("every attempt conflicted");
            assert!(
                matches!(err.kind, RepositoryErrorKind::RepoUpdateAttemptsLimit(n) if n == max_tries as u64),
                "{err}"
            );
        }
        Ok(())
    }

    #[tokio_test]
    async fn test_update_repo_info_succeeds_on_the_last_try()
    -> Result<(), Box<dyn std::error::Error>> {
        for max_tries in [1, 2, 8] {
            let (attempts, res) =
                update_with_conflicts(max_tries, max_tries as usize - 1).await?;
            assert_eq!(attempts, max_tries as usize);
            res?;
        }
        Ok(())
    }

    /// Every metadata file written by this library carries the same `ic-<version>`
    /// client string in its header; assert the parsed header reflects that.
    fn assert_current_ic_header(header: &FileHeader, file_type: FileTypeBin) {
        use format_constants::*;
        assert_eq!(header.app_name, "ic");
        assert_eq!(header.app_version.as_deref(), Some(ICECHUNK_LIB_VERSION));
        assert_eq!(header.impl_name, *ICECHUNK_CLIENT_NAME);
        assert_eq!(header.file_type, file_type);
        assert_eq!(header.spec_version, SpecVersionBin::V2);
        assert_eq!(header.compression, CompressionAlgorithmBin::Zstd);
    }

    /// Make an in-memory repo so every metadata file kind exists on storage,
    /// then exercise the `AssetManager` header-inspection API against them.
    #[tokio_test]
    async fn test_header_methods() -> Result<(), Box<dyn std::error::Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .config(RepositoryConfig {
                // force a non-inline chunk so a manifest file is written
                inline_chunk_threshold_bytes: Some(0),
                // tiny batch size so a couple commits leave a repo-info backup chain
                num_updates_per_repo_info_file: Some(1),
                ..Default::default()
            })
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;

        // First commit: group + array + a chunk, producing a manifest.
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"")).await?;
        let array_path: Path = "/array".to_string().try_into().unwrap();
        let shape = ArrayShape::new(vec![(4, 4)]).unwrap();
        session
            .add_array(
                array_path.clone(),
                shape,
                Some(vec!["t".into()]),
                Bytes::from_static(br#"{"this":"array"}"#),
            )
            .await?;
        let payload = session.get_chunk_writer(&array_path, &ChunkIndices(vec![0]))?(
            Bytes::copy_from_slice(&42i8.to_be_bytes()),
        )
        .await?;
        session
            .set_chunk_ref(array_path.clone(), ChunkIndices(vec![0]), Some(payload))
            .await?;
        let snap_id =
            session.commit("first commit").max_concurrent_nodes(8).execute().await?;

        // A couple more commits so the repo-info file overflows and leaves a backup
        // reachable through `repo_before_updates`.
        for (i, group) in ["/g2", "/g3"].iter().enumerate() {
            let mut session = repo.writable_session("main").await?;
            let path: Path = group.to_string().try_into().unwrap();
            session.add_group(path, Bytes::copy_from_slice(b"")).await?;
            session
                .commit(format!("commit {i}"))
                .max_concurrent_nodes(8)
                .execute()
                .await?;
        }

        let am = repo.asset_manager();

        // --- snapshot ---
        let header = am.fetch_snapshot_header(&snap_id).await?;
        assert_current_ic_header(&header, FileTypeBin::Snapshot);
        let (snapshot, with_header) = am.fetch_snapshot_with_header(&snap_id).await?;
        assert_eq!(with_header, header);
        assert_eq!(snapshot.id(), snap_id);

        let raw = am.fetch_header(&format!("{SNAPSHOTS_FILE_PATH}/{snap_id}")).await?;
        assert_eq!(raw.file_type, FileTypeBin::Snapshot);

        // --- manifest ---
        let manifest_info =
            snapshot.manifest_files().next().expect("commit must write a manifest")?;
        let header = am.fetch_manifest_header(&manifest_info.id).await?;
        assert_current_ic_header(&header, FileTypeBin::Manifest);
        let (manifest, with_header) = am
            .fetch_manifest_with_header(&manifest_info.id, manifest_info.size_bytes)
            .await?;
        assert_eq!(with_header, header);
        assert_eq!(manifest.id(), manifest_info.id);

        // --- transaction log ---
        let header = am.fetch_transaction_log_header(&snap_id).await?;
        assert_current_ic_header(&header, FileTypeBin::TransactionLog);
        let (_tx, with_header) = am.fetch_transaction_log_with_header(&snap_id).await?;
        assert_eq!(with_header, header);

        // --- repo info ---
        let header = am.fetch_repo_info_header().await?;
        assert_current_ic_header(&header, FileTypeBin::RepoInfo);
        let (info, _version, with_header) = am.fetch_repo_info_with_header().await?;
        assert_eq!(with_header, header);

        // --- repo info backup ---
        let backup_name = info
            .repo_before_updates()?
            .expect("multiple commits should leave a repo-info backup");
        let header = am.fetch_repo_info_backup_header(backup_name).await?;
        assert_current_ic_header(&header, FileTypeBin::RepoInfo);
        let (_backup_info, _v, with_header) =
            am.fetch_repo_info_backup_with_header(backup_name).await?;
        assert_eq!(with_header, header);

        Ok(())
    }

    /// A repo whose single commit wrote one manifest of 4 chunk refs.
    async fn repo_with_one_manifest()
    -> Result<(Repository, SnapshotId), Box<dyn std::error::Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(storage)
            .config(RepositoryConfig {
                // force non-inline chunks so a manifest file is written
                inline_chunk_threshold_bytes: Some(0),
                ..Default::default()
            })
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::new()).await?;
        let array_path: Path = "/a".to_string().try_into()?;
        session
            .add_array(
                array_path.clone(),
                ArrayShape::new(vec![(4, 4)]).unwrap(),
                None,
                Bytes::from_static(br#"{"zarr_format":3}"#),
            )
            .await?;
        for i in 0..4u32 {
            let payload = session
                .get_chunk_writer(&array_path, &ChunkIndices(vec![i]))?(
                Bytes::from(vec![i as u8; 100]),
            )
            .await?;
            session
                .set_chunk_ref(array_path.clone(), ChunkIndices(vec![i]), Some(payload))
                .await?;
        }
        let snap_id = session.commit("c").max_concurrent_nodes(8).execute().await?;
        Ok((repo, snap_id))
    }

    /// The raw bytes of the current repo info file of `repo`.
    async fn raw_repo_info_bytes(
        repo: &Repository,
    ) -> Result<Bytes, Box<dyn std::error::Error>> {
        let am = repo.asset_manager();
        let read = am
            .storage()
            .get_object(&am.storage_context(), REPO_INFO_FILE_PATH, None)
            .await?;
        Ok(async_reader_to_bytes(read, 0).await?)
    }

    #[tokio_test]
    async fn repo_info_files_core_writes_round_trip_through_repo_info_file()
    -> Result<(), Box<dyn std::error::Error>> {
        let (repo, snap_id) = repo_with_one_manifest().await?;
        repo.create_branch("dev", &snap_id).await?;
        repo.create_tag("t", &snap_id).await?;
        let bytes = raw_repo_info_bytes(&repo).await?;
        let info = repo_info_file::decode(&bytes)?;
        let (fetched, _) = repo.asset_manager().fetch_repo_info().await?;
        assert_eq!(info.bytes(), fetched.bytes());
        let level = repo.config().compression().level();
        let encoded = repo_info_file::encode(&info, repo.spec_version(), level)?;
        assert_eq!(encoded.as_slice(), bytes.as_ref());
        Ok(())
    }

    #[tokio_test]
    async fn num_updates_per_repo_info_file_reads_the_stored_configuration()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(storage)
            .config(RepositoryConfig {
                num_updates_per_repo_info_file: Some(7),
                ..Default::default()
            })
            .execute()
            .await?;
        let (info, _) = repo.asset_manager().fetch_repo_info().await?;
        assert_eq!(info.num_updates_per_repo_info_file()?, Some(7));

        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(storage).execute().await?;
        let (info, _) = repo.asset_manager().fetch_repo_info().await?;
        assert_eq!(info.num_updates_per_repo_info_file()?, None);
        Ok(())
    }

    #[tokio_test]
    async fn raw_manifest_bytes_decode_to_the_cached_manifest()
    -> Result<(), Box<dyn std::error::Error>> {
        let (repo, snap_id) = repo_with_one_manifest().await?;
        let am = repo.asset_manager();
        let snapshot = am.fetch_snapshot(&snap_id).await?;
        let info = snapshot.manifest_files().next().expect("a manifest")?;

        let bytes = am.fetch_manifest_bytes(&info.id, info.size_bytes).await?;
        assert_eq!(bytes.len() as u64, info.size_bytes);
        let decoded = decode_manifest(&bytes, None)?;
        let cached = am.fetch_manifest("a", &info.id, info.size_bytes).await?;
        assert_eq!(decoded.id(), cached.id());
        assert_eq!(decoded.len(), cached.len());
        assert_eq!(decoded.len(), 4);
        assert!(am.max_concurrent_decodes() >= 1);
        Ok(())
    }

    /// Claims every conditional read is on the latest version, like a
    /// backend whose listing lags behind the caller's version.
    #[derive(Debug)]
    struct FalseHits;

    #[async_trait::async_trait]
    impl Intercept for FalseHits {
        async fn get_object_conditional(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            path: &str,
            previous_version: Option<&VersionInfo>,
        ) -> storage::StorageResult<GetModifiedResult> {
            match previous_version {
                Some(_) => Ok(GetModifiedResult::OnLatestVersion),
                None => backend.get_object_conditional(ctx, path, None).await,
            }
        }
    }

    #[tokio_test]
    async fn conflict_drops_the_cached_repo_info()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let false_hits: Arc<dyn Storage + Send + Sync> =
            InterceptingStorage::new(Arc::clone(&backend), Arc::new(FalseHits));
        let settings = storage::Settings::default();
        let cached = AssetManager::new_with_config(
            false_hits,
            settings.clone(),
            SpecVersionBin::V2,
            &CachingConfig::default(),
            1,
            100,
            8,
        );
        let other =
            AssetManager::new_no_cache(backend, settings, SpecVersionBin::V2, 1, 100);
        let initial = Snapshot::initial(SpecVersionBin::V2)?;
        let snap = initial.id().clone();
        cached
            .create_repo_info(Arc::new(RepoInfo::initial(
                SpecVersionBin::V2,
                SnapshotInfo::from_snapshot_file(&initial)?,
                100,
                None::<&()>,
                None,
                &[],
            )))
            .await?;

        let add_tag = |name: &'static str| {
            let snap = snap.clone();
            move |info: Arc<RepoInfo>, backup_path: &str, _| {
                Ok(Arc::new(
                    info.add_tag(SpecVersionBin::V2, name, &snap, backup_path, 100)
                        .inject()?,
                ))
            }
        };
        let retries = RepoUpdateRetryConfig {
            default: Some(storage::RetriesSettings {
                max_tries: NonZeroU16::new(3),
                initial_backoff_ms: Some(1),
                max_backoff_ms: Some(1),
            }),
        };
        // Outdates the version `cached` holds.
        other.update_repo_info(&retries, add_tag("other")).await?;
        cached.update_repo_info(&retries, add_tag("cached")).await?;

        let (info, _) = other.fetch_repo_info().await?;
        assert_eq!(info.tag_names()?.sorted().collect::<Vec<_>>(), ["cached", "other"]);
        Ok(())
    }

    // ---- cache fills run in their own task ----

    /// Polls `first`, a read that misses the cache, once and never again, then reads
    /// the same object with `second`, which must finish although `first` started the
    /// fill.
    async fn finishes_while_first_is_unpolled<T, A, B>(
        first: A,
        second: B,
    ) -> Result<T, Box<dyn std::error::Error>>
    where
        A: Future,
        B: Future<Output = RepositoryResult<T>>,
    {
        let mut first = std::pin::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let out = tokio::time::timeout(Duration::from_secs(10), second)
            .await
            .map_err(|_| "the second read waits for the fill of the unpolled first")??;
        Ok(out)
    }

    fn slow_manager(
        storage: &Arc<dyn Storage + Send + Sync>,
        spec_version: SpecVersionBin,
    ) -> AssetManager {
        let slow: Arc<dyn Storage + Send + Sync> =
            Arc::new(LatencyStorage::new(Arc::clone(storage), 0, 100));
        AssetManager::new_with_config(
            slow,
            storage::Settings::default(),
            spec_version,
            &CachingConfig::default(),
            1,
            100,
            8,
        )
        .with_metadata_page_cache(1 << 20, 1 << 20)
    }

    #[tokio_test]
    async fn an_unpolled_page_fill_does_not_block_other_readers()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let record = NodeRecord {
            key: node_key(&Path::new("/a")?),
            id: NodeId::new([1; 16]),
            doc: split_doc(br#"{"zarr_format":3,"node_type":"group"}"#)?,
            body: RecordBody::Group,
        };
        let payload = build_leaf(&LeafEntries::Node(vec![record]))?;
        let writer = AssetManager::new_no_cache(
            Arc::clone(&storage),
            storage::Settings::default(),
            SpecVersionBin::V3,
            3,
            16,
        );
        let stored =
            writer.write_ic3_page(PageDir::Nodes, ObjectKind::NodeLeaf, payload).await?;
        let reader = slow_manager(&storage, SpecVersionBin::V3);
        let fetch =
            || reader.fetch_ic3_page(PageDir::Nodes, ObjectKind::NodeLeaf, &stored.id);
        let page = finishes_while_first_is_unpolled(fetch(), fetch()).await?;
        assert_eq!(page.len(), 1);

        let snap = SnapshotV3::initial();
        writer.write_snapshot_v3(&snap).await?;
        let reader = slow_manager(&storage, SpecVersionBin::V3);
        let fetch = || reader.fetch_snapshot_v3(&snap.id);
        assert_eq!(finishes_while_first_is_unpolled(fetch(), fetch()).await?.data, snap);
        Ok(())
    }

    #[tokio_test]
    async fn an_unpolled_snapshot_or_manifest_fill_does_not_block_other_readers()
    -> Result<(), Box<dyn std::error::Error>> {
        let (repo, snap_id) = repo_with_one_manifest().await?;
        let reader = slow_manager(repo.storage(), SpecVersionBin::V2);
        let fetch = || reader.fetch_snapshot(&snap_id);
        let snapshot = finishes_while_first_is_unpolled(fetch(), fetch()).await?;
        assert_eq!(snapshot.id(), snap_id);

        let info = snapshot.manifest_files().next().expect("a manifest")?;
        let reader = slow_manager(repo.storage(), SpecVersionBin::V2);
        let fetch = || reader.fetch_manifest("a", &info.id, info.size_bytes);
        let manifest = finishes_while_first_is_unpolled(fetch(), fetch()).await?;
        assert_eq!(manifest.id(), info.id);
        Ok(())
    }
}
