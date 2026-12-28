//! Garbage collection to remove unreferenced data.

use std::{
    collections::{HashMap, HashSet},
    num::{NonZeroU16, NonZeroUsize},
    sync::Arc,
};

use chrono::{DateTime, TimeDelta, Utc};
use futures::{Stream, StreamExt as _, TryStreamExt as _, stream};
use itertools::Itertools as _;
use tracing::{debug, info, instrument, trace};

use crate::{
    asset_manager::AssetManager,
    config::RepoUpdateRetryConfig,
    feature_flags::{GARBAGE_COLLECTION_FLAG, raise_if_feature_flag_disabled},
    format::{
        CHUNKS_FILE_PATH, ChunkId, MANIFESTS_FILE_PATH, ManifestId, SNAPSHOTS_FILE_PATH,
        SnapshotId, TRANSACTION_LOGS_FILE_PATH,
        format_constants::SpecVersionBin,
        manifest::{ChunkPayload, Manifest},
        repo_info::{RepoInfo, UpdateInfo, UpdateType},
        snapshot::{Snapshot, SnapshotInfo},
    },
    ops::{
        deleter::{
            self, DELETE_BATCH_SIZE, DeleteBackoff, DeleteConfig, DeleteError,
            MAX_REPORTED_DELETE_ERRORS, deadline_passed, until_deadline,
        },
        ensure_repo_writable, pointed_snapshots, reachable_snapshots_v2,
        reparent_and_prune, retry_on_repo_info_update,
        sharded_set::ChunkIdSet,
        walk_peak_requests,
        walker::{ManifestConsumer, WalkLimits, walk_manifests},
        warn_on_low_fd_limit,
    },
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    storage::{self, ListInfo},
};
use icechunk_types::error::ICResultCtxExt as _;

pub use crate::ops::{
    GCError, GCResult,
    deleter::DeleteReport,
    expiration::{ExpireResult, ExpiredRefAction, expire, expire_v2},
};

mod v3;

/// The steps of a GC run, in the order they run. A run has the steps of its spec
/// version: `TransactionLogs` and `Manifests` on 1 and 2, `Pages` on 3.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GCRunPhase {
    FindRetained,
    StorageLeftovers,
    Snapshots,
    TransactionLogs,
    Manifests,
    Pages,
    Chunks,
}

impl GCRunPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            GCRunPhase::FindRetained => "find_retained",
            GCRunPhase::StorageLeftovers => "storage_leftovers",
            GCRunPhase::Snapshots => "snapshots",
            GCRunPhase::TransactionLogs => "transaction_logs",
            GCRunPhase::Manifests => "manifests",
            GCRunPhase::Pages => "pages",
            GCRunPhase::Chunks => "chunks",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    Keep,
    DeleteIfCreatedBefore(DateTime<Utc>),
}

impl Action {
    fn deletes(&self, created_at: DateTime<Utc>) -> bool {
        match self {
            Action::DeleteIfCreatedBefore(before) => {
                created_entirely_before(created_at, *before)
            }
            Action::Keep => false,
        }
    }
}

#[derive(Debug)]
pub struct GCConfig {
    extra_roots: HashSet<SnapshotId>,
    dangling_chunks: Action,
    dangling_manifests: Action,
    dangling_attributes: Action,
    dangling_transaction_logs: Action,
    dangling_snapshots: Action,
    storage_leftovers: Action,

    max_snapshots_in_memory: NonZeroU16,
    max_compressed_manifest_mem_bytes: NonZeroUsize,
    max_decoded_manifest_mem_bytes: NonZeroUsize,
    max_concurrent_manifest_fetches: NonZeroU16,
    max_concurrent_deletes: NonZeroU16,
    max_consecutive_delete_failures: NonZeroU16,
    max_concurrent_listings: Option<NonZeroU16>,
    delete_backoff: DeleteBackoff,
    timeout: Option<std::time::Duration>,

    dry_run: bool,
}

impl GCConfig {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        extra_roots: HashSet<SnapshotId>,
        dangling_chunks: Action,
        dangling_manifests: Action,
        dangling_attributes: Action,
        dangling_transaction_logs: Action,
        dangling_snapshots: Action,
        storage_leftovers: Action,
        max_snapshots_in_memory: NonZeroU16,
        max_compressed_manifest_mem_bytes: NonZeroUsize,
        max_decoded_manifest_mem_bytes: NonZeroUsize,
        max_concurrent_manifest_fetches: NonZeroU16,
        max_concurrent_deletes: NonZeroU16,
        max_consecutive_delete_failures: NonZeroU16,
        max_concurrent_listings: Option<NonZeroU16>,
        dry_run: bool,
    ) -> Self {
        GCConfig {
            extra_roots,
            dangling_chunks,
            dangling_manifests,
            dangling_attributes,
            dangling_transaction_logs,
            dangling_snapshots,
            storage_leftovers,
            max_snapshots_in_memory,
            max_compressed_manifest_mem_bytes,
            max_decoded_manifest_mem_bytes,
            max_concurrent_manifest_fetches,
            max_concurrent_deletes,
            max_consecutive_delete_failures,
            max_concurrent_listings,
            delete_backoff: DeleteBackoff::default(),
            timeout: None,
            dry_run,
        }
    }

    /// Stop the run cleanly once `timeout` has passed; see
    /// [`GCSummary::timed_out_phase`].
    pub fn with_timeout(self, timeout: Option<std::time::Duration>) -> Self {
        GCConfig { timeout, ..self }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(crate) fn with_delete_backoff(self, delete_backoff: DeleteBackoff) -> Self {
        GCConfig { delete_backoff, ..self }
    }

    #[expect(clippy::too_many_arguments)]
    pub fn clean_all(
        chunks_age: DateTime<Utc>,
        metadata_age: DateTime<Utc>,
        extra_roots: Option<HashSet<SnapshotId>>,
        max_snapshots_in_memory: NonZeroU16,
        max_compressed_manifest_mem_bytes: NonZeroUsize,
        max_decoded_manifest_mem_bytes: NonZeroUsize,
        max_concurrent_manifest_fetches: NonZeroU16,
        max_concurrent_deletes: NonZeroU16,
        max_consecutive_delete_failures: NonZeroU16,
        max_concurrent_listings: Option<NonZeroU16>,
        dry_run: bool,
    ) -> Self {
        use Action::DeleteIfCreatedBefore as D;
        Self::new(
            extra_roots.unwrap_or_default(),
            D(chunks_age),
            D(metadata_age),
            D(metadata_age),
            D(metadata_age),
            D(metadata_age),
            D(metadata_age),
            max_snapshots_in_memory,
            max_compressed_manifest_mem_bytes,
            max_decoded_manifest_mem_bytes,
            max_concurrent_manifest_fetches,
            max_concurrent_deletes,
            max_consecutive_delete_failures,
            max_concurrent_listings,
            dry_run,
        )
    }

    pub(crate) fn delete_config(
        &self,
        deadline: Option<tokio::time::Instant>,
    ) -> DeleteConfig {
        DeleteConfig {
            max_in_flight: self.max_concurrent_deletes,
            max_consecutive_failures: self.max_consecutive_delete_failures,
            backoff: self.delete_backoff,
            dry_run: self.dry_run,
            deadline,
        }
    }

    /// How many id prefixes GC lists concurrently, defaulting to a value
    /// derived from the machine's cores.
    pub fn list_concurrency(&self) -> NonZeroU16 {
        self.max_concurrent_listings
            .unwrap_or_else(storage::listing::default_list_concurrency)
    }

    /// The most requests GC has in flight at once, and so the descriptors it
    /// needs. Its phases run one after another: listing snapshots, then the
    /// manifest walk (which fetches snapshots alongside manifests), then the
    /// delete passes (which stream a listing into the deleter).
    fn peak_concurrent_requests(&self) -> u64 {
        let list = self.list_concurrency().get() as u64;
        let walk = walk_peak_requests(
            self.max_concurrent_manifest_fetches,
            self.max_snapshots_in_memory,
        );
        let delete = list + self.max_concurrent_deletes.get() as u64;
        list.max(walk).max(delete)
    }

    pub fn action_needed(&self) -> bool {
        self.deletes_objects() || self.deletes_storage_leftovers()
    }

    fn deletes_objects(&self) -> bool {
        [
            &self.dangling_chunks,
            &self.dangling_manifests,
            &self.dangling_attributes,
            &self.dangling_transaction_logs,
            &self.dangling_snapshots,
        ]
        .into_iter()
        .any(|action| action != &Action::Keep)
    }

    pub fn deletes_chunks(&self) -> bool {
        self.dangling_chunks != Action::Keep
    }

    pub fn deletes_manifests(&self) -> bool {
        self.dangling_manifests != Action::Keep
    }

    pub fn deletes_attributes(&self) -> bool {
        self.dangling_attributes != Action::Keep
    }

    pub fn deletes_transaction_logs(&self) -> bool {
        self.dangling_transaction_logs != Action::Keep
    }

    pub fn deletes_snapshots(&self) -> bool {
        self.dangling_snapshots != Action::Keep
    }

    pub fn deletes_storage_leftovers(&self) -> bool {
        self.storage_leftovers != Action::Keep
    }

    fn must_delete_chunk(&self, chunk: &ListInfo<ChunkId>) -> bool {
        self.dangling_chunks.deletes(chunk.created_at)
    }

    fn must_delete_manifest(&self, manifest: &ListInfo<ManifestId>) -> bool {
        self.dangling_manifests.deletes(manifest.created_at)
    }

    fn must_delete_snapshot(&self, snapshot: &ListInfo<SnapshotId>) -> bool {
        self.dangling_snapshots.deletes(snapshot.created_at)
    }

    fn must_delete_transaction_log(&self, tx_log: &ListInfo<SnapshotId>) -> bool {
        self.dangling_transaction_logs.deletes(tx_log.created_at)
    }
}

/// Decides if the object's write instant precedes `cutoff` with certainty.
///
/// A store can floor the listed timestamp to a whole second. Tigris does this.
/// The write then falls anywhere in `[created_at, created_at + 1s)`.
/// GC deletes the object only if that whole interval precedes the cutoff.
/// A looser rule deletes objects that a caller wrote after the cutoff.
fn created_entirely_before(created_at: DateTime<Utc>, cutoff: DateTime<Utc>) -> bool {
    if created_at.timestamp_subsec_nanos() == 0 {
        created_at + TimeDelta::seconds(1) <= cutoff
    } else {
        created_at < cutoff
    }
}

#[derive(Debug, PartialEq, Eq, Default)]
pub struct GCSummary {
    pub bytes_deleted: u64,
    pub chunks_deleted: u64,
    /// Always 0 on spec version 3.
    pub manifests_deleted: u64,
    pub snapshots_deleted: u64,
    /// Always 0 on spec version 3.
    pub attributes_deleted: u64,
    /// Always 0 on spec version 3.
    pub transaction_logs_deleted: u64,
    /// Node, chunk-refs and index pages. Always 0 on spec versions 1 and 2.
    pub pages_deleted: u64,
    /// Objects whose delete request failed; they stay garbage for the next run.
    pub objects_failed_to_delete: u64,
    /// Delete requests the store throttled; each was retried, none failed.
    pub throttled_batches: u64,
    /// First distinct delete error messages, at most 10.
    pub delete_errors: Vec<String>,
    /// Delete phases not run because an earlier phase had failed deletes, in
    /// order. GC deletes one kind of object per phase, each kind only after the
    /// kind that references it. Spec versions 1 and 2: snapshots, then transaction
    /// logs, manifests and chunks; values `transaction_logs`, `manifests`,
    /// `chunks`. Spec version 3: snapshots, then pages and chunks; values `pages`,
    /// `chunks`.
    pub skipped_phases: Vec<String>,
    /// Leftovers of crashed or abandoned writes the storage backend swept
    /// (see `Storage::sweep_leftovers`); their bytes are in `bytes_deleted`.
    pub storage_leftovers_deleted: u64,
    /// The phase that ran, or was next, when the timeout passed. `FindRetained` means that GC
    /// changed nothing. A later phase means that GC removed the expired snapshots from the
    /// repo info. This is true when all counts are zero too. The counts show what GC deleted.
    /// A rerun starts from the objects that remain.
    pub timed_out_phase: Option<GCRunPhase>,
}

impl GCSummary {
    /// Fold one phase's report in, crediting its deletions to
    /// `deleted_counter`. Returns whether the phase had failed deletes, which
    /// gates the phases that depend on it.
    fn absorb(
        &mut self,
        report: DeleteReport,
        deleted_counter: fn(&mut GCSummary) -> &mut u64,
    ) -> bool {
        *deleted_counter(self) += report.deleted_objects;
        self.bytes_deleted += report.deleted_bytes;
        self.objects_failed_to_delete += report.failed_objects;
        self.throttled_batches += report.throttled_batches;
        for message in report.errors {
            if self.delete_errors.len() < MAX_REPORTED_DELETE_ERRORS
                && !self.delete_errors.contains(&message)
            {
                self.delete_errors.push(message);
            }
        }
        report.failed_objects > 0
    }

    fn timed_out_finding_retained() -> Self {
        GCSummary {
            timed_out_phase: Some(GCRunPhase::FindRetained),
            ..Default::default()
        }
    }

    /// Whether the deadline has passed, recording `phase` as the next one if so. The
    /// caller stops the run: skipping the later phases too means that nothing is
    /// deleted before what references it.
    fn out_of_time(
        &mut self,
        deadline: Option<tokio::time::Instant>,
        phase: GCRunPhase,
    ) -> bool {
        let passed = deadline_passed(deadline);
        if passed {
            info!(phase = phase.as_str(), "Timed out before starting the phase");
            self.timed_out_phase = Some(phase);
        }
        passed
    }
}

impl From<DeleteError> for GCError {
    fn from(err: DeleteError) -> Self {
        match err {
            DeleteError::DeletesFailing { prefix, last_error } => {
                GCError::DeletesFailing { prefix, last_error }
            }
            DeleteError::Repository(err) => GCError::Repository(err),
        }
    }
}

/// Collects the ids of every native chunk any visited manifest references.
#[derive(Default)]
struct RetainedChunks {
    retained: ChunkIdSet,
}

impl ManifestConsumer for RetainedChunks {
    type Output = ();
    type Acc = ();

    fn consume(&self, manifest: &Manifest) -> RepositoryResult<()> {
        // a payload we cannot read is a chunk we cannot prove retained:
        // fail instead of deleting it
        let ids =
            manifest.chunk_payloads().inject()?.filter_map(|payload| match payload {
                Ok(ChunkPayload::Ref(chunk_ref)) => Some(Ok((chunk_ref.id, 0))),
                Ok(_) => None,
                Err(err) => Some(Err(err)),
            });
        self.retained.try_extend_weighted(ids).inject()?;
        Ok(())
    }

    // Nothing to fold: `consume` already inserts every id into the shared
    // sharded set from the decode workers in parallel.
    fn fold(_acc: &mut (), _output: ()) {}

    fn progress(&self) -> Option<(&'static str, u64)> {
        Some(("retained_chunks", self.retained.len() as u64))
    }
}

#[instrument(skip_all)]
pub async fn find_retained(
    asset_manager: Arc<AssetManager>,
    config: &GCConfig,
    snaps: impl Stream<Item = RepositoryResult<Arc<Snapshot>>>,
) -> GCResult<(ChunkIdSet, HashSet<ManifestId>, HashSet<SnapshotId>)> {
    let limits = WalkLimits {
        max_concurrent_manifest_fetches: config.max_concurrent_manifest_fetches,
        max_manifest_mem_bytes: config.max_compressed_manifest_mem_bytes,
        max_decoded_manifest_mem_bytes: config.max_decoded_manifest_mem_bytes,
        decode_workers: NonZeroU16::new(asset_manager.max_concurrent_decodes())
            .unwrap_or(NonZeroU16::MIN),
    };
    let consumer = Arc::new(RetainedChunks::default());
    let result =
        walk_manifests(asset_manager, limits, Arc::clone(&consumer), snaps).await?;
    // the workers have all exited, so ours is the last reference
    let retained = Arc::try_unwrap(consumer)
        .map_err(|_| {
            RepositoryError::capture(RepositoryErrorKind::Other(
                "manifest walker still holds the consumer".to_string(),
            ))
        })?
        .retained;
    Ok((retained, result.manifests, result.snapshots))
}

/// Collects the garbage selected by `config` in this order:
///
/// 1. Checks that the repository can be modified, and returns early if
///    `config` selects nothing.
/// 2. Finds what to keep: roots, reachability and retention.
/// 3. If `config` deletes snapshots, writes GC's change to the repo info,
///    which drops the snapshots it doesn't keep, even if that is none.
/// 4. Sweeps the storage's leftovers.
/// 5. Deletes the garbage.
///
/// A dry run only reports what steps 4 and 5 would delete.
///
/// Past [`GCConfig::with_timeout`]'s timeout GC stops cleanly: it abandons the search of
/// step 2, starts neither the change of step 3 nor another step or phase, and waits
/// for the delete requests in flight. Step 4 runs to its end once started.
///
/// On spec version 3 the garbage is: the snapshots no ref, extra root or too-new
/// unreachable snapshot reaches over parents, merge sources and merged ancestors;
/// the pages their trees alone reach; and the chunks those pages alone reference.
/// `dangling_manifests` and the manifest limits apply to pages.
/// `dangling_attributes` and `dangling_transaction_logs` are ignored.
pub async fn garbage_collect(
    asset_manager: Arc<AssetManager>,
    config: &GCConfig,
    repo_update_retries: &RepoUpdateRetryConfig,
    num_updates_per_repo_info_file: u16,
) -> GCResult<GCSummary> {
    ensure_repo_writable(
        asset_manager.as_ref(),
        "garbage collect",
        GARBAGE_COLLECTION_FLAG,
        "garbage collection",
    )
    .await?;
    if !config.action_needed() {
        info!("No action requested");
        return Ok(GCSummary::default());
    }
    // the deletes compare object creation times, on the storage's clock, with
    // cutoffs on the local clock
    asset_manager.check_clock_drift().await?;
    warn_on_low_fd_limit(config.peak_concurrent_requests(), "Garbage collection");
    // one deadline for all attempts: a retry after a repo info conflict must
    // not restart the clock
    let deadline = config.timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    if asset_manager.spec_version() >= SpecVersionBin::V3 {
        return v3::garbage_collect(
            &asset_manager,
            config,
            repo_update_retries,
            deadline,
        )
        .await;
    }
    let plan = retry_on_repo_info_update(repo_update_retries, "GC", async || {
        garbage_collect_one_attempt(
            Arc::clone(&asset_manager),
            config,
            repo_update_retries,
            num_updates_per_repo_info_file,
            deadline,
        )
        .await
    })
    .await?;
    let Some(plan) = plan else {
        return Ok(GCSummary::timed_out_finding_retained());
    };
    let mut summary = GCSummary::default();
    sweep_storage_leftovers(asset_manager.as_ref(), config, deadline, &mut summary)
        .await?;
    if summary.timed_out_phase.is_none() {
        delete_garbage(asset_manager.as_ref(), config, plan, deadline, &mut summary)
            .await?;
    }
    Ok(summary)
}

/// Not interrupted at the deadline: what it deletes would go uncounted.
async fn sweep_storage_leftovers(
    asset_manager: &AssetManager,
    config: &GCConfig,
    deadline: Option<tokio::time::Instant>,
    summary: &mut GCSummary,
) -> GCResult<()> {
    let Action::DeleteIfCreatedBefore(older_than) = config.storage_leftovers else {
        return Ok(());
    };
    if summary.out_of_time(deadline, GCRunPhase::StorageLeftovers) {
        return Ok(());
    }
    let swept = asset_manager
        .storage()
        .sweep_leftovers(&asset_manager.storage_context(), older_than, config.dry_run)
        .await?;
    // Logged now: a later GC failure loses the summary.
    info!(
        objects = swept.deleted_objects,
        bytes = swept.deleted_bytes,
        dry_run = config.dry_run,
        "Storage leftovers swept"
    );
    summary.storage_leftovers_deleted += swept.deleted_objects;
    summary.bytes_deleted += swept.deleted_bytes;
    Ok(())
}

/// What GC keeps, decided before its change, and the change's outcome.
#[derive(Default)]
struct GcPlan {
    keep_chunks: ChunkIdSet,
    keep_manifests: HashSet<ManifestId>,
    keep_snapshots: HashSet<SnapshotId>,
    /// The snapshot objects in storage, listed once and reused by the delete
    /// pass. Values are each object's `(created_at, size_bytes)`: the first
    /// decides retention and the physical delete, the second only feeds the
    /// summary's byte count. `None` when we never listed them: V1 repos,
    /// which don't need the retention check, and runs that keep snapshots,
    /// which don't delete any.
    listed_snaps: Option<HashMap<SnapshotId, (DateTime<Utc>, u64)>>,
    /// The repo info GC's change wrote, or else the one it read; `None` on V1.
    repo_info: Option<Arc<RepoInfo>>,
}

/// Finds what to keep and makes GC's change: the only step that conflicts
/// with concurrent repo-info updates, so the only one retried. `None` if the
/// deadline passed first; then nothing was changed.
#[instrument(skip_all)]
async fn garbage_collect_one_attempt(
    asset_manager: Arc<AssetManager>,
    config: &GCConfig,
    repo_update_retries: &RepoUpdateRetryConfig,
    num_updates_per_repo_info_file: u16,
    deadline: Option<tokio::time::Instant>,
) -> GCResult<Option<GcPlan>> {
    // The search writes nothing, so dropping it at the deadline is safe.
    // Box it: inline, it doubles the GC future and overflows the stack in unoptimized builds.
    let found = Box::pin(find_garbage(Arc::clone(&asset_manager), config));
    let Some(found) = until_deadline(deadline, found).await else {
        info!("Timed out finding retained objects, nothing deleted");
        return Ok(None);
    };
    let (mut plan, drop_snapshots) = found?;
    // Stop before the first write if the deadline passed. Then `FindRetained` means no change.
    if deadline_passed(deadline) {
        info!("Timed out before the repo info write, nothing changed");
        return Ok(None);
    }

    if !config.dry_run && plan.repo_info.is_some() && config.deletes_snapshots() {
        let written = delete_snapshots_from_repo_info(
            asset_manager.as_ref(),
            &mut plan.keep_snapshots,
            &drop_snapshots,
            repo_update_retries,
            num_updates_per_repo_info_file,
            deadline,
        )
        .await?;
        if written.is_none() {
            info!("Timed out retrying the repo info write, nothing changed");
            return Ok(None);
        }
        plan.repo_info = written;
    }
    Ok(Some(plan))
}

/// Roots, reachability and retention: what GC keeps, and the snapshots it
/// drops from the repo info.
async fn find_garbage(
    asset_manager: Arc<AssetManager>,
    config: &GCConfig,
) -> GCResult<(GcPlan, HashSet<SnapshotId>)> {
    if !config.deletes_objects() {
        let repo_info = if asset_manager.spec_version() > SpecVersionBin::V1 {
            Some(asset_manager.fetch_repo_info().await?.0)
        } else {
            None
        };
        return Ok((GcPlan { repo_info, ..Default::default() }, HashSet::new()));
    }
    info!("Finding GC roots");
    let snap_deadline =
        if let Action::DeleteIfCreatedBefore(date_time) = config.dangling_snapshots {
            date_time
        } else {
            DateTime::<Utc>::MIN_UTC
        };

    let mut non_pointed_but_new = HashSet::new();
    let mut listed_snaps: Option<HashMap<SnapshotId, (DateTime<Utc>, u64)>> = None;

    let mut all_snaps = HashSet::new();
    let repo_info = if asset_manager.spec_version() > SpecVersionBin::V1 {
        // The retention decision must use the same clock as the physical delete
        // (storage created_at, see must_delete_snapshot). Judging it by flushed_at
        // half-deletes a snapshot in the (flushed_at, created_at] window: it is
        // dropped from the repo info (losing its pruned_ancestor_tx_logs
        // references) while its file survives.
        if config.deletes_snapshots() {
            listed_snaps = Some(
                asset_manager
                    .list_snapshots_with_concurrency(config.list_concurrency())
                    .await?
                    .map_ok(|s| (s.id, (s.created_at, s.size_bytes)))
                    .try_collect()
                    .await?,
            );
        }
        let (ri, _) = asset_manager.fetch_repo_info().await?;
        let reachable = reachable_snapshots_v2(ri.as_ref(), &config.extra_roots)?;
        non_pointed_but_new = ri
            .all_snapshots()?
            .filter_map_ok(|si| {
                all_snaps.insert(si.id.clone());
                if reachable.contains(&si.id) {
                    return None;
                }
                // A snapshot not visible in the listing yet cannot be deleted by
                // this run either, so it is retained.
                let old_enough_to_drop = listed_snaps.as_ref().is_some_and(|listed| {
                    listed.get(&si.id).is_some_and(|(created_at, _)| {
                        created_entirely_before(*created_at, snap_deadline)
                    })
                });
                if old_enough_to_drop { None } else { Some(si.id) }
            })
            .try_collect()?;

        Some(ri)
    } else {
        None
    };

    let pointed_snaps = pointed_snapshots(
        Arc::clone(&asset_manager),
        repo_info.clone(),
        &config.extra_roots,
        config.max_snapshots_in_memory,
    )
    .await?;
    let am = Arc::clone(&asset_manager);
    let non_pointed_snaps = stream::iter(non_pointed_but_new)
        .map(move |id| {
            let am = Arc::clone(&am);
            async move { am.fetch_snapshot(&id).await }
        })
        .buffer_unordered(config.max_snapshots_in_memory.get() as usize);

    let (keep_chunks, keep_manifests, keep_snapshots) = find_retained(
        Arc::clone(&asset_manager),
        config,
        pointed_snaps.chain(non_pointed_snaps),
    )
    .await?;

    info!(
        snapshots = keep_snapshots.len(),
        manifests = keep_manifests.len(),
        chunks = keep_chunks.len(),
        "Retained objects collected"
    );

    let drop_snapshots = all_snaps.difference(&keep_snapshots).cloned().collect();
    let plan =
        GcPlan { keep_chunks, keep_manifests, keep_snapshots, listed_snaps, repo_info };
    Ok((plan, drop_snapshots))
}

async fn delete_garbage(
    asset_manager: &AssetManager,
    config: &GCConfig,
    plan: GcPlan,
    deadline: Option<tokio::time::Instant>,
    summary: &mut GCSummary,
) -> GCResult<()> {
    let GcPlan {
        keep_chunks,
        keep_manifests,
        keep_snapshots,
        mut listed_snaps,
        repo_info,
    } = plan;
    let mut earlier_phase_failed = false;

    info!("Starting deletes");

    if config.deletes_snapshots() {
        if summary.out_of_time(deadline, GCRunPhase::Snapshots) {
            return Ok(());
        }
        debug!("Garbage collecting snapshots");
        let report = match listed_snaps.take() {
            Some(listed) => {
                let candidates = stream::iter(listed.into_iter().map(
                    |(id, (created_at, size_bytes))| {
                        Ok(ListInfo { id, created_at, size_bytes })
                    },
                ));
                gc_snapshots(asset_manager, config, deadline, &keep_snapshots, candidates)
                    .await?
            }
            None => {
                let candidates = asset_manager
                    .list_snapshots_with_concurrency(config.list_concurrency())
                    .await?;
                gc_snapshots(asset_manager, config, deadline, &keep_snapshots, candidates)
                    .await?
            }
        };
        let timed_out = report.timed_out;
        earlier_phase_failed |= summary.absorb(report, |s| &mut s.snapshots_deleted);
        if timed_out {
            summary.timed_out_phase = Some(GCRunPhase::Snapshots);
            return Ok(());
        }
    }

    // FIXME: with `dangling_snapshots == Action::Keep` but manifests or tx logs set to
    // delete, `keep_snapshots` covers only snapshots listed in repo info. A snapshot
    // *object* that an earlier run failed to delete is already out of repo info, so its
    // manifests and tx log get deleted here while the object survives
    if config.deletes_transaction_logs() {
        if earlier_phase_failed {
            summary.skipped_phases.push("transaction_logs".to_string());
        } else if summary.out_of_time(deadline, GCRunPhase::TransactionLogs) {
            return Ok(());
        } else {
            // We need to retain tx logs of snapshots if any surviving
            // snapshot still references them in pruned_ancestor_tx_logs.
            // So keep_tx_logs is keep_snapshots plus those ids.
            let mut keep_tx_logs = keep_snapshots.clone();

            if let Some(repo_info) = &repo_info {
                let pruned = repo_info
                    .all_snapshots()?
                    .map_ok(|si| si.pruned_ancestor_tx_logs)
                    .flatten_ok();
                itertools::process_results(pruned, |ids| keep_tx_logs.extend(ids))?;
            }
            let report =
                gc_transaction_logs(asset_manager, config, deadline, &keep_tx_logs)
                    .await?;
            let timed_out = report.timed_out;
            earlier_phase_failed |=
                summary.absorb(report, |s| &mut s.transaction_logs_deleted);
            if timed_out {
                summary.timed_out_phase = Some(GCRunPhase::TransactionLogs);
                return Ok(());
            }
        }
    }
    if config.deletes_manifests() {
        if earlier_phase_failed {
            summary.skipped_phases.push("manifests".to_string());
        } else if summary.out_of_time(deadline, GCRunPhase::Manifests) {
            return Ok(());
        } else {
            let report =
                gc_manifests(asset_manager, config, deadline, &keep_manifests).await?;
            let timed_out = report.timed_out;
            earlier_phase_failed |= summary.absorb(report, |s| &mut s.manifests_deleted);
            if timed_out {
                summary.timed_out_phase = Some(GCRunPhase::Manifests);
                return Ok(());
            }
        }
    }
    if config.deletes_chunks() {
        if earlier_phase_failed {
            summary.skipped_phases.push("chunks".to_string());
        } else if summary.out_of_time(deadline, GCRunPhase::Chunks) {
            return Ok(());
        } else {
            asset_manager.clear_chunk_cache();
            let report = gc_chunks(asset_manager, config, deadline, &keep_chunks).await?;
            if report.timed_out {
                summary.timed_out_phase = Some(GCRunPhase::Chunks);
            }
            summary.absorb(report, |s| &mut s.chunks_deleted);
        }
    }

    Ok(())
}

/// Updates the repo object eliminating snapshots.
///
/// Returns the `RepoInfo` that was written. No write attempt starts after `deadline`:
/// `None` if it passed before one landed, and then nothing was written.
///
/// There are a few complex cases:
///
/// 1. A `reset_branch` operation may generate a snapshot we want to retain (because it's new),
///    with a parent (that is old) we want to drop. We re-parent it over the dropped run to its
///    nearest retained ancestor (falling back to `INITIAL_SNAPSHOT_ID` if none survive)
///    collecting the dropped ancestors' tx logs into its `pruned_ancestor_tx_logs`
///    Example:
///
///      `INITIAL_SNAPHOT_ID` -> snap0 -> snap1 -> snap2 -> snap3 -> snap4 -> snap5 (main)
///
///      Then:
///      - `reset_branch`("main", snap1) -> main now points at snap1; snap[2..5] are unreachable.
///      - GC with cutoff before = `snap3.flushed_at`.
///      - snap3, 4, and 5 are too new for GC so they are retained
///      - snap0 and 1 are pointed, so they are retained too
///      - snap2 is garbage collected (old and unreachable)
///      - We are left with a dropped interior gap with a kept ancestor below it:
///        snap1  (kept: reachable)
///        snap2  (DROPPED)
///        snap3  (kept: too new)
///      - In this case the function will assign snap 1 as parent of snap 3
///
/// 2. There may be new snapshots in the repo info object since we started GC
///    a.  New snapshots with parents not in `drop_snapshots` can be retained (their manifests and
///    chunks are new so they won't be deleted)
///    b. New snapshots with parents in `drop_snapshot` means we need to restart GC to rebuild the tree
///    of pointed snaps.
/// 3. Branches or tags pointing to drop snapshots must generate a retry
///
/// How to distinguish 1 from 2b: snapshots in 1. are in `retain_snapshots` but not in
/// `drop_snapshots`; snapshots in 2b are in neither map.
///
/// It adds any new snapshots that must be kept to `keep_snapshots`
async fn delete_snapshots_from_repo_info(
    asset_manager: &AssetManager,
    keep_snapshots: &mut HashSet<SnapshotId>,
    drop_snapshots: &HashSet<SnapshotId>,
    repo_update_retries: &RepoUpdateRetryConfig,
    num_updates_per_repo_info_file: u16,
    deadline: Option<tokio::time::Instant>,
) -> GCResult<Option<Arc<RepoInfo>>> {
    trace!("deleting snapshots from repo info");
    let mut written_repo_info: Option<Arc<RepoInfo>> = None;
    let mut timed_out = false;
    let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
        if deadline_passed(deadline) {
            timed_out = true;
            return Err(RepositoryError::capture(RepositoryErrorKind::Other(
                "GC timed out before its repo info write".to_string(),
            )));
        }
        raise_if_feature_flag_disabled(
            repo_info.as_ref(),
            GARBAGE_COLLECTION_FLAG,
            "garbage collection",
        )
        .inject()?;
        let mut final_snaps = HashSet::with_capacity(2 * keep_snapshots.len());
        for si in repo_info.all_snapshots().inject()? {
            let si = si.inject()?;

            #[expect(clippy::panic)]
            match (keep_snapshots.contains(&si.id), drop_snapshots.contains(&si.id)) {
                (true, false) => {
                    // a snapshot that we explicitly want to keep
                    if let Some(parent) = &si.parent_id
                        && drop_snapshots.contains(parent)
                    {
                        // case 1 in the documentation: this kept snapshot's
                        // parent is being GC-ed.
                        // Re-parent it to its nearest retained ancestor,
                        // harvesting the dropped ancestors' tx logs into pruned_ancestor_tx_logs.
                        // If no ancestor survives we fall back to INITIAL_SNAPSHOT_ID.
                        let (new_parent, pruned_ancestor_tx_logs) =
                            reparent_and_prune(&repo_info, &si, |a| {
                                keep_snapshots.contains(&a.id)
                            })
                            .inject()?;
                        final_snaps.insert(SnapshotInfo {
                            parent_id: Some(
                                new_parent.unwrap_or(Snapshot::INITIAL_SNAPSHOT_ID),
                            ),
                            pruned_ancestor_tx_logs,
                            ..si
                        });
                    } else {
                        final_snaps.insert(si);
                    }
                }
                (false, true) => {
                    // a snapshot that we explicitly want to drop
                    // we don't need to worry about its children because they are taking cared of
                    // in the previous branch
                    //
                    // we don't need to add to final_snaps, we are dropping it
                }
                (false, false) => {
                    // this is a new snapshot
                    if let Some(parent) = &si.parent_id
                        && drop_snapshots.contains(parent)
                    {
                        // this is a new snapshot created since we started GC
                        // but we are trying to drop its parent. Case 2b
                        return Err(RepositoryError::capture(
                            RepositoryErrorKind::RepoInfoUpdated,
                        ));
                    } else {
                        // a new snapshot with the root as parent or with a parent we don't want to drop
                        // root is always retained
                        keep_snapshots.insert(si.id.clone());
                        final_snaps.insert(si);
                    }
                }
                (true, true) => {
                    panic!("Logic error, snapshot must be both retained and deleted")
                }
            }
        }

        // TODO: quite inefficient
        let final_snap_ids: HashSet<_> = final_snaps.iter().map(|si| &si.id).collect();
        for (_, pointed_snap) in
            repo_info.tags().inject()?.chain(repo_info.branches().inject()?)
        {
            if !final_snap_ids.contains(&pointed_snap) {
                return Err(RepositoryError::capture(
                    RepositoryErrorKind::RepoInfoUpdated,
                ));
            }
        }

        let config_bytes = repo_info.config_bytes_raw().inject()?;
        let new_repo_info = RepoInfo::new(
            asset_manager.spec_version(),
            repo_info.tags().inject()?,
            repo_info.branches().inject()?,
            repo_info.deleted_tags().inject()?,
            final_snaps,
            &repo_info.metadata().inject()?,
            UpdateInfo {
                update_type: UpdateType::GCRanUpdate,
                update_time: Utc::now(),
                previous_updates: repo_info.latest_updates().inject()?,
            },
            Some(backup_path),
            num_updates_per_repo_info_file,
            repo_info.repo_before_updates().inject()?,
            config_bytes.as_deref(),
            repo_info.enabled_feature_flags().inject()?,
            repo_info.disabled_feature_flags().inject()?,
            &repo_info.raw_status().inject()?,
        )
        .inject()?;

        let new_repo_info = Arc::new(new_repo_info);
        written_repo_info = Some(Arc::clone(&new_repo_info));
        Ok(new_repo_info)
    };

    // A lost write retries the closure against the newer repo info
    match asset_manager.update_repo_info(repo_update_retries, do_update).await {
        Err(_) if timed_out => Ok(None),
        Err(err) => Err(GCError::Repository(err)),
        Ok(_) if written_repo_info.is_none() => Err(GCError::Repository(
            RepositoryError::capture(RepositoryErrorKind::Other(
                "GC's repo info update wrote no repo info".to_string(),
            )),
        )),
        Ok(_) => Ok(written_repo_info),
    }
}

#[instrument(skip(asset_manager, config, deadline, keep_ids), fields(keep_ids.len = keep_ids.len()))]
pub async fn gc_chunks(
    asset_manager: &AssetManager,
    config: &GCConfig,
    deadline: Option<tokio::time::Instant>,
    keep_ids: &ChunkIdSet,
) -> GCResult<DeleteReport> {
    info!("Deleting chunks");
    let candidates =
        asset_manager.list_chunks_with_concurrency(config.list_concurrency()).await?;
    Ok(deleter::delete_listed(
        asset_manager,
        config.delete_config(deadline),
        CHUNKS_FILE_PATH,
        DELETE_BATCH_SIZE,
        candidates,
        |chunk| config.must_delete_chunk(chunk) && !keep_ids.contains(&chunk.id),
    )
    .await?)
}

#[instrument(skip(asset_manager, config, deadline, keep_ids), fields(keep_ids.len = keep_ids.len()))]
pub async fn gc_manifests(
    asset_manager: &AssetManager,
    config: &GCConfig,
    deadline: Option<tokio::time::Instant>,
    keep_ids: &HashSet<ManifestId>,
) -> GCResult<DeleteReport> {
    info!("Deleting manifests");
    let candidates =
        asset_manager.list_manifests_with_concurrency(config.list_concurrency()).await?;
    Ok(deleter::delete_listed(
        asset_manager,
        config.delete_config(deadline),
        MANIFESTS_FILE_PATH,
        DELETE_BATCH_SIZE,
        candidates,
        |manifest| {
            let delete =
                config.must_delete_manifest(manifest) && !keep_ids.contains(&manifest.id);
            if delete {
                asset_manager.remove_cached_manifest(&manifest.id);
            }
            delete
        },
    )
    .await?)
}

/// `snapshots` are the delete candidates
#[instrument(skip(asset_manager, config, keep_ids, snapshots), fields(keep_ids.len = keep_ids.len()))]
pub async fn gc_snapshots(
    asset_manager: &AssetManager,
    config: &GCConfig,
    deadline: Option<tokio::time::Instant>,
    keep_ids: &HashSet<SnapshotId>,
    snapshots: impl Stream<Item = RepositoryResult<ListInfo<SnapshotId>>> + Send,
) -> GCResult<DeleteReport> {
    info!("Deleting snapshots");
    Ok(deleter::delete_listed(
        asset_manager,
        config.delete_config(deadline),
        SNAPSHOTS_FILE_PATH,
        DELETE_BATCH_SIZE,
        snapshots,
        |snapshot| {
            let delete =
                config.must_delete_snapshot(snapshot) && !keep_ids.contains(&snapshot.id);
            if delete {
                asset_manager.remove_cached_snapshot(&snapshot.id);
            }
            delete
        },
    )
    .await?)
}

#[instrument(skip(asset_manager, config, deadline, keep_ids), fields(keep_ids.len = keep_ids.len()))]
pub async fn gc_transaction_logs(
    asset_manager: &AssetManager,
    config: &GCConfig,
    deadline: Option<tokio::time::Instant>,
    keep_ids: &HashSet<SnapshotId>,
) -> GCResult<DeleteReport> {
    info!("Deleting transaction logs");
    let candidates = asset_manager
        .list_transaction_logs_with_concurrency(config.list_concurrency())
        .await?;
    Ok(deleter::delete_listed(
        asset_manager,
        config.delete_config(deadline),
        TRANSACTION_LOGS_FILE_PATH,
        DELETE_BATCH_SIZE,
        candidates,
        |tx| {
            let delete =
                config.must_delete_transaction_log(tx) && !keep_ids.contains(&tx.id);
            if delete {
                asset_manager.remove_cached_tx_log(&tx.id);
            }
            delete
        },
    )
    .await?)
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone as _;
    use icechunk_macros::tokio_test;

    use super::*;

    // `tokio_test` expands to nothing under shuttle, leaving the async tests
    // and everything only they use unreferenced.
    #[cfg(not(feature = "shuttle"))]
    use crate::{
        Storage,
        format::{CHUNKS_FILE_PATH, SNAPSHOTS_FILE_PATH},
        ops::{
            deleter::testing::{
                FailMode, wrapped_asset_manager, wrapped_asset_manager_listing,
            },
            testing::{
                Rival, fast_repo_update_retries, rival_asset_manager, rival_commits,
            },
        },
        storage::new_in_memory_storage,
        test_utils::{logging_asset_manager, repo_with_converging_refs},
    };
    #[cfg(not(feature = "shuttle"))]
    use bytes::Bytes;
    // `Duration` is chrono's in this module under `cfg(not(shuttle))`
    #[cfg(not(feature = "shuttle"))]
    use chrono::Duration;
    #[cfg(not(feature = "shuttle"))]
    use std::{
        collections::HashMap as StdHashMap,
        sync::{Mutex, atomic::Ordering},
    };

    /// GC must read each snapshot at most once. Snapshots newer than the
    /// metadata cutoff used to be fetched twice: once walking the ref
    /// ancestries and again as (supposedly) non-pointed but new.
    #[tokio_test]
    async fn test_gc_reads_each_snapshot_once() -> Result<(), Box<dyn std::error::Error>>
    {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&backend).await?;
        let (logging, asset_manager) = logging_asset_manager(
            &backend,
            repo.storage_settings().clone(),
            SpecVersionBin::V2,
        );

        // a cutoff in the past leaves every snapshot newer than the deadline,
        // which is what put them all in `non_pointed_but_new`
        let cutoff = Utc::now() - Duration::hours(1);
        let config = GCConfig::clean_all(
            cutoff,
            cutoff,
            None,
            NonZeroU16::new(10).unwrap(),
            NonZeroUsize::new(1_000_000_000).unwrap(),
            NonZeroUsize::new(4 * 1024 * 1024 * 1024).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(50).unwrap(),
            None,
            true,
        );
        garbage_collect(Arc::clone(&asset_manager), &config, &Default::default(), 10)
            .await?;

        let snapshot_prefix = format!("{SNAPSHOTS_FILE_PATH}/");
        let mut reads_per_snapshot: StdHashMap<String, usize> = StdHashMap::new();
        let mut snapshot_listings = 0;
        for (op, path) in logging.fetch_operations() {
            if matches!(op.as_str(), "list_objects" | "list_objects_with_id_prefixes") {
                if path == SNAPSHOTS_FILE_PATH {
                    snapshot_listings += 1;
                }
            } else if path.starts_with(&snapshot_prefix) {
                *reads_per_snapshot.entry(path).or_default() += 1;
            }
        }
        // the in-memory backend has no server-side prefix listing, so one pass
        // over the snapshots is a single full listing
        assert_eq!(
            snapshot_listings, 1,
            "expected one listing pass over the snapshots prefix, got {snapshot_listings} calls"
        );
        let repeated: Vec<_> =
            reads_per_snapshot.iter().filter(|(_, n)| **n > 1).collect();
        assert!(repeated.is_empty(), "snapshots read more than once: {repeated:?}");
        // 5 commits plus the initial snapshot
        assert_eq!(reads_per_snapshot.len(), 6);
        Ok(())
    }

    #[cfg(not(feature = "shuttle"))]
    fn config_with(dangling_chunks: Action, storage_leftovers: Action) -> GCConfig {
        GCConfig::new(
            HashSet::new(),
            dangling_chunks,
            Action::Keep,
            Action::Keep,
            Action::Keep,
            Action::Keep,
            storage_leftovers,
            NonZeroU16::new(10).unwrap(),
            NonZeroUsize::new(1_000_000_000).unwrap(),
            NonZeroUsize::new(4 * 1024 * 1024 * 1024).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(50).unwrap(),
            None,
            true,
        )
    }

    #[cfg(not(feature = "shuttle"))]
    async fn gc_operations(
        config: &GCConfig,
    ) -> Result<Vec<(String, String)>, Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&backend).await?;
        let (logging, asset_manager) = logging_asset_manager(
            &backend,
            repo.storage_settings().clone(),
            SpecVersionBin::V2,
        );
        garbage_collect(asset_manager, config, &Default::default(), 10).await?;
        Ok(logging.fetch_operations())
    }

    #[cfg(not(feature = "shuttle"))]
    fn sweeps(ops: &[(String, String)]) -> usize {
        ops.iter().filter(|(op, _)| op == "sweep_leftovers").count()
    }

    #[tokio_test]
    async fn gc_sweeps_storage_leftovers_once() -> Result<(), Box<dyn std::error::Error>>
    {
        let cutoff = Utc::now() - Duration::hours(1);
        let config = GCConfig::clean_all(
            cutoff,
            cutoff,
            None,
            NonZeroU16::new(10).unwrap(),
            NonZeroUsize::new(1_000_000_000).unwrap(),
            NonZeroUsize::new(4 * 1024 * 1024 * 1024).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(50).unwrap(),
            None,
            true,
        );
        let ops = gc_operations(&config).await?;
        assert_eq!(sweeps(&ops), 1, "{ops:?}");
        Ok(())
    }

    #[tokio_test]
    async fn gc_keeping_leftovers_does_not_sweep()
    -> Result<(), Box<dyn std::error::Error>> {
        let cutoff = Utc::now() - Duration::hours(1);
        let config = config_with(Action::DeleteIfCreatedBefore(cutoff), Action::Keep);
        let ops = gc_operations(&config).await?;
        assert_eq!(sweeps(&ops), 0, "{ops:?}");
        Ok(())
    }

    /// Sweeping alone needs no walk of the repo.
    #[tokio_test]
    async fn only_leftovers_is_an_action() -> Result<(), Box<dyn std::error::Error>> {
        let cutoff = Utc::now() - Duration::hours(1);
        let config = config_with(Action::Keep, Action::DeleteIfCreatedBefore(cutoff));
        assert!(config.action_needed());
        assert!(config.deletes_storage_leftovers());
        let ops = gc_operations(&config).await?;
        assert_eq!(sweeps(&ops), 1, "{ops:?}");
        let walk: Vec<_> = ops
            .iter()
            .filter(|(op, path)| {
                op.starts_with("list_objects")
                    || path.starts_with(SNAPSHOTS_FILE_PATH)
                    || path.starts_with(MANIFESTS_FILE_PATH)
            })
            .collect();
        assert!(walk.is_empty(), "{walk:?}");
        Ok(())
    }

    fn at(secs: i64, nanos: u32) -> DateTime<Utc> {
        Utc.timestamp_opt(secs, nanos).unwrap()
    }

    /// A store that lists whole seconds floors `created_at`.
    /// The listing then reports a time before the write.
    #[test]
    fn whole_second_timestamps_are_kept_until_their_second_passes() {
        assert!(!created_entirely_before(at(100, 0), at(100, 400_000_000)));
        assert!(created_entirely_before(at(100, 0), at(101, 0)));
        assert!(created_entirely_before(at(100, 399_000_000), at(100, 400_000_000)));
        assert!(!created_entirely_before(at(100, 400_000_000), at(100, 400_000_000)));
    }

    #[cfg(not(feature = "shuttle"))]
    /// A V2 repo with exactly 3 garbage snapshots, 3 garbage tx logs,
    /// 1 garbage manifest and 4 garbage chunks.
    async fn repo_with_garbage(
        backend: &Arc<dyn Storage + Send + Sync>,
    ) -> Result<crate::Repository, Box<dyn std::error::Error>> {
        use crate::format::{ChunkIndices, Path, snapshot::ArrayShape};
        use Bytes;
        let repo = repo_with_converging_refs(backend).await?;
        let array_path: Path = "/arr".try_into()?;
        let mut session = repo.writable_session("main").await?;
        session
            .add_array(
                array_path.clone(),
                ArrayShape::new([(4, 4)]).unwrap(),
                None,
                Bytes::from_static(br#"{"zarr_format":3}"#),
            )
            .await?;
        for i in 0..4u32 {
            // above the inline threshold, so each chunk is its own object
            let payload = session
                .get_chunk_writer(&array_path, &ChunkIndices(vec![i]))?(
                Bytes::from(vec![i as u8; 1024]),
            )
            .await?;
            session
                .set_chunk_ref(array_path.clone(), ChunkIndices(vec![i]), Some(payload))
                .await?;
        }
        session.commit("c5").max_concurrent_nodes(8).execute().await?;

        let mid = repo.lookup_tag("mid").await?;
        repo.delete_tag("tip").await?;
        repo.delete_branch("other").await?;
        repo.reset_branch("main", &mid, None).await?;
        Ok(repo)
    }

    #[cfg(not(feature = "shuttle"))]
    fn gc_config(max_consecutive_delete_failures: u16) -> GCConfig {
        gc_config_with(max_consecutive_delete_failures, 2)
    }

    #[cfg(not(feature = "shuttle"))]
    fn gc_config_with(
        max_consecutive_delete_failures: u16,
        max_concurrent_deletes: u16,
    ) -> GCConfig {
        // cutoff in the future: everything unreachable is old enough
        let cutoff = Utc::now() + Duration::hours(1);
        GCConfig::clean_all(
            cutoff,
            cutoff,
            None,
            NonZeroU16::new(10).unwrap(),
            NonZeroUsize::new(1_000_000_000).unwrap(),
            NonZeroUsize::new(4 * 1024 * 1024 * 1024).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(max_concurrent_deletes).unwrap(),
            NonZeroU16::new(max_consecutive_delete_failures).unwrap(),
            None,
            false,
        )
        // milliseconds instead of seconds, so a throttled phase runs in test time
        .with_delete_backoff(DeleteBackoff {
            base: std::time::Duration::from_millis(10),
            cap: std::time::Duration::from_millis(40),
        })
    }

    #[test]
    fn peak_concurrent_requests_takes_the_largest_phase() {
        let cutoff = Utc::now();
        let config = |listings: u16, snaps: u16, fetches: u16, deletes: u16| {
            GCConfig::clean_all(
                cutoff,
                cutoff,
                None,
                NonZeroU16::new(snaps).unwrap(),
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
                NonZeroU16::new(fetches).unwrap(),
                NonZeroU16::new(deletes).unwrap(),
                NonZeroU16::new(1).unwrap(),
                Some(NonZeroU16::new(listings).unwrap()),
                false,
            )
            .peak_concurrent_requests()
        };

        // the walk fetches manifests and snapshots at the same time
        assert_eq!(config(32, 50, 500, 10), 550);
        // deletes stream a listing, so both fan-outs are in flight
        assert_eq!(config(200, 5, 10, 100), 300);
        assert_eq!(config(200, 5, 10, 1), 201);
    }

    /// Chunks are the last phase, so a failure there skips nothing. The
    /// wrapper fails the first chunk delete call and succeeds on the second,
    /// which is the next GC run.
    #[tokio_test]
    async fn partial_chunk_delete_failures_are_reported_and_gc_completes()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let (am, _flaky) = wrapped_asset_manager(
            &repo,
            &backend,
            Some(CHUNKS_FILE_PATH),
            FailMode::Alternate,
        );

        let summary =
            garbage_collect(Arc::clone(&am), &gc_config(50), &Default::default(), 10)
                .await?;
        assert_eq!(summary.snapshots_deleted, 3);
        assert_eq!(summary.transaction_logs_deleted, 3);
        assert_eq!(summary.manifests_deleted, 1);
        assert_eq!(summary.chunks_deleted, 0);
        assert_eq!(summary.objects_failed_to_delete, 4);
        assert_eq!(summary.delete_errors.len(), 1);
        assert!(summary.delete_errors[0].contains("injected delete failure"));
        assert!(summary.skipped_phases.is_empty());
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 4);

        let second =
            garbage_collect(Arc::clone(&am), &gc_config(50), &Default::default(), 10)
                .await?;
        assert_eq!(second.chunks_deleted, 4);
        assert_eq!(second.objects_failed_to_delete, 0);
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 0);
        Ok(())
    }

    #[tokio_test]
    async fn snapshot_delete_failures_skip_dependent_phases()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let manifests_before = repo.asset_manager().list_manifests().await?.count().await;
        let tx_logs_before =
            repo.asset_manager().list_transaction_logs().await?.count().await;
        let (am, _flaky) = wrapped_asset_manager(
            &repo,
            &backend,
            Some(SNAPSHOTS_FILE_PATH),
            FailMode::Always,
        );

        let summary =
            garbage_collect(Arc::clone(&am), &gc_config(50), &Default::default(), 10)
                .await?;

        assert_eq!(summary.snapshots_deleted, 0);
        assert_eq!(summary.objects_failed_to_delete, 3);
        assert_eq!(
            summary.skipped_phases,
            vec![
                "transaction_logs".to_string(),
                "manifests".to_string(),
                "chunks".to_string()
            ]
        );
        // nothing downstream was touched
        assert_eq!(
            repo.asset_manager().list_manifests().await?.count().await,
            manifests_before
        );
        assert_eq!(
            repo.asset_manager().list_transaction_logs().await?.count().await,
            tx_logs_before
        );
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 4);
        // but repo info no longer lists the garbage snapshots
        let (info, _) = am.fetch_repo_info().await?;
        assert_eq!(info.all_snapshots()?.count(), 4); // initial + c0..c2
        Ok(())
    }

    #[tokio_test]
    async fn total_delete_failure_aborts_after_the_threshold()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let (am, flaky) = wrapped_asset_manager(&repo, &backend, None, FailMode::Always);
        // threshold 1: the first failed batch aborts
        let result =
            garbage_collect(Arc::clone(&am), &gc_config(1), &Default::default(), 10)
                .await;
        match result {
            Err(GCError::DeletesFailing { prefix, last_error }) => {
                assert_eq!(prefix, SNAPSHOTS_FILE_PATH);
                assert!(last_error.contains("injected delete failure"));
            }
            other => panic!("expected DeletesFailing, got {other:?}"),
        }
        // exactly one delete request was made before giving up
        assert_eq!(flaky.calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    /// A backend that deletes but reports a per-key failure inside `Ok` must
    /// gate later phases exactly like a failed request.
    #[tokio_test]
    async fn short_delete_count_skips_dependent_phases()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let manifests_before = repo.asset_manager().list_manifests().await?.count().await;
        let (am, _flaky) = wrapped_asset_manager(
            &repo,
            &backend,
            Some(SNAPSHOTS_FILE_PATH),
            FailMode::ShortByOne,
        );

        let summary =
            garbage_collect(Arc::clone(&am), &gc_config(50), &Default::default(), 10)
                .await?;

        assert_eq!(summary.snapshots_deleted, 2); // backend reported 3 - 1
        assert_eq!(summary.objects_failed_to_delete, 1);
        assert_eq!(
            summary.skipped_phases,
            vec![
                "transaction_logs".to_string(),
                "manifests".to_string(),
                "chunks".to_string()
            ]
        );
        assert!(!summary.delete_errors.is_empty());
        assert_eq!(
            repo.asset_manager().list_manifests().await?.count().await,
            manifests_before
        );
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 4);
        Ok(())
    }

    /// A throttle is back-pressure, not a failure: the batch is retried until
    /// the store accepts it, and the phase completes even with a threshold of
    /// one, which would abort at the first ordinary failure.
    #[tokio_test]
    async fn throttled_batches_are_retried_not_failed()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let (am, flaky) = wrapped_asset_manager(
            &repo,
            &backend,
            Some(CHUNKS_FILE_PATH),
            FailMode::ThrottleFirst(3),
        );

        let summary = garbage_collect(
            Arc::clone(&am),
            &gc_config_with(1, 4),
            &Default::default(),
            10,
        )
        .await
        .map_err(|err| format!("GC should survive throttling: {err}"))?;

        assert_eq!(summary.chunks_deleted, 4);
        assert_eq!(summary.throttled_batches, 3);
        assert_eq!(summary.objects_failed_to_delete, 0);
        assert!(summary.delete_errors.is_empty(), "{:?}", summary.delete_errors);
        assert!(summary.skipped_phases.is_empty());
        // three throttled attempts plus the one that went through
        assert_eq!(flaky.calls.load(Ordering::SeqCst), 4);
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 0);
        Ok(())
    }

    /// Only throttling that persists through the whole back-off ramp ends a
    /// phase: the quiet period doubles 10 → 20 → 40 ms, and the two events
    /// after it reaches the cap are the two failures the threshold allows.
    #[tokio_test]
    async fn sustained_throttling_aborts_after_the_backoff_cap()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let (am, flaky) = wrapped_asset_manager(
            &repo,
            &backend,
            Some(CHUNKS_FILE_PATH),
            FailMode::ThrottleAlways,
        );

        // virtual time: the quiet periods do not depend on runner speed
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        let result = garbage_collect(
            Arc::clone(&am),
            &gc_config_with(2, 4),
            &Default::default(),
            10,
        )
        .await
        .map(|summary| summary.chunks_deleted);
        let elapsed = started.elapsed();

        match result {
            Err(GCError::DeletesFailing { prefix, last_error }) => {
                assert_eq!(prefix, CHUNKS_FILE_PATH);
                assert!(last_error.contains("SlowDown"), "{last_error}");
            }
            other => panic!("expected DeletesFailing, got {other:?}"),
        }
        assert_eq!(flaky.calls.load(Ordering::SeqCst), 5);
        // the limit never leaves 1, so the store never sees two at once
        assert_eq!(flaky.peak_deletes(), 1);
        // 10 + 20 + 40 + 40 ms of quiet periods, not the production seconds
        assert!(
            elapsed >= std::time::Duration::from_millis(100)
                && elapsed < std::time::Duration::from_secs(1),
            "{elapsed:?}"
        );
        Ok(())
    }

    /// A listing that breaks mid-stream aborts the whole run: no phase gets a
    /// complete candidate set, so nothing may be deleted. `fan_out` picks which
    /// listing path breaks: a prefix worker, or the single full listing that
    /// backends without server-side prefix listing use. Both are forced, so
    /// the choice does not depend on what the in-memory backend reports.
    #[cfg(not(feature = "shuttle"))]
    async fn listing_error_aborts_the_run(
        fan_out: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let manifests_before = repo.asset_manager().list_manifests().await?.count().await;
        let tx_logs_before =
            repo.asset_manager().list_transaction_logs().await?.count().await;
        let (am, _flaky) = wrapped_asset_manager_listing(
            &repo,
            &backend,
            None,
            FailMode::Alternate,
            Some(SNAPSHOTS_FILE_PATH),
            Some(fan_out),
        );

        let result =
            garbage_collect(Arc::clone(&am), &gc_config(50), &Default::default(), 10)
                .await;
        match result {
            Err(err) => {
                assert!(err.to_string().contains("injected listing failure"), "{err}");
            }
            Ok(summary) => panic!("expected the listing error, got {summary:?}"),
        }

        assert_eq!(
            repo.asset_manager().list_transaction_logs().await?.count().await,
            tx_logs_before
        );
        assert_eq!(
            repo.asset_manager().list_manifests().await?.count().await,
            manifests_before
        );
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 4);
        Ok(())
    }

    /// The error surfaces from a prefix worker, through the channel and the
    /// stream, and aborts the run.
    #[tokio_test]
    async fn listing_errors_abort_the_run_fanning_out()
    -> Result<(), Box<dyn std::error::Error>> {
        listing_error_aborts_the_run(true).await
    }

    /// The same, on the single-listing path a non-native backend takes.
    #[tokio_test]
    async fn listing_errors_abort_the_run_single_listing()
    -> Result<(), Box<dyn std::error::Error>> {
        listing_error_aborts_the_run(false).await
    }

    /// Only names that are exactly an id's canonical encoding are deletion
    /// candidates. A lenient parse would read an old alias as the id it
    /// decodes to and delete that id's object, here a chunk written after the
    /// cutoff.
    #[tokio_test]
    async fn gc_deletes_only_canonical_names() -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&backend).await?;
        let ctx = repo.storage_context();
        let put = async |path: String| {
            backend
                .put_object(
                    &ctx,
                    &path,
                    Bytes::from_static(b"x"),
                    None,
                    Vec::new(),
                    Default::default(),
                )
                .await
        };

        let snapshot = loop {
            let id = SnapshotId::random().to_string();
            if id.chars().any(|c| c.is_ascii_alphabetic()) {
                break id;
            }
        };
        let new_chunk = "01000000000000000000";
        assert_eq!(ChunkId::try_from(new_chunk)?.to_string(), new_chunk);
        let aliases = [
            format!("{SNAPSHOTS_FILE_PATH}/{}", snapshot.to_lowercase()),
            format!("{CHUNKS_FILE_PATH}/{}", &ChunkId::random().to_string()[1..]),
            format!("{CHUNKS_FILE_PATH}/OI000000000000000000"),
            format!("{CHUNKS_FILE_PATH}/0L000000000000000000"),
            format!("{CHUNKS_FILE_PATH}/{}", new_chunk.to_lowercase().replace('1', "l")),
        ];
        for alias in &aliases {
            put(alias.clone()).await?;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let cutoff = Utc::now();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let new_chunk = format!("{CHUNKS_FILE_PATH}/{new_chunk}");
        put(new_chunk.clone()).await?;

        let config = GCConfig::clean_all(
            cutoff,
            cutoff,
            None,
            NonZeroU16::new(10).unwrap(),
            NonZeroUsize::new(1_000_000_000).unwrap(),
            NonZeroUsize::new(4 * 1024 * 1024 * 1024).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(50).unwrap(),
            None,
            false,
        );
        let summary = garbage_collect(
            Arc::clone(repo.asset_manager()),
            &config,
            &Default::default(),
            10,
        )
        .await?;
        assert_eq!(summary.chunks_deleted, 0, "{summary:?}");
        assert_eq!(summary.snapshots_deleted, 0, "{summary:?}");
        for path in aliases.iter().chain([&new_chunk]) {
            backend
                .get_object_last_modified(&ctx, path)
                .await
                .map_err(|e| format!("{path} was deleted: {e}"))?;
        }
        Ok(())
    }

    #[tokio_test]
    async fn timeout_while_finding_retained_deletes_nothing()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let snapshots_before = repo.asset_manager().list_snapshots().await?.count().await;
        // the gate stays closed, so the snapshot listing never returns
        let (am, _flaky) =
            wrapped_asset_manager(&repo, &backend, None, FailMode::GatedListings);
        let config =
            gc_config(50).with_timeout(Some(std::time::Duration::from_millis(100)));

        let summary = garbage_collect(am, &config, &Default::default(), 10).await?;

        assert_eq!(
            summary,
            GCSummary {
                timed_out_phase: Some(GCRunPhase::FindRetained),
                ..Default::default()
            }
        );
        assert_eq!(
            repo.asset_manager().list_snapshots().await?.count().await,
            snapshots_before
        );
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 4);
        Ok(())
    }

    /// The snapshot batch is held in flight past the deadline. It still
    /// counts, the later phases do not start, and a rerun finishes them.
    #[tokio_test]
    async fn timeout_between_phases_keeps_progress_and_a_rerun_finishes()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = repo_with_garbage(&backend).await?;
        let (am, flaky) = wrapped_asset_manager(&repo, &backend, None, FailMode::Gated);
        let timeout = std::time::Duration::from_millis(300);
        let config = gc_config(50).with_timeout(Some(timeout));

        let started = std::time::Instant::now();
        let am2 = Arc::clone(&am);
        let run = tokio::spawn(async move {
            garbage_collect(am2, &config, &Default::default(), 10).await
        });
        while flaky.running_deletes() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tokio::time::sleep(timeout.saturating_sub(started.elapsed())).await;
        flaky.gate.add_permits(100);
        let summary = run.await??;

        assert_eq!(summary.timed_out_phase, Some(GCRunPhase::TransactionLogs));
        assert_eq!(summary.snapshots_deleted, 3);
        assert_eq!(summary.transaction_logs_deleted, 0);
        assert_eq!(summary.manifests_deleted, 0);
        assert_eq!(summary.chunks_deleted, 0);
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 4);

        let second =
            garbage_collect(Arc::clone(&am), &gc_config(50), &Default::default(), 10)
                .await?;
        assert_eq!(second.timed_out_phase, None);
        assert_eq!(second.transaction_logs_deleted, 3);
        assert_eq!(second.manifests_deleted, 1);
        assert_eq!(second.chunks_deleted, 4);
        assert_eq!(repo.asset_manager().list_chunks().await?.count().await, 0);
        Ok(())
    }

    /// `INITIAL -> c0 -> .. -> c4` with `main` reset to `c2`, and no ref left
    /// at `c3` or `c4`, so GC drops those two. Returns `c4` too.
    #[cfg(not(feature = "shuttle"))]
    async fn repo_with_dropped_tip(
        backend: &Arc<dyn Storage + Send + Sync>,
    ) -> Result<(crate::Repository, SnapshotId), Box<dyn std::error::Error>> {
        let repo = repo_with_converging_refs(backend).await?;
        let tip = repo.lookup_tag("tip").await?;
        let mid = repo.lookup_tag("mid").await?;
        repo.delete_tag("tip").await?;
        repo.delete_branch("other").await?;
        repo.reset_branch("main", &mid, None).await?;
        Ok((repo, tip))
    }

    #[cfg(not(feature = "shuttle"))]
    fn uncached(
        repo: &crate::Repository,
        backend: &Arc<dyn Storage + Send + Sync>,
    ) -> AssetManager {
        AssetManager::new_no_cache(
            Arc::clone(backend),
            repo.storage_settings().clone(),
            SpecVersionBin::V2,
            1,
            100,
        )
    }

    /// A commit that beats GC's repo info write has a kept parent. GC's
    /// retried write keeps it without starting over.
    #[tokio_test]
    async fn gc_keeps_a_commit_that_wins_its_repo_info_write()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let (repo, _) = repo_with_dropped_tip(&backend).await?;
        let repo = Arc::new(repo);
        let made = Arc::new(Mutex::new(Vec::new()));
        let (am, wrapper) = rival_asset_manager(
            &repo,
            &backend,
            1,
            rival_commits(Arc::clone(&repo), Arc::clone(&made)),
        );

        let summary =
            garbage_collect(am, &gc_config(10), &fast_repo_update_retries(3), 10).await?;

        assert_eq!(summary.snapshots_deleted, 2);
        assert_eq!(wrapper.repo_info_writes.load(Ordering::SeqCst), 2);
        assert_eq!(wrapper.listings_of(SNAPSHOTS_FILE_PATH), 1, "GC started over");
        let rival_snap = made.lock().expect("poison lock")[0].clone();
        let repo_info = uncached(&repo, &backend).fetch_repo_info().await?.0;
        assert_eq!(repo_info.resolve_branch("main")?, rival_snap);
        uncached(&repo, &backend).fetch_snapshot(&rival_snap).await?;
        Ok(())
    }

    /// A tag that beats GC's repo info write points to a snapshot GC drops.
    /// GC starts over and keeps it.
    #[tokio_test]
    async fn gc_starts_over_when_a_rival_tags_a_dropped_snapshot()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let (repo, tip) = repo_with_dropped_tip(&backend).await?;
        let repo = Arc::new(repo);
        let rival: Rival = {
            let (repo, tip) = (Arc::clone(&repo), tip.clone());
            Box::new(move || {
                let (repo, tip) = (Arc::clone(&repo), tip.clone());
                Box::pin(async move {
                    repo.create_tag("revived", &tip).await.expect("a rival tag");
                })
            })
        };
        let (am, wrapper) = rival_asset_manager(&repo, &backend, 1, rival);

        let summary =
            garbage_collect(am, &gc_config(10), &fast_repo_update_retries(3), 10).await?;

        assert_eq!(summary.snapshots_deleted, 0);
        assert_eq!(wrapper.listings_of(SNAPSHOTS_FILE_PATH), 2, "GC did not start over");
        let repo_info = uncached(&repo, &backend).fetch_repo_info().await?.0;
        assert_eq!(repo_info.resolve_tag("revived")?, tip);
        uncached(&repo, &backend).fetch_snapshot(&tip).await?;
        Ok(())
    }

    /// GC gives up after `max_tries` lost repo info writes, before deleting
    /// anything.
    #[tokio_test]
    async fn gc_gives_up_after_max_tries_lost_repo_info_writes()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let (repo, tip) = repo_with_dropped_tip(&backend).await?;
        let repo = Arc::new(repo);
        let made = Arc::new(Mutex::new(Vec::new()));
        let (am, wrapper) = rival_asset_manager(
            &repo,
            &backend,
            usize::MAX,
            rival_commits(Arc::clone(&repo), Arc::clone(&made)),
        );

        let res =
            garbage_collect(am, &gc_config(10), &fast_repo_update_retries(3), 10).await;

        assert!(
            matches!(
                res,
                Err(GCError::Repository(RepositoryError {
                    kind: RepositoryErrorKind::RepoUpdateAttemptsLimit(3),
                    ..
                }))
            ),
            "{res:?}"
        );
        assert_eq!(wrapper.repo_info_writes.load(Ordering::SeqCst), 3);
        assert_eq!(wrapper.listings_of(SNAPSHOTS_FILE_PATH), 1, "GC started over");
        uncached(&repo, &backend).fetch_snapshot(&tip).await?;
        Ok(())
    }

    /// GC's repo info write lands after the deadline. GC changed the repository, so
    /// it says that it stopped before the next step.
    #[tokio_test]
    async fn timeout_after_the_repo_info_write_is_not_find_retained()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let (repo, tip) = repo_with_dropped_tip(&backend).await?;
        let timeout = std::time::Duration::from_secs(1);
        let slow: Rival = Box::new(move || Box::pin(tokio::time::sleep(timeout)));
        let (am, wrapper) = rival_asset_manager(&repo, &backend, 1, slow);
        let config = gc_config(10).with_timeout(Some(timeout));

        let summary =
            garbage_collect(am, &config, &fast_repo_update_retries(3), 10).await?;

        assert_eq!(
            summary,
            GCSummary {
                timed_out_phase: Some(GCRunPhase::StorageLeftovers),
                ..Default::default()
            }
        );
        assert_eq!(wrapper.repo_info_writes.load(Ordering::SeqCst), 1);
        let repo_info = uncached(&repo, &backend).fetch_repo_info().await?.0;
        assert!(repo_info.find_snapshot(&tip).is_err());
        uncached(&repo, &backend).fetch_snapshot(&tip).await?;
        Ok(())
    }

    /// The deadline passes while GC is about to retry a lost repo info write.
    /// GC stops without writing, so it changed nothing.
    #[tokio_test]
    async fn timeout_while_retrying_the_repo_info_write_changes_nothing()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let (repo, tip) = repo_with_dropped_tip(&backend).await?;
        let repo = Arc::new(repo);
        let timeout = std::time::Duration::from_secs(1);
        let made = Arc::new(Mutex::new(Vec::new()));
        let rival: Rival = {
            let commit = rival_commits(Arc::clone(&repo), Arc::clone(&made));
            Box::new(move || {
                let committed = commit();
                Box::pin(async move {
                    committed.await;
                    // GC's deadline started before the rival ran
                    tokio::time::sleep(timeout).await;
                })
            })
        };
        let (am, wrapper) = rival_asset_manager(&repo, &backend, 1, rival);
        let config = gc_config(10).with_timeout(Some(timeout));

        let summary =
            garbage_collect(am, &config, &fast_repo_update_retries(3), 10).await?;

        assert_eq!(
            summary,
            GCSummary {
                timed_out_phase: Some(GCRunPhase::FindRetained),
                ..Default::default()
            }
        );
        assert_eq!(wrapper.repo_info_writes.load(Ordering::SeqCst), 1);
        let rival_snap = made.lock().expect("poison lock")[0].clone();
        let repo_info = uncached(&repo, &backend).fetch_repo_info().await?.0;
        assert_eq!(repo_info.resolve_branch("main")?, rival_snap);
        uncached(&repo, &backend).fetch_snapshot(&tip).await?;
        Ok(())
    }
}
