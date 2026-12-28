//! Deleting the Icechunk 2 files of an upgraded repository.

use std::{
    fmt,
    num::NonZeroU16,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::Utc;
use futures::{
    StreamExt as _, TryStreamExt as _,
    future::ready,
    stream::{self, BoxStream},
};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};
use tokio::io::AsyncReadExt as _;
use tracing::{info, warn};

use super::{
    progress::{EdgeHook, Reporting, Summary},
    repo_object::{RepoObject, read_repo_object},
};
use crate::{
    Repository, StorageError,
    format::{
        CONFIG_FILE_PATH, IcechunkResult, MANIFESTS_FILE_PATH, OVERWRITTEN_FILES_PATH,
        SNAPSHOTS_FILE_PATH, SnapshotId, TRANSACTION_LOGS_FILE_PATH, V1_REFS_FILE_PATH,
        format_constants::SpecVersionBin, repo_info::RepoInfo,
    },
    ic3::catalog::snapshots::SnapshotTable,
    migrations::{MigrationError, MigrationErrorKind, MigrationResult},
    ops::deleter::{
        self, DELETE_BATCH_SIZE, DeleteBackoff, DeleteConfig, DeleteError,
        DeleteObserver, DeleteReport,
    },
    repository::{RepositoryErrorKind, RepositoryResult},
    storage::{ListInfo, StorageErrorKind},
};

/// What a cleanup `progress` callback receives.
#[derive(Debug, Clone, PartialEq)]
pub struct CleanupProgress {
    /// Objects are still being listed: the totals are not final.
    pub listing: bool,
    pub objects_done: u64,
    pub objects_total: u64,
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub elapsed: Duration,
    pub remaining: Option<Duration>,
}

pub type CleanupProgressCallback = Arc<dyn Fn(&CleanupProgress) + Send + Sync>;

#[derive(Clone)]
pub struct CleanupOptions {
    pub dry_run: bool,
    pub progress: Option<CleanupProgressCallback>,
    pub log_file: Option<PathBuf>,
    pub progress_interval: Duration,
}

impl CleanupOptions {
    pub fn new(dry_run: bool) -> Self {
        Self {
            dry_run,
            progress: None,
            log_file: None,
            progress_interval: Duration::from_secs(5),
        }
    }
}

impl fmt::Debug for CleanupOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CleanupOptions")
            .field("dry_run", &self.dry_run)
            .field("progress", &self.progress.as_ref().map(|_| "callback"))
            .field("log_file", &self.log_file)
            .field("progress_interval", &self.progress_interval)
            .finish()
    }
}

/// What a cleanup deleted, or would delete, in one directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryReport {
    pub directory: String,
    pub objects: u64,
    pub bytes: u64,
    pub failed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanupReport {
    pub dry_run: bool,
    pub directories: Vec<DirectoryReport>,
    pub elapsed: Duration,
    pub log_file: Option<PathBuf>,
}

/// One kind of Icechunk 2 file.
#[derive(Debug, Clone, Copy)]
enum Target {
    /// The keys directly under `snapshots/` named by a snapshot id. The Icechunk 3
    /// snapshots are below `snapshots/<xx>/<yy>/` and are not listed here.
    V2Snapshots,
    /// Every object under a directory.
    Directory(&'static str),
    /// The object `config.yaml`, which version 1 left.
    ConfigYaml,
}

/// What references before what is referenced.
const TARGETS: [Target; 6] = [
    Target::V2Snapshots,
    Target::Directory(TRANSACTION_LOGS_FILE_PATH),
    Target::Directory(MANIFESTS_FILE_PATH),
    Target::Directory(OVERWRITTEN_FILES_PATH),
    Target::Directory(V1_REFS_FILE_PATH),
    Target::ConfigYaml,
];

impl Target {
    /// Its name in the report.
    fn name(self) -> String {
        match self {
            Target::V2Snapshots => format!("{SNAPSHOTS_FILE_PATH}/"),
            Target::Directory(directory) => format!("{directory}/"),
            Target::ConfigYaml => CONFIG_FILE_PATH.to_string(),
        }
    }

    /// The prefix the ids of its objects are relative to.
    fn prefix(self) -> &'static str {
        match self {
            Target::V2Snapshots => SNAPSHOTS_FILE_PATH,
            Target::Directory(directory) => directory,
            Target::ConfigYaml => "",
        }
    }
}

const DELETES_IN_FLIGHT: NonZeroU16 = NonZeroU16::new(10).unwrap();
const CONSECUTIVE_DELETE_FAILURES: NonZeroU16 = NonZeroU16::new(50).unwrap();

fn delete_config() -> DeleteConfig {
    DeleteConfig {
        max_in_flight: DELETES_IN_FLIGHT,
        max_consecutive_failures: CONSECUTIVE_DELETE_FAILURES,
        backoff: DeleteBackoff::default(),
        dry_run: false,
        deadline: None,
    }
}

fn delete_error(error: DeleteError) -> MigrationError {
    match error {
        DeleteError::Repository(error) => error.inject(),
        DeleteError::DeletesFailing { prefix, last_error } => {
            MigrationError::capture(MigrationErrorKind::CleanupDeletesFailing {
                prefix,
                last_error,
            })
        }
    }
}

/// What a cleanup has listed and deleted. Written by the cleanup and by the deleter
/// task, read by the reporter.
struct Counters {
    started: Instant,
    listing: AtomicBool,
    objects_total: AtomicU64,
    bytes_total: AtomicU64,
    objects_done: AtomicU64,
    bytes_done: AtomicU64,
    /// The rate of the estimate is measured from here.
    deletes_began: OnceLock<Instant>,
    on_listed: OnceLock<EdgeHook>,
}

impl fmt::Debug for Counters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Counters")
            .field("listing", &self.listing)
            .field("objects_total", &self.objects_total)
            .field("objects_done", &self.objects_done)
            .finish_non_exhaustive()
    }
}

impl Counters {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: Instant::now(),
            listing: AtomicBool::new(true),
            objects_total: AtomicU64::new(0),
            bytes_total: AtomicU64::new(0),
            objects_done: AtomicU64::new(0),
            bytes_done: AtomicU64::new(0),
            deletes_began: OnceLock::new(),
            on_listed: OnceLock::new(),
        })
    }

    /// Set once, by the reporting of the call.
    fn on_listed(&self, hook: EdgeHook) {
        let _ = self.on_listed.set(hook);
    }

    fn found(&self, object: &ListInfo<String>) {
        self.objects_total.fetch_add(1, Ordering::Relaxed);
        self.bytes_total.fetch_add(object.size_bytes, Ordering::Relaxed);
    }

    /// The totals are final.
    fn listed(&self) {
        self.listing.store(false, Ordering::Relaxed);
        if let Some(hook) = self.on_listed.get() {
            hook();
        }
    }

    fn deleting(&self, now: Instant) {
        // set once: a second call keeps the first instant
        let _ = self.deletes_began.set(now);
    }

    fn done(&self) -> (u64, u64) {
        (
            self.objects_done.load(Ordering::Relaxed),
            self.bytes_done.load(Ordering::Relaxed),
        )
    }

    fn set_done(&self, objects: u64, bytes: u64) {
        self.objects_done.store(objects, Ordering::Relaxed);
        self.bytes_done.store(bytes, Ordering::Relaxed);
    }

    fn progress(&self) -> CleanupProgress {
        self.progress_at(Instant::now())
    }

    fn progress_at(&self, now: Instant) -> CleanupProgress {
        let (objects_done, bytes_done) = self.done();
        let objects_total = self.objects_total.load(Ordering::Relaxed);
        let remaining = self.deletes_began.get().and_then(|began| {
            if objects_done == 0 {
                return None;
            }
            let left = objects_total.saturating_sub(objects_done);
            let spent = now.saturating_duration_since(*began);
            Some(spent.mul_f64(left as f64 / objects_done as f64))
        });
        CleanupProgress {
            listing: self.listing.load(Ordering::Relaxed),
            objects_done,
            objects_total,
            bytes_done,
            bytes_total: self.bytes_total.load(Ordering::Relaxed),
            elapsed: now.saturating_duration_since(self.started),
            remaining,
        }
    }
}

/// What the caller sees when a cleanup ends.
fn summary(report: &CleanupReport) -> Summary {
    let total = |field: fn(&DirectoryReport) -> u64| {
        report.directories.iter().map(field).sum::<u64>()
    };
    let objects = total(|entry| entry.objects);
    let bytes = total(|entry| entry.bytes);
    let failed = total(|entry| entry.failed);
    let mut lines: Vec<String> = report
        .directories
        .iter()
        .filter(|entry| entry.objects > 0 || entry.failed > 0)
        .map(|entry| {
            let failed = if entry.failed > 0 {
                format!(", {} not deleted", entry.failed)
            } else {
                String::new()
            };
            format!(
                "{}: {} objects, {} bytes{failed}",
                entry.directory, entry.objects, entry.bytes
            )
        })
        .collect();
    if let Some(log_file) = &report.log_file {
        lines.push(format!("Logs: {}", log_file.display()));
    }
    let took = report.elapsed.as_secs_f64();
    let (ok, headline) = if report.dry_run {
        (
            true,
            format!(
                "Dry run: {objects} Icechunk 2 objects ({bytes} bytes) would be deleted. Nothing was deleted. Run delete_icechunk_2_files without dry_run (`icechunk repo delete-icechunk-2-files` without `--dry-run` on the command line) to delete them."
            ),
        )
    } else if failed > 0 {
        (
            false,
            format!(
                "{objects} Icechunk 2 objects were deleted in {took:.1} s and {failed} could not be deleted. The Icechunk 3 repository is not affected. Run delete_icechunk_2_files again (`icechunk repo delete-icechunk-2-files` on the command line) to delete the rest."
            ),
        )
    } else {
        (
            true,
            format!(
                "{objects} Icechunk 2 objects ({bytes} bytes) were deleted in {took:.1} s. The chunks Icechunk 2 wrote stay: the Icechunk 3 repository reads them."
            ),
        )
    };
    Summary { ok, headline, lines }
}

/// The snapshots of the Icechunk 2 repo info that the Icechunk 3 repository doesn't
/// have, sorted.
async fn only_on_the_icechunk_2_side(
    repo: &Repository,
    info: &RepoInfo,
) -> MigrationResult<Vec<SnapshotId>> {
    let ids = info
        .all_snapshots()
        .inject()?
        .map(|snapshot| snapshot.map(|snapshot| snapshot.id))
        .collect::<IcechunkResult<Vec<SnapshotId>>>()
        .inject()?;
    let asset_manager = repo.asset_manager();
    let v3 = asset_manager.fetch_current_repo_info_v3().await.inject()?;
    let mut table = SnapshotTable::new(Arc::clone(asset_manager), &v3.data);
    let mut missing = Vec::new();
    for id in ids {
        if table.get(&id).await.inject()?.is_none() {
            missing.push(id);
        }
    }
    missing.sort();
    Ok(missing)
}

/// Fails unless `repo` is spec version 3 and its `repo` object is the replaced one.
async fn require_upgraded(repo: &Repository) -> MigrationResult<()> {
    if repo.spec_version() != SpecVersionBin::V3 {
        return Err(MigrationErrorKind::NotUpgraded).capture();
    }
    let repo_object = read_repo_object(repo.storage().as_ref(), &repo.storage_context())
        .await
        .inject()?;
    match repo_object {
        RepoObject::Replaced { .. } => Ok(()),
        RepoObject::Missing => Err(MigrationErrorKind::NotUpgraded).capture(),
        RepoObject::V2 { info, .. } => {
            let snapshots = only_on_the_icechunk_2_side(repo, &info).await?;
            Err(MigrationErrorKind::WriteAfterSwitch { snapshots }).capture()
        }
    }
}

/// `config.yaml` as a listed object, `None` if there is none. It is read: a GET is
/// the only way to learn the size of one object.
async fn config_yaml(repo: &Repository) -> MigrationResult<Option<ListInfo<String>>> {
    let read =
        repo.storage().get_object(&repo.storage_context(), CONFIG_FILE_PATH, None).await;
    match read {
        Ok(mut reader) => {
            let mut bytes = Vec::new();
            reader
                .read_to_end(&mut bytes)
                .await
                .map_err(RepositoryErrorKind::IOError)
                .capture()?;
            Ok(Some(ListInfo {
                id: CONFIG_FILE_PATH.to_string(),
                created_at: Utc::now(),
                size_bytes: bytes.len() as u64,
            }))
        }
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => Ok(None),
        Err(error) => Err(error.inject()),
    }
}

/// The objects of `target`, their ids relative to [`Target::prefix`].
async fn objects<'a>(
    repo: &'a Repository,
    target: Target,
) -> MigrationResult<BoxStream<'a, RepositoryResult<ListInfo<String>>>> {
    if matches!(target, Target::ConfigYaml) {
        let object = config_yaml(repo).await?;
        return Ok(stream::iter(object.map(Ok)).boxed());
    }
    let listed = repo
        .storage()
        .list_objects(&repo.storage_context(), target.prefix())
        .await
        .inject()?;
    let only_snapshot_ids = matches!(target, Target::V2Snapshots);
    Ok(listed
        .map(|object| -> RepositoryResult<ListInfo<String>> { object.inject() })
        .try_filter(move |object| {
            ready(
                !only_snapshot_ids
                    || SnapshotId::from_canonical_str(&object.id).is_some(),
            )
        })
        .boxed())
}

/// Counts the objects and bytes of every target.
async fn survey(
    repo: &Repository,
    counters: &Counters,
) -> MigrationResult<Vec<DirectoryReport>> {
    let mut found = Vec::with_capacity(TARGETS.len());
    for target in TARGETS {
        let mut entry =
            DirectoryReport { directory: target.name(), objects: 0, bytes: 0, failed: 0 };
        let mut listed = objects(repo, target).await?;
        while let Some(object) = listed.try_next().await.inject()? {
            entry.objects += 1;
            entry.bytes += object.size_bytes;
            counters.found(&object);
        }
        info!(
            directory = %entry.directory,
            objects = entry.objects,
            bytes = entry.bytes,
            "Listed Icechunk 2 files"
        );
        found.push(entry);
    }
    Ok(found)
}

/// Lists `target` again and deletes what the listing yields.
async fn delete_target(
    repo: &Repository,
    target: Target,
    counters: &Arc<Counters>,
) -> MigrationResult<DeleteReport> {
    let (objects_before, bytes_before) = counters.done();
    let observer: DeleteObserver = {
        let counters = Arc::clone(counters);
        Arc::new(move |objects, bytes| {
            counters.set_done(objects_before + objects, bytes_before + bytes);
        })
    };
    let listed = objects(repo, target).await?;
    let report = deleter::delete_listed_observed(
        repo.asset_manager(),
        delete_config(),
        target.prefix(),
        DELETE_BATCH_SIZE,
        listed,
        |_| true,
        Some(observer),
    )
    .await
    .map_err(delete_error)?;
    counters.set_done(
        objects_before + report.deleted_objects,
        bytes_before + report.deleted_bytes,
    );
    Ok(report)
}

/// Lists, then deletes unless `dry_run`. Returns what was found in a dry run, and
/// what was deleted and what failed otherwise.
async fn clean(
    repo: &Repository,
    dry_run: bool,
    counters: &Arc<Counters>,
) -> MigrationResult<Vec<DirectoryReport>> {
    let found = survey(repo, counters).await?;
    counters.listed();
    if dry_run {
        return Ok(found);
    }
    counters.deleting(Instant::now());
    let mut deleted = Vec::with_capacity(found.len());
    for (target, found) in TARGETS.into_iter().zip(found) {
        let report = if found.objects == 0 {
            DeleteReport::default()
        } else {
            delete_target(repo, target, counters).await?
        };
        if report.failed_objects > 0 {
            warn!(
                directory = %found.directory,
                failed = report.failed_objects,
                errors = ?report.errors,
                "Some Icechunk 2 files could not be deleted"
            );
        }
        deleted.push(DirectoryReport {
            directory: found.directory,
            objects: report.deleted_objects,
            bytes: report.deleted_bytes,
            failed: report.failed_objects,
        });
    }
    Ok(deleted)
}

/// Deletes the Icechunk 2 files of a repository that was upgraded to Icechunk 3: the
/// Icechunk 2 snapshots, `manifests/`, `transactions/`, `overwritten/`, and the
/// version 1 leftovers `refs/` and `config.yaml`. Chunks, the `repo` object and
/// everything Icechunk 3 wrote stay. The repo info is not changed.
///
/// With `options.dry_run` nothing is deleted and the report holds what a real run
/// would delete. A run can be interrupted and run again.
///
/// Fails with `NotUpgraded` on a repository that was not upgraded, and with
/// `WriteAfterSwitch` when an Icechunk 2 client wrote after the switch. In both
/// cases nothing is deleted.
///
/// While a progress display is shown (on a terminal, without `options.progress`) or
/// when `options.log_file` is given, the call sends the logs to a file. If the
/// process has no tracing subscriber then, the call installs Icechunk's global one
/// (`icechunk::initialize_tracing`), which stays after the call: setting another
/// global subscriber later fails (`tracing_subscriber`'s `init()` panics).
pub async fn delete_icechunk_2_files(
    repo: &Repository,
    options: CleanupOptions,
) -> MigrationResult<CleanupReport> {
    let started = Instant::now();
    require_upgraded(repo).await?;
    if !options.dry_run && !repo.storage().can_write().await.inject()? {
        return Err(MigrationErrorKind::CleanupStorageReadOnly).capture();
    }

    let counters = Counters::new();
    let now: Arc<dyn Fn() -> CleanupProgress + Send + Sync> = {
        let counters = Arc::clone(&counters);
        Arc::new(move || counters.progress())
    };
    let title = if options.dry_run {
        format!("Listing the Icechunk 2 files of {}", repo.storage())
    } else {
        format!("Deleting the Icechunk 2 files of {}", repo.storage())
    };
    let reporting = Reporting::start_cleanup(title, &options, now);
    counters.on_listed(reporting.edge_hook());
    let log_file = reporting.log_file().map(Path::to_path_buf);

    match clean(repo, options.dry_run, &counters).await {
        Ok(directories) => {
            let report = CleanupReport {
                dry_run: options.dry_run,
                directories,
                elapsed: started.elapsed(),
                log_file,
            };
            reporting.finish(&summary(&report));
            Ok(report)
        }
        Err(error) => {
            reporting.finish(&Summary {
                ok: false,
                headline: format!("The cleanup stopped: {error}"),
                lines: Vec::new(),
            });
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use bytes::Bytes;
    use icechunk_macros::tokio_test;
    use serde_json::json;

    use super::*;
    use crate::{
        Repository, Storage,
        format::{
            CHUNKS_FILE_PATH, ChunkIndices, Path, REPO_INFO_FILE_PATH,
            manifest::ChunkPayload, snapshot::ArrayShape,
        },
        migrations::v2_to_v3::repo_object::{
            Replace, RepoObject, read_repo_object, replace_repo_object,
        },
        new_in_memory_storage,
        repository::VersionInfo,
        storage::{
            DeleteObjectsResult, Settings, StorageContext, StorageResult, WriteHint,
            intercepting::{Intercept, InterceptingStorage},
        },
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// What [`upgraded`] builds.
    struct Upgraded {
        storage: Arc<dyn Storage + Send + Sync>,
        /// The Icechunk 3 repository.
        repo: Repository,
        /// The Icechunk 2 commits, sorted. The initial snapshot is left out.
        v2_commits: Vec<SnapshotId>,
        /// The `repo` object before it was replaced.
        v2_repo_object: Bytes,
        /// The `repo` object of the new Icechunk 2 repository: only the initial
        /// snapshot, which the Icechunk 3 repository has too.
        v2_initial_repo_object: Bytes,
        /// The key of the chunk Icechunk 2 wrote.
        chunk_key: String,
    }

    fn group() -> Bytes {
        Bytes::from_static(br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#)
    }

    async fn get(
        storage: &Arc<dyn Storage + Send + Sync>,
        key: &str,
    ) -> TestResult<Bytes> {
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let mut reader = storage.get_object(&ctx, key, None).await?;
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await?;
        Ok(bytes.into())
    }

    async fn put(
        storage: &Arc<dyn Storage + Send + Sync>,
        key: &str,
        bytes: Bytes,
    ) -> TestResult {
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        storage.put_object(&ctx, key, bytes, None, Vec::new(), WriteHint::Atomic).await?;
        Ok(())
    }

    /// Every key in storage with its size, sorted.
    async fn stored(
        storage: &Arc<dyn Storage + Send + Sync>,
    ) -> TestResult<Vec<(String, u64)>> {
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let mut objects: Vec<(String, u64)> = storage
            .list_objects(&ctx, "")
            .await?
            .map_ok(|object| {
                (object.id.trim_start_matches('/').to_string(), object.size_bytes)
            })
            .try_collect()
            .await?;
        objects.sort();
        Ok(objects)
    }

    /// The rule of the design, written apart from the code under test.
    fn is_icechunk_2_file(key: &str) -> bool {
        let flat_snapshot =
            key.strip_prefix("snapshots/").is_some_and(|name| !name.contains('/'));
        flat_snapshot
            || ["manifests/", "transactions/", "overwritten/", "refs/"]
                .iter()
                .any(|directory| key.starts_with(directory))
            || key == "config.yaml"
    }

    /// The report of a run that deletes, or would delete, every Icechunk 2 file among
    /// `objects`.
    fn expected(objects: &[(String, u64)]) -> Vec<DirectoryReport> {
        [
            "snapshots/",
            "transactions/",
            "manifests/",
            "overwritten/",
            "refs/",
            "config.yaml",
        ]
        .iter()
        .map(|directory| {
            let sizes: Vec<u64> = objects
                .iter()
                .filter(|(key, _)| key.starts_with(directory) && is_icechunk_2_file(key))
                .map(|(_, size)| *size)
                .collect();
            DirectoryReport {
                directory: (*directory).to_string(),
                objects: sizes.len() as u64,
                bytes: sizes.iter().sum(),
                failed: 0,
            }
        })
        .collect()
    }

    fn remaining(objects: &[(String, u64)]) -> Vec<(String, u64)> {
        objects.iter().filter(|(key, _)| !is_icechunk_2_file(key)).cloned().collect()
    }

    fn entry<'a>(report: &'a CleanupReport, directory: &str) -> &'a DirectoryReport {
        report
            .directories
            .iter()
            .find(|entry| entry.directory == directory)
            .unwrap_or_else(|| panic!("no entry for {directory}"))
    }

    /// The state the switch leaves: an Icechunk 2 repository with two commits and one
    /// stored chunk, its `repo` object replaced, and an Icechunk 3 repository over the
    /// same storage with a commit of its own. Version 1 leftovers and one backup are put
    /// by hand.
    async fn upgraded() -> TestResult<Upgraded> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let v2 = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        let v2_initial_repo_object = get(&storage, REPO_INFO_FILE_PATH).await?;
        let mut session = v2.writable_session("main").await?;
        session.add_group(Path::root(), group()).await?;
        let first = session.commit("root").execute().await?;

        let mut session = v2.writable_session("main").await?;
        let path = Path::new("/a")?;
        let meta = serde_json::to_vec(&json!({
            "zarr_format": 3, "node_type": "array", "shape": [4], "data_type": "int32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
        }))?;
        let shape = ArrayShape::new([(4, 4)]).expect("shape");
        session.add_array(path.clone(), shape, None, meta.into()).await?;
        // above the inline threshold, so the chunk is an object of its own
        let coords = ChunkIndices(vec![0]);
        let payload =
            session.get_chunk_writer(&path, &coords)?(Bytes::from(vec![7u8; 1024]))
                .await?;
        let ChunkPayload::Ref(chunk) = &payload else { panic!("an Icechunk 2 chunk") };
        let chunk_key = format!("{CHUNKS_FILE_PATH}/{}", chunk.id);
        session.set_chunk_ref(path, coords, Some(payload.clone())).await?;
        let second = session.commit("array").execute().await?;

        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let v2_repo_object = get(&storage, REPO_INFO_FILE_PATH).await?;
        let RepoObject::V2 { info, version } =
            read_repo_object(storage.as_ref(), &ctx).await?
        else {
            panic!("an Icechunk 2 repo info")
        };
        let Replace::Done =
            replace_repo_object(storage.as_ref(), &ctx, &info, &version, 3).await?
        else {
            panic!("nobody else writes")
        };

        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V3)
            .check_clean_root(false)
            .execute()
            .await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group()).await?;
        session.add_group(Path::new("/after")?, group()).await?;
        session.commit("after the switch").execute().await?;

        for key in
            ["refs/branch.main/ref.json", "config.yaml", "overwritten/left-by-hand"]
        {
            put(&storage, key, Bytes::from_static(b"left")).await?;
        }

        let mut v2_commits = vec![first, second];
        v2_commits.sort();
        Ok(Upgraded {
            storage,
            repo,
            v2_commits,
            v2_repo_object,
            v2_initial_repo_object,
            chunk_key,
        })
    }

    #[tokio_test]
    async fn a_dry_run_reports_and_deletes_nothing() -> TestResult {
        let u = upgraded().await?;
        let before = stored(&u.storage).await?;

        let report = delete_icechunk_2_files(&u.repo, CleanupOptions::new(true)).await?;
        assert!(report.dry_run);
        assert_eq!(report.directories, expected(&before));
        assert_eq!(stored(&u.storage).await?, before);

        // the initial snapshot and the two commits
        assert_eq!(entry(&report, "snapshots/").objects, 3);
        assert!(entry(&report, "transactions/").objects >= 1);
        assert!(entry(&report, "manifests/").objects >= 1);
        assert!(entry(&report, "overwritten/").objects >= 1);
        assert_eq!(entry(&report, "refs/").objects, 1);
        let config_yaml = entry(&report, "config.yaml");
        assert_eq!((config_yaml.objects, config_yaml.bytes), (1, 4));
        Ok(())
    }

    #[tokio_test]
    async fn the_icechunk_2_files_are_deleted_and_the_rest_stays() -> TestResult {
        let u = upgraded().await?;
        let before = stored(&u.storage).await?;

        let report = delete_icechunk_2_files(&u.repo, CleanupOptions::new(false)).await?;
        assert!(!report.dry_run);
        assert_eq!(report.directories, expected(&before));
        let after = stored(&u.storage).await?;
        assert_eq!(after, remaining(&before));

        let keys: Vec<&str> = after.iter().map(|(key, _)| key.as_str()).collect();
        assert!(keys.contains(&REPO_INFO_FILE_PATH));
        assert!(keys.contains(&u.chunk_key.as_str()));
        // the Icechunk 3 snapshots stay, under their fan-out directories
        assert!(keys.iter().any(|key| key.starts_with("snapshots/")));

        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let repo_object = read_repo_object(u.storage.as_ref(), &ctx).await?;
        assert!(matches!(repo_object, RepoObject::Replaced { .. }));

        let reopened = Repository::open(Arc::clone(&u.storage)).execute().await?;
        assert_eq!(reopened.spec_version(), SpecVersionBin::V3);
        let session = reopened
            .readonly_session(&VersionInfo::BranchTipRef("main".to_string()))
            .await?;
        session.get_node(&Path::new("/after")?).await?;

        // a second run has nothing to do
        let again = delete_icechunk_2_files(&u.repo, CleanupOptions::new(false)).await?;
        assert_eq!(again.directories, expected(&after));
        assert!(again.directories.iter().all(|entry| entry.objects == 0));
        assert_eq!(stored(&u.storage).await?, after);
        Ok(())
    }

    #[tokio_test]
    async fn a_write_after_the_switch_is_refused() -> TestResult {
        let u = upgraded().await?;
        // what a stalled Icechunk 2 writer does on a store without conditional writes
        put(&u.storage, REPO_INFO_FILE_PATH, u.v2_repo_object.clone()).await?;
        let before = stored(&u.storage).await?;

        for dry_run in [true, false] {
            let error = delete_icechunk_2_files(&u.repo, CleanupOptions::new(dry_run))
                .await
                .expect_err("refused");
            let MigrationErrorKind::WriteAfterSwitch { snapshots } = error.kind() else {
                panic!("{error}")
            };
            assert_eq!(snapshots, &u.v2_commits);
            let text = error.to_string();
            assert!(text.contains(&u.v2_commits[0].to_string()), "{text}");
            assert!(text.contains("Nothing was deleted"), "{text}");
        }
        assert_eq!(stored(&u.storage).await?, before);
        Ok(())
    }

    #[tokio_test]
    async fn a_write_after_the_switch_without_commits_is_refused() -> TestResult {
        let u = upgraded().await?;
        // an Icechunk 2 repo info whose snapshots the Icechunk 3 repository all has
        put(&u.storage, REPO_INFO_FILE_PATH, u.v2_initial_repo_object.clone()).await?;
        let before = stored(&u.storage).await?;

        for dry_run in [true, false] {
            let error = delete_icechunk_2_files(&u.repo, CleanupOptions::new(dry_run))
                .await
                .expect_err("refused");
            let MigrationErrorKind::WriteAfterSwitch { snapshots } = error.kind() else {
                panic!("{error}")
            };
            assert!(snapshots.is_empty());
            let text = error.to_string();
            assert!(text.contains("no commits are missing"), "{text}");
            assert!(text.contains("Nothing was deleted"), "{text}");
            assert!(!text.contains(": ."), "{text}");
        }
        assert_eq!(stored(&u.storage).await?, before);
        Ok(())
    }

    #[tokio_test]
    async fn a_repository_that_was_not_upgraded_is_refused() -> TestResult {
        for spec_version in [SpecVersionBin::V2, SpecVersionBin::V3] {
            let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
            let repo = Repository::create(Arc::clone(&storage))
                .spec_version(spec_version)
                .execute()
                .await?;
            let before = stored(&storage).await?;
            let error = delete_icechunk_2_files(&repo, CleanupOptions::new(false))
                .await
                .expect_err("refused");
            assert!(
                matches!(error.kind(), MigrationErrorKind::NotUpgraded),
                "{spec_version:?}: {error}"
            );
            assert_eq!(stored(&storage).await?, before);
        }
        Ok(())
    }

    #[derive(Debug)]
    struct ReadOnly;

    #[async_trait]
    impl Intercept for ReadOnly {
        async fn can_write(
            &self,
            _backend: &(dyn Storage + Send + Sync),
        ) -> StorageResult<bool> {
            Ok(false)
        }
    }

    #[tokio_test]
    async fn a_read_only_storage_allows_only_the_dry_run() -> TestResult {
        let u = upgraded().await?;
        let before = stored(&u.storage).await?;
        let read_only: Arc<dyn Storage + Send + Sync> =
            InterceptingStorage::new(Arc::clone(&u.storage), Arc::new(ReadOnly));
        let repo = Repository::open(read_only).execute().await?;

        let report = delete_icechunk_2_files(&repo, CleanupOptions::new(true)).await?;
        assert_eq!(report.directories, expected(&before));
        let error = delete_icechunk_2_files(&repo, CleanupOptions::new(false))
            .await
            .expect_err("refused");
        assert!(
            matches!(error.kind(), MigrationErrorKind::CleanupStorageReadOnly),
            "{error}"
        );
        assert_eq!(stored(&u.storage).await?, before);
        Ok(())
    }

    /// Fails every delete under one prefix.
    #[derive(Debug)]
    struct FailingDeletes {
        prefix: &'static str,
    }

    #[async_trait]
    impl Intercept for FailingDeletes {
        async fn delete_batch(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            prefix: &str,
            batch: Vec<(String, u64)>,
        ) -> StorageResult<DeleteObjectsResult> {
            if prefix == self.prefix {
                return Err(StorageError::capture(StorageErrorKind::Other(
                    "injected delete failure".to_string(),
                )));
            }
            backend.delete_batch(ctx, prefix, batch).await
        }
    }

    #[tokio_test]
    async fn failed_deletes_are_reported_and_a_second_run_finishes() -> TestResult {
        let u = upgraded().await?;
        let before = stored(&u.storage).await?;
        let manifests = entry(
            &CleanupReport {
                dry_run: true,
                directories: expected(&before),
                elapsed: Duration::ZERO,
                log_file: None,
            },
            "manifests/",
        )
        .clone();
        assert!(manifests.objects >= 1);

        let flaky: Arc<dyn Storage + Send + Sync> = InterceptingStorage::new(
            Arc::clone(&u.storage),
            Arc::new(FailingDeletes { prefix: MANIFESTS_FILE_PATH }),
        );
        let repo = Repository::open(flaky).execute().await?;
        let report = delete_icechunk_2_files(&repo, CleanupOptions::new(false)).await?;
        let failed = entry(&report, "manifests/");
        assert_eq!(
            (failed.objects, failed.bytes, failed.failed),
            (0, 0, manifests.objects)
        );
        for directory in ["snapshots/", "transactions/", "overwritten/", "refs/"] {
            let done = entry(&report, directory);
            assert!(done.objects >= 1 && done.failed == 0, "{directory}");
        }

        // only the manifests are left
        let report = delete_icechunk_2_files(&u.repo, CleanupOptions::new(false)).await?;
        assert_eq!(entry(&report, "manifests/"), &manifests);
        assert_eq!(entry(&report, "snapshots/").objects, 0);
        assert_eq!(stored(&u.storage).await?, remaining(&before));
        Ok(())
    }

    #[test]
    fn deletes_that_keep_failing_say_to_run_again() {
        let error = delete_error(DeleteError::DeletesFailing {
            prefix: "manifests".to_string(),
            last_error: "access denied".to_string(),
        });
        assert!(
            matches!(error.kind(), MigrationErrorKind::CleanupDeletesFailing { .. }),
            "{error}"
        );
        let text = error.to_string();
        assert!(text.contains("manifests") && text.contains("access denied"), "{text}");
        assert!(text.contains("is not affected"), "{text}");
        assert!(text.contains("Run delete_icechunk_2_files again"), "{text}");
    }

    fn object(size: u64) -> ListInfo<String> {
        ListInfo { id: "x".to_string(), created_at: Utc::now(), size_bytes: size }
    }

    #[test]
    fn the_estimate_follows_the_delete_rate() {
        let counters = Counters::new();
        for _ in 0..4 {
            counters.found(&object(10));
        }
        let listing = counters.progress();
        assert!(listing.listing);
        assert_eq!((listing.objects_total, listing.bytes_total), (4, 40));
        assert_eq!((listing.objects_done, listing.bytes_done), (0, 0));
        assert_eq!(listing.remaining, None);

        counters.listed();
        let began = Instant::now();
        counters.deleting(began);
        // nothing deleted yet: no rate, no estimate
        let waiting = counters.progress_at(began + Duration::from_secs(1));
        assert!(!waiting.listing);
        assert_eq!(waiting.remaining, None);

        // one object in two seconds: three more take six
        counters.set_done(1, 10);
        let running = counters.progress_at(began + Duration::from_secs(2));
        assert_eq!((running.objects_done, running.bytes_done), (1, 10));
        assert_eq!(running.remaining, Some(Duration::from_secs(6)));

        counters.set_done(4, 40);
        let done = counters.progress_at(began + Duration::from_secs(8));
        assert_eq!(done.remaining, Some(Duration::ZERO));
        assert!(done.elapsed >= Duration::from_secs(8));
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn the_callback_hears_the_end_of_the_listing() {
        use std::sync::Mutex;

        let seen: Arc<Mutex<Vec<CleanupProgress>>> = Arc::default();
        let sink = Arc::clone(&seen);
        let mut options = CleanupOptions::new(false);
        options.progress_interval = Duration::from_secs(3600);
        options.progress = Some(Arc::new(move |p| sink.lock().unwrap().push(p.clone())));
        let counters = Counters::new();
        let now: Arc<dyn Fn() -> CleanupProgress + Send + Sync> = {
            let counters = Arc::clone(&counters);
            Arc::new(move || counters.progress())
        };
        let reporting = Reporting::start_cleanup("t".to_string(), &options, now);
        counters.on_listed(reporting.edge_hook());
        counters.found(&object(10));
        counters.listed();
        counters.set_done(1, 10);
        reporting.finish(&Summary {
            ok: true,
            headline: "done".to_string(),
            lines: vec![],
        });

        let seen: Vec<(bool, u64, u64)> = seen
            .lock()
            .unwrap()
            .iter()
            .map(|p| (p.listing, p.objects_total, p.objects_done))
            .collect();
        assert_eq!(seen, [(true, 0, 0), (false, 1, 0), (false, 1, 1)]);
    }

    #[tokio_test]
    async fn the_counters_end_at_what_was_deleted() -> TestResult {
        let u = upgraded().await?;
        let before = stored(&u.storage).await?;
        let want = expected(&before);
        let total_objects: u64 = want.iter().map(|entry| entry.objects).sum();
        let total_bytes: u64 = want.iter().map(|entry| entry.bytes).sum();

        // a dry run only lists
        let counters = Counters::new();
        let found = clean(&u.repo, true, &counters).await?;
        assert_eq!(found, want);
        let progress = counters.progress();
        assert!(!progress.listing);
        assert_eq!(
            (progress.objects_total, progress.bytes_total),
            (total_objects, total_bytes)
        );
        assert_eq!((progress.objects_done, progress.remaining), (0, None));

        let counters = Counters::new();
        let deleted = clean(&u.repo, false, &counters).await?;
        assert_eq!(deleted, want);
        let progress = counters.progress();
        assert!(!progress.listing);
        assert_eq!(
            (progress.objects_done, progress.bytes_done),
            (total_objects, total_bytes)
        );
        assert_eq!(
            (progress.objects_total, progress.bytes_total),
            (total_objects, total_bytes)
        );
        assert_eq!(progress.remaining, Some(Duration::ZERO));
        Ok(())
    }

    #[test]
    fn the_summary_says_what_happened_and_what_to_do() {
        let entry = |directory: &str, objects, bytes, failed| DirectoryReport {
            directory: directory.to_string(),
            objects,
            bytes,
            failed,
        };
        let report = |dry_run, manifests_failed| CleanupReport {
            dry_run,
            directories: vec![
                entry("snapshots/", 3, 300, 0),
                entry("manifests/", 2, 2_000, manifests_failed),
                entry("refs/", 0, 0, 0),
            ],
            elapsed: Duration::from_millis(1_500),
            log_file: Some(PathBuf::from("/tmp/cleanup.log")),
        };

        let dry = summary(&report(true, 0));
        assert!(dry.ok);
        assert!(dry.headline.contains("5 Icechunk 2 objects"), "{}", dry.headline);
        assert!(dry.headline.contains("Nothing was deleted"), "{}", dry.headline);
        assert!(dry.headline.contains("without dry_run"), "{}", dry.headline);
        assert!(dry.headline.contains("without `--dry-run`"), "{}", dry.headline);
        assert_eq!(
            dry.lines,
            [
                "snapshots/: 3 objects, 300 bytes",
                "manifests/: 2 objects, 2000 bytes",
                "Logs: /tmp/cleanup.log",
            ]
        );

        let done = summary(&report(false, 0));
        assert!(done.ok);
        assert!(done.headline.contains("were deleted in 1.5 s"), "{}", done.headline);
        assert!(done.headline.contains("The chunks"), "{}", done.headline);

        let partial = summary(&report(false, 7));
        assert!(!partial.ok);
        assert!(
            partial.headline.contains("7 could not be deleted"),
            "{}",
            partial.headline
        );
        assert!(partial.headline.contains("is not affected"), "{}", partial.headline);
        assert!(
            partial.headline.contains("Run delete_icechunk_2_files again"),
            "{}",
            partial.headline
        );
        assert!(
            partial.headline.contains("icechunk repo delete-icechunk-2-files"),
            "{}",
            partial.headline
        );
        assert_eq!(partial.lines[1], "manifests/: 2 objects, 2000 bytes, 7 not deleted");
    }

    /// Only under nextest: it installs the process-wide subscriber, one process per
    /// test. Not `tokio_test`, whose `test_log` would install its own first.
    #[cfg(feature = "logs")]
    #[test]
    fn the_report_names_the_log_file() -> TestResult {
        if std::env::var_os("NEXTEST").is_none() {
            return Ok(());
        }
        crate::initialize_tracing(Some("error"));
        let dir = tempfile::tempdir()?;
        let log_file = dir.path().join("cleanup.log");
        let report = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let u = upgraded().await?;
                let options = CleanupOptions {
                    log_file: Some(log_file.clone()),
                    ..CleanupOptions::new(true)
                };
                TestResult::Ok(delete_icechunk_2_files(&u.repo, options).await?)
            })?;
        assert_eq!(report.log_file, Some(log_file.clone()));
        let text = std::fs::read_to_string(&log_file)?;
        assert!(text.contains("Listing the Icechunk 2 files"), "{text}");
        assert!(text.contains("would be deleted"), "{text}");
        Ok(())
    }
}
