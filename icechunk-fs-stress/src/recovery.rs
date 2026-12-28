//! What `verify` does to the repository after checking it: a timed recovery
//! write through whatever the run left behind, then aging and sweeping the
//! storage's leftovers, after which the storage root must hold only Icechunk 3's
//! directories and `recent`, with no temporary file of the storage anywhere.

use std::{
    ffi::OsStr,
    fs::{self, FileType},
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use anyhow::Context as _;
use chrono::Utc;
use icechunk::{
    format::{
        ChunkId, SnapshotId,
        v3::ids::{
            CATALOG_ROOTS_DIR, CHUNK_REFS_DIR, CHUNKS_DIR, NODES_DIR, RECENT,
            SNAPSHOTS_DIR, WriterId, chunk_name, fanout_path, snapshot_path,
        },
    },
    storage::{Settings, StorageContext},
};
use icechunk_fs::fault_injection::is_temporary_name;
use uuid::Uuid;

use crate::{
    config::{Mode, RunConfig, WorkerId},
    layout::{RunRoot, VERIFY_TAG},
    log::{LogWriter, OpResult, Record, now_ms, start_worker_log},
    oracle::{Verdict, Violation},
    repo_mode::{self, RepoWorker},
    storage_mode::{self, Attempt, Writer},
};

/// The slot of `verify`'s recovery writes, logged as
/// `logs/verify.recovery.0.log`.
pub const RECOVERY_SLOT: &str = "recovery";

/// How far back [`age_storage_root`] sets mtimes: past
/// `FilesystemStorage::SWEEP_MIN_AGE`.
pub const AGE: Duration = Duration::from_secs(25 * 3600);

const RETRY_BACKOFF: Duration = Duration::from_millis(50);

pub fn recovery_worker() -> WorkerId {
    WorkerId {
        tag: VERIFY_TAG.to_owned(),
        slot: RECOVERY_SLOT.to_owned(),
        incarnation: 0,
    }
}

/// No crash leaves anything a writer has to wait out, so this only covers a
/// slow filesystem.
pub const RECOVERY_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryOutcome {
    Succeeded {
        elapsed: Duration,
    },
    Failed {
        elapsed: Duration,
        last_error: String,
    },
    /// The recovery write found the catalog's history forked, and stopped.
    Corrupted {
        detail: String,
    },
}

/// How the recovery write's attempts ended.
enum Ended {
    Wrote,
    /// The last error.
    Failed(String),
    Corrupted(String),
}

/// One write on top of whatever the run left behind, through a fresh storage
/// without fault hooks, retried until it succeeds or `deadline` passes:
/// a root after the newest in storage mode, a commit with rebase to
/// `main` in repository mode. `Err` only if the recovery log can't be
/// written.
pub async fn recovery_write(
    root: &RunRoot,
    config: &RunConfig,
    deadline: Duration,
) -> anyhow::Result<RecoveryOutcome> {
    let who = recovery_worker();
    let log = Arc::new(start_worker_log(root, &who)?);
    let started = Instant::now();
    let until = started + deadline;
    let ended = match config.mode {
        Mode::Storage => recover_storage(root, config, &who, &log, until).await?,
        Mode::Repository => recover_repo(root, config, &who, log, until).await?,
    };
    let elapsed = started.elapsed();
    Ok(match ended {
        Ended::Wrote => RecoveryOutcome::Succeeded { elapsed },
        Ended::Failed(last_error) => RecoveryOutcome::Failed { elapsed, last_error },
        Ended::Corrupted(detail) => RecoveryOutcome::Corrupted { detail },
    })
}

/// Attempts until one writes, one finds the history forked (logged as
/// [`Record::Corrupted`], as the workers do), or `until`.
async fn recover_storage(
    root: &RunRoot,
    config: &RunConfig,
    who: &WorkerId,
    log: &LogWriter,
    until: Instant,
) -> anyhow::Result<Ended> {
    let storage = storage_mode::storage(root, config, None).await?;
    let mut writer = Writer::new(storage, who, config).await?;
    let mut last_error = "no attempt finished in time".to_owned();
    while Instant::now() < until {
        let attempt = tokio::time::timeout_at(until.into(), writer.attempt(log)).await;
        last_error = match attempt {
            // An attempt cut short says nothing new.
            Err(_) => break,
            Ok(attempt) => match attempt? {
                Attempt::Logged(OpResult::Ack { .. }) => return Ok(Ended::Wrote),
                Attempt::Logged(result) => describe(&result),
                Attempt::Failed(err) => err,
                Attempt::Corrupted(message) => {
                    log.append(&Record::Corrupted {
                        t_ms: now_ms(),
                        message: message.clone(),
                    })?;
                    return Ok(Ended::Corrupted(message));
                }
            },
        };
        tokio::time::sleep(RETRY_BACKOFF).await;
    }
    Ok(Ended::Failed(last_error))
}

/// Commits until one lands, one finds the history forked, or `until`.
async fn recover_repo(
    root: &RunRoot,
    config: &RunConfig,
    who: &WorkerId,
    log: Arc<LogWriter>,
    until: Instant,
) -> anyhow::Result<Ended> {
    let mut last_error = "no attempt finished in time".to_owned();
    let mut worker = None;
    while Instant::now() < until {
        let worker = match &mut worker {
            Some(worker) => worker,
            None => match tokio::time::timeout_at(
                until.into(),
                repo_mode::open_repo(root, config, None),
            )
            .await
            {
                Err(_) => {
                    last_error =
                        "opening the repository didn't finish in time".to_owned();
                    break;
                }
                Ok(Ok(repo)) => worker.insert(RepoWorker::new(
                    repo,
                    Arc::clone(&log),
                    who,
                    config.chunk_bytes,
                )?),
                Ok(Err(err)) => {
                    last_error = format!("{err:#}");
                    tokio::time::sleep(RETRY_BACKOFF).await;
                    continue;
                }
            },
        };
        let commit = tokio::time::timeout_at(until.into(), worker.main_commit()).await;
        last_error = match commit {
            Err(_) => break,
            Ok(commit) => match commit? {
                Some(OpResult::Ack { .. }) => return Ok(Ended::Wrote),
                Some(OpResult::CatalogCorrupted { message }) => {
                    return Ok(Ended::Corrupted(message));
                }
                Some(result) => describe(&result),
                None => worker
                    .prepare_error()
                    .unwrap_or("preparing the commit failed")
                    .to_owned(),
            },
        };
        tokio::time::sleep(RETRY_BACKOFF).await;
    }
    Ok(Ended::Failed(last_error))
}

fn describe(result: &OpResult) -> String {
    match result {
        OpResult::Ack { .. } => "acknowledged".to_owned(),
        OpResult::Conflict => "conflict".to_owned(),
        OpResult::Error { message }
        | OpResult::OutcomeUnknown { message }
        | OpResult::NotApplied { message }
        | OpResult::CatalogCorrupted { message }
        | OpResult::ReadOnly { message } => message.clone(),
    }
}

/// Sets the mtime of every temporary file under the storage root [`AGE`] into
/// the past, so the sweep treats them as old.
pub fn age_storage_root(root: &RunRoot) -> anyhow::Result<()> {
    let aged = SystemTime::now() - AGE;
    age_paths(temporary_files(&root.storage())?, aged)
}

/// Sets the mtime of every path to `aged`. A path that a fresh check shows
/// gone is skipped: a stale NFS client cache can report a vanished name as
/// `EACCES`. Every other failure is reported, after trying the rest.
fn age_paths(
    paths: impl IntoIterator<Item = PathBuf>,
    aged: SystemTime,
) -> anyhow::Result<()> {
    let errors: Vec<String> = paths
        .into_iter()
        .filter_map(|path| {
            let err = set_mtime(&path, aged).err()?;
            let gone = fs::symlink_metadata(&path)
                .is_err_and(|err| err.kind() == io::ErrorKind::NotFound);
            (!gone).then(|| format!("aging {}: {err}", path.display()))
        })
        .collect();
    if errors.is_empty() { Ok(()) } else { anyhow::bail!("{}", errors.join("; ")) }
}

/// Sets the mtime of `path` to the second, by path and without following a
/// symlink. Explicit times need only ownership, not write or read permission,
/// so this also ages the mode-000 file an `NFSv3` exclusive create leaves when
/// it is killed before its `SETATTR`.
pub(crate) fn set_mtime(path: &Path, mtime: SystemTime) -> io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt as _};

    let since_epoch =
        mtime.duration_since(SystemTime::UNIX_EPOCH).map_err(io::Error::other)?;
    let path = CString::new(path.as_os_str().as_bytes())?;
    let times = [
        libc::timespec { tv_sec: 0, tv_nsec: libc::UTIME_OMIT },
        libc::timespec {
            tv_sec: since_epoch.as_secs().try_into().map_err(io::Error::other)?,
            tv_nsec: 0,
        },
    ];
    // SAFETY: `path` is NUL-terminated and `times` holds two timespecs, which
    // `utimensat` only reads.
    #[expect(unsafe_code)]
    let rc = unsafe {
        libc::utimensat(
            libc::AT_FDCWD,
            path.as_ptr(),
            times.as_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

/// Deletes the protocol's leftovers in the storage root: in storage mode with
/// the storage's sweep; in repository mode with a GC that also deletes
/// everything unreachable.
pub async fn sweep(root: &RunRoot, config: &RunConfig) -> anyhow::Result<()> {
    let now = Utc::now();
    match config.mode {
        Mode::Storage => {
            let storage = storage_mode::storage(root, config, None).await?;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            storage.sweep_leftovers(&ctx, now, false).await.context("sweeping")?;
        }
        Mode::Repository => {
            let repo = repo_mode::open_repo(root, config, None).await?;
            repo_mode::collect_garbage(&repo, config, now)
                .await
                .context("garbage collecting")?;
        }
    }
    Ok(())
}

/// An entry `verify` plants before aging and sweeping, which the sweep and
/// GC must keep: an unrecognized name, or an object id that isn't canonical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Canary {
    storage: PathBuf,
    name: String,
}

impl Canary {
    /// The canary `name`, relative to `root`'s storage root.
    pub fn new(root: &RunRoot, name: String) -> Self {
        Self { storage: root.storage(), name }
    }

    /// Relative to the storage root.
    pub fn name(&self) -> String {
        self.name.clone()
    }

    pub fn path(&self) -> PathBuf {
        self.storage.join(&self.name)
    }
}

/// The name of the plain canaries.
pub(crate) const CANARY: &str = "stress-canary";

/// Plants the canaries, aged [`AGE`] into the past: unknown names in the storage
/// root (a directory among them) and in the catalog, a staging-like name whose id
/// isn't one; in repository mode objects GC must not parse: a lowercase snapshot id,
/// a page id under a fan-out directory that isn't its own, and chunk names one
/// character short.
pub fn plant_canaries(root: &RunRoot, config: &RunConfig) -> anyhow::Result<Vec<Canary>> {
    let storage = root.storage();
    let id = Uuid::new_v4();
    let mut files = vec![
        CANARY.to_owned(),
        format!("catalog/{CANARY}"),
        format!("{CATALOG_ROOTS_DIR}/{CANARY}"),
        format!("{CATALOG_ROOTS_DIR}/{CANARY}.staging.{}", id.simple()),
    ];
    let dirs = [format!("{CANARY}.{id}")];
    if config.mode == Mode::Repository {
        let snapshot = snapshot_path(&SnapshotId::random());
        let (dir, name) = snapshot.rsplit_once('/').unwrap_or_default();
        let page = SnapshotId::random().to_string();
        let native = chunk_name(&WriterId::random(), 1);
        let v2 = ChunkId::random().to_string();
        files.extend([
            format!("{dir}/{}", lowercase(name)),
            format!("{NODES_DIR}/zz/zz/{page}"),
            fanout_path(CHUNKS_DIR, &native[..native.len() - 1]),
            format!("{CHUNKS_DIR}/{}", &v2[..v2.len() - 1]),
        ]);
    }
    let aged = SystemTime::now() - AGE;
    let mut canaries = Vec::new();
    for (name, dir) in
        files.into_iter().map(|name| (name, false)).chain(dirs.map(|n| (n, true)))
    {
        let canary = Canary { storage: storage.clone(), name };
        let path = canary.path();
        #[expect(
            clippy::create_dir,
            reason = "a canary must be new: an existing directory would be aged and judged"
        )]
        let planted = if dir {
            fs::create_dir(&path)
        } else {
            path.parent()
                .map_or(Ok(()), fs::create_dir_all)
                .and_then(|()| fs::write(&path, CANARY))
        };
        planted
            .and_then(|()| set_mtime(&path, aged))
            .with_context(|| format!("planting {}", path.display()))?;
        canaries.push(canary);
    }
    Ok(canaries)
}

/// A Crockford id in lowercase, which no canonical id is: it has letters.
fn lowercase(id: &str) -> String {
    let lower = id.to_lowercase();
    if lower == id { format!("{lower}z") } else { lower }
}

/// [`Violation::DeletedUnrecognized`] for every canary that is gone.
pub fn check_canaries(canaries: &[Canary], verdict: &mut Verdict) {
    for canary in canaries {
        match fs::symlink_metadata(canary.path()) {
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                verdict
                    .violations
                    .push(Violation::DeletedUnrecognized { name: canary.name() });
            }
            Err(err) => verdict.violations.push(Violation::Harness {
                detail: format!("checking the canary {}: {err}", canary.name()),
            }),
        }
    }
}

/// Removes the canaries that exist.
pub fn remove_canaries(canaries: &[Canary]) -> anyhow::Result<()> {
    let errors: Vec<String> = canaries
        .iter()
        .filter_map(|canary| {
            let path = canary.path();
            let removed = match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(&path),
                Ok(_) => fs::remove_file(&path),
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(err),
            };
            removed.err().map(|err| format!("removing {}: {err}", path.display()))
        })
        .collect();
    if errors.is_empty() { Ok(()) } else { anyhow::bail!("{}", errors.join("; ")) }
}

/// The storage root after the sweep: only Icechunk 3's directories and `recent`,
/// and no temporary file of the storage (staging, settle or time) anywhere below
/// it; anything else is a leftover. `.nfs*`
/// names, which an NFS client may keep for a while after a deletion, are ignored.
pub fn check_clean_root(root: &RunRoot, verdict: &mut Verdict) -> anyhow::Result<()> {
    let storage = root.storage();
    let mut leftovers = Vec::new();
    for (name, file_type, _) in entries(&storage)? {
        let allowed = if file_type.is_dir() {
            ROOT_DIRS.contains(&name.as_str())
        } else {
            file_type.is_file() && name == RECENT
        };
        if !allowed && !is_nfs(&name) {
            leftovers.push(name);
        }
    }
    leftovers.extend(temporary_files(&storage)?.into_iter().filter_map(|path| {
        path.strip_prefix(&storage).ok().map(|path| path.to_string_lossy().into_owned())
    }));
    if !leftovers.is_empty() {
        leftovers.sort();
        leftovers.dedup();
        verdict.violations.push(Violation::Leftovers { names: leftovers });
    }
    Ok(())
}

/// The directories at the top of an Icechunk 3 repository.
const ROOT_DIRS: [&str; 6] =
    ["catalog", SNAPSHOTS_DIR, NODES_DIR, CHUNK_REFS_DIR, "indexes", CHUNKS_DIR];

/// `<name>.staging.<id>`, as the storage writes them.
pub(crate) fn is_staging(name: &str) -> bool {
    name.rsplit_once(".staging.").is_some_and(|(_, id)| is_hyphenated_uuid(id))
}

fn is_hyphenated_uuid(s: &str) -> bool {
    Uuid::try_parse(s).is_ok_and(|id| id.hyphenated().to_string() == s)
}

pub(crate) fn is_nfs(name: &str) -> bool {
    name.starts_with(".nfs")
}

fn read_dir(dir: &Path) -> anyhow::Result<fs::ReadDir> {
    fs::read_dir(dir).with_context(|| format!("listing {}", dir.display()))
}

/// The name, type and path of every entry of `dir`.
fn entries(dir: &Path) -> anyhow::Result<Vec<(String, FileType, PathBuf)>> {
    read_dir(dir)?
        .map(|entry| {
            let entry = entry.with_context(|| format!("listing {}", dir.display()))?;
            let file_type = entry
                .file_type()
                .with_context(|| format!("checking {}", entry.path().display()))?;
            Ok((
                entry.file_name().to_string_lossy().into_owned(),
                file_type,
                entry.path(),
            ))
        })
        .collect()
}

/// The storage's temporary files anywhere below `dir`.
fn temporary_files(dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut temporary = Vec::new();
    for (name, file_type, path) in entries(dir)? {
        if file_type.is_dir() {
            temporary.extend(temporary_files(&path)?);
        } else if file_type.is_file() && is_temporary(&name) {
            temporary.push(path);
        }
    }
    Ok(temporary)
}

/// A temporary file of the storage: staging, settle or time.
pub(crate) fn is_temporary(name: &str) -> bool {
    is_temporary_name(OsStr::new(name))
}

#[cfg(test)]
mod tests {
    use icechunk::format::v3::ids::{CATALOG_CREATED, catalog_root_path};

    use super::*;
    use crate::{
        log::{Op, read_log},
        storage_mode::{Created, RootPayload},
        supervisor,
    };

    async fn initialized(mode: Mode) -> (tempfile::TempDir, RunRoot, RunConfig) {
        let dir = tempfile::tempdir().unwrap();
        let root = RunRoot::new(dir.path().join("run"));
        let config = RunConfig::defaults(mode, 1);
        supervisor::init(&root, &config).await.unwrap();
        (dir, root, config)
    }

    fn first(root: &RunRoot) -> u64 {
        Created::parse(&fs::read(root.storage().join(CATALOG_CREATED)).unwrap())
            .unwrap()
            .n
    }

    fn staging_name(key: &str) -> String {
        format!("{key}.staging.{}", Uuid::new_v4())
    }

    /// What a writer killed after staging its root leaves behind.
    fn plant_crashed_attempt(root: &RunRoot) -> PathBuf {
        let path = root.storage().join(staging_name(&catalog_root_path(first(root) + 1)));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"a crashed attempt").unwrap();
        path
    }

    fn assert_recovery_log_acked(root: &RunRoot) {
        let who = recovery_worker();
        let records = read_log(&root.worker_log(&who.tag, &who.slot, 0)).unwrap();
        assert!(matches!(records.first(), Some(Record::Start { .. })), "{records:?}");
        assert!(
            matches!(
                records.last(),
                Some(Record::Outcome { result: OpResult::Ack { .. }, .. })
            ),
            "{records:?}"
        );
    }

    fn clean_root_verdict(root: &RunRoot) -> Verdict {
        let mut verdict = Verdict::default();
        check_clean_root(root, &mut verdict).unwrap();
        verdict
    }

    async fn age_sweep_and_check(root: &RunRoot, config: &RunConfig) -> Verdict {
        age_storage_root(root).unwrap();
        sweep(root, config).await.unwrap();
        clean_root_verdict(root)
    }

    fn age(path: &Path) -> Duration {
        fs::metadata(path).unwrap().modified().unwrap().elapsed().unwrap()
    }

    #[tokio::test]
    async fn a_fresh_storage_root_is_clean() {
        let (_dir, root, _config) = initialized(Mode::Storage).await;
        assert_eq!(clean_root_verdict(&root), Verdict::default());
    }

    #[tokio::test]
    async fn storage_recovery_creates_the_next_root_then_the_root_is_clean() {
        let (_dir, root, config) = initialized(Mode::Storage).await;
        let crashed = plant_crashed_attempt(&root);

        let outcome = recovery_write(&root, &config, RECOVERY_DEADLINE).await;
        let RecoveryOutcome::Succeeded { elapsed } = outcome.unwrap() else {
            panic!("recovery failed");
        };
        assert!(elapsed < RECOVERY_DEADLINE, "{elapsed:?}");
        let n = first(&root) + 1;
        let bytes = fs::read(root.storage().join(catalog_root_path(n))).unwrap();
        let payload = RootPayload::decode(&bytes).unwrap();
        assert_eq!(payload.writer, format!("{VERIFY_TAG}.{RECOVERY_SLOT}.0"));
        assert_eq!(payload.base, Some(n - 1));
        assert_recovery_log_acked(&root);

        assert!(crashed.exists());
        assert_eq!(age_sweep_and_check(&root, &config).await, Verdict::default());
        assert!(!crashed.exists());
    }

    /// A fork the recovery write finds is logged as the workers log one, and ends it.
    #[tokio::test]
    async fn storage_recovery_stops_at_a_fork_and_logs_it() {
        let (_dir, root, config) = initialized(Mode::Storage).await;
        let n = first(&root) + 1;
        let forked = RootPayload {
            writer: "h.0.0".to_owned(),
            intent: Uuid::new_v4(),
            base: Some(n - 1),
            base_intent: Uuid::nil(),
            token: Uuid::new_v4(),
            base_token: Uuid::new_v4(),
            padding: String::new(),
        };
        let path = root.storage().join(catalog_root_path(n));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, forked.encode().unwrap()).unwrap();

        let outcome = recovery_write(&root, &config, RECOVERY_DEADLINE).await.unwrap();
        assert!(
            matches!(&outcome, RecoveryOutcome::Corrupted { detail }
                if detail.contains(&format!("root {n}"))),
            "{outcome:?}"
        );
        let who = recovery_worker();
        let records = read_log(&root.worker_log(&who.tag, &who.slot, 0)).unwrap();
        assert!(
            records.iter().any(|record| matches!(record, Record::Corrupted { .. })),
            "{records:?}"
        );
    }

    #[tokio::test]
    async fn repository_recovery_commits_then_gc_cleans_the_root() {
        let (_dir, root, config) = initialized(Mode::Repository).await;
        let outcome = recovery_write(&root, &config, RECOVERY_DEADLINE).await;
        assert!(matches!(outcome.unwrap(), RecoveryOutcome::Succeeded { .. }));
        assert_recovery_log_acked(&root);
        assert_eq!(age_sweep_and_check(&root, &config).await, Verdict::default());
    }

    #[tokio::test]
    async fn aging_covers_temporary_files_at_every_depth() {
        let (_dir, root, _config) = initialized(Mode::Storage).await;
        let storage = root.storage();
        let staged = [
            storage.join(staging_name(RECENT)),
            plant_crashed_attempt(&root),
            storage.join("chunks").join(staging_name("abc")),
            storage.join("chunks").join(format!(".tmp.settle.{}", Uuid::new_v4())),
            storage.join("catalog").join(format!(".tmp.time.{}", Uuid::new_v4())),
        ];
        fs::create_dir_all(storage.join("chunks")).unwrap();
        for path in &staged {
            fs::write(path, b"s").unwrap();
        }
        age_storage_root(&root).unwrap();
        for path in &staged {
            assert!(age(path) >= AGE, "{}", path.display());
        }
        assert!(age(&storage.join(RECENT)) < AGE);
    }

    /// What an `NFSv3` exclusive create killed before its `SETATTR` leaves.
    #[tokio::test]
    async fn aging_covers_a_mode_000_file() {
        use std::os::unix::fs::PermissionsExt as _;
        let (_dir, root, _config) = initialized(Mode::Storage).await;
        let staged = plant_crashed_attempt(&root);
        fs::set_permissions(&staged, fs::Permissions::from_mode(0o000)).unwrap();
        age_storage_root(&root).unwrap();
        assert!(age(&staged) >= AGE);
    }

    #[test]
    fn aging_skips_names_that_are_gone_and_reports_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        let older = dir.path().join("older");
        fs::write(&file, b"f").unwrap();
        fs::write(&older, b"o").unwrap();
        let aged = SystemTime::now() - AGE;

        let err = age_paths(
            [dir.path().join("gone"), file.join("not-a-dir"), older.clone()],
            aged,
        )
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("not-a-dir") && !message.contains("/gone"), "{message}");
        assert!(age(&older) >= AGE);
    }

    #[tokio::test]
    async fn a_leftover_younger_than_the_aging_fails_the_clean_root_check() {
        let (_dir, root, config) = initialized(Mode::Storage).await;
        age_storage_root(&root).unwrap();
        let young = plant_crashed_attempt(&root);
        sweep(&root, &config).await.unwrap();
        let name = young.strip_prefix(root.storage()).unwrap().to_string_lossy();
        assert_eq!(
            clean_root_verdict(&root).violations,
            [Violation::Leftovers { names: vec![name.into_owned()] }]
        );
    }

    #[tokio::test]
    async fn the_clean_root_check_finds_unknown_names_and_staging_anywhere() {
        let (_dir, root, _config) = initialized(Mode::Storage).await;
        let storage = root.storage();
        let top = staging_name(RECENT);
        let deep = format!("{SNAPSHOTS_DIR}/aa/{}", staging_name("x"));
        let settle = format!("catalog/.tmp.settle.{}", Uuid::new_v4());
        fs::create_dir_all(storage.join(SNAPSHOTS_DIR).join("aa")).unwrap();
        fs::create_dir_all(storage.join("repo.d")).unwrap();
        for name in [top.as_str(), deep.as_str(), settle.as_str(), "repo", "notes.txt"] {
            fs::write(storage.join(name), b"x").unwrap();
        }
        fs::write(storage.join(".nfs0000000000001234"), b"").unwrap();
        // inside the directories only staging files count
        fs::write(storage.join("catalog/unknown"), b"x").unwrap();
        let mut expected = vec![
            deep,
            settle,
            top,
            "notes.txt".to_owned(),
            "repo".to_owned(),
            "repo.d".to_owned(),
        ];
        expected.sort();
        assert_eq!(
            clean_root_verdict(&root).violations,
            [Violation::Leftovers { names: expected }]
        );
    }

    /// Unrecognized names and staging-like names that aren't the storage's, aged
    /// past every cutoff, survive the sweep, and are removed afterwards.
    #[tokio::test]
    async fn canaries_survive_the_sweep_and_gc() {
        for (mode, count) in [(Mode::Storage, 5), (Mode::Repository, 9)] {
            let (_dir, root, config) = initialized(mode).await;
            let canaries = plant_canaries(&root, &config).unwrap();
            let names: Vec<String> = canaries.iter().map(Canary::name).collect();
            assert_eq!(names.len(), count, "{names:?}");
            assert!(
                names.iter().any(|name| name.starts_with("catalog/roots/")),
                "{names:?}"
            );
            age_storage_root(&root).unwrap();
            sweep(&root, &config).await.unwrap();
            let mut verdict = Verdict::default();
            check_canaries(&canaries, &mut verdict);
            assert_eq!(verdict.violations, [], "{mode:?}");
            remove_canaries(&canaries).unwrap();
            assert_eq!(clean_root_verdict(&root), Verdict::default());
        }
    }

    #[tokio::test]
    async fn a_deleted_canary_is_reported() {
        let (_dir, root, config) = initialized(Mode::Storage).await;
        let canaries = plant_canaries(&root, &config).unwrap();
        let gone = &canaries[0];
        fs::remove_file(gone.path()).unwrap();
        let mut verdict = Verdict::default();
        check_canaries(&canaries, &mut verdict);
        assert_eq!(
            verdict.violations,
            [Violation::DeletedUnrecognized { name: gone.name() }]
        );
    }

    #[tokio::test]
    async fn a_storage_recovery_that_keeps_failing_gives_up_at_the_deadline() {
        use std::os::unix::fs::PermissionsExt as _;
        let (_dir, root, config) = initialized(Mode::Storage).await;
        // Every create fails to stage its root in a read-only `catalog/roots`.
        let dir = root.storage().join(catalog_root_path(first(&root) + 1));
        let dir = dir.parent().unwrap();
        fs::create_dir_all(dir).unwrap();
        let set_mode = |mode| {
            fs::set_permissions(dir, fs::Permissions::from_mode(mode)).unwrap();
        };
        set_mode(0o555);
        if fs::write(dir.join("probe"), b"").is_ok() {
            // Running as root: nothing to test.
            return;
        }

        let deadline = Duration::from_millis(500);
        let outcome = recovery_write(&root, &config, deadline).await.unwrap();
        set_mode(0o755);
        match outcome {
            RecoveryOutcome::Failed { elapsed, last_error } => {
                assert!(elapsed >= deadline, "{elapsed:?}");
                assert!(last_error.contains("ermission denied"), "{last_error}");
            }
            other => panic!("{other:?}"),
        }
        let who = recovery_worker();
        let records = read_log(&root.worker_log(&who.tag, &who.slot, 0)).unwrap();
        assert!(
            records.iter().any(|record| matches!(
                record,
                Record::Intent { op: Op::Create { .. }, .. }
            )),
            "{records:?}"
        );
    }
}
