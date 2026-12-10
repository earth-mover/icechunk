//! Upgrade of an Icechunk 2 repository to Icechunk 3.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    num::NonZeroU16,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::info;

use crate::{
    Repository, RepositoryConfig, Storage,
    asset_manager::{AssetManager, ic3_read_cap},
    config::Ic3Config,
    format::{
        SnapshotId, format_constants::SpecVersionBin, repo_info::RepoInfo,
        v3::repo_info::Op,
    },
    ic3::catalog::store::{self, ReplacedRepo},
    migrations::{
        MigrationError, MigrationErrorKind, MigrationResult, before_half_switched,
    },
    repository::{RepositoryErrorKind, refuses_ic3},
    storage::{self, Attribution, AttributionLabels, StorageContext},
};

mod bulk;
mod check;
pub mod cleanup;
mod convert;
mod display;
mod flags;
mod history;
mod nodes;
mod plan;
pub mod progress;
mod refs;
mod repo_info;
pub(crate) mod repo_object;
mod switch;

pub use cleanup::{
    CleanupOptions, CleanupProgress, CleanupProgressCallback, CleanupReport,
    DirectoryReport,
};
pub use progress::{Phase, ProgressCallback, UpgradeProgress};

use check::{check, check_targets, check_work};
use convert::{convert_pending, discard_converted};
use display::{bytes, count, duration, grouped, planned_phases};
use flags::disable_gc_and_expiration;
use history::History;
use plan::{Survey, survey};
use progress::{Progress, Reporting, Summary};
use repo_object::{RepoObject, read_repo_object};
use switch::{
    MAX_UNCONDITIONAL_RETRIES, Switched, after_replacement, check_can_switch,
    conditional_writes, finish_switch, switch,
};

/// Which snapshots the upgrade checks before the switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CheckScope {
    /// Every branch and tag tip.
    #[default]
    Tips,
    All,
    None,
}

const DEFAULT_CONCURRENCY: NonZeroU16 = NonZeroU16::new(8).unwrap();

#[derive(Clone)]
pub struct UpgradeOptions {
    /// Report what would be converted and write nothing.
    pub dry_run: bool,
    /// `false`: convert only.
    pub switch: bool,
    pub check: CheckScope,
    /// Delete the converted snapshots and start over.
    pub discard_converted: bool,
    /// Needed to switch on a store without conditional writes.
    pub no_other_writers: bool,
    pub progress: Option<ProgressCallback>,
    /// Where logs go while a progress display is shown.
    pub log_file: Option<PathBuf>,
    /// Stores without conditional writes: the wait between replacing `repo` and
    /// reading it again.
    pub settle_wait: Duration,
    /// Snapshots converted or checked at once.
    pub concurrency: NonZeroU16,
    /// Memory for deltas computed ahead of their apply. A delta larger than what is
    /// free is read again when its turn comes.
    pub delta_budget_bytes: u64,
    /// Memory for refs read ahead of their write, shared by the snapshots converted
    /// at once.
    pub read_ahead_bytes: u64,
    pub progress_interval: Duration,
}

impl UpgradeOptions {
    pub fn new(dry_run: bool) -> Self {
        Self {
            dry_run,
            switch: true,
            check: CheckScope::default(),
            discard_converted: false,
            no_other_writers: false,
            progress: None,
            log_file: None,
            settle_wait: Duration::from_secs(5),
            concurrency: DEFAULT_CONCURRENCY,
            delta_budget_bytes: 512 << 20,
            read_ahead_bytes: 1 << 30,
            progress_interval: Duration::from_secs(5),
        }
    }
}

impl fmt::Debug for UpgradeOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpgradeOptions")
            .field("dry_run", &self.dry_run)
            .field("switch", &self.switch)
            .field("check", &self.check)
            .field("discard_converted", &self.discard_converted)
            .field("no_other_writers", &self.no_other_writers)
            .field("progress", &self.progress.as_ref().map(|_| "callback"))
            .field("log_file", &self.log_file)
            .field("settle_wait", &self.settle_wait)
            .field("concurrency", &self.concurrency)
            .field("delta_budget_bytes", &self.delta_budget_bytes)
            .field("read_ahead_bytes", &self.read_ahead_bytes)
            .field("progress_interval", &self.progress_interval)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpgradeOutcome {
    /// Nothing was written.
    DryRun,
    /// Every snapshot is converted; the repository is still Icechunk 2.
    Converted,
    /// The repository is Icechunk 3.
    Switched,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpgradeReport {
    pub outcome: UpgradeOutcome,
    /// Snapshot entries of the last repo info read.
    pub snapshots: u64,
    /// Converted by this call.
    pub snapshots_converted: u64,
    /// Found converted by this call's first survey.
    pub snapshots_already_converted: u64,
    /// Dry run: snapshots a real run would convert. Otherwise 0.
    pub snapshots_pending: u64,
    /// Dry run: converted snapshots that no longer match the history. Otherwise 0.
    pub snapshots_stale: u64,
    /// The first survey's estimate of the chunk refs to read.
    pub refs_to_read: u64,
    pub manifest_bytes_to_read: u64,
    /// Chunk refs the convert and check phases read.
    pub refs_read: u64,
    pub snapshots_checked: u64,
    pub switch_attempts: u32,
    pub elapsed: Duration,
    pub log_file: Option<PathBuf>,
}

/// What the phases of one upgrade share.
pub(crate) struct Upgrade {
    /// The Icechunk 2 repository.
    pub(crate) repo: Repository,
    pub(crate) v2: Arc<AssetManager>,
    /// The same storage, read and written as Icechunk 3.
    pub(crate) v3: Arc<AssetManager>,
    pub(crate) options: UpgradeOptions,
    pub(crate) progress: Arc<Progress>,
    /// `options.read_ahead_bytes`, in KiB: `read_ahead_kib` permits.
    read_ahead: Arc<Semaphore>,
    read_ahead_kib: u32,
    /// Refs per leaf packing job of a bulk build: at least this many, under twice.
    pub(crate) bulk_chunk_refs: usize,
    /// Stored manifest bytes a group of an array built in bulk reads at once.
    pub(crate) bulk_group_bytes: u64,
    /// Parent and generation of each converted snapshot this call wrote or read.
    stored: Mutex<HashMap<SnapshotId, Stored>>,
    /// The Icechunk 2 ops log this call read last, oldest first.
    known_ops: Mutex<Option<Arc<Vec<Op>>>>,
}

/// See [`Upgrade::bulk_chunk_refs`].
const BULK_CHUNK_REFS: usize = 1 << 17;

/// Bytes of the read-ahead memory, until dropped.
pub(crate) struct ReadAhead(#[expect(dead_code, reason = "held")] OwnedSemaphorePermit);

impl Upgrade {
    /// Waits for `bytes` of the read-ahead memory, or all of it if `bytes` exceeds it.
    pub(crate) async fn read_ahead(&self, bytes: u64) -> MigrationResult<ReadAhead> {
        let kib = u32::try_from(bytes.div_ceil(1 << 10))
            .unwrap_or(u32::MAX)
            .clamp(1, self.read_ahead_kib);
        let permit = Arc::clone(&self.read_ahead)
            .acquire_many_owned(kib)
            .await
            .map_err(|e| other(format!("read-ahead memory: {e}")))?;
        Ok(ReadAhead(permit))
    }
}

/// Parent and generation of a converted snapshot.
pub(crate) type Stored = (Option<SnapshotId>, u64);

impl Upgrade {
    pub(crate) fn new(repo: Repository, options: UpgradeOptions) -> Self {
        let v2 = Arc::clone(repo.asset_manager());
        let v3 = Arc::new(v2.clone_for_spec_version(SpecVersionBin::V3));
        let most = u32::try_from(Semaphore::MAX_PERMITS).unwrap_or(u32::MAX);
        let kib =
            u32::try_from(options.read_ahead_bytes >> 10).unwrap_or(most).clamp(1, most);
        Self {
            repo,
            v2,
            v3,
            options,
            progress: Progress::new(),
            read_ahead: Arc::new(Semaphore::new(kib as usize)),
            read_ahead_kib: kib,
            bulk_chunk_refs: BULK_CHUNK_REFS,
            bulk_group_bytes: refs::BULK_GROUP_BYTES,
            stored: Mutex::default(),
            known_ops: Mutex::default(),
        }
    }

    /// What the converted object of `id` holds, if this call wrote or read it.
    pub(crate) fn stored(&self, id: &SnapshotId) -> Option<Stored> {
        self.stored.lock().unwrap_or_else(PoisonError::into_inner).get(id).cloned()
    }

    pub(crate) fn record_stored(&self, id: SnapshotId, stored: Stored) {
        self.stored.lock().unwrap_or_else(PoisonError::into_inner).insert(id, stored);
    }

    pub(crate) fn known_ops(&self) -> Option<Arc<Vec<Op>>> {
        self.known_ops.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub(crate) fn record_known_ops(&self, ops: Arc<Vec<Op>>) {
        *self.known_ops.lock().unwrap_or_else(PoisonError::into_inner) = Some(ops);
    }

    /// As [`Upgrade::new`], counting on `progress`.
    fn reporting_to(
        repo: Repository,
        options: UpgradeOptions,
        progress: Arc<Progress>,
    ) -> Self {
        Self { progress, ..Self::new(repo, options) }
    }
}

/// Generations of the snapshots whose converted objects this call wrote or confirmed.
pub(crate) type Generations = HashMap<SnapshotId, u64>;

/// Upgrades the Icechunk 2 repository `repo` to Icechunk 3: converts every snapshot,
/// checks the result and switches, as `options` say. It can be called again after any
/// failure and continues from what is already done.
///
/// While a progress display is shown (on a terminal, without `options.progress`) or
/// when `options.log_file` is given, the call sends the logs to a file. If the
/// process has no tracing subscriber then, the call installs Icechunk's global one
/// (`icechunk::initialize_tracing`), which stays after the call: setting another
/// global subscriber later fails (`tracing_subscriber`'s `init()` panics).
pub async fn migrate_2_to_3(
    repo: Repository,
    options: UpgradeOptions,
) -> MigrationResult<UpgradeReport> {
    let title = title(repo.storage().as_ref(), &options);
    upgrade(Start::Repository(repo), title, options, Progress::new()).await
}

/// Finishes a switch that stopped after `repo` was replaced: in that state no
/// repository can be opened to pass to [`migrate_2_to_3`]. Also does a whole upgrade
/// when `storage` holds an Icechunk 2 repository. Logs as [`migrate_2_to_3`] does.
pub async fn finish_upgrade(
    storage: Arc<dyn Storage + Send + Sync>,
    config: Option<RepositoryConfig>,
    options: UpgradeOptions,
) -> MigrationResult<UpgradeReport> {
    let title = title(storage.as_ref(), &options);
    upgrade(Start::Storage { storage, config }, title, options, Progress::new()).await
}

fn title(storage: &(dyn Storage + Send + Sync), options: &UpgradeOptions) -> String {
    if options.dry_run {
        format!("Dry run of the upgrade of {storage} to Icechunk 3")
    } else {
        format!("Upgrading {storage} to Icechunk 3")
    }
}

#[expect(clippy::large_enum_variant, reason = "one value per call")]
enum Start {
    Repository(Repository),
    Storage { storage: Arc<dyn Storage + Send + Sync>, config: Option<RepositoryConfig> },
}

/// What the repository is, for the last line of a failure summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum State {
    #[default]
    Icechunk2,
    /// `repo` is replaced and there is no first root.
    HalfSwitched,
    /// The first root exists.
    Icechunk3,
    Unknown,
}

/// What a call has done so far: the numbers of its report and of its summary.
#[derive(Debug, Default)]
struct Run {
    phase: Option<Phase>,
    /// The phases the call runs, as the display numbers them.
    planned: Vec<Phase>,
    state: State,
    /// The `garbage_collection` and `expiration` flags are disabled with their
    /// settings recorded, by this call or an earlier run.
    flags_disabled: bool,
    /// Another run of the upgrade finished the switch.
    switched_elsewhere: bool,
    snapshots: u64,
    converted: u64,
    already_converted: u64,
    pending: u64,
    stale: u64,
    refs_to_read: u64,
    manifest_bytes: u64,
    checked: HashSet<SnapshotId>,
    attempts: u32,
}

impl Run {
    fn start(&mut self, progress: &Progress, phase: Phase, snapshots: u64, refs: u64) {
        self.phase = Some(phase);
        progress.start_phase(phase, snapshots, refs);
    }

    fn first_survey(&mut self, history: &History, survey: &Survey) {
        self.snapshots = history.len() as u64;
        self.already_converted = survey.converted;
        self.pending = survey.pending.len() as u64;
        self.stale = survey.stale.len() as u64;
        self.refs_to_read = survey.refs_to_read;
        self.manifest_bytes = survey.manifest_bytes;
    }

    /// Ends the call when another run of the upgrade switched the repository: the
    /// running phase and the switch end with that line. A call that planned no switch
    /// (a dry run, `switch=False`) shows one after the running phase.
    fn switched_elsewhere(&mut self, progress: &Progress) -> UpgradeOutcome {
        const LINE: &str = "another run of the upgrade switched the repository";
        self.switched_elsewhere = true;
        let mut planned = progress.planned();
        if !planned.contains(&Phase::Switch) {
            if let Some(i) =
                self.phase.and_then(|phase| planned.iter().position(|p| *p == phase))
            {
                planned.truncate(i + 1);
            }
            planned.push(Phase::Switch);
            progress.set_planned(planned);
        }
        if let Some(phase) = self.phase.filter(|phase| *phase != Phase::Switch) {
            progress.finish_phase(phase, LINE.to_string());
            self.start(progress, Phase::Switch, 0, 0);
        }
        progress.finish_phase(Phase::Switch, LINE.to_string());
        UpgradeOutcome::Switched
    }
}

/// `progress` is a parameter so tests can read the warnings.
async fn upgrade(
    start: Start,
    title: String,
    options: UpgradeOptions,
    progress: Arc<Progress>,
) -> MigrationResult<UpgradeReport> {
    upgrade_and_summary(start, title, options, progress).await.0
}

/// [`upgrade`], with the summary it shows, for tests.
async fn upgrade_and_summary(
    start: Start,
    title: String,
    options: UpgradeOptions,
    progress: Arc<Progress>,
) -> (MigrationResult<UpgradeReport>, Summary) {
    let reporting = Reporting::start(title, &options, Arc::clone(&progress));
    let log_file = reporting.log_file().map(Path::to_path_buf);
    let scope = options.check;
    let started = Instant::now();
    let mut run = Run::default();

    let result = phases(start, options, &progress, &mut run).await;

    let elapsed = started.elapsed();
    run.planned = progress.planned();
    let summary = match &result {
        Ok(outcome) => success_summary(*outcome, &run, scope, elapsed),
        Err(err) => failure_summary(err, &run, elapsed),
    };
    reporting.finish(&summary);
    let report = result.map(|outcome| {
        let dry_run = outcome == UpgradeOutcome::DryRun;
        UpgradeReport {
            outcome,
            snapshots: run.snapshots,
            snapshots_converted: run.converted,
            snapshots_already_converted: run.already_converted,
            snapshots_pending: if dry_run { run.pending } else { 0 },
            snapshots_stale: if dry_run { run.stale } else { 0 },
            refs_to_read: run.refs_to_read,
            manifest_bytes_to_read: run.manifest_bytes,
            refs_read: progress.refs_done_overall(),
            snapshots_checked: run.checked.len() as u64,
            switch_attempts: run.attempts,
            elapsed,
            log_file,
        }
    });
    (report, summary)
}

async fn phases(
    start: Start,
    options: UpgradeOptions,
    progress: &Arc<Progress>,
    run: &mut Run,
) -> MigrationResult<UpgradeOutcome> {
    let (up, replaced) = match start {
        Start::Repository(repo) => {
            (Upgrade::reporting_to(repo, options, Arc::clone(progress)), None)
        }
        Start::Storage { storage, config } => {
            match replaced_object(&storage, config.as_ref()).await? {
                Some((info, version)) => {
                    let mut history = History::from_info(Arc::clone(&info), version)?;
                    history.replaced = true;
                    let repo = Repository::open_replaced(config, storage, &info)
                        .await
                        .inject()?;
                    let up = Upgrade::reporting_to(repo, options, Arc::clone(progress));
                    (up, Some(history))
                }
                None => {
                    let builder = Repository::open(storage);
                    let builder = match config {
                        Some(config) => builder.config(config),
                        None => builder,
                    };
                    let repo = builder.execute().await.inject()?;
                    (Upgrade::reporting_to(repo, options, Arc::clone(progress)), None)
                }
            }
        }
    };
    let result = match replaced {
        Some(history) => finish(&up, &history, run).await,
        None => from_icechunk_2(&up, run).await,
    };
    if result.is_err() && run.phase.is_some() {
        run.state = state_now(&up).await;
    }
    result
}

/// The repo info inside `repo`, when `repo` is the replaced object and no first root
/// exists: a switch that stopped half way.
async fn replaced_object(
    storage: &Arc<dyn Storage + Send + Sync>,
    config: Option<&RepositoryConfig>,
) -> MigrationResult<Option<(Arc<RepoInfo>, storage::VersionInfo)>> {
    let defaults = storage.default_settings().await.inject()?;
    let settings = match config.and_then(|c| c.storage().cloned()) {
        Some(user) => defaults.merge(user),
        None => defaults,
    };
    let labels = AttributionLabels::from(&Attribution::default());
    let ctx = StorageContext::without_node(&settings, &labels);
    let object = read_repo_object(storage.as_ref(), &ctx).await.inject()?;
    let RepoObject::Replaced { info, version } = object else {
        return Ok(None);
    };
    let cap = ic3_read_cap(config.map_or(&Ic3Config::default(), RepositoryConfig::ic3));
    match store::replaced_repo(storage.as_ref(), &ctx, cap).await.inject()? {
        ReplacedRepo::HalfSwitched => Ok(Some((info, version))),
        ReplacedRepo::Switched => Ok(None),
    }
}

async fn validate(up: &Upgrade) -> MigrationResult<()> {
    match up.repo.spec_version() {
        SpecVersionBin::V2 => {}
        SpecVersionBin::V3 => return Err(MigrationErrorKind::AlreadyUpgraded).capture(),
        actual => {
            return Err(MigrationErrorKind::InvalidRepositoryMigration {
                expected: SpecVersionBin::V2,
                target: SpecVersionBin::V3,
                actual,
            })
            .capture();
        }
    }
    let storage = up.repo.storage();
    if refuses_ic3(storage.as_ref()).await.inject()? {
        return Err(MigrationErrorKind::UnsupportedStorage).capture();
    }
    if !up.options.dry_run {
        writable(up).await?;
    }
    Ok(())
}

async fn writable(up: &Upgrade) -> MigrationResult<()> {
    if up.repo.storage().can_write().await.inject()? {
        Ok(())
    } else {
        Err(MigrationErrorKind::UpgradeStorageReadOnly { repo_replaced: false }).capture()
    }
}

enum Read {
    /// `repo` is an Icechunk 2 repo info.
    Icechunk2(History),
    /// `repo` is the replaced object and there is no first root.
    Replaced(History),
    /// `repo` is the replaced object and the first root exists: another run of the
    /// upgrade switched the repository.
    Switched,
}

/// Whether the first root exists: the repository is Icechunk 3.
async fn switched(up: &Upgrade) -> MigrationResult<bool> {
    let ctx = up.repo.storage_context();
    let cap = up.v3.ic3_decoded_cap();
    store::first_root_exists(up.repo.storage().as_ref(), &ctx, cap).await.inject()
}

/// What a replaced `repo` means: see [`store::replaced_repo`].
async fn after_replace(up: &Upgrade) -> MigrationResult<ReplacedRepo> {
    let ctx = up.repo.storage_context();
    let cap = up.v3.ic3_decoded_cap();
    store::replaced_repo(up.repo.storage().as_ref(), &ctx, cap).await.inject()
}

/// Step 1 of the switch: `repo` and its version token.
async fn read_history(up: &Upgrade) -> MigrationResult<Read> {
    let history = History::read(up).await?;
    if !history.replaced {
        return Ok(Read::Icechunk2(history));
    }
    match after_replace(up).await? {
        ReplacedRepo::HalfSwitched => Ok(Read::Replaced(history)),
        ReplacedRepo::Switched => Ok(Read::Switched),
    }
}

/// Step 1 for a new attempt of the switch. The flags are disabled again first: a
/// change of the repository metadata since the last read may have removed the saved
/// settings, which the switch would then lose without a word.
async fn read_history_again(up: &Upgrade) -> MigrationResult<Read> {
    match read_history(up).await? {
        Read::Icechunk2(_) => {
            disable_gc_and_expiration(up).await?;
            read_history(up).await
        }
        other => Ok(other),
    }
}

/// An error for a state the upgrade's own code should never reach.
fn other(message: String) -> MigrationError {
    MigrationError::capture(RepositoryErrorKind::Other(message).into())
}

fn fail_if_stale(survey: &Survey) -> MigrationResult<()> {
    match survey.stale.first() {
        None => Ok(()),
        Some(first) => Err(MigrationErrorKind::StaleConversion {
            snapshot: first.snapshot.clone(),
            stale: survey.stale.len() as u64,
            reason: first.reason.clone(),
            repo_replaced: false,
        })
        .capture(),
    }
}

/// What the repository is now, for the summary of a call that failed.
async fn state_now(up: &Upgrade) -> State {
    let ctx = up.v2.storage_context();
    let object = read_repo_object(up.v2.storage().as_ref(), &ctx).await;
    if let Ok(RepoObject::Replaced { .. }) = object {
        return match after_replace(up).await {
            Ok(ReplacedRepo::HalfSwitched) => State::HalfSwitched,
            Ok(ReplacedRepo::Switched) => State::Icechunk3,
            Err(_) => State::Unknown,
        };
    }
    // the first root means Icechunk 3, whatever `repo` holds
    match (switched(up).await, object) {
        (Ok(true), _) => State::Icechunk3,
        (Ok(false), Ok(RepoObject::V2 { .. })) => State::Icechunk2,
        (Ok(false), _) | (Err(_), _) => State::Unknown,
    }
}

/// The upgrade of a repository whose `repo` is an Icechunk 2 repo info.
async fn from_icechunk_2(up: &Upgrade, run: &mut Run) -> MigrationResult<UpgradeOutcome> {
    validate(up).await?;
    let options = &up.options;
    let progress = up.progress.as_ref();

    // plan
    run.start(progress, Phase::Plan, 0, 0);
    let mut history = match read_history(up).await? {
        Read::Icechunk2(history) => history,
        Read::Replaced(history) => return finish(up, &history, run).await,
        Read::Switched => return Ok(run.switched_elsewhere(progress)),
    };
    if !options.dry_run {
        // the first write of the upgrade, and before the discard: it looks for
        // converted snapshots
        run.flags_disabled = disable_gc_and_expiration(up).await?;
        if options.discard_converted {
            let deleted = discard_converted(up).await?;
            info!(deleted, "upgrade: discarded the converted snapshots");
        }
        // the flag changes are changes of `repo`
        history = match read_history(up).await? {
            Read::Icechunk2(history) => history,
            Read::Replaced(history) => return finish(up, &history, run).await,
            Read::Switched => return Ok(run.switched_elsewhere(progress)),
        };
    }
    progress.add_work(history.len() as u64, 0);
    let mut generations = Generations::new();
    let first = survey(up, &history, &mut generations).await?;
    run.first_survey(&history, &first);
    let targets = check_targets(&history, options.check)?;
    let check_refs = check_work(up, &targets).await?;
    let pending = first.pending.len() as u64;
    progress.set_work(pending, first.refs_to_read, targets.len() as u64, check_refs);
    progress.finish_phase(Phase::Plan, plan_line(pending, first.refs_to_read));
    if options.dry_run {
        return Ok(UpgradeOutcome::DryRun);
    }
    fail_if_stale(&first)?;

    // convert
    run.start(progress, Phase::Convert, pending, first.refs_to_read);
    convert_pending(up, &history, &first, &mut generations).await?;
    run.converted += pending;
    progress.finish_phase(Phase::Convert, convert_line(run.converted));
    if options.switch {
        check_can_switch(up)?;
    }

    // check
    run.start(progress, Phase::Check, targets.len() as u64, check_refs);
    check(up, &targets).await?;
    progress.finish_phase(
        Phase::Check,
        check_line(options.check, targets.len() as u64, check_refs),
    );
    run.checked.extend(targets);
    if !options.switch {
        return Ok(UpgradeOutcome::Converted);
    }

    // switch
    run.start(progress, Phase::Switch, 0, 0);
    let mut started_over = 0;
    loop {
        run.attempts += 1;
        if let Switched::Done { .. } = switch(up, &history, &generations).await? {
            progress.finish_phase(Phase::Switch, switch_line(run.attempts));
            return Ok(UpgradeOutcome::Switched);
        }

        // step 1 again
        history = match read_history_again(up).await? {
            Read::Icechunk2(history) => history,
            Read::Replaced(history) => {
                // another run of the upgrade replaced `repo`
                if finish_replaced(up, &history, &mut generations, run).await? {
                    return Ok(run.switched_elsewhere(progress));
                }
                progress.finish_phase(Phase::Switch, switch_line(run.attempts));
                return Ok(UpgradeOutcome::Switched);
            }
            Read::Switched => return Ok(run.switched_elsewhere(progress)),
        };
        if !conditional_writes(up) {
            started_over += 1;
            if started_over >= MAX_UNCONDITIONAL_RETRIES {
                return Err(MigrationErrorKind::OtherWriter).capture();
            }
        }
        progress.add_work(history.len() as u64, 0);
        let again = survey(up, &history, &mut generations).await?;
        fail_if_stale(&again)?;
        run.snapshots = history.len() as u64;
        let new = again.pending.len() as u64;
        progress.switch_attempt(run.attempts + 1, retry_note(new));
        progress.add_work(new, again.refs_to_read);
        convert_pending(up, &history, &again, &mut generations).await?;
        run.converted += new;
        let unchecked: Vec<SnapshotId> = check_targets(&history, options.check)?
            .into_iter()
            .filter(|id| !run.checked.contains(id))
            .collect();
        progress.add_work(unchecked.len() as u64, 0);
        check(up, &unchecked).await?;
        run.checked.extend(unchecked);
    }
}

/// Steps 5 and 7 for a `repo` that is already replaced, unless another run of the
/// upgrade finished them: then nothing is rewritten and the result is `true`.
async fn finish_unless_switched(
    up: &Upgrade,
    history: &History,
    generations: &Generations,
) -> MigrationResult<bool> {
    if after_replace(up).await? == ReplacedRepo::Switched {
        return Ok(true);
    }
    finish_switch(up, history, generations).await?;
    Ok(false)
}

/// The rest of a switch whose `repo` is already replaced: what is not converted yet
/// (normally nothing), then steps 5 and 7. `true` if another run finished them.
async fn finish_replaced(
    up: &Upgrade,
    history: &History,
    generations: &mut Generations,
    run: &mut Run,
) -> MigrationResult<bool> {
    let replaced = async {
        let survey = survey(up, history, generations).await?;
        fail_if_stale(&survey)?;
        convert_pending(up, history, &survey, generations).await?;
        Ok::<_, MigrationError>(survey.pending.len() as u64)
    };
    run.converted += replaced.await.map_err(after_replacement)?;
    run.snapshots = history.len() as u64;
    finish_unless_switched(up, history, generations).await
}

/// A call that finds `repo` replaced and no first root. There is no check: it ran before
/// `repo` was replaced, and it reads through an Icechunk 2 repository. `switch=False`
/// doesn't stop it: nobody can open the repository until it is done.
async fn finish(
    up: &Upgrade,
    history: &History,
    run: &mut Run,
) -> MigrationResult<UpgradeOutcome> {
    run.state = State::HalfSwitched;
    let options = &up.options;
    let progress = up.progress.as_ref();
    progress.set_planned(planned_phases(options.dry_run, true, options.check));
    if options.discard_converted && !options.dry_run {
        info!(
            "upgrade: discard_converted (`--discard-converted`) is ignored: `repo` is already replaced, so the converted snapshots are the history of the repository"
        );
    }
    finish_phases(up, history, run).await.map_err(after_replacement)
}

async fn finish_phases(
    up: &Upgrade,
    history: &History,
    run: &mut Run,
) -> MigrationResult<UpgradeOutcome> {
    let options = &up.options;
    let progress = up.progress.as_ref();

    if run.phase == Some(Phase::Plan) {
        progress.add_work(history.len() as u64, 0);
    } else {
        run.start(progress, Phase::Plan, history.len() as u64, 0);
    }
    let mut generations = Generations::new();
    let first = survey(up, history, &mut generations).await?;
    run.first_survey(history, &first);
    let pending = first.pending.len() as u64;
    progress.set_work(pending, first.refs_to_read, 0, 0);
    progress.finish_phase(Phase::Plan, plan_line(pending, first.refs_to_read));
    if options.dry_run {
        return Ok(UpgradeOutcome::DryRun);
    }
    writable(up).await?;
    fail_if_stale(&first)?;

    run.start(progress, Phase::Convert, pending, first.refs_to_read);
    convert_pending(up, history, &first, &mut generations).await?;
    run.converted += pending;
    progress.finish_phase(Phase::Convert, convert_line(run.converted));

    if options.check != CheckScope::None {
        run.start(progress, Phase::Check, 0, 0);
        progress
            .finish_phase(Phase::Check, "done before `repo` was replaced".to_string());
    }

    run.start(progress, Phase::Switch, 0, 0);
    run.attempts = 1;
    if finish_unless_switched(up, history, &generations).await? {
        return Ok(run.switched_elsewhere(progress));
    }
    progress.finish_phase(Phase::Switch, switch_line(run.attempts));
    Ok(UpgradeOutcome::Switched)
}

fn snapshots(n: u64) -> String {
    if n == 1 { "1 snapshot".to_string() } else { format!("{} snapshots", grouped(n)) }
}

fn plan_line(pending: u64, refs: u64) -> String {
    format!("{} to convert, {} chunk refs to read", snapshots(pending), count(refs))
}

fn convert_line(converted: u64) -> String {
    format!("{} converted", snapshots(converted))
}

fn check_line(scope: CheckScope, targets: u64, refs: u64) -> String {
    match scope {
        CheckScope::Tips => {
            format!("{} branch and tag tips, {} refs", grouped(targets), count(refs))
        }
        CheckScope::All => format!("{}, {} refs", snapshots(targets), count(refs)),
        CheckScope::None => "skipped".to_string(),
    }
}

fn switch_line(attempts: u32) -> String {
    if attempts > 1 {
        format!("the repository is Icechunk 3, after {attempts} attempts")
    } else {
        "the repository is Icechunk 3".to_string()
    }
}

fn retry_note(new: u64) -> String {
    match new {
        0 => "the repository changed, trying again".to_string(),
        1 => "1 new snapshot arrived, converting it first".to_string(),
        _ => format!("{} new snapshots arrived, converting them first", grouped(new)),
    }
}

fn checked_text(scope: CheckScope, checked: u64) -> String {
    match scope {
        CheckScope::Tips => format!("Checked {} tips.", grouped(checked)),
        CheckScope::All => format!("Checked {}.", snapshots(checked)),
        CheckScope::None => "Nothing was checked.".to_string(),
    }
}

const UNFINISHED: &str = "The switch is unfinished: no client can open the repository. Run the upgrade again to finish it, giving it the storage instead of a repository (`ic.upgrade_icechunk_repository(storage, dry_run=False)` in Python, `icechunk repo upgrade` on the command line).";

/// Where the flags stand while the repository is still Icechunk 2.
const FLAGS_OFF: [&str; 3] = [
    "Garbage collection and expiration stay turned off until the switch. To give up",
    "the upgrade, set the garbage_collection and expiration feature flags again and",
    "remove the icechunk_upgrade key from the repository metadata.",
];

const DELETE_LATER: [&str; 3] = [
    "Icechunk 2 files were kept. Delete them when you no longer need them, with",
    "ic.delete_icechunk_2_files(repo, dry_run=False) in Python or",
    "`icechunk repo delete-icechunk-2-files <alias>` on the command line.",
];

fn success_summary(
    outcome: UpgradeOutcome,
    run: &Run,
    scope: CheckScope,
    elapsed: Duration,
) -> Summary {
    let (headline, lines) = match outcome {
        UpgradeOutcome::Switched if run.switched_elsewhere => (
            "The repository is Icechunk 3: another run of the upgrade switched it."
                .to_string(),
            DELETE_LATER.map(str::to_string).to_vec(),
        ),
        UpgradeOutcome::Switched => (
            format!("Upgraded to Icechunk 3 in {}.", duration(elapsed)),
            DELETE_LATER.map(str::to_string).to_vec(),
        ),
        UpgradeOutcome::Converted => (
            format!(
                "Converted {} in {}. {}",
                snapshots(run.converted),
                duration(elapsed),
                checked_text(scope, run.checked.len() as u64)
            ),
            [
                "The repository is still Icechunk 2. Run the upgrade again to switch;",
                "only snapshots created since now will need converting.",
            ]
            .into_iter()
            .chain(FLAGS_OFF.into_iter().filter(|_| run.flags_disabled))
            .map(str::to_string)
            .collect(),
        ),
        UpgradeOutcome::DryRun => {
            let mut lines = vec![
                format!(
                    "{} to convert, {} already converted, {} stale.",
                    snapshots(run.pending),
                    grouped(run.already_converted),
                    grouped(run.stale)
                ),
                format!(
                    "{} chunk refs to read, in {} of manifests.",
                    count(run.refs_to_read),
                    bytes(run.manifest_bytes)
                ),
            ];
            if run.stale > 0 {
                lines.push(
                    "Stale converted snapshots stop the upgrade: run it with discard_converted=True (`--discard-converted` on the command line)."
                        .to_string(),
                );
            }
            lines.push(if run.state == State::HalfSwitched {
                UNFINISHED.to_string()
            } else {
                "Run the upgrade with dry_run=False (without `--dry-run` on the command line) to convert and switch."
                    .to_string()
            });
            ("Dry run: nothing was written.".to_string(), lines)
        }
    };
    Summary { ok: true, headline, lines }
}

/// Whether the text of `kind` already says that the switch stopped half way.
fn says_half_switched(kind: &MigrationErrorKind) -> bool {
    matches!(
        kind,
        MigrationErrorKind::MissingOpsLog { repo_replaced: true, .. }
            | MigrationErrorKind::InvalidUpgradeMetadata { repo_replaced: true, .. }
            | MigrationErrorKind::StaleConversion { repo_replaced: true, .. }
            | MigrationErrorKind::MissingObject { repo_replaced: true, .. }
            | MigrationErrorKind::DamagedSnapshot { repo_replaced: true, .. }
            | MigrationErrorKind::InvalidNodeMetadata { repo_replaced: true, .. }
            | MigrationErrorKind::UpgradeStorageReadOnly { repo_replaced: true }
    )
}

fn failure_summary(err: &MigrationError, run: &Run, elapsed: Duration) -> Summary {
    let Some(phase) = run.phase else {
        return Summary {
            ok: false,
            headline: "Upgrade not started.".to_string(),
            lines: vec![err.kind().to_string(), "Nothing was changed.".to_string()],
        };
    };
    let name = phase.name();
    let name = format!("{}{}", name[..1].to_uppercase(), &name[1..]);
    let text = err.kind().to_string();
    let text = match run.state {
        // another run finished the switch: the action of a half-switched error is void
        State::Icechunk3 => before_half_switched(&text).to_string(),
        _ => text,
    };
    let mut lines = vec![text];
    match run.state {
        State::Icechunk2 => {
            lines.push("The repository is unchanged and works as Icechunk 2.".to_string());
            if run.flags_disabled {
                lines.extend(FLAGS_OFF.map(str::to_string));
            }
        }
        State::HalfSwitched if says_half_switched(err.kind()) => {}
        State::HalfSwitched => lines.push(UNFINISHED.to_string()),
        State::Icechunk3 => {
            lines.push("The repository is already Icechunk 3; nothing more to do.".to_string());
        }
        State::Unknown => lines.push(
            "The state of the repository could not be read. If opening it reports an unfinished upgrade, run the upgrade again."
                .to_string(),
        ),
    }
    let position = run.planned.iter().position(|p| *p == phase).map_or(0, |i| i + 1);
    Summary {
        ok: false,
        headline: format!(
            "Upgrade stopped in phase {position}/{} ({name}) after {}.",
            run.planned.len(),
            duration(elapsed)
        ),
        lines,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        fmt,
        num::NonZeroU16,
        ops::Range,
        pin::Pin,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use chrono::Utc;
    use futures::{Stream, TryStreamExt as _, future::BoxFuture};
    use icechunk_macros::tokio_test;

    use super::{
        CheckScope, CheckScope as Scope, FLAGS_OFF, Run, Start, State, UNFINISHED,
        Upgrade, UpgradeOptions, UpgradeOutcome, UpgradeReport, check_line, display,
        failure_summary, finish_upgrade,
        flags::LOST_SETTINGS_WARNING,
        migrate_2_to_3, plan_line,
        progress::{PHASES, Progress, Summary},
        repo_info::test_support::{TestResult, ops_of, refs_of, tiny_catalog},
        repo_object::{RepoObject, read_repo_object, replace_repo_object},
        retry_note, success_summary,
        switch::test_support::{Rival, raw_repo_object, without_conditional_writes},
        upgrade, upgrade_and_summary,
    };
    use crate::{
        Repository, Storage, StorageError,
        format::{
            Path, SnapshotId,
            format_constants::SpecVersionBin,
            repo_info::UpdateType,
            v3::ids::{CATALOG_CREATED, SNAPSHOTS_DIR, snapshot_fanout_name},
        },
        ic3::test_utils::{Fault, Req, recorded_storage},
        migrations::{MigrationError, MigrationErrorKind, v2_to_v3::progress::Phase},
        new_in_memory_storage,
        ops::gc::{ExpiredRefAction, expire},
        repository::{RepositoryErrorKind, VersionInfo},
        storage::{
            self, GetModifiedResult, PutCondition, StorageContext, StorageResult,
            VersionedUpdateResult,
            intercepting::{Intercept, InterceptingStorage},
        },
        test_utils::repo_with_converging_refs,
    };

    #[test]
    fn options_default_to_a_full_checked_upgrade() {
        let options = UpgradeOptions::new(true);
        assert!(options.dry_run);
        assert!(options.switch);
        assert_eq!(options.check, CheckScope::Tips);
        assert!(!options.discard_converted);
        assert!(!options.no_other_writers);
        assert!(options.progress.is_none());
        assert!(options.log_file.is_none());
        assert_eq!(options.settle_wait, Duration::from_secs(5));
        assert_eq!(options.concurrency, NonZeroU16::new(8).unwrap());
        assert_eq!(options.delta_budget_bytes, 512 << 20);
        assert_eq!(options.progress_interval, Duration::from_secs(5));
        assert!(!UpgradeOptions::new(false).dry_run);
    }

    #[tokio_test]
    async fn upgrade_reads_as_version_2_and_writes_as_version_3()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        let up = Upgrade::new(repo, UpgradeOptions::new(true));
        assert_eq!(up.v2.spec_version(), SpecVersionBin::V2);
        assert_eq!(up.v3.spec_version(), SpecVersionBin::V3);
        assert_eq!(up.progress.refs_done_overall(), 0);
        Ok(())
    }

    #[test]
    fn one_stale_conversion_is_named_in_the_singular() {
        let snapshot = SnapshotId::random();
        let text = |stale| {
            MigrationErrorKind::StaleConversion {
                snapshot: snapshot.clone(),
                stale,
                reason: "its parent changed".to_string(),
                repo_replaced: false,
            }
            .to_string()
        };
        assert!(
            text(1).starts_with(&format!(
                "converted snapshot {snapshot} no longer matches the repository's history: its parent changed."
            )),
            "{}",
            text(1)
        );
        assert!(
            text(2).starts_with("2 converted snapshots no longer match"),
            "{}",
            text(2)
        );
    }

    #[test]
    fn errors_say_the_state_and_the_action() {
        let snapshot = SnapshotId::random();
        let kinds = [
            MigrationErrorKind::UnsupportedStorage,
            MigrationErrorKind::InvalidNodeMetadata {
                snapshot: snapshot.clone(),
                path: "/a".to_string(),
                reason: "expected value at line 1".to_string(),
                repo_replaced: false,
            },
            MigrationErrorKind::StaleConversion {
                snapshot: snapshot.clone(),
                stale: 3,
                reason: "its parent changed".to_string(),
                repo_replaced: false,
            },
            MigrationErrorKind::MissingObject {
                snapshot: snapshot.clone(),
                object: "manifests/ABC".to_string(),
                listed: false,
                repo_replaced: false,
            },
            MigrationErrorKind::MissingObject {
                snapshot: snapshot.clone(),
                object: "manifests/ABC".to_string(),
                listed: true,
                repo_replaced: false,
            },
            MigrationErrorKind::CheckMismatch {
                snapshot: snapshot.clone(),
                path: "/a".to_string(),
                difference: "chunk [0, 1] differs".to_string(),
            },
            MigrationErrorKind::ConditionalWritesDisabled,
            MigrationErrorKind::OtherWriter,
            MigrationErrorKind::WriteAfterSwitch { snapshots: vec![snapshot.clone()] },
            MigrationErrorKind::NotUpgraded,
            MigrationErrorKind::WriteAfterSwitch { snapshots: Vec::new() },
            MigrationErrorKind::CleanupStorageReadOnly,
            MigrationErrorKind::DamagedSnapshot {
                snapshot: snapshot.clone(),
                reason: "a node changed kind".to_string(),
                repo_replaced: false,
            },
            MigrationErrorKind::AlreadySwitched,
            MigrationErrorKind::AlreadyUpgraded,
            MigrationErrorKind::UpgradeStorageReadOnly { repo_replaced: false },
            MigrationErrorKind::DiscardFailed {
                reason: "3 objects under chunk-refs/ failed (access denied)".to_string(),
            },
        ];
        let states = [
            "Nothing was changed",
            "Nothing was deleted",
            "still a working Icechunk 2 repository",
        ];
        for kind in &kinds {
            let text = kind.to_string();
            assert!(states.iter().any(|s| text.contains(s)), "no state in: {text}");
        }
        let gone = kinds[3].to_string();
        let damaged = kinds[4].to_string();
        assert!(gone.contains("Run the upgrade again"));
        assert!(damaged.contains("damaged before the upgrade"));
        assert!(kinds[2].to_string().contains("discard_converted=True"));
        assert!(kinds[2].to_string().contains("--discard-converted"));
        assert!(kinds[6].to_string().contains("no_other_writers=True"));
        assert!(kinds[6].to_string().contains("--no-other-writers"));
        assert!(kinds[7].to_string().contains("--no-other-writers"));
        assert!(kinds[8].to_string().contains(&snapshot.to_string()));
        assert!(kinds[10].to_string().contains("no commits are missing"));
        assert!(kinds[11].to_string().contains("delete_icechunk_2_files again"));
        assert!(kinds[11].to_string().contains("icechunk repo delete-icechunk-2-files"));
        assert!(kinds[13].to_string().contains("already switched"));
        assert!(kinds[13].to_string().contains("--discard-converted"));
        assert!(kinds[14].to_string().contains("delete_icechunk_2_files"));
        assert!(kinds[15].to_string().contains("writable storage"));
        assert!(kinds[16].to_string().contains("--discard-converted"));

        let half_switched = [
            MigrationErrorKind::InvalidNodeMetadata {
                snapshot: snapshot.clone(),
                path: "/a".to_string(),
                reason: "expected value at line 1".to_string(),
                repo_replaced: true,
            },
            MigrationErrorKind::StaleConversion {
                snapshot: snapshot.clone(),
                stale: 3,
                reason: "its parent changed".to_string(),
                repo_replaced: true,
            },
            MigrationErrorKind::MissingObject {
                snapshot: snapshot.clone(),
                object: "manifests/ABC".to_string(),
                listed: true,
                repo_replaced: true,
            },
            MigrationErrorKind::DamagedSnapshot {
                snapshot: snapshot.clone(),
                reason: "a node changed kind".to_string(),
                repo_replaced: true,
            },
            MigrationErrorKind::UpgradeStorageReadOnly { repo_replaced: true },
        ];
        for kind in &half_switched {
            let text = kind.to_string();
            assert!(text.contains("stopped half way"), "no state in: {text}");
            assert!(text.contains("finish_upgrade"), "no action in: {text}");
            assert!(!text.contains("Icechunk 2 repository"), "wrong state in: {text}");
            assert!(!text.contains("discard_converted"), "wrong action in: {text}");
        }
    }

    async fn open(storage: &Arc<dyn Storage + Send + Sync>) -> TestResult<Repository> {
        Ok(Repository::open(Arc::clone(storage)).execute().await?)
    }

    async fn setting(repo: &Repository, name: &str) -> TestResult<Option<bool>> {
        let flag = repo.feature_flags().await?.find(|flag| flag.name() == name);
        Ok(flag.ok_or("no such flag")?.setting())
    }

    async fn main_history(repo: &Repository) -> TestResult<Vec<(SnapshotId, String)>> {
        let version = VersionInfo::BranchTipRef("main".to_string());
        Ok(repo
            .ancestry(&version)
            .await?
            .map_ok(|snapshot| (snapshot.id, snapshot.message))
            .try_collect()
            .await?)
    }

    fn options(dry_run: bool) -> UpgradeOptions {
        UpgradeOptions::new(dry_run)
    }

    async fn summarized(
        start: Start,
        options: UpgradeOptions,
    ) -> (Result<UpgradeReport, MigrationError>, Summary) {
        upgrade_and_summary(start, "test".to_string(), options, Progress::new()).await
    }

    type Action = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

    /// Runs an action once, before the first read of an object under `prefix`.
    struct BeforeRead {
        prefix: &'static str,
        action: Mutex<Option<Action>>,
    }

    impl fmt::Debug for BeforeRead {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("BeforeRead").field("prefix", &self.prefix).finish()
        }
    }

    impl BeforeRead {
        fn new(prefix: &'static str) -> Arc<Self> {
            Arc::new(Self { prefix, action: Mutex::new(None) })
        }

        fn arm(&self, action: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
            *self.action.lock().expect("poison lock") = Some(Box::new(action));
        }

        async fn fire(&self, path: &str) {
            if !path.starts_with(self.prefix) {
                return;
            }
            let action = self.action.lock().expect("poison lock").take();
            if let Some(action) = action {
                action().await;
            }
        }
    }

    #[async_trait]
    impl Intercept for BeforeRead {
        async fn get_object_conditional(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            path: &str,
            previous_version: Option<&storage::VersionInfo>,
        ) -> StorageResult<GetModifiedResult> {
            self.fire(path).await;
            backend.get_object_conditional(ctx, path, previous_version).await
        }

        async fn get_object_range(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            path: &str,
            range: Option<&Range<u64>>,
        ) -> StorageResult<Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>>
        {
            self.fire(path).await;
            backend.get_object_range(ctx, path, range).await
        }
    }

    /// `storage` with `hook` in front of it.
    fn hooked(
        storage: Arc<dyn Storage + Send + Sync>,
        hook: &Arc<BeforeRead>,
    ) -> Arc<dyn Storage + Send + Sync> {
        InterceptingStorage::new(storage, Arc::clone(hook) as Arc<dyn Intercept>)
    }

    #[tokio_test]
    async fn a_switch_another_run_finished_is_a_success() -> TestResult {
        let hook = BeforeRead::new(CATALOG_CREATED);
        let storage = hooked(new_in_memory_storage().await?, &hook);
        let repo = repo_with_converging_refs(&storage).await?;
        let other = open(&storage).await?;
        // the other run switches after this one read `repo` and before it replaces it
        hook.arm(move || {
            Box::pin(async move {
                let report =
                    migrate_2_to_3(other, options(false)).await.expect("a switch");
                assert_eq!(report.outcome, UpgradeOutcome::Switched);
            })
        });

        let (report, summary) = summarized(Start::Repository(repo), options(false)).await;

        assert_eq!(report?.outcome, UpgradeOutcome::Switched);
        assert!(summary.headline.contains("another run of the upgrade"), "{summary:?}");
        assert_eq!(open(&storage).await?.spec_version(), SpecVersionBin::V3);
        Ok(())
    }

    #[tokio_test]
    async fn a_repo_object_another_run_replaced_is_switched_by_this_one() -> TestResult {
        let hook = BeforeRead::new(CATALOG_CREATED);
        let backend = new_in_memory_storage().await?;
        let storage = hooked(Arc::clone(&backend), &hook);
        let repo = repo_with_converging_refs(&storage).await?;
        let refs = refs_of(&repo).await?;
        // another run replaces `repo` and stops before the first root
        let settings = backend.default_settings().await?;
        hook.arm(move || {
            Box::pin(async move {
                let labels = Default::default();
                let ctx = StorageContext::without_node(&settings, &labels);
                let read =
                    read_repo_object(backend.as_ref(), &ctx).await.expect("`repo`");
                let RepoObject::V2 { info, version } = read else {
                    panic!("not an Icechunk 2 repo info")
                };
                replace_repo_object(backend.as_ref(), &ctx, &info, &version, 1)
                    .await
                    .expect("a replacement");
            })
        });

        let (report, summary) = summarized(Start::Repository(repo), options(false)).await;

        assert_eq!(report?.outcome, UpgradeOutcome::Switched);
        assert_eq!(summary.headline.split(" in ").next(), Some("Upgraded to Icechunk 3"));
        let upgraded = open(&storage).await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(refs_of(&upgraded).await?, refs);
        Ok(())
    }

    /// `repo_with_converging_refs` on recorded storage behind `hook`, upgraded up to
    /// the replacement of `repo`.
    async fn half_switched(
        hook: &Arc<BeforeRead>,
    ) -> TestResult<(Arc<dyn Storage + Send + Sync>, Arc<crate::ic3::test_utils::Recorder>)>
    {
        let (recorded, recorder) = recorded_storage().await;
        let storage = hooked(recorded, hook);
        let repo = repo_with_converging_refs(&storage).await?;
        recorder.arm(Fault { req: Req::Create, prefix: "catalog/created", after: None });
        assert!(migrate_2_to_3(repo, options(false)).await.is_err());
        Ok((storage, recorder))
    }

    #[tokio_test]
    async fn a_finish_another_run_completed_rewrites_nothing() -> TestResult {
        let hook = BeforeRead::new(SNAPSHOTS_DIR);
        let (storage, recorder) = half_switched(&hook).await?;
        let other = Arc::clone(&storage);
        let other_recorder = Arc::clone(&recorder);
        // the other run finishes while this one surveys the converted snapshots
        hook.arm(move || {
            Box::pin(async move {
                finish_upgrade(other, None, options(false))
                    .await
                    .expect("a finished switch");
                other_recorder.take_requests();
            })
        });

        let start = Start::Storage { storage: Arc::clone(&storage), config: None };
        let (report, summary) = summarized(start, options(false)).await;

        assert_eq!(report?.outcome, UpgradeOutcome::Switched);
        assert!(summary.headline.contains("another run of the upgrade"), "{summary:?}");
        assert!(!recorder.take_requests().into_iter().any(|(req, _)| is_write(req)));
        assert_eq!(open(&storage).await?.spec_version(), SpecVersionBin::V3);
        Ok(())
    }

    #[tokio_test]
    async fn an_error_while_finishing_says_the_switch_is_half_done() -> TestResult {
        let hook = BeforeRead::new(CATALOG_CREATED);
        let (storage, _) = half_switched(&hook).await?;
        // the newest snapshot loses its converted object and its Icechunk 2 object
        let repo = Repository::open(Arc::clone(&storage)).execute().await;
        assert!(repo.is_err());
        let ctx_settings = storage.default_settings().await?;
        let labels = Default::default();
        let ctx = StorageContext::without_node(&ctx_settings, &labels);
        let RepoObject::Replaced { info, .. } =
            read_repo_object(storage.as_ref(), &ctx).await?
        else {
            return Err("`repo` is not replaced".into());
        };
        let tip = info.branches()?.find(|(name, _)| *name == "main").ok_or("no main")?.1;
        storage
            .delete_batch(
                &ctx,
                SNAPSHOTS_DIR,
                vec![(snapshot_fanout_name(&tip), 0), (tip.to_string(), 0)],
            )
            .await?;

        let start = Start::Storage { storage: Arc::clone(&storage), config: None };
        let (failed, summary) = summarized(start, options(false)).await;

        let err = failed.err().ok_or("no error")?;
        assert!(
            matches!(
                err.kind,
                MigrationErrorKind::MissingObject {
                    repo_replaced: true,
                    listed: true,
                    ..
                }
            ),
            "{err}"
        );
        // the state is said once, by the error
        assert_eq!(summary.lines, [err.kind.to_string()]);
        Ok(())
    }

    #[tokio_test]
    async fn a_dry_run_that_finds_the_repository_switched_shows_the_switch() -> TestResult
    {
        let hook = BeforeRead::new("repo");
        let storage = hooked(new_in_memory_storage().await?, &hook);
        let repo = repo_with_converging_refs(&storage).await?;
        let other = open(&storage).await?;
        // the other run switches before this one reads `repo`
        hook.arm(move || {
            Box::pin(async move {
                migrate_2_to_3(other, options(false)).await.expect("a switch");
            })
        });

        let progress = Progress::new();
        let (report, _) = upgrade_and_summary(
            Start::Repository(repo),
            "test".to_string(),
            options(true),
            Arc::clone(&progress),
        )
        .await;

        assert_eq!(report?.outcome, UpgradeOutcome::Switched);
        assert_eq!(progress.planned(), [Phase::Plan, Phase::Switch]);
        Ok(())
    }

    #[derive(Debug)]
    struct ReadOnly;

    #[async_trait]
    impl Intercept for ReadOnly {
        async fn can_write(
            &self,
            _: &(dyn Storage + Send + Sync),
        ) -> StorageResult<bool> {
            Ok(false)
        }
    }

    #[tokio_test]
    async fn read_only_storage_while_finishing_says_the_switch_is_half_done() -> TestResult
    {
        let hook = BeforeRead::new(CATALOG_CREATED);
        let (storage, _) = half_switched(&hook).await?;
        let read_only = InterceptingStorage::new(storage, Arc::new(ReadOnly));

        let start = Start::Storage { storage: read_only, config: None };
        let (failed, summary) = summarized(start, options(false)).await;

        let err = failed.err().ok_or("no error")?;
        assert!(
            matches!(
                err.kind,
                MigrationErrorKind::UpgradeStorageReadOnly { repo_replaced: true }
            ),
            "{err}"
        );
        assert!(err.kind.to_string().contains("again with writable storage"), "{err}");
        assert_eq!(summary.lines, [err.kind.to_string()]);
        Ok(())
    }

    fn is_write(req: Req) -> bool {
        matches!(req, Req::Put | Req::Create | Req::Delete)
    }

    fn group_json() -> Bytes {
        Bytes::from_static(br#"{"zarr_format":3,"node_type":"group"}"#)
    }

    #[tokio_test]
    async fn a_dry_run_reports_and_writes_nothing() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let repo = repo_with_converging_refs(&storage).await?;
        recorder.take_requests();

        let report = migrate_2_to_3(repo, UpgradeOptions::new(true)).await?;

        assert_eq!(report.outcome, UpgradeOutcome::DryRun);
        assert_eq!(report.snapshots, 6);
        assert_eq!(report.snapshots_pending, 6);
        assert_eq!(report.snapshots_already_converted, 0);
        assert_eq!(report.snapshots_converted, 0);
        assert_eq!(report.snapshots_stale, 0);
        assert_eq!(report.switch_attempts, 0);
        assert!(!recorder.take_requests().into_iter().any(|(req, _)| is_write(req)));
        let repo = open(&storage).await?;
        assert_eq!(repo.spec_version(), SpecVersionBin::V2);
        assert_eq!(setting(&repo, "garbage_collection").await?, None);
        assert!(repo.get_metadata().await?.is_empty());
        Ok(())
    }

    #[tokio_test]
    async fn convert_only_and_then_the_whole_upgrade() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&storage).await?;

        let options = UpgradeOptions { switch: false, ..UpgradeOptions::new(false) };
        let report = migrate_2_to_3(repo, options).await?;

        assert_eq!(report.outcome, UpgradeOutcome::Converted);
        assert_eq!(report.snapshots, 6);
        assert_eq!(report.snapshots_converted, 6);
        assert_eq!(report.snapshots_already_converted, 0);
        // `main`, `other` and `tip` share a snapshot; `mid` has its own
        assert_eq!(report.snapshots_checked, 2);
        assert_eq!(report.switch_attempts, 0);
        let repo = open(&storage).await?;
        assert_eq!(repo.spec_version(), SpecVersionBin::V2);
        assert_eq!(setting(&repo, "garbage_collection").await?, Some(false));
        assert_eq!(setting(&repo, "expiration").await?, Some(false));

        let report = migrate_2_to_3(repo, UpgradeOptions::new(false)).await?;

        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        assert_eq!(report.snapshots_converted, 0);
        assert_eq!(report.snapshots_already_converted, 6);
        assert_eq!(report.snapshots_checked, 2);
        assert_eq!(report.switch_attempts, 1);
        assert_eq!(open(&storage).await?.spec_version(), SpecVersionBin::V3);
        Ok(())
    }

    #[tokio_test]
    async fn the_upgraded_repository_has_the_same_history() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&storage).await?;
        repo.set_feature_flag("expiration", Some(true)).await?;
        let refs = refs_of(&repo).await?;
        let history = main_history(&repo).await?;
        let ops = ops_of(&repo).await?;

        let report = migrate_2_to_3(repo, UpgradeOptions::new(false)).await?;
        assert_eq!(report.outcome, UpgradeOutcome::Switched);

        let upgraded = open(&storage).await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(refs_of(&upgraded).await?, refs);
        assert_eq!(main_history(&upgraded).await?, history);
        // the migration, the upgrade's three changes, then the ops as they were
        let log = ops_of(&upgraded).await?;
        assert_eq!(
            log[0].1,
            UpdateType::RepoMigratedUpdate {
                from_version: SpecVersionBin::V2,
                to_version: SpecVersionBin::V3
            }
        );
        assert!(matches!(log[1].1, UpdateType::FeatureFlagChanged { .. }));
        assert!(matches!(log[2].1, UpdateType::FeatureFlagChanged { .. }));
        assert_eq!(log[3].1, UpdateType::MetadataChangedUpdate);
        assert_eq!(log[4..], ops[..]);
        // the flags are back, the upgrade's key is gone
        assert_eq!(setting(&upgraded, "garbage_collection").await?, None);
        assert_eq!(setting(&upgraded, "expiration").await?, Some(true));
        assert!(upgraded.get_metadata().await?.is_empty());
        Ok(())
    }

    #[tokio_test]
    async fn a_second_upgrade_is_refused() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&storage).await?;
        migrate_2_to_3(repo, UpgradeOptions::new(false)).await?;

        let again =
            migrate_2_to_3(open(&storage).await?, UpgradeOptions::new(false)).await;
        let err = again.err().ok_or("no error")?;
        assert!(matches!(err.kind, MigrationErrorKind::AlreadyUpgraded));

        let again =
            finish_upgrade(Arc::clone(&storage), None, UpgradeOptions::new(false)).await;
        let err = again.err().ok_or("no error")?;
        assert!(matches!(err.kind, MigrationErrorKind::AlreadyUpgraded));
        Ok(())
    }

    #[tokio_test]
    async fn finish_upgrade_completes_a_half_done_switch() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let repo = repo_with_converging_refs(&storage).await?;
        let refs = refs_of(&repo).await?;

        recorder.arm(Fault { req: Req::Create, prefix: "catalog/created", after: None });
        let (failed, summary) = summarized(Start::Repository(repo), options(false)).await;
        assert!(failed.is_err());
        assert_eq!(
            summary.headline.split(" after ").next(),
            Some("Upgrade stopped in phase 4/4 (Switch)")
        );
        assert_eq!(summary.lines.last().map(String::as_str), Some(UNFINISHED));
        let err = open(&storage).await.err().ok_or("a half-done switch opened")?;
        let err = err.downcast::<crate::repository::RepositoryError>()?;
        assert!(matches!(err.kind, RepositoryErrorKind::UpgradeUnfinished));

        // `switch=False` doesn't stop it, and the display shows every phase it runs
        let progress = Progress::new();
        let start = Start::Storage { storage: Arc::clone(&storage), config: None };
        let options = UpgradeOptions { switch: false, ..options(false) };
        let (report, summary) = upgrade_and_summary(
            start,
            "test".to_string(),
            options,
            Arc::clone(&progress),
        )
        .await;
        let report = report?;
        assert_eq!(progress.planned(), PHASES.to_vec());
        assert_eq!(summary.headline.split(" in ").next(), Some("Upgraded to Icechunk 3"));

        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        assert_eq!(report.snapshots_already_converted, 6);
        assert_eq!(report.snapshots_converted, 0);
        let upgraded = open(&storage).await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(refs_of(&upgraded).await?, refs);
        Ok(())
    }

    #[tokio_test]
    async fn finish_upgrade_upgrades_an_icechunk_2_repository() -> TestResult {
        let storage = new_in_memory_storage().await?;
        repo_with_converging_refs(&storage).await?;

        let report =
            finish_upgrade(Arc::clone(&storage), None, UpgradeOptions::new(false))
                .await?;

        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        assert_eq!(open(&storage).await?.spec_version(), SpecVersionBin::V3);
        Ok(())
    }

    #[tokio_test]
    async fn stale_conversions_stop_the_upgrade_until_they_are_discarded() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&storage).await?;
        let options = UpgradeOptions { switch: false, ..UpgradeOptions::new(false) };
        migrate_2_to_3(repo, options).await?;

        // an old client's expiration: it ignores the disabled flag
        let repo = open(&storage).await?;
        repo.set_feature_flag("expiration", None).await?;
        expire(
            Arc::clone(repo.asset_manager()),
            Utc::now(),
            ExpiredRefAction::Ignore,
            ExpiredRefAction::Ignore,
            None,
            repo.config().num_updates_per_repo_info_file(),
        )
        .await?;

        let stopped =
            migrate_2_to_3(open(&storage).await?, UpgradeOptions::new(false)).await;
        let err = stopped.err().ok_or("no error")?;
        assert!(matches!(err.kind, MigrationErrorKind::StaleConversion { .. }));
        assert_eq!(open(&storage).await?.spec_version(), SpecVersionBin::V2);

        let options =
            UpgradeOptions { discard_converted: true, ..UpgradeOptions::new(false) };
        let report = migrate_2_to_3(open(&storage).await?, options).await?;
        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        assert_eq!(report.snapshots_already_converted, 0);
        assert_eq!(open(&storage).await?.spec_version(), SpecVersionBin::V3);
        Ok(())
    }

    /// Commits to `main` when the switch reads `catalog/created`: after it read `repo`
    /// and before it replaces it.
    #[derive(Default)]
    struct LateCommit {
        repo: Mutex<Option<Repository>>,
    }

    impl fmt::Debug for LateCommit {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("LateCommit")
        }
    }

    impl LateCommit {
        fn take(&self) -> Option<Repository> {
            self.repo.lock().expect("poison lock").take()
        }
    }

    #[async_trait]
    impl Intercept for LateCommit {
        async fn get_object_conditional(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            path: &str,
            previous_version: Option<&storage::VersionInfo>,
        ) -> StorageResult<GetModifiedResult> {
            let repo = if path == CATALOG_CREATED { self.take() } else { None };
            if let Some(repo) = repo {
                let mut session = repo.writable_session("main").await.expect("a session");
                let path: Path = "/late".try_into().expect("a path");
                session.add_group(path, group_json()).await.expect("a group");
                session
                    .commit("late")
                    .max_concurrent_nodes(8)
                    .execute()
                    .await
                    .expect("a commit");
            }
            backend.get_object_conditional(ctx, path, previous_version).await
        }
    }

    #[tokio_test]
    async fn a_commit_during_the_switch_is_converted_first() -> TestResult {
        let late = Arc::new(LateCommit::default());
        let storage: Arc<dyn Storage + Send + Sync> = InterceptingStorage::new(
            new_in_memory_storage().await?,
            Arc::clone(&late) as Arc<dyn Intercept>,
        );
        let repo = repo_with_converging_refs(&storage).await?;
        *late.repo.lock().expect("poison lock") = Some(open(&storage).await?);

        let report = migrate_2_to_3(repo, UpgradeOptions::new(false)).await?;

        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        assert_eq!(report.switch_attempts, 2);
        assert_eq!(report.snapshots, 7);
        assert_eq!(report.snapshots_converted, 7);
        // the new tip of `main` was checked too
        assert_eq!(report.snapshots_checked, 3);
        let upgraded = open(&storage).await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        let history = main_history(&upgraded).await?;
        assert_eq!(history.len(), 7);
        assert_eq!(history[0].1, "late");
        Ok(())
    }

    /// Replaces the repository metadata once, right after the first converted snapshot
    /// is written: during the convert phase, after the plan phase saved the flags.
    #[derive(Default)]
    struct MetadataReplacer {
        repo: Mutex<Option<Repository>>,
    }

    impl fmt::Debug for MetadataReplacer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("MetadataReplacer")
        }
    }

    impl MetadataReplacer {
        async fn after_write(&self, path: &str) {
            if !path.starts_with(&format!("{SNAPSHOTS_DIR}/")) {
                return;
            }
            let repo = self.repo.lock().expect("poison lock").take();
            if let Some(repo) = repo {
                repo.set_metadata(&Default::default()).await.expect("new metadata");
            }
        }
    }

    #[async_trait]
    impl Intercept for MetadataReplacer {
        async fn put_object(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            path: &str,
            bytes: Bytes,
            content_type: Option<&str>,
            metadata: Vec<(String, String)>,
            hint: storage::WriteHint,
        ) -> StorageResult<()> {
            backend.put_object(ctx, path, bytes, content_type, metadata, hint).await?;
            self.after_write(path).await;
            Ok(())
        }

        async fn put_object_conditional(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            path: &str,
            bytes: Bytes,
            content_type: Option<&str>,
            metadata: Vec<(String, String)>,
            condition: PutCondition<'_>,
        ) -> StorageResult<VersionedUpdateResult> {
            let result = backend
                .put_object_conditional(
                    ctx,
                    path,
                    bytes,
                    content_type,
                    metadata,
                    condition,
                )
                .await?;
            self.after_write(path).await;
            Ok(result)
        }
    }

    #[tokio_test]
    async fn metadata_replaced_during_the_conversion_restores_the_default_flags()
    -> TestResult {
        let replacer = Arc::new(MetadataReplacer::default());
        let storage: Arc<dyn Storage + Send + Sync> = InterceptingStorage::new(
            new_in_memory_storage().await?,
            Arc::clone(&replacer) as Arc<dyn Intercept>,
        );
        let repo = repo_with_converging_refs(&storage).await?;
        *replacer.repo.lock().expect("poison lock") = Some(open(&storage).await?);

        let progress = Progress::new();
        let title = "test".to_string();
        let options = UpgradeOptions::new(false);
        let report =
            upgrade(Start::Repository(repo), title, options, Arc::clone(&progress))
                .await?;

        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        assert_eq!(report.switch_attempts, 2);
        assert!(replacer.repo.lock().expect("poison lock").is_none(), "no replacement");
        let upgraded = open(&storage).await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        // the saved settings are lost: the defaults, not the disabled flags
        assert_eq!(setting(&upgraded, "garbage_collection").await?, None);
        assert_eq!(setting(&upgraded, "expiration").await?, None);
        let now = progress.now();
        assert_eq!(now.warnings, 1);
        assert_eq!(now.latest_warning.as_deref(), Some(LOST_SETTINGS_WARNING));
        Ok(())
    }

    #[tokio_test]
    async fn another_writer_on_a_store_without_conditional_writes_stops_the_switch()
    -> TestResult {
        let rival = Arc::new(Rival::default());
        let storage: Arc<dyn Storage + Send + Sync> = InterceptingStorage::new(
            new_in_memory_storage().await?,
            Arc::clone(&rival) as Arc<dyn Intercept>,
        );
        repo_with_converging_refs(&storage).await?;
        let reopen = || async {
            Repository::open(Arc::clone(&storage))
                .config(without_conditional_writes())
                .execute()
                .await
        };

        // without the caller's word, the switch is refused after the conversion
        let refused = migrate_2_to_3(reopen().await?, UpgradeOptions::new(false)).await;
        let err = refused.err().ok_or("no error")?;
        assert!(matches!(err.kind, MigrationErrorKind::ConditionalWritesDisabled));

        // the flags are set and every snapshot is converted: the next write of `repo`
        // is the replacement
        let up = Upgrade::new(reopen().await?, UpgradeOptions::new(false));
        rival.arm(10, raw_repo_object(&up).await?);
        let options = UpgradeOptions {
            no_other_writers: true,
            settle_wait: Duration::from_millis(10),
            ..UpgradeOptions::new(false)
        };
        let (stopped, summary) =
            summarized(Start::Repository(reopen().await?), options).await;
        let err = stopped.err().ok_or("no error")?;
        assert!(matches!(err.kind, MigrationErrorKind::OtherWriter));
        assert_eq!(reopen().await?.spec_version(), SpecVersionBin::V2);
        // read after the failure, with the flags the upgrade left disabled
        assert_eq!(
            summary.lines[1],
            "The repository is unchanged and works as Icechunk 2."
        );
        assert_eq!(summary.lines[2..], FLAGS_OFF.map(str::to_string));
        Ok(())
    }

    #[tokio_test]
    async fn flag_settings_lost_between_runs_become_the_defaults() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&storage).await?;
        let options = UpgradeOptions { switch: false, ..UpgradeOptions::new(false) };
        migrate_2_to_3(repo, options).await?;

        // replaces all metadata: the saved settings are gone, the flags still disabled
        let repo = open(&storage).await?;
        repo.set_metadata(&Default::default()).await?;
        assert_eq!(setting(&repo, "garbage_collection").await?, Some(false));

        let progress = Progress::new();
        let title = "test".to_string();
        let options = UpgradeOptions::new(false);
        let report =
            upgrade(Start::Repository(repo), title, options, Arc::clone(&progress))
                .await?;

        assert_eq!(report.outcome, UpgradeOutcome::Switched);
        let upgraded = open(&storage).await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        let enabled = upgraded
            .enabled_feature_flags()
            .await?
            .map(|flag| flag.name())
            .collect::<HashSet<_>>();
        assert!(enabled.contains("garbage_collection"), "{enabled:?}");
        assert!(enabled.contains("expiration"), "{enabled:?}");
        let now = progress.now();
        assert_eq!(now.warnings, 1);
        assert_eq!(now.latest_warning.as_deref(), Some(LOST_SETTINGS_WARNING));
        Ok(())
    }

    #[tokio_test]
    async fn a_version_3_repository_is_not_upgraded() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V3)
            .config(tiny_catalog())
            .execute()
            .await?;
        let refused = migrate_2_to_3(repo, UpgradeOptions::new(true)).await;
        let err = refused.err().ok_or("no error")?;
        assert!(matches!(err.kind, MigrationErrorKind::AlreadyUpgraded));
        Ok(())
    }

    fn run(phase: Phase, converted: u64, checked: usize) -> Run {
        Run {
            phase: Some(phase),
            planned: vec![Phase::Plan, Phase::Convert, Phase::Check, Phase::Switch],
            converted,
            checked: (0..checked).map(|_| SnapshotId::random()).collect::<HashSet<_>>(),
            ..Run::default()
        }
    }

    #[test]
    fn summaries_have_the_approved_texts() {
        let converted = success_summary(
            UpgradeOutcome::Converted,
            &Run { flags_disabled: true, ..run(Phase::Check, 9_870, 31) },
            Scope::Tips,
            Duration::from_secs(3 * 3600 + 5 * 60),
        );
        assert!(converted.ok);
        assert_eq!(
            converted.headline,
            "Converted 9,870 snapshots in 3h 05m. Checked 31 tips."
        );
        assert_eq!(
            converted.lines[..2],
            [
                "The repository is still Icechunk 2. Run the upgrade again to switch;",
                "only snapshots created since now will need converting.",
            ]
        );
        assert!(converted.lines[2..].join(" ").contains("garbage_collection"));
        // flags this call found enabled and couldn't disable are not claimed off
        let flags_on = success_summary(
            UpgradeOutcome::Converted,
            &run(Phase::Check, 9_870, 31),
            Scope::Tips,
            Duration::from_secs(60),
        );
        assert_eq!(flags_on.lines, converted.lines[..2]);

        let switched = success_summary(
            UpgradeOutcome::Switched,
            &run(Phase::Switch, 9_870, 31),
            Scope::Tips,
            Duration::from_secs(3 * 3600 + 31 * 60),
        );
        assert_eq!(switched.headline, "Upgraded to Icechunk 3 in 3h 31m.");
        assert_eq!(
            switched.lines,
            [
                "Icechunk 2 files were kept. Delete them when you no longer need them, with",
                "ic.delete_icechunk_2_files(repo, dry_run=False) in Python or",
                "`icechunk repo delete-icechunk-2-files <alias>` on the command line.",
            ]
        );

        let dry = success_summary(
            UpgradeOutcome::DryRun,
            &Run {
                pending: 9_870,
                already_converted: 120,
                refs_to_read: 3_100_000_000,
                manifest_bytes: 41_200_000_000,
                ..run(Phase::Plan, 0, 0)
            },
            Scope::Tips,
            Duration::from_secs(125),
        );
        assert_eq!(dry.headline, "Dry run: nothing was written.");
        assert_eq!(
            dry.lines[..2],
            [
                "9,870 snapshots to convert, 120 already converted, 0 stale.",
                "3.1B chunk refs to read, in 41.2 GB of manifests.",
            ]
        );

        let err = MigrationError::capture(MigrationErrorKind::OtherWriter);
        let failed = failure_summary(
            &err,
            &run(Phase::Convert, 10, 0),
            Duration::from_secs(3600 + 12 * 60),
        );
        assert!(!failed.ok);
        assert_eq!(
            failed.headline,
            "Upgrade stopped in phase 2/4 (Convert) after 1h 12m."
        );
        assert_eq!(
            failed.lines,
            [
                MigrationErrorKind::OtherWriter.to_string(),
                "The repository is unchanged and works as Icechunk 2.".to_string(),
            ]
        );

        let convert_only = Run {
            planned: vec![Phase::Plan, Phase::Convert, Phase::Check],
            ..run(Phase::Check, 10, 0)
        };
        let failed = failure_summary(&err, &convert_only, Duration::from_secs(5));
        assert_eq!(failed.headline, "Upgrade stopped in phase 3/3 (Check) after 5s.");

        let half = Run { state: State::HalfSwitched, ..run(Phase::Switch, 0, 0) };
        let failed = failure_summary(&err, &half, Duration::from_secs(5));
        assert_eq!(failed.headline, "Upgrade stopped in phase 4/4 (Switch) after 5s.");
        assert!(failed.lines[1].contains("Run the upgrade again to finish it"));
        assert!(failed.lines[1].contains("upgrade_icechunk_repository(storage"));
        assert!(failed.lines[1].contains("`icechunk repo upgrade`"));

        let failed = failure_summary(&err, &Run::default(), Duration::from_secs(1));
        assert_eq!(failed.headline, "Upgrade not started.");
        assert_eq!(failed.lines[1], "Nothing was changed.");
    }

    #[test]
    fn a_failure_that_says_the_switch_is_unfinished_says_it_once() {
        let half = Run { state: State::HalfSwitched, ..run(Phase::Switch, 0, 0) };
        let kind = MigrationErrorKind::MissingOpsLog {
            object: "overwritten/repo.ABC".to_string(),
            repo_replaced: true,
        };
        let text = kind.to_string();
        let failed = failure_summary(
            &MigrationError::capture(kind),
            &half,
            Duration::from_secs(5),
        );
        assert_eq!(failed.lines, [text]);
    }

    #[test]
    fn a_failure_after_another_run_switched_gives_no_action() {
        let done = Run { state: State::Icechunk3, ..run(Phase::Switch, 0, 0) };
        let kind = MigrationErrorKind::MissingOpsLog {
            object: "overwritten/repo.ABC".to_string(),
            repo_replaced: true,
        };
        let failed = failure_summary(
            &MigrationError::capture(kind),
            &done,
            Duration::from_secs(5),
        );
        assert_eq!(
            failed.lines,
            [
                "the ops log of the repository is incomplete: `overwritten/repo.ABC`, which holds its older entries, is missing",
                "The repository is already Icechunk 3; nothing more to do.",
            ]
        );
    }

    #[test]
    fn phase_lines_have_the_approved_texts() {
        assert_eq!(
            plan_line(9_870, 3_100_000_000),
            "9,870 snapshots to convert, 3.1B chunk refs to read"
        );
        assert_eq!(
            check_line(Scope::Tips, 31, 410_000_000),
            "31 branch and tag tips, 410M refs"
        );
        assert_eq!(
            check_line(Scope::All, 9_870, 3_100_000_000),
            "9,870 snapshots, 3.1B refs"
        );
        assert_eq!(check_line(Scope::None, 0, 0), "skipped");
        assert_eq!(retry_note(3), "3 new snapshots arrived, converting them first");
        assert_eq!(retry_note(1), "1 new snapshot arrived, converting it first");
        assert_eq!(retry_note(0), "the repository changed, trying again");
        assert_eq!(display::duration(Duration::from_secs(125)), "2m 05s");
    }

    #[tokio_test]
    async fn the_upgrade_runs_on_any_thread() -> TestResult {
        fn is_send<T: Send>(_: &T) {}
        let storage = new_in_memory_storage().await?;
        let repo = repo_with_converging_refs(&storage).await?;
        is_send(&migrate_2_to_3(repo, options(true)));
        is_send(&finish_upgrade(storage, None, options(true)));
        Ok(())
    }

    #[test]
    fn a_report_is_plain_data() {
        fn is_send<T: Send + Sync + Clone>() {}
        is_send::<UpgradeReport>();
    }
}
