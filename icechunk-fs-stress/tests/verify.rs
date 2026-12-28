#![cfg(unix)]
#![expect(clippy::unwrap_used, clippy::panic, reason = "test helpers")]

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    time::{Duration, Instant, SystemTime},
};

use chrono::{DateTime, Utc};
use icechunk::format::v3::ids::{CATALOG_CREATED, RECENT, catalog_root_path};
use icechunk_fs_stress::{
    config::{Mode, RunConfig, WorkerId},
    control::{Control, WaitOutcome, register, wait_for_go, write_control},
    env_info::{HostDone, HostInfo, host_info},
    layout::RunRoot,
    log::{LogName, LogWriter, Op, OpResult, Record, read_log},
    oracle::{History, Verdict, Violation, Warning, roots::check_roots},
    recovery::recovery_worker,
    report::Report,
    storage_mode::{self, Attempt, Created, INIT_WRITER, RootPayload, Writer},
    supervisor,
    verify::verify,
};
use uuid::Uuid;

const POLL: Duration = Duration::from_millis(10);

fn no_faults(mode: Mode, hosts: u32) -> RunConfig {
    let mut config = RunConfig::defaults(mode, hosts);
    config.faults.kill_probability = 0.0;
    config.faults.pause_probability = 0.0;
    config.external_kill_every = None;
    config
}

fn unix_ms(t: SystemTime) -> i64 {
    DateTime::<Utc>::from(t).timestamp_millis()
}

fn write_done(root: &RunRoot, tag: &str, go_seen_at: SystemTime, stopped_at: SystemTime) {
    let done = HostDone {
        tag: tag.to_owned(),
        go_seen_at_ms: unix_ms(go_seen_at),
        stopped_at_ms: unix_ms(stopped_at),
        workers: 1,
        incarnations_spawned: 1,
        external_kills: 0,
        stragglers: 0,
    };
    fs::write(root.host_done(tag), serde_json::to_vec(&done).unwrap()).unwrap();
}

fn harness_details(report: &Report) -> Vec<&str> {
    report
        .verdict
        .violations
        .iter()
        .map(|violation| match violation {
            Violation::Harness { detail } => detail.as_str(),
            other => panic!("unexpected violation {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn missing_done_entries_are_harness_errors_and_leave_the_repository_alone() {
    let dir = tempfile::tempdir().unwrap();
    let root = RunRoot::new(dir.path().join("run"));
    supervisor::init(&root, &no_faults(Mode::Storage, 2)).await.unwrap();
    for tag in ["a", "b"] {
        register(&root, &host_info(tag, &root.storage())).unwrap();
    }
    fs::write(root.go(), "a\nb\n").unwrap();
    let participants = BTreeSet::from(["a".to_owned(), "b".to_owned()]);
    write_control(&root, &Control::Go { participants }).unwrap();
    // One change by a's worker: verify requires a landed operation.
    {
        let config = no_faults(Mode::Storage, 2);
        let who = WorkerId { tag: "a".to_owned(), slot: "0".to_owned(), incarnation: 0 };
        let log = LogWriter::create(&root.worker_log("a", "0", 0)).unwrap();
        let storage = storage_mode::storage(&root, &config, None).await.unwrap();
        let mut writer = Writer::new(storage, &who, &config).await.unwrap();
        let attempt = writer.attempt(&log).await.unwrap();
        assert!(matches!(attempt, Attempt::Logged(OpResult::Ack { .. })), "{attempt:?}");
    }
    let now = SystemTime::now();
    write_done(&root, "a", now, now);
    // A live writer's staging file, as far as verify can tell.
    let stage = root.storage().join(format!("{RECENT}.staging.{}", Uuid::new_v4()));
    fs::write(&stage, b"t").unwrap();

    let started = Instant::now();
    let report = verify(&root, Duration::from_secs(1)).await.unwrap();
    assert!(started.elapsed() >= Duration::from_secs(1));
    let details = harness_details(&report);
    assert!(
        matches!(&details[..], [detail] if detail.contains("done/") && detail.ends_with(": b")),
        "{details:?}"
    );
    assert_eq!(report.exit_code(), 3);
    assert_eq!(report.done.len(), 1);
    assert_eq!(report.hosts.len(), 2);
    assert_eq!(report.participants.tags.len(), 2);
    assert!(report.summary().contains(" 2 host(s)"), "{}", report.summary());
    assert_eq!(report.recovery_ms, None);
    assert!(
        report.summary().contains("skipped: hosts still missing: b"),
        "{}",
        report.summary()
    );
    assert_eq!(Report::load(&root).unwrap(), report);
    let who = recovery_worker();
    assert!(!root.worker_log(&who.tag, &who.slot, who.incarnation).exists());
    let age = fs::metadata(&stage).unwrap().modified().unwrap().elapsed().unwrap();
    assert!(age < Duration::from_secs(3600), "{age:?}");

    // Once the late host finished, the run verifies in full.
    write_done(&root, "b", now, now);
    let report = verify(&root, Duration::from_secs(1)).await.unwrap();
    assert!(report.passed, "{}", report.summary());
    assert!(report.recovery_ms.is_some());
    assert!(!stage.exists());
}

#[tokio::test]
async fn violations_with_hosts_missing_are_provisional() {
    let dir = tempfile::tempdir().unwrap();
    let root = RunRoot::new(dir.path().join("run"));
    supervisor::init(&root, &no_faults(Mode::Storage, 2)).await.unwrap();
    for tag in ["a", "b"] {
        register(&root, &host_info(tag, &root.storage())).unwrap();
    }
    fs::write(root.go(), "a\nb\n").unwrap();
    let participants = BTreeSet::from(["a".to_owned(), "b".to_owned()]);
    write_control(&root, &Control::Go { participants }).unwrap();
    let now = SystemTime::now();
    write_done(&root, "a", now, now);
    // An ack of a root that doesn't exist, as a still-running host could log
    // one after verify read the roots.
    let log = LogWriter::create(&root.worker_log("b", "0", 0)).unwrap();
    let id = Uuid::new_v4();
    let op = Op::Create { n: 1 << 40 };
    log.append(&Record::Intent { t_ms: unix_ms(now), id, op }).unwrap();
    let ack = OpResult::Ack { snapshot: None };
    log.append(&Record::Outcome { t_ms: unix_ms(now), id, result: ack }).unwrap();

    let report = verify(&root, Duration::from_secs(1)).await.unwrap();
    assert!(
        report
            .verdict
            .violations
            .iter()
            .any(|v| matches!(v, Violation::LostUpdate { .. })),
        "{}",
        report.summary()
    );
    assert_eq!(report.participants.missing, ["b"]);
    assert_eq!(report.exit_code(), 3, "{}", report.summary());
    assert!(
        report.summary().contains(
            "provisional: hosts still missing (b); verify again once they finished"
        ),
        "{}",
        report.summary()
    );

    write_done(&root, "b", now, now);
    let report = verify(&root, Duration::from_secs(1)).await.unwrap();
    assert_eq!(report.participants.missing, Vec::<String>::new());
    assert_eq!(report.exit_code(), 1, "{}", report.summary());
    assert!(!report.summary().contains("provisional"), "{}", report.summary());
}

#[tokio::test]
async fn a_missing_first_root_is_a_broken_chain_in_a_written_report() {
    let dir = tempfile::tempdir().unwrap();
    let root = RunRoot::new(dir.path().join("run"));
    supervisor::init(&root, &no_faults(Mode::Storage, 2)).await.unwrap();
    for tag in ["a", "b"] {
        register(&root, &host_info(tag, &root.storage())).unwrap();
    }
    fs::write(root.go(), "a\nb\n").unwrap();
    let participants = BTreeSet::from(["a".to_owned(), "b".to_owned()]);
    write_control(&root, &Control::Go { participants }).unwrap();
    let now = SystemTime::now();
    // `b` stays missing, so verify skips the recovery write, which would wait
    // out its whole deadline without a first root.
    write_done(&root, "a", now, now);
    let created = fs::read(root.storage().join(CATALOG_CREATED)).unwrap();
    let first = Created::parse(&created).unwrap().n;
    fs::remove_file(root.storage().join(catalog_root_path(first))).unwrap();

    let report = verify(&root, Duration::from_millis(100)).await.unwrap();
    assert!(
        report.verdict.violations.iter().any(|v| matches!(
            v,
            Violation::BrokenChain { detail } if detail.contains("first root")
        )),
        "{}",
        report.summary()
    );
    assert_eq!(Report::load(&root).unwrap(), report);
}

#[tokio::test]
async fn a_run_that_never_started_is_a_harness_error() {
    for stopped in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = RunRoot::new(dir.path().join("run"));
        supervisor::init(&root, &no_faults(Mode::Storage, 1)).await.unwrap();
        if stopped {
            write_control(&root, &Control::Stop).unwrap();
        }
        let report = verify(&root, Duration::from_secs(600)).await.unwrap();
        let details = harness_details(&report);
        assert!(
            matches!(&details[..], [detail] if detail.contains("never started")),
            "{details:?}"
        );
        assert_eq!(report.recovery_ms, None);
        assert_eq!(Report::load(&root).unwrap(), report);
    }
}

#[tokio::test]
async fn verify_needs_an_initialized_run() {
    let dir = tempfile::tempdir().unwrap();
    assert!(verify(&RunRoot::new(dir.path().to_path_buf()), POLL).await.is_err());
}

fn has_ack(root: &RunRoot, who: &WorkerId) -> bool {
    read_log(&root.worker_log(&who.tag, &who.slot, who.incarnation)).is_ok_and(
        |records| {
            records.iter().any(|r| {
                matches!(r, Record::Outcome { result: OpResult::Ack { .. }, .. })
            })
        },
    )
}

/// Every file below `dir`, with `hosts/*.json`'s mount line blanked.
fn file_contents(dir: &Path, out: &mut Vec<(String, Vec<u8>)>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            file_contents(&path, out);
            continue;
        }
        let mut bytes = fs::read(&path).unwrap();
        if path.parent().unwrap().ends_with("hosts") {
            let mut info: HostInfo = serde_json::from_slice(&bytes).unwrap();
            info.mount_line = None;
            bytes = serde_json::to_vec(&info).unwrap();
        }
        out.push((path.display().to_string(), bytes));
    }
}

#[tokio::test]
async fn a_run_root_reached_through_an_alias_path_verifies() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    let alias = dir.path().join("alias");
    let config = no_faults(Mode::Storage, 1);
    supervisor::init(&RunRoot::new(real.clone()), &config).await.unwrap();
    std::os::unix::fs::symlink(&real, &alias).unwrap();

    let root = RunRoot::new(alias);
    let WaitOutcome::Participant { go_seen_at, .. } =
        wait_for_go(&root, "a", 1, POLL).unwrap()
    else {
        panic!("not a participant");
    };
    let who = WorkerId { tag: "a".to_owned(), slot: "0".to_owned(), incarnation: 0 };
    let worker = tokio::spawn({
        let (root, config, who) = (root.clone(), config.clone(), who.clone());
        async move {
            storage_mode::worker(&root, &config, &who, go_seen_at + config.duration).await
        }
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    while !has_ack(&root, &who) {
        assert!(Instant::now() < deadline, "no ack within 60 s");
        tokio::time::sleep(POLL).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    write_control(&root, &Control::Stop).unwrap();
    worker.await.unwrap().unwrap();
    write_done(&root, "a", go_seen_at, SystemTime::now());

    let report = verify(&root, Duration::from_secs(5)).await.unwrap();
    assert!(report.passed, "{}", report.summary());
    assert_eq!(report.exit_code(), 0);
    assert!(report.verdict.stats.acks > 0, "{}", report.summary());
    assert!(report.recovery_ms.is_some());

    let mut files = Vec::new();
    file_contents(&real, &mut files);
    let dir_path = dir.path().display().to_string();
    for (path, bytes) in &files {
        let content = String::from_utf8_lossy(bytes);
        assert!(!content.contains(&dir_path), "{path} contains {dir_path}");
    }

    let err = verify(&root, Duration::from_secs(5)).await.unwrap_err();
    assert!(format!("{err:#}").contains("already verified"), "{err:#}");
}

/// Registers host `a` and starts a one-host run.
fn start(root: &RunRoot) {
    register(root, &host_info("a", &root.storage())).unwrap();
    fs::write(root.go(), "a\n").unwrap();
    let participants = BTreeSet::from(["a".to_owned()]);
    write_control(root, &Control::Go { participants }).unwrap();
}

/// A verify that stopped before its recovery write, here because the host
/// hadn't finished, runs again; one that made its recovery write was the
/// run's full check.
#[tokio::test]
async fn a_verify_interrupted_before_its_recovery_write_runs_again() {
    let (_dir, root, _) = changed_run(Mode::Storage).await;
    let skipped = verify(&root, Duration::from_millis(100)).await.unwrap();
    assert_eq!(skipped.participants.missing, ["a"]);
    assert_eq!(skipped.recovery_ms, None);

    let now = SystemTime::now();
    write_done(&root, "a", now, now);
    let report = verify(&root, Duration::from_secs(5)).await.unwrap();
    assert!(report.passed, "{}", report.summary());
    assert!(report.recovery_ms.is_some());

    let err = verify(&root, Duration::from_secs(5)).await.unwrap_err();
    assert!(format!("{err:#}").contains("already verified"), "{err:#}");
}

/// A repository-mode run with deletions whose status toggler died during a
/// hold: verify sets the status `Online` and the run passes in full, M7,
/// the recovery write, the canaries and GC included.
#[tokio::test]
async fn a_repository_run_left_read_only_is_set_online_and_verified() {
    use std::sync::Arc;

    use chrono::Utc;
    use futures::TryStreamExt as _;
    use icechunk::format::repo_info::{RepoAvailability, RepoStatus, UpdateType};
    use icechunk_fs_stress::{
        config::{DEFAULT_READONLY_HOLD, ReadOnlyConfig},
        log::start_worker_log,
        repo_mode::{RepoWorker, open_repo},
        toggler::TOGGLER_REASON,
    };

    let dir = tempfile::tempdir().unwrap();
    let root = RunRoot::new(dir.path().join("run"));
    let mut config = no_faults(Mode::Repository, 1);
    config.readonly = Some(ReadOnlyConfig {
        every: Duration::from_secs(10),
        hold: DEFAULT_READONLY_HOLD,
    });
    supervisor::init(&root, &config).await.unwrap();
    start(&root);
    let who = WorkerId { tag: "a".to_owned(), slot: "0".to_owned(), incarnation: 0 };
    let log = Arc::new(start_worker_log(&root, &who).unwrap());
    let repo = open_repo(&root, &config, None).await.unwrap();
    let mut worker = RepoWorker::new(repo, log, &who, config.chunk_bytes).unwrap();
    let acked = |result: Option<OpResult>| matches!(result, Some(OpResult::Ack { .. }));
    assert!(worker.ensure_branch().await.unwrap());
    assert!(acked(worker.branch_commit().await.unwrap()));
    assert!(acked(worker.tag().await.unwrap()));
    assert!(acked(worker.branch_commit().await.unwrap()));
    assert!(acked(worker.delete_tag().await.unwrap()));
    assert!(acked(Some(worker.delete_branch().await.unwrap())));
    assert!(worker.ensure_branch().await.unwrap());
    assert!(acked(worker.branch_commit().await.unwrap()));
    assert!(acked(worker.main_commit().await.unwrap()));
    let read_only = RepoStatus {
        availability: RepoAvailability::ReadOnly,
        set_at: Utc::now(),
        limited_availability_reason: Some(TOGGLER_REASON.to_owned()),
    };
    let repo = open_repo(&root, &config, None).await.unwrap();
    repo.set_status(&read_only).await.unwrap();
    let now = SystemTime::now();
    write_done(&root, "a", now, now);

    let report = verify(&root, Duration::from_secs(5)).await.unwrap();
    assert!(report.passed, "{}", report.summary());
    assert!(report.recovery_ms.is_some());
    assert!(
        report
            .notes
            .iter()
            .any(|note| note.contains("ReadOnly") && note.contains("Online")),
        "{:?}",
        report.notes
    );
    let repo = open_repo(&root, &config, None).await.unwrap();
    assert_eq!(repo.get_status().await.unwrap().availability, RepoAvailability::Online);
    // Each status change is a catalog root of its own, in the ops log.
    let statuses: Vec<RepoAvailability> = repo
        .ops_log()
        .await
        .unwrap()
        .0
        .try_filter_map(|(_, update, _)| async move {
            Ok(match update {
                UpdateType::RepoStatusChangedUpdate { status } => {
                    Some(status.repo_status().availability)
                }
                _ => None,
            })
        })
        .try_collect()
        .await
        .unwrap();
    assert_eq!(statuses, [RepoAvailability::Online, RepoAvailability::ReadOnly]);
}

/// A one-host run after one change of host `a`'s worker.
async fn changed_run(mode: Mode) -> (tempfile::TempDir, RunRoot, RunConfig) {
    use std::sync::Arc;

    use icechunk_fs_stress::{
        log::start_worker_log,
        repo_mode::{RepoWorker, open_repo},
    };

    let dir = tempfile::tempdir().unwrap();
    let root = RunRoot::new(dir.path().join("run"));
    let config = no_faults(mode, 1);
    supervisor::init(&root, &config).await.unwrap();
    start(&root);
    let who = WorkerId { tag: "a".to_owned(), slot: "0".to_owned(), incarnation: 0 };
    let log = Arc::new(start_worker_log(&root, &who).unwrap());
    match mode {
        Mode::Storage => {
            let storage = storage_mode::storage(&root, &config, None).await.unwrap();
            let mut writer = Writer::new(storage, &who, &config).await.unwrap();
            let attempt = writer.attempt(&log).await.unwrap();
            assert!(
                matches!(attempt, Attempt::Logged(OpResult::Ack { .. })),
                "{attempt:?}"
            );
        }
        Mode::Repository => {
            let repo = open_repo(&root, &config, None).await.unwrap();
            let mut worker =
                RepoWorker::new(repo, log, &who, config.chunk_bytes).unwrap();
            let result = worker.main_commit().await.unwrap();
            assert!(matches!(result, Some(OpResult::Ack { .. })), "{result:?}");
        }
    }
    (dir, root, config)
}

/// A verify pointed at a storage root without a repository fails loudly.
#[tokio::test]
async fn a_run_without_a_repository_is_a_harness_failure() {
    for (case, damage) in [
        (
            "doesn't exist",
            (|storage: &Path| fs::remove_dir_all(storage).unwrap()) as fn(&Path),
        ),
        ("holds no repository", |storage: &Path| {
            fs::remove_dir_all(storage).unwrap();
            #[expect(
                clippy::create_dir,
                reason = "plants a new directory in an existing parent"
            )]
            fs::create_dir(storage).unwrap();
        }),
    ] {
        let (_dir, root, _) = changed_run(Mode::Storage).await;
        damage(&root.storage());
        let now = SystemTime::now();
        write_done(&root, "a", now, now);
        let report = verify(&root, Duration::from_secs(5)).await.unwrap();
        let details = harness_details(&report);
        assert!(
            matches!(&details[..], [detail] if detail.contains(case)),
            "{case}: {details:?}"
        );
        assert_eq!(report.exit_code(), 3);
        assert_eq!(report.recovery_ms, None);
    }
}

/// A run whose workers ran but changed nothing, as when they used another
/// storage root, fails loudly.
#[tokio::test]
async fn a_run_in_which_no_worker_operation_landed_is_a_harness_failure() {
    let dir = tempfile::tempdir().unwrap();
    let root = RunRoot::new(dir.path().join("run"));
    supervisor::init(&root, &no_faults(Mode::Storage, 1)).await.unwrap();
    start(&root);
    let log = LogWriter::create(&root.worker_log("a", "0", 0)).unwrap();
    let id = Uuid::new_v4();
    let op = Op::Create { n: 1 << 40 };
    log.append(&Record::Intent { t_ms: 1, id, op }).unwrap();
    log.append(&Record::Outcome { t_ms: 2, id, result: OpResult::Conflict }).unwrap();
    let now = SystemTime::now();
    write_done(&root, "a", now, now);
    let report = verify(&root, Duration::from_secs(5)).await.unwrap();
    let details = harness_details(&report);
    assert!(
        matches!(&details[..], [detail] if detail.contains("no operation of the 1 workers landed")),
        "{details:?}"
    );
}

/// The storage oracle on hand-built catalogs: the first root is 10, `init`'s.
struct Catalog {
    _dir: tempfile::TempDir,
    storage: std::path::PathBuf,
    logs: BTreeMap<LogName, Vec<Record>>,
}

const FIRST: u64 = 10;

/// The token of root `n`; `FIRST - 1`'s is `catalog/created`'s.
fn token(n: u64) -> Uuid {
    Uuid::from_u128(u128::from(n) + 1)
}

impl Catalog {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = dir.path().to_path_buf();
        fs::create_dir_all(storage.join("catalog")).unwrap();
        let created = Created { n: FIRST, token: token(FIRST - 1) };
        fs::write(storage.join(CATALOG_CREATED), created.encode()).unwrap();
        let catalog = Self { _dir: dir, storage, logs: BTreeMap::new() };
        let init = RootPayload {
            writer: INIT_WRITER.to_owned(),
            intent: Uuid::nil(),
            base: None,
            base_intent: Uuid::nil(),
            token: token(FIRST),
            base_token: token(FIRST - 1),
            padding: String::new(),
        };
        catalog.put_root(FIRST, &init);
        catalog.set_recent(FIRST);
        catalog
    }

    fn put_root(&self, n: u64, payload: &RootPayload) {
        let path = self.storage.join(catalog_root_path(n));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, payload.encode().unwrap()).unwrap();
    }

    /// Root `n`, built on `n - 1`, written by the attempt `intent`.
    fn root(&self, n: u64, intent: Uuid) {
        self.root_on(n, intent, token(n - 1));
    }

    fn root_on(&self, n: u64, intent: Uuid, base_token: Uuid) {
        let below = self.storage.join(catalog_root_path(n - 1));
        let base_intent = fs::read(below)
            .map(|bytes| RootPayload::decode(&bytes).unwrap().intent)
            .unwrap_or_default();
        let payload = RootPayload {
            writer: "h.0.0".to_owned(),
            intent,
            base: Some(n - 1),
            base_intent,
            token: token(n),
            base_token,
            padding: String::new(),
        };
        self.put_root(n, &payload);
    }

    fn log(&mut self, slot: &str) -> &mut Vec<Record> {
        let name =
            LogName { tag: "h".to_owned(), slot: slot.to_owned(), incarnation: Some(0) };
        self.logs.entry(name).or_default()
    }

    fn set_recent(&self, n: u64) {
        fs::copy(self.storage.join(catalog_root_path(n)), self.storage.join(RECENT))
            .unwrap();
    }

    /// Logs an attempt to create root `n` in the log of worker `slot`.
    fn attempt(&mut self, slot: &str, n: u64, result: Option<OpResult>) -> Uuid {
        let id = Uuid::new_v4();
        let records = self.log(slot);
        records.push(Record::Intent { t_ms: 1, id, op: Op::Create { n } });
        if let Some(result) = result {
            records.push(Record::Outcome { t_ms: 2, id, result });
        }
        id
    }

    /// Logs that the reader on host `tag` saw root `n` holding `intent`.
    fn read(&mut self, tag: &str, n: u64, intent: Uuid) {
        self.read_at(tag, 3, n, intent, false);
    }

    /// Logs a read by the reader on host `tag` whose search began at `t_start_ms`.
    fn read_at(
        &mut self,
        tag: &str,
        t_start_ms: i64,
        n: u64,
        intent: Uuid,
        dropped: bool,
    ) {
        let name = LogName {
            tag: tag.to_owned(),
            slot: storage_mode::READER_SLOT.to_owned(),
            incarnation: Some(0),
        };
        let read = Record::Read {
            t_ms: t_start_ms,
            t_start_ms,
            recent: Some(n),
            n,
            intent,
            dropped,
        };
        self.logs.entry(name).or_default().push(read);
    }

    fn check(&self, network_fs: bool) -> Verdict {
        let history = History { logs: self.logs.clone(), ..History::default() };
        let mut verdict = Verdict::default();
        check_roots(&self.storage, &history, network_fs, &mut verdict).unwrap();
        verdict
    }
}

fn ack() -> Option<OpResult> {
    Some(OpResult::Ack { snapshot: None })
}

fn conflict() -> Option<OpResult> {
    Some(OpResult::Conflict)
}

/// Two writers race for root 11 and then 12, each loser conflicting; the last
/// winner writes `recent`; a third attempt never logged an outcome.
fn clean() -> (Catalog, [Uuid; 2]) {
    let mut catalog = Catalog::new();
    let a = catalog.attempt("0", 11, ack());
    catalog.attempt("1", 11, conflict());
    let b = catalog.attempt("1", 12, ack());
    catalog.attempt("0", 12, conflict());
    catalog.attempt("0", 13, None);
    catalog.root(11, a);
    catalog.root(12, b);
    catalog.set_recent(12);
    (catalog, [a, b])
}

#[test]
fn a_clean_catalog_has_no_violation() {
    let (catalog, _) = clean();
    let verdict = catalog.check(false);
    assert_eq!(verdict.violations, []);
    assert_eq!(verdict.warnings, []);
    let stats = &verdict.stats;
    assert_eq!(
        (stats.intents, stats.acks, stats.conflicts, stats.unresolved, stats.chain_len),
        (5, 2, 2, 1, 3)
    );
}

#[test]
fn an_acknowledged_root_that_doesnt_exist_is_a_lost_update() {
    let (mut catalog, _) = clean();
    let lost = catalog.attempt("2", 13, ack());
    assert!(
        matches!(&catalog.check(false).violations[..], [Violation::LostUpdate { id, .. }]
            if *id == lost),
    );
}

#[test]
fn a_root_no_attempt_logged_is_a_phantom() {
    let (catalog, _) = clean();
    catalog.root(13, Uuid::new_v4());
    let violations = catalog.check(false).violations;
    assert!(
        matches!(&violations[..], [Violation::Phantom { what }] if what.contains("root 13")),
        "{violations:?}"
    );
}

#[test]
fn a_conflict_whose_root_landed_is_a_false_conflict_on_a_local_filesystem() {
    let (mut catalog, _) = clean();
    let refused = catalog.attempt("2", 13, conflict());
    catalog.root(13, refused);
    assert_eq!(
        catalog.check(false).violations,
        [Violation::FalseConflict { id: refused, landed_twice: false }]
    );
    let network = catalog.check(true);
    assert_eq!(network.violations, []);
    assert_eq!(network.warnings, [Warning::LostReplyConflict { id: refused }]);
}

#[test]
fn two_acks_for_one_root_are_a_double_ack() {
    let (mut catalog, [_, b]) = clean();
    let second = catalog.attempt("2", 12, ack());
    let mut ids = vec![b, second];
    ids.sort();
    assert_eq!(catalog.check(false).violations, [Violation::DoubleAck { n: 12, ids }]);
}

#[test]
fn recent_with_other_bytes_than_its_root_names_no_root() {
    let (catalog, [a, b]) = clean();
    let other = RootPayload {
        writer: "h.0.0".to_owned(),
        intent: b,
        base: Some(11),
        base_intent: a,
        token: token(12),
        base_token: token(11),
        padding: "other".to_owned(),
    };
    fs::write(catalog.storage.join(RECENT), other.encode().unwrap()).unwrap();
    let violations = catalog.check(false).violations;
    assert!(
        matches!(&violations[..], [Violation::RecentNamesNoRoot { detail }]
            if detail.contains("root 12")),
        "{violations:?}"
    );
}

#[test]
fn a_gap_in_the_roots_is_a_broken_chain() {
    let (mut catalog, _) = clean();
    let after_gap = catalog.attempt("2", 14, ack());
    catalog.root(14, after_gap);
    let violations = catalog.check(false).violations;
    assert!(
        matches!(&violations[..], [Violation::BrokenChain { detail }]
            if detail.contains("root 13 before root 14 is missing")),
        "{violations:?}"
    );
}

#[test]
fn a_root_that_changed_after_any_reader_saw_it_is_a_broken_chain() {
    let (mut catalog, [a, b]) = clean();
    catalog.read("h1", 11, a);
    catalog.read("h1", 12, b);
    assert_eq!(catalog.check(false).violations, []);
    // a later reader log saw another intent in root 12: it was overwritten since
    let overwritten = Uuid::new_v4();
    catalog.read("h2", 12, overwritten);
    let violations = catalog.check(false).violations;
    assert!(
        matches!(&violations[..], [Violation::BrokenChain { detail }]
            if detail.contains("root 12") && detail.contains(&overwritten.to_string())),
        "{violations:?}"
    );
}

#[test]
fn a_root_a_reader_saw_that_is_gone_is_a_broken_chain() {
    let (mut catalog, _) = clean();
    catalog.read("h1", 13, Uuid::new_v4());
    let violations = catalog.check(false).violations;
    assert!(
        matches!(&violations[..], [Violation::BrokenChain { detail }]
            if detail.contains("root 13") && detail.contains("missing")),
        "{violations:?}"
    );
}

/// A killed attempt may land without an outcome, and an attempt that errored may
/// have landed: neither is a violation.
#[test]
fn unresolved_and_errored_attempts_that_landed_are_clean_or_warned() {
    let (mut catalog, _) = clean();
    let unresolved = catalog.attempt("2", 13, None);
    catalog.root(13, unresolved);
    let verdict = catalog.check(false);
    assert_eq!(verdict.violations, []);
    assert_eq!(verdict.warnings, []);

    let error = Some(OpResult::Error { message: "EIO".to_owned() });
    let errored = catalog.attempt("2", 14, error);
    catalog.root(14, errored);
    let verdict = catalog.check(false);
    assert_eq!(verdict.violations, []);
    assert_eq!(verdict.warnings, [Warning::AmbiguousErrorLanded { id: errored }]);
}

/// A writer killed during a settle leaves its settle file among the roots.
#[test]
fn temporary_files_among_the_roots_are_not_roots() {
    let (catalog, _) = clean();
    let dir = catalog.storage.join(catalog_root_path(12));
    let dir = dir.parent().unwrap();
    fs::write(dir.join(format!(".tmp.settle.{}", Uuid::new_v4())), b"").unwrap();
    assert_eq!(catalog.check(false).violations, []);
}

#[test]
fn a_root_not_built_on_the_token_below_is_a_broken_chain() {
    let (catalog, [_, b]) = clean();
    catalog.root_on(12, b, Uuid::new_v4());
    catalog.set_recent(12);
    let violations = catalog.check(false).violations;
    assert!(
        matches!(&violations[..], [Violation::BrokenChain { detail }]
            if detail.contains("root 12 isn't built on the token")),
        "{violations:?}"
    );
}

/// "Not applied" must not land; "outcome unknown" may.
#[test]
fn not_applied_must_not_land_and_outcome_unknown_may() {
    let (mut catalog, _) = clean();
    let unknown = OpResult::OutcomeUnknown { message: "EIO".to_owned() };
    let unknown = catalog.attempt("2", 13, Some(unknown));
    catalog.root(13, unknown);
    let not_applied = Some(OpResult::NotApplied { message: "missing".to_owned() });
    catalog.attempt("3", 14, not_applied.clone());
    let verdict = catalog.check(false);
    assert_eq!(verdict.violations, []);
    assert_eq!(verdict.warnings, [Warning::AmbiguousErrorLanded { id: unknown }]);
    assert_eq!(
        (verdict.stats.errors, verdict.stats.outcome_unknown, verdict.stats.not_applied),
        (2, 1, 1)
    );

    let landed = catalog.attempt("3", 14, not_applied);
    catalog.root(14, landed);
    assert_eq!(
        catalog.check(false).violations,
        [Violation::NotAppliedLanded { id: landed }]
    );
}

#[test]
fn a_forked_history_a_writer_found_is_catalog_corrupted() {
    let (mut catalog, _) = clean();
    let message = "root 12 isn't built on the root below it".to_owned();
    catalog.log("0").push(Record::Corrupted { t_ms: 5, message: message.clone() });
    assert_eq!(
        catalog.check(false).violations,
        [Violation::CatalogCorrupted { detail: message }]
    );
}

/// The storage answered "created" for a root that holds another's intent, or
/// "exists" for one that holds the attempt's own.
#[test]
fn a_misreported_create_is_a_violation_on_a_local_filesystem() {
    for (created, ours) in [(true, false), (false, true)] {
        let (mut catalog, [a, b]) = clean();
        let id = catalog.attempt("1", 11, if ours { ack() } else { conflict() });
        if ours {
            catalog.root(11, id);
            catalog.root(12, b);
            catalog.set_recent(12);
            catalog
                .log("0")
                .retain(|r| !matches!(r, Record::Outcome { id, .. } if *id == a));
        }
        catalog.log("1").push(Record::CreateAnswer { t_ms: 2, id, created });
        let violations = catalog.check(false).violations;
        assert!(
            matches!(&violations[..], [Violation::MisreportedCreate { id: v, .. }] if *v == id),
            "{created}: {violations:?}"
        );
        let network = catalog.check(true);
        assert!(
            matches!(&network.warnings[..], [Warning::MisreportedCreate { id: v, .. }] if *v == id),
            "{created}: {:?}",
            network.warnings
        );
    }
    let (mut catalog, [a, _]) = clean();
    catalog.log("0").push(Record::CreateAnswer { t_ms: 2, id: a, created: true });
    assert_eq!(catalog.check(false).violations, []);
}

#[test]
fn a_reader_that_goes_back_without_dropping_its_root_is_a_violation() {
    let (mut catalog, [a, b]) = clean();
    catalog.read("h1", 12, b);
    catalog.read_at("h1", 4, 11, a, true);
    assert_eq!(catalog.check(false).violations, []);
    catalog.read_at("h1", 5, 12, b, false);
    catalog.read_at("h1", 6, 11, a, false);
    let violations = catalog.check(false).violations;
    assert!(
        matches!(&violations[..], [Violation::ReaderWentBack { detail }]
            if detail.contains("root 11 after root 12")),
        "{violations:?}"
    );
}

/// Acks are logged at 2 ms: a search that began more than the clock allowance later
/// must find root 12.
#[test]
fn a_read_older_than_an_earlier_ack_is_stale() {
    let (mut catalog, [a, _]) = clean();
    catalog.read_at("h1", 40, 11, a, false);
    assert_eq!(catalog.check(false).violations, []);
    catalog.read_at("h2", 100, 11, a, false);
    let violations = catalog.check(false).violations;
    assert!(
        matches!(&violations[..], [Violation::StaleRead { detail }]
            if detail.contains("found root 11, though root 12")),
        "{violations:?}"
    );
    let network = catalog.check(true);
    assert_eq!(network.violations, []);
    assert!(matches!(&network.warnings[..], [Warning::StaleRead { .. }]));
}

/// A root replaced under one built on it, with the same token, as a crash and
/// `FixedToken` allow: the base-token check passes, the chain of changes doesn't.
#[test]
fn a_root_built_on_a_replaced_change_is_a_broken_chain() {
    let (mut catalog, [a, _]) = clean();
    let replaced = catalog.attempt("2", 11, None);
    catalog.root(11, replaced);
    let violations = catalog.check(false).violations;
    assert!(
        violations.iter().any(|v| matches!(v, Violation::BrokenChain { detail }
            if detail.contains(&format!("root 12 is built on the change {a}")))),
        "{violations:?}"
    );
    // `a` was acknowledged for root 11
    assert!(violations.iter().any(|v| matches!(v, Violation::LostUpdate { .. })));
}
