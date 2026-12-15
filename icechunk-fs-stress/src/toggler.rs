//! The status toggler: a worker slot on the first participant that, every
//! `readonly.every`, sets the repository's status `ReadOnly`, holds it for
//! `readonly.hold`, logs what the current version was at the end of the hold
//! (rule M4), then sets the status `Online` again.

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use anyhow::Context as _;
use chrono::{DateTime, Utc};
use icechunk::{
    Repository,
    format::repo_info::{RepoAvailability, RepoStatus, UpdateType},
    ic3::catalog::RepoInfoV3,
};
use icechunk_fs::fault_injection::ProtocolHooks;
use uuid::Uuid;

use crate::{
    config::{RunConfig, WorkerId},
    control::StopCheck,
    faults::FaultHooks,
    layout::RunRoot,
    log::{Availability, LogWriter, Op, OpResult, Record, now_ms, start_worker_log},
    repo_mode::{classify_repository, open_until_stopped},
};

/// The slot of the status toggler.
pub const TOGGLER_SLOT: &str = "toggler";

/// The reason of every `ReadOnly` status the toggler sets.
pub const TOGGLER_REASON: &str = "held by the fs-stress status toggler";

const TICK: Duration = Duration::from_millis(100);
const RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// Runs the status toggler until `until` or a `stop` control. A predecessor
/// killed during a hold left the status `ReadOnly`: it sets it `Online`
/// first. Only failing to write its log is fatal.
pub async fn toggler(
    root: &RunRoot,
    config: &RunConfig,
    who: &WorkerId,
    until: SystemTime,
) -> anyhow::Result<()> {
    let readonly = config.readonly.context("the run has no readonly configuration")?;
    let log = Arc::new(start_worker_log(root, who)?);
    // No kills or pauses: a paused `ReadOnly` change would shorten the hold.
    let hooks: Arc<dyn ProtocolHooks> =
        Arc::new(FaultHooks::sabotage_only(config.sabotage, Arc::clone(&log)));
    let mut stop = StopCheck::new(root, until);
    let Some(repo) = open_until_stopped(root, config, Some(&hooks), &mut stop).await
    else {
        return Ok(());
    };
    let Some(reader) = open_until_stopped(root, config, None, &mut stop).await else {
        return Ok(());
    };
    let toggler = Toggler::new(repo, reader, log);
    let mut next = Instant::now() + readonly.every;
    let mut online = false;
    while !stop.stopped() {
        if !online {
            online = toggler.ensure_online().await?;
            if !online {
                tokio::time::sleep(RETRY_BACKOFF).await;
            }
            continue;
        }
        let now = Instant::now();
        if now < next {
            tokio::time::sleep(TICK.min(next - now)).await;
            continue;
        }
        next = now + readonly.every;
        online = toggler.hold(readonly.hold).await?;
    }
    Ok(())
}

/// The toggler's status `ReadOnly`, with the given `set_at`.
fn read_only(set_at: DateTime<Utc>) -> RepoStatus {
    RepoStatus {
        availability: RepoAvailability::ReadOnly,
        set_at,
        limited_availability_reason: Some(TOGGLER_REASON.to_owned()),
    }
}

/// An acknowledged `ReadOnly` change of the toggler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadOnlySet {
    pub t_ack_ms: i64,
    set_at: DateTime<Utc>,
}

/// Sets and holds the status of one repository.
#[derive(Debug)]
pub struct Toggler {
    repo: Repository,
    /// Without hooks, to read the current version.
    reader: Repository,
    log: Arc<LogWriter>,
}

impl Toggler {
    pub fn new(repo: Repository, reader: Repository, log: Arc<LogWriter>) -> Self {
        Self { repo, reader, log }
    }

    /// Sets the status `Online` unless it is. Whether it is `Online` now;
    /// `Err` only if the log can't be written.
    pub async fn ensure_online(&self) -> anyhow::Result<bool> {
        match self.repo.get_status().await {
            Ok(status) if status.availability == RepoAvailability::Online => Ok(true),
            Ok(_) => self.set(Availability::Online).await,
            Err(err) => {
                tracing::warn!("reading the status: {}", err.kind());
                Ok(false)
            }
        }
    }

    /// Sets the status `ReadOnly`, waits `hold`, logs a
    /// [`Record::ReadOnlyHeld`] if the change was acknowledged, then sets
    /// the status `Online` once. Whether the status is `Online` again; `Err`
    /// only if the log can't be written.
    pub async fn hold(&self, hold: Duration) -> anyhow::Result<bool> {
        if let Some(set) = self.set_read_only().await? {
            match self.own_version(&set).await {
                Ok(version) => {
                    tokio::time::sleep(hold).await;
                    match self.current().await {
                        Ok((current, _)) => self.log.append(&Record::ReadOnlyHeld {
                            t_ack_ms: set.t_ack_ms,
                            version,
                            t_end_ms: now_ms(),
                            current,
                        })?,
                        Err(err) => tracing::warn!("{err:#}"),
                    }
                }
                Err(err) => tracing::warn!("{err:#}"),
            }
        }
        self.set(Availability::Online).await
    }

    /// Sets the status `ReadOnly`; `None` unless acknowledged. `Err` only if
    /// the log can't be written.
    pub async fn set_read_only(&self) -> anyhow::Result<Option<ReadOnlySet>> {
        // As stored: to the microsecond.
        let set_at = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .unwrap_or_default();
        let acked = self.set_status(Availability::ReadOnly, set_at).await?;
        Ok(acked.then(|| ReadOnlySet { t_ack_ms: now_ms(), set_at }))
    }

    /// The number of the current version if it is the `ReadOnly` change `set`
    /// made: its op is that status change. `None` if another change landed
    /// after it.
    pub async fn own_version(&self, set: &ReadOnlySet) -> anyhow::Result<Option<String>> {
        let (version, info) = self.current().await?;
        let ours = match info.data.ops.get(&info.n).map(|op| &op.update_type) {
            Some(UpdateType::RepoStatusChangedUpdate { status }) => {
                status.repo_status() == read_only(set.set_at)
            }
            _ => false,
        };
        Ok(ours.then_some(version))
    }

    async fn set(&self, availability: Availability) -> anyhow::Result<bool> {
        self.set_status(availability, Utc::now()).await
    }

    /// Logs an intent, sets the status and logs the outcome. Whether the
    /// change was acknowledged.
    async fn set_status(
        &self,
        availability: Availability,
        set_at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        let id = Uuid::new_v4();
        let op = Op::SetStatus { availability };
        self.log.append(&Record::Intent { t_ms: now_ms(), id, op })?;
        let status = match availability {
            Availability::Online => RepoStatus {
                availability: RepoAvailability::Online,
                set_at,
                limited_availability_reason: None,
            },
            Availability::ReadOnly => read_only(set_at),
        };
        let result = match self.repo.set_status(&status).await {
            Ok(()) => OpResult::Ack { snapshot: None },
            Err(err) => classify_repository(&err),
        };
        let acked = matches!(result, OpResult::Ack { .. });
        self.log.append(&Record::Outcome { t_ms: now_ms(), id, result })?;
        Ok(acked)
    }

    /// The number and the content of the current version, the newest catalog
    /// root.
    async fn current(&self) -> anyhow::Result<(String, Arc<RepoInfoV3>)> {
        let info =
            self.reader.asset_manager().fetch_current_repo_info_v3().await.map_err(
                |err| anyhow::anyhow!("reading the current version: {}", err.kind()),
            )?;
        Ok((info.n.to_string(), info))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    use crate::{
        log::read_log,
        oracle::{History, Verdict, Violation, repo::check_readonly_holds},
        repo_mode::{
            open_repo,
            tests::{repo_root, repo_worker, who},
        },
        storage_mode,
    };

    async fn toggler_of(root: &RunRoot, config: &RunConfig) -> (Toggler, PathBuf) {
        let who = who("h", TOGGLER_SLOT, 0);
        let log = Arc::new(start_worker_log(root, &who).unwrap());
        let hooks = FaultHooks::sabotage_only(None, Arc::clone(&log));
        let repo = open_repo(root, config, Some(Arc::new(hooks))).await.unwrap();
        let reader = open_repo(root, config, None).await.unwrap();
        let path = root.worker_log(&who.tag, &who.slot, who.incarnation);
        (Toggler::new(repo, reader, log), path)
    }

    async fn availability(root: &RunRoot, config: &RunConfig) -> RepoAvailability {
        let repo = open_repo(root, config, None).await.unwrap();
        repo.get_status().await.unwrap().availability
    }

    fn held(log: &std::path::Path) -> Vec<Record> {
        read_log(log)
            .unwrap()
            .into_iter()
            .filter(|record| matches!(record, Record::ReadOnlyHeld { .. }))
            .collect()
    }

    /// The status changes logged with their outcomes, once resolved.
    fn statuses_set(log: &std::path::Path) -> Vec<(Availability, OpResult)> {
        let records = read_log(log).unwrap();
        records
            .iter()
            .filter_map(|record| match record {
                Record::Intent { id, op: Op::SetStatus { availability }, .. } => {
                    records.iter().find_map(|record| match record {
                        Record::Outcome { id: outcome, result, .. } if outcome == id => {
                            Some((*availability, result.clone()))
                        }
                        _ => None,
                    })
                }
                _ => None,
            })
            .collect()
    }

    fn held_history(root: &RunRoot) -> History {
        History { logs: crate::log::read_all_logs(root).unwrap(), ..History::default() }
    }

    /// A hold refuses writers, keeps its version current and ends `Online`;
    /// the oracle's M4 passes on its records.
    #[tokio::test]
    async fn a_hold_keeps_its_version_and_refuses_writers() {
        let (_dir, root, config) = repo_root().await;
        let (toggler, log) = toggler_of(&root, &config).await;
        let mut worker = repo_worker(&root, &config, &who("h", "0", 0)).await;
        assert!(worker.ensure_branch().await.unwrap());
        assert!(matches!(
            worker.branch_commit().await.unwrap(),
            Some(OpResult::Ack { .. })
        ));

        let hold =
            tokio::spawn(async move { toggler.hold(Duration::from_millis(500)).await });
        let deadline = Instant::now() + Duration::from_secs(10);
        while availability(&root, &config).await != RepoAvailability::ReadOnly {
            assert!(Instant::now() < deadline, "never ReadOnly");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // A commit can't even start a writable session.
        assert_eq!(worker.branch_commit().await.unwrap(), None);
        let refused = worker.tag().await.unwrap();
        assert!(matches!(refused, Some(OpResult::ReadOnly { .. })), "{refused:?}");
        assert!(hold.await.unwrap().unwrap());

        assert_eq!(availability(&root, &config).await, RepoAvailability::Online);
        let [
            Record::ReadOnlyHeld { version: Some(version), current, t_ack_ms, t_end_ms },
        ] = &held(&log)[..]
        else {
            panic!("{:?}", read_log(&log));
        };
        assert_eq!(current, version);
        assert!(t_end_ms - t_ack_ms >= 500, "{t_ack_ms} {t_end_ms}");
        assert!(matches!(
            &statuses_set(&log)[..],
            [
                (Availability::ReadOnly, OpResult::Ack { .. }),
                (Availability::Online, OpResult::Ack { .. })
            ]
        ));
        let mut verdict = Verdict::default();
        check_readonly_holds(&held_history(&root), &mut verdict);
        assert_eq!(verdict.violations, []);
        assert_eq!(verdict.stats.readonly_holds, 1);
    }

    /// Lands a change the way a writer that skips the status check would:
    /// a metadata change as the next catalog root, created through the
    /// storage.
    async fn land_a_change_past_the_status(root: &RunRoot, config: &RunConfig) {
        use chrono::SubsecRound as _;
        use icechunk::{
            format::{
                snapshot::SnapshotProperties,
                v3::{
                    ids::catalog_root_path,
                    page::{ObjectKind, encode_object},
                    repo_info::{ChangeId, Op, RootToken, encode_repo_info},
                },
            },
            storage::{PutCondition, StorageContext, VersionedUpdateResult},
        };
        let repo = open_repo(root, config, None).await.unwrap();
        let current = repo.asset_manager().fetch_current_repo_info_v3().await.unwrap();
        let mut data = current.data.clone();
        data.token = RootToken::random();
        data.change_id = ChangeId::random();
        data.base_token = current.data.token;
        data.metadata =
            SnapshotProperties::from([("x".to_owned(), serde_json::json!(1))]);
        let n = current.n + 1;
        let op = Op {
            updated_at: Utc::now().trunc_subsecs(6),
            update_type: UpdateType::MetadataChangedUpdate,
        };
        data.ops.insert(n, op);
        let payload = encode_repo_info(&data).unwrap();
        let bytes = encode_object(ObjectKind::RepoInfo, &payload, 3).unwrap();
        let storage = storage_mode::storage(root, config, None).await.unwrap();
        let settings = storage.default_settings().await.unwrap();
        let ctx = StorageContext::unattributed(&settings);
        let put = storage
            .put_object_conditional(
                &ctx,
                &catalog_root_path(n),
                bytes.into(),
                None,
                Vec::new(),
                PutCondition::Create,
            )
            .await
            .unwrap();
        assert!(matches!(put, VersionedUpdateResult::Updated { .. }), "{put:?}");
    }

    /// The version read after the `ReadOnly` change is the toggler's only if
    /// its op is that change: a change landing in between is caught.
    #[tokio::test]
    async fn a_change_right_after_the_read_only_change_is_caught() {
        let (_dir, root, config) = repo_root().await;
        let (toggler, _log) = toggler_of(&root, &config).await;
        let set = toggler.set_read_only().await.unwrap().unwrap();
        let own = toggler.own_version(&set).await.unwrap();
        let current = toggler.current().await.unwrap().0;
        assert_eq!(own, Some(current));

        land_a_change_past_the_status(&root, &config).await;
        assert_eq!(toggler.own_version(&set).await.unwrap(), None);
    }

    /// M4 on real records: a change that lands during a hold, past the
    /// status, as a writer that skips the status check makes it.
    #[tokio::test]
    async fn a_change_during_a_hold_fails_m4() {
        let (_dir, root, config) = repo_root().await;
        let (toggler, log) = toggler_of(&root, &config).await;
        let hold =
            tokio::spawn(async move { toggler.hold(Duration::from_millis(500)).await });
        let deadline = Instant::now() + Duration::from_secs(10);
        while !statuses_set(&log).iter().any(|(availability, result)| {
            *availability == Availability::ReadOnly
                && matches!(result, OpResult::Ack { .. })
        }) {
            assert!(Instant::now() < deadline, "never ReadOnly");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // After the toggler read its own version, 100 ms into the hold.
        tokio::time::sleep(Duration::from_millis(100)).await;
        land_a_change_past_the_status(&root, &config).await;
        assert!(hold.await.unwrap().unwrap());

        // The change may land before the toggler read its version: `None`.
        let [Record::ReadOnlyHeld { version, current, .. }] = &held(&log)[..] else {
            panic!("{:?}", read_log(&log));
        };
        assert_ne!(version.as_ref(), Some(current));
        let mut verdict = Verdict::default();
        check_readonly_holds(&held_history(&root), &mut verdict);
        assert!(
            matches!(&verdict.violations[..], [Violation::ChangeDuringReadOnlyHold {
                version: held, ..
            }] if held == version),
            "{verdict:?}"
        );
    }

    #[tokio::test]
    async fn a_read_only_status_left_behind_is_set_online() {
        let (_dir, root, config) = repo_root().await;
        let repo = open_repo(&root, &config, None).await.unwrap();
        let status = RepoStatus {
            availability: RepoAvailability::ReadOnly,
            set_at: Utc::now(),
            limited_availability_reason: Some(TOGGLER_REASON.to_owned()),
        };
        repo.set_status(&status).await.unwrap();
        let (toggler, log) = toggler_of(&root, &config).await;
        assert!(toggler.ensure_online().await.unwrap());
        assert_eq!(availability(&root, &config).await, RepoAvailability::Online);
        assert!(matches!(
            &statuses_set(&log)[..],
            [(Availability::Online, OpResult::Ack { .. })]
        ));
        // Online already: nothing to do, nothing logged.
        assert!(toggler.ensure_online().await.unwrap());
        assert_eq!(statuses_set(&log).len(), 1);
    }
}
