//! Checks a finished run against what its workers logged.

pub mod gc_cutoff;
pub mod liveness;
pub mod plants;
pub mod references;
pub mod repo;
pub mod roots;

use std::collections::{BTreeMap, HashSet, btree_map::Entry};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    config::{Mode, RunConfig},
    env_info::{HostDone, HostInfo},
    layout::RunRoot,
    log::{LogName, Op, OpResult, Record},
    oracle::repo::check_readonly_holds,
    repo_mode,
};

/// A failed run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "violation")]
pub enum Violation {
    /// Acknowledged, but not in its root, or in repository mode not on its branch,
    /// after the wrong predecessor or missing from the ancestry.
    LostUpdate {
        id: Uuid,
        detail: String,
    },
    /// A root, snapshot or tag that no intent explains.
    Phantom {
        what: String,
    },
    /// On a local filesystem, a failed outcome whose update landed, or a main
    /// commit that landed twice: its rebase conflicted with its own first
    /// landing.
    FalseConflict {
        id: Uuid,
        landed_twice: bool,
    },
    /// Repository mode: a cycle, an unparsable message, an unreadable snapshot.
    BrokenHistory {
        detail: String,
    },
    /// Storage mode: the roots aren't contiguous from `catalog/created`'s, a root
    /// isn't built on the one before it or doesn't decode, or a root a reader saw
    /// changed.
    BrokenChain {
        detail: String,
    },
    /// Storage mode: two attempts were acknowledged for root `n`.
    DoubleAck {
        n: u64,
        ids: Vec<Uuid>,
    },
    /// Storage mode: `recent` doesn't hold exactly the bytes of the root it names.
    RecentNamesNoRoot {
        detail: String,
    },
    Stall {
        from_ms: i64,
        to_ms: i64,
    },
    FaultFloor {
        kind: String,
        fired: u64,
        required: u64,
    },
    Recovery {
        detail: String,
    },
    Leftovers {
        names: Vec<String>,
    },
    DataMismatch {
        detail: String,
    },
    /// The harness misbehaved: malformed logs, missing `done/` files, …
    Harness {
        detail: String,
    },
    /// M7: the current version references a snapshot object, page or chunk
    /// that doesn't exist.
    DanglingReference {
        detail: String,
    },
    /// The sweep or GC deleted an entry it doesn't recognize, which it must
    /// never do: a planted canary.
    DeletedUnrecognized {
        name: String,
    },
    /// Repository mode with GC: staging files planted aged past the sweep's cutoff
    /// that a GC acknowledged after them didn't delete.
    UnsweptStaging {
        names: Vec<String>,
    },
    /// Repository mode with GC: planted staging files younger than the sweep's
    /// cutoff that a GC deleted, as it would delete writes in flight.
    DeletedYoungStaging {
        names: Vec<String>,
    },
    /// Repository mode with GC: staging files that a listing through the storage
    /// showed.
    ListedStaging {
        names: Vec<String>,
    },
    /// M4: a change landed during a hold of the status `ReadOnly`, or right
    /// after the `ReadOnly` change (`version` is `None` then).
    ChangeDuringReadOnlyHold {
        version: Option<String>,
        detail: String,
    },
    /// An update reported "not applied" landed.
    NotAppliedLanded {
        id: Uuid,
    },
    /// A writer found the catalog's history forked.
    CatalogCorrupted {
        detail: String,
    },
    /// Storage mode: a reader found an older root than one it found before,
    /// without dropping that one as no longer in the history.
    ReaderWentBack {
        detail: String,
    },
    /// Storage mode, on a local filesystem: a reader found a root older than one
    /// acknowledged before its search began.
    StaleRead {
        detail: String,
    },
    /// Storage mode, on a local filesystem: the storage's answer to a create-only
    /// write contradicts the root that is there.
    MisreportedCreate {
        id: Uuid,
        detail: String,
    },
}

impl Violation {
    /// The violation's name, as `report.json` tags it.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::LostUpdate { .. } => "LostUpdate",
            Self::Phantom { .. } => "Phantom",
            Self::FalseConflict { .. } => "FalseConflict",
            Self::BrokenHistory { .. } => "BrokenHistory",
            Self::BrokenChain { .. } => "BrokenChain",
            Self::DoubleAck { .. } => "DoubleAck",
            Self::RecentNamesNoRoot { .. } => "RecentNamesNoRoot",
            Self::Stall { .. } => "Stall",
            Self::FaultFloor { .. } => "FaultFloor",
            Self::Recovery { .. } => "Recovery",
            Self::Leftovers { .. } => "Leftovers",
            Self::DataMismatch { .. } => "DataMismatch",
            Self::Harness { .. } => "Harness",
            Self::DanglingReference { .. } => "DanglingReference",
            Self::DeletedUnrecognized { .. } => "DeletedUnrecognized",
            Self::UnsweptStaging { .. } => "UnsweptStaging",
            Self::DeletedYoungStaging { .. } => "DeletedYoungStaging",
            Self::ListedStaging { .. } => "ListedStaging",
            Self::ChangeDuringReadOnlyHold { .. } => "ChangeDuringReadOnlyHold",
            Self::NotAppliedLanded { .. } => "NotAppliedLanded",
            Self::CatalogCorrupted { .. } => "CatalogCorrupted",
            Self::ReaderWentBack { .. } => "ReaderWentBack",
            Self::StaleRead { .. } => "StaleRead",
            Self::MisreportedCreate { .. } => "MisreportedCreate",
        }
    }
}

/// Worth a look, but not a failed run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "warning")]
pub enum Warning {
    LostReplyConflict {
        id: Uuid,
    },
    AmbiguousErrorLanded {
        id: Uuid,
    },
    Stall {
        from_ms: i64,
        to_ms: i64,
    },
    StartSkew {
        ms: i64,
    },
    Starved {
        tag: String,
        longest_gap_ms: i64,
    },
    Stragglers {
        tag: String,
        count: u32,
    },
    /// Storage mode: attempts and reads that failed finding the newest root, with
    /// the first few messages.
    AttemptFailures {
        count: u64,
        samples: Vec<String>,
    },
    /// The commit `id` started before the cutoff of the GC `gc` by more than
    /// the clock allowance and may still have committed when that GC, which
    /// may have landed, began: the run broke GC's precondition (spec 2.2,
    /// "Garbage collection": the cutoff "MUST be earlier than the start of
    /// every session that may still commit"), as a storage stall longer than
    /// `gc.margin` does, so that GC may have deleted the commit's objects.
    /// `missing` lists the objects of its acknowledged `snapshot` that the
    /// oracle found missing and excused: the ones the commit wrote, its
    /// snapshot object and the pages and chunks it reaches that its parent
    /// doesn't.
    GcCutoffAfterSessionStart {
        id: Uuid,
        snapshot: Option<String>,
        intent_ms: i64,
        /// When its outcome was logged, `None` if never.
        outcome_ms: Option<i64>,
        gc: Uuid,
        gc_intent_ms: i64,
        cutoff_ms: i64,
        missing: Vec<String>,
    },
    /// Repository mode: no commit on `main` rebased, though several workers
    /// committed to it, so the run may not have exercised contention.
    NoRebases {
        main_writers: u64,
    },
    /// [`Violation::StaleRead`] on a network filesystem: with coarse timestamps a
    /// new root can stay hidden from a lookup.
    StaleRead {
        detail: String,
    },
    /// [`Violation::MisreportedCreate`] on a network filesystem: a retransmitted
    /// create can answer "exists" for its own root, and a server crash can lose a
    /// created root.
    MisreportedCreate {
        id: Uuid,
        detail: String,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Verdict {
    pub violations: Vec<Violation>,
    pub warnings: Vec<Warning>,
    pub stats: Stats,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stats {
    pub intents: u64,
    pub acks: u64,
    pub conflicts: u64,
    /// Every failure other than a conflict or a refusal, the next two included.
    pub errors: u64,
    /// "Outcome unknown" verdicts.
    pub outcome_unknown: u64,
    /// "Not applied" verdicts.
    pub not_applied: u64,
    /// Outcomes the repository's status refused.
    pub refused: u64,
    /// Storage mode: attempts and reads that failed before an intent or a read.
    pub failures: u64,
    /// Intents without an outcome.
    pub unresolved: u64,
    /// Storage mode: the catalog roots, the first one included; repository mode:
    /// the commits that landed.
    pub chain_len: u64,
    pub faults: BTreeMap<String, u64>,
    pub external_kills: u64,
    /// Holds of the status `ReadOnly` the status toggler logged.
    pub readonly_holds: u64,
    /// Repository mode: the commits in `main`'s ancestry that rebased before
    /// landing. Expirations drop older commits from it.
    pub rebased: u64,
    /// Repository mode: the expirations that landed.
    pub expirations: u64,
    /// Repository mode: the workers that logged a commit to `main`.
    pub main_writers: u64,
    /// Repository mode with GC: the storage leftovers the acknowledged GCs swept.
    pub leftovers_swept: u64,
    /// Repository mode with GC: the aged staging files planted before an
    /// acknowledged GC, which must be gone.
    pub aged_plants_checked: u64,
    /// Repository mode with GC: the young staging files planted before GCs that
    /// all ended within the sweep's floor of them, which must be kept.
    pub young_plants_checked: u64,
}

/// Everything a run left under its root, except the repository itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct History {
    pub logs: BTreeMap<LogName, Vec<Record>>,
    pub hosts: Vec<HostInfo>,
    pub done: Vec<HostDone>,
}

impl History {
    /// Every record of every worker log, with the log it is in.
    pub fn worker_records(&self) -> impl Iterator<Item = (&LogName, &Record)> {
        self.logs
            .iter()
            .filter(|(name, _)| name.incarnation.is_some())
            .flat_map(|(name, records)| records.iter().map(move |record| (name, record)))
    }
}

/// Checks the run's repository against `history` with the oracle of its mode, and
/// M4. In storage mode `Err` only if the storage root can't be read; in repository
/// mode `Err` if the repository can't be read, with the context
/// [`RepositoryUnreadable`].
pub async fn check_mode(
    root: &RunRoot,
    config: &RunConfig,
    history: &History,
    network_fs: bool,
    verdict: &mut Verdict,
) -> anyhow::Result<()> {
    match config.mode {
        Mode::Storage => {
            roots::check_roots(&root.storage(), history, network_fs, verdict)?;
        }
        Mode::Repository => {
            let repo = repo_mode::open_repo(root, config, None)
                .await
                .map_err(|err| err.context(RepositoryUnreadable))?;
            repo::check_repo(&repo, history, config, network_fs, verdict)
                .await
                .map_err(|err| err.context(RepositoryUnreadable))?;
            repo::check_contention(verdict);
            plants::check_plants(&root.storage(), history, config.faults.pause, verdict);
        }
    }
    check_readonly_holds(history, verdict);
    Ok(())
}

/// The clock allowance between hosts for rules that compare their times: the
/// larger of [`MIN_CLOCK_ALLOWANCE_MS`] and the start skew the `done/`
/// records show.
pub fn clock_allowance_ms(history: &History) -> i64 {
    let go = history.done.iter().map(|done| done.go_seen_at_ms);
    let skew = go.clone().max().zip(go.min()).map_or(0, |(last, first)| last - first);
    skew.max(MIN_CLOCK_ALLOWANCE_MS)
}

pub const MIN_CLOCK_ALLOWANCE_MS: i64 = 50;

/// The context of [`check_mode`]'s errors from opening or reading the
/// repository, as opposed to the harness's own I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepositoryUnreadable;

impl std::fmt::Display for RepositoryUnreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the oracle couldn't read the repository")
    }
}

/// Every logged intent by id, with its outcome if one was logged and the
/// intent's `t_ms`.
pub type Intents = BTreeMap<Uuid, (Op, Option<OpResult>, i64)>;

/// The [`Intents`] of every worker log. A worker logs each intent once and
/// its outcome at most once, after it in the same log; anything else is a
/// `Harness` violation.
pub fn intents(history: &History, verdict: &mut Verdict) -> Intents {
    let mut harness = |detail| verdict.violations.push(Violation::Harness { detail });
    let mut intents = BTreeMap::new();
    for (name, records) in
        history.logs.iter().filter(|(name, _)| name.incarnation.is_some())
    {
        let mut open = HashSet::new();
        for record in records {
            match record {
                Record::Intent { t_ms, id, op } => match intents.entry(*id) {
                    Entry::Vacant(entry) => {
                        entry.insert((op.clone(), None, *t_ms));
                        open.insert(*id);
                    }
                    Entry::Occupied(_) => {
                        harness(format!("intent {id} logged again in {}", label(name)));
                    }
                },
                Record::Outcome { id, result, .. } => {
                    if open.remove(id)
                        && let Some((_, outcome, _)) = intents.get_mut(id)
                    {
                        *outcome = Some(result.clone());
                    } else if intents
                        .get(id)
                        .is_some_and(|(_, outcome, _)| outcome.is_some())
                    {
                        harness(format!("outcome {id} logged again in {}", label(name)));
                    } else {
                        harness(format!(
                            "outcome {id} in {} without an earlier intent in that log",
                            label(name)
                        ));
                    }
                }
                _ => {}
            }
        }
    }
    intents
}

/// How many [`AttemptFailures`](Warning::AttemptFailures) samples a report
/// keeps.
const FAILURE_SAMPLES: usize = 3;

/// Counts the attempts that failed before their intent and warns about them.
/// No intent was logged for them, so the other checks don't see them.
pub fn check_failures(history: &History, verdict: &mut Verdict) {
    let messages: Vec<&String> = history
        .worker_records()
        .filter_map(|(_, record)| match record {
            Record::Failure { message, .. } => Some(message),
            _ => None,
        })
        .collect();
    let count = messages.len() as u64;
    verdict.stats.failures = count;
    if count > 0 {
        let samples =
            messages.into_iter().take(FAILURE_SAMPLES).map(String::clone).collect();
        verdict.warnings.push(Warning::AttemptFailures { count, samples });
    }
}

fn label(name: &LogName) -> String {
    match name.incarnation {
        Some(incarnation) => format!("{}.{}.{incarnation}", name.tag, name.slot),
        None => format!("{}.{}", name.tag, name.slot),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GC: Op = Op::Gc { older_than_ms: None };

    fn name(slot: &str, incarnation: Option<u32>) -> LogName {
        LogName { tag: "h".to_owned(), slot: slot.to_owned(), incarnation }
    }

    fn worker(slot: &str) -> LogName {
        name(slot, Some(0))
    }

    fn intent(t_ms: i64, id: Uuid) -> Record {
        Record::Intent { t_ms, id, op: GC }
    }

    fn conflict(id: Uuid) -> Record {
        Record::Outcome { t_ms: 0, id, result: OpResult::Conflict }
    }

    #[test]
    fn a_violations_kind_is_its_tag_in_report_json() {
        let violations = [
            Violation::LostUpdate { id: Uuid::nil(), detail: String::new() },
            Violation::DanglingReference { detail: String::new() },
            Violation::DoubleAck { n: 1, ids: vec![] },
            Violation::ChangeDuringReadOnlyHold { version: None, detail: String::new() },
        ];
        for violation in violations {
            let json = serde_json::to_value(&violation).unwrap();
            assert_eq!(json["violation"], violation.kind());
        }
    }

    fn checked(logs: Vec<(LogName, Vec<Record>)>) -> (Intents, Verdict) {
        let history = History { logs: logs.into_iter().collect(), ..History::default() };
        let mut verdict = Verdict::default();
        (intents(&history, &mut verdict), verdict)
    }

    #[test]
    fn intents_pairs_outcomes_from_worker_logs_only() {
        let (a, b, c) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let cas = Op::Create { n: 3 };
        let (intents, verdict) = checked(vec![
            (
                worker("0"),
                vec![
                    Record::Intent { t_ms: 1, id: a, op: cas.clone() },
                    Record::Intent { t_ms: 3, id: b, op: Op::MainCommit },
                    conflict(a),
                ],
            ),
            (name("supervisor", None), vec![intent(5, c), conflict(c)]),
        ]);
        assert_eq!(verdict.violations, []);
        assert_eq!(
            intents,
            BTreeMap::from([
                (a, (cas, Some(OpResult::Conflict), 1)),
                (b, (Op::MainCommit, None, 3)),
            ])
        );
    }

    fn assert_one_harness(verdict: &Verdict, id: Uuid, what: &str) {
        assert!(
            matches!(&verdict.violations[..], [Violation::Harness { detail }]
                if detail.contains(&id.to_string()) && detail.contains(what)),
            "{verdict:?}"
        );
    }

    #[test]
    fn outcome_without_an_earlier_intent_in_its_log_is_a_harness_error() {
        let a = Uuid::new_v4();
        let (intents, verdict) = checked(vec![(worker("0"), vec![conflict(a)])]);
        assert_one_harness(&verdict, a, "without an earlier intent");
        assert_eq!(intents, BTreeMap::new());

        let (intents, verdict) =
            checked(vec![(worker("0"), vec![conflict(a), intent(1, a)])]);
        assert_one_harness(&verdict, a, "without an earlier intent");
        assert_eq!(intents, BTreeMap::from([(a, (GC, None, 1))]));

        let (_, verdict) = checked(vec![
            (worker("0"), vec![intent(1, a)]),
            (worker("1"), vec![conflict(a)]),
        ]);
        assert_one_harness(&verdict, a, "h.1.0");
    }

    #[test]
    fn duplicate_intent_is_a_harness_error() {
        let a = Uuid::new_v4();
        let (intents, verdict) =
            checked(vec![(worker("0"), vec![intent(1, a), conflict(a), intent(2, a)])]);
        assert_one_harness(&verdict, a, "intent");
        assert_eq!(intents, BTreeMap::from([(a, (GC, Some(OpResult::Conflict), 1))]));

        let (_, verdict) = checked(vec![
            (worker("0"), vec![intent(1, a)]),
            (worker("1"), vec![intent(2, a)]),
        ]);
        assert_one_harness(&verdict, a, "h.1.0");
    }

    #[test]
    fn failures_are_counted_and_sampled_from_worker_logs_only() {
        let failure =
            |message: &str| Record::Failure { t_ms: 0, message: message.to_owned() };
        let history = History {
            logs: [
                (
                    worker("0"),
                    vec![failure("a"), intent(1, Uuid::new_v4()), failure("b")],
                ),
                (worker("1"), vec![failure("c"), failure("d")]),
                (name("supervisor", None), vec![failure("e")]),
            ]
            .into(),
            ..History::default()
        };
        let mut verdict = Verdict::default();
        check_failures(&history, &mut verdict);
        assert_eq!(verdict.stats.failures, 4);
        assert_eq!(
            verdict.warnings,
            [Warning::AttemptFailures {
                count: 4,
                samples: vec!["a".to_owned(), "b".to_owned(), "c".to_owned()],
            }]
        );

        let mut verdict = Verdict::default();
        check_failures(&History::default(), &mut verdict);
        assert_eq!(verdict, Verdict::default());
    }

    #[test]
    fn duplicate_outcome_is_a_harness_error() {
        let a = Uuid::new_v4();
        let ack =
            Record::Outcome { t_ms: 0, id: a, result: OpResult::Ack { snapshot: None } };
        let (intents, verdict) =
            checked(vec![(worker("0"), vec![intent(1, a), conflict(a), ack])]);
        assert_one_harness(&verdict, a, "outcome");
        assert_eq!(intents, BTreeMap::from([(a, (GC, Some(OpResult::Conflict), 1))]));
    }
}
