//! `selftest`: runs that `verify` must fail, and one it must pass. Each sabotage
//! case turns on one sabotaged step and names the violations that must detect it;
//! it runs in each mode it can be detected in. The sabotages that only a crash
//! shows have no case. The control case, `kill-after-link`, kills writers right
//! after they placed an object and must pass.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::Context as _;
use uuid::Uuid;

use crate::{
    config::{FaultConfig, FaultFloor, GcConfig, Mode, PointName, RunConfig, Sabotage},
    env_info::default_tag,
    layout::RunRoot,
    log::{FaultAction, Record, read_all_logs},
    oracle::RepositoryUnreadable,
    report::Report,
    supervisor,
    verify::{DEFAULT_DONE_TIMEOUT, verify},
};

/// Every sabotage, in the order their cases run.
pub const SABOTAGES: [Sabotage; 11] = [
    Sabotage::CreateOverwrites,
    Sabotage::CreateIgnoresExisting,
    Sabotage::CreateReportsExists,
    Sabotage::SweepIgnoresCutoff,
    Sabotage::ListingShowsStaging,
    Sabotage::ReaderNoProbe,
    Sabotage::SkipSettle,
    Sabotage::SkipSecondRead,
    Sabotage::SkipListCheck,
    Sabotage::SkipTopConfirm,
    Sabotage::FixedToken,
];

/// What a case breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaseKind {
    Sabotage(Sabotage),
    /// Nothing: writers are killed right after placing an object, and the run must
    /// pass.
    KillAfterLink,
}

/// The probability of a kill at `Placed` in the control case.
pub const KILL_AFTER_LINK_P: f64 = 0.02;

/// The violations that detect `sabotage`: a run with it must fail with one
/// of them after it fired.
pub fn detected_by(sabotage: Sabotage) -> &'static [&'static str] {
    match sabotage {
        Sabotage::CreateOverwrites => &[
            "LostUpdate",
            "DoubleAck",
            "BrokenChain",
            "BrokenHistory",
            "CatalogCorrupted",
            "MisreportedCreate",
        ],
        Sabotage::CreateIgnoresExisting | Sabotage::CreateReportsExists => {
            &["MisreportedCreate"]
        }
        Sabotage::SweepIgnoresCutoff => &["DeletedYoungStaging"],
        Sabotage::ListingShowsStaging => &["ListedStaging"],
        Sabotage::ReaderNoProbe => &["ReaderWentBack", "StaleRead"],
        Sabotage::SkipSettle
        | Sabotage::SkipSecondRead
        | Sabotage::SkipListCheck
        | Sabotage::SkipTopConfirm
        | Sabotage::FixedToken => &[],
    }
}

/// The modes a sabotage's case runs in: repository mode alone for those only the GC
/// worker's plants show, storage mode alone for storage mode's own and for those
/// only the storage's raw answers show, none for those only a crash shows. A
/// writer's confirm after each create finds the root that is there, so above the
/// storage a misreported create changes nothing.
pub fn modes(sabotage: Sabotage) -> &'static [Mode] {
    match sabotage {
        _ if sabotage.crash_only() => &[],
        Sabotage::CreateIgnoresExisting
        | Sabotage::CreateReportsExists
        | Sabotage::ReaderNoProbe => &[Mode::Storage],
        Sabotage::SweepIgnoresCutoff | Sabotage::ListingShowsStaging => {
            &[Mode::Repository]
        }
        _ => &[Mode::Storage, Mode::Repository],
    }
}

/// Every case of `mode`, in the order they run: the sabotages, then the control.
pub fn cases(mode: Mode) -> impl Iterator<Item = CaseKind> {
    SABOTAGES
        .into_iter()
        .filter(move |&sabotage| modes(sabotage).contains(&mode))
        .map(CaseKind::Sabotage)
        .chain([CaseKind::KillAfterLink])
}

/// The sabotages no case runs: only a crash of the OS or the storage server shows
/// them.
pub fn crash_only() -> impl Iterator<Item = Sabotage> {
    SABOTAGES.into_iter().filter(|sabotage| sabotage.crash_only())
}

pub const ROOT_POLICY: &str = "selftest: the run roots of cases that behaved as \
                               expected are deleted; the others are kept and printed";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelftestOptions {
    pub duration: Duration,
    pub modes: Vec<Mode>,
    pub workers: u32,
    pub progress_every: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaseOutcome {
    /// A sabotage case that failed as it must.
    Detected(String),
    /// A sabotage case whose run passed, or failed without a detecting violation,
    /// or whose sabotage never fired.
    Missed(String),
    /// The control case passed after kills fired.
    Passed(String),
    /// The control case failed, or no kill fired.
    Failed(String),
    /// The case couldn't be run or checked.
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelftestCase {
    pub mode: Mode,
    pub kind: CaseKind,
    /// The case's run root, unless it was deleted.
    pub kept_root: Option<PathBuf>,
    pub outcome: CaseOutcome,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SelftestReport {
    pub cases: Vec<SelftestCase>,
}

impl SelftestReport {
    /// Every case behaved as expected.
    pub fn passed(&self) -> bool {
        self.cases.iter().all(|case| !keep_root(&case.outcome))
    }

    /// 0 if every case behaved as expected, 1 if a sabotage was missed or the
    /// control failed, 3 otherwise.
    pub fn exit_code(&self) -> u8 {
        if self.passed() {
            0
        } else if self.cases.iter().any(|case| {
            matches!(case.outcome, CaseOutcome::Missed(_) | CaseOutcome::Failed(_))
        }) {
            1
        } else {
            3
        }
    }

    /// A line per case, one for the sabotages without a case, and the result.
    pub fn summary(&self) -> String {
        let mut out = String::new();
        // Writing to a `String` can't fail.
        for case in &self.cases {
            let _ = writeln!(out, "{}", case_line(case));
        }
        let not_run: Vec<_> = crash_only().map(sabotage_name).collect();
        let _ = writeln!(out, "{}: crash only, not run", not_run.join(", "));
        out.push_str(if self.passed() { "PASS" } else { "FAIL" });
        out
    }
}

fn case_line(case: &SelftestCase) -> String {
    let (result, detail) = match &case.outcome {
        CaseOutcome::Detected(detail) => ("detected", detail),
        CaseOutcome::Missed(detail) => ("MISSED", detail),
        CaseOutcome::Passed(detail) => ("passed", detail),
        CaseOutcome::Failed(detail) => ("FAILED", detail),
        CaseOutcome::Error(detail) => ("ERROR", detail),
    };
    let root = case
        .kept_root
        .as_ref()
        .map(|root| format!(" ({})", root.display()))
        .unwrap_or_default();
    format!("{} {}: {result}: {detail}{root}", mode_name(case.mode), case_name(case.kind))
}

/// Whether a case's run root is kept for inspection: only if it didn't
/// behave as expected.
pub fn keep_root(outcome: &CaseOutcome) -> bool {
    matches!(
        outcome,
        CaseOutcome::Missed(_) | CaseOutcome::Failed(_) | CaseOutcome::Error(_)
    )
}

pub fn mode_name(mode: Mode) -> &'static str {
    match mode {
        Mode::Storage => "storage",
        Mode::Repository => "repository",
    }
}

pub fn sabotage_name(sabotage: Sabotage) -> &'static str {
    match sabotage {
        Sabotage::CreateOverwrites => "create-overwrites",
        Sabotage::CreateIgnoresExisting => "create-ignores-existing",
        Sabotage::CreateReportsExists => "create-reports-exists",
        Sabotage::SweepIgnoresCutoff => "sweep-ignores-cutoff",
        Sabotage::ListingShowsStaging => "listing-shows-staging",
        Sabotage::ReaderNoProbe => "reader-no-probe",
        Sabotage::SkipSettle => "skip-settle",
        Sabotage::SkipSecondRead => "skip-second-read",
        Sabotage::SkipListCheck => "skip-list-check",
        Sabotage::SkipTopConfirm => "skip-top-confirm",
        Sabotage::FixedToken => "fixed-token",
    }
}

pub fn case_name(kind: CaseKind) -> &'static str {
    match kind {
        CaseKind::Sabotage(sabotage) => sabotage_name(sabotage),
        CaseKind::KillAfterLink => "kill-after-link",
    }
}

/// A one-host run of `kind` with no fault floor. Writers pause after placing an
/// object, and in the sabotage cases after a confirm found one, so that others
/// race them on stale bases; in the control case they may be killed after placing
/// one instead. Under `ReaderNoProbe` they pause before placing it instead, so
/// that `recent` goes back. The sabotages that the GC worker's plants
/// show run with a GC every second, whose margin outlasts the run: it deletes only
/// leftovers.
pub fn case_config(mode: Mode, kind: CaseKind, duration: Duration) -> RunConfig {
    let mut config = RunConfig::defaults(mode, 1);
    config.duration = duration;
    config.faults = FaultConfig {
        points: vec![PointName::Placed],
        kill_probability: 0.0,
        pause_probability: 0.05,
        pause: Duration::from_secs(2),
    };
    config.external_kill_every = None;
    config.fault_floor = FaultFloor::ZERO;
    match kind {
        CaseKind::Sabotage(sabotage) => {
            config.sabotage = Some(sabotage);
            config.faults.points = if sabotage == Sabotage::ReaderNoProbe {
                vec![PointName::Staged]
            } else {
                vec![PointName::Placed, PointName::Confirmed]
            };
            if matches!(
                sabotage,
                Sabotage::SweepIgnoresCutoff | Sabotage::ListingShowsStaging
            ) {
                config.gc = Some(GcConfig {
                    every: Duration::from_secs(1),
                    margin: duration + config.faults.pause,
                });
            }
        }
        CaseKind::KillAfterLink => config.faults.kill_probability = KILL_AFTER_LINK_P,
    }
    config
}

/// Runs every case in every mode of `opts`, each in a new run root under
/// `root_parent`. Only the roots of cases that weren't detected are kept.
pub async fn selftest(
    root_parent: &Path,
    opts: &SelftestOptions,
) -> anyhow::Result<SelftestReport> {
    fs::create_dir_all(root_parent)
        .with_context(|| format!("creating {}", root_parent.display()))?;
    eprintln!("{ROOT_POLICY}");
    let mut report = SelftestReport::default();
    for &mode in &opts.modes {
        for kind in cases(mode) {
            let root = root_parent.join(format!(
                "selftest-{}-{}-{}",
                mode_name(mode),
                case_name(kind),
                Uuid::new_v4()
            ));
            eprintln!(
                "selftest: {} {} in {}",
                mode_name(mode),
                case_name(kind),
                root.display()
            );
            let config = case_config(mode, kind, opts.duration);
            let outcome =
                run_case(&RunRoot::new(root.clone()), &config, kind, opts).await;
            let kept_root = retain(&root, &outcome);
            let case = SelftestCase { mode, kind, kept_root, outcome };
            eprintln!("{}", case_line(&case));
            report.cases.push(case);
        }
    }
    Ok(report)
}

/// Deletes `root` unless [`keep_root`]; the root if it is still there.
fn retain(root: &Path, outcome: &CaseOutcome) -> Option<PathBuf> {
    if !keep_root(outcome) {
        match fs::remove_dir_all(root) {
            Ok(()) => return None,
            Err(err) => eprintln!("selftest: deleting {}: {err}", root.display()),
        }
    }
    Some(root.to_path_buf())
}

async fn run_case(
    root: &RunRoot,
    config: &RunConfig,
    kind: CaseKind,
    opts: &SelftestOptions,
) -> CaseOutcome {
    if let Err(err) = supervisor::init(root, config).await {
        return CaseOutcome::Error(format!("init: {err:#}"));
    }
    let tag = default_tag();
    if let Err(err) =
        supervisor::workers(root, tag, opts.workers, opts.progress_every).await
    {
        return CaseOutcome::Error(format!("workers: {err:#}"));
    }
    let verified = verify(root, DEFAULT_DONE_TIMEOUT).await;
    match (kind, verified) {
        (CaseKind::Sabotage(sabotage), Ok(report)) => judge(&report, sabotage),
        (CaseKind::Sabotage(_), Err(err)) => match sabotage_fired(root) {
            Ok(fired) => judge_verify_error(&err, fired),
            Err(read) => CaseOutcome::Error(format!(
                "verify: {err:#}; counting sabotage faults: {read:#}"
            )),
        },
        (CaseKind::KillAfterLink, Ok(report)) => judge_control(&report),
        (CaseKind::KillAfterLink, Err(err)) => {
            CaseOutcome::Error(format!("verify: {err:#}"))
        }
    }
}

/// The control case passes only as a passed run in which kills fired.
pub fn judge_control(report: &Report) -> CaseOutcome {
    let kills = report.verdict.stats.faults.get("in_window_kill").copied().unwrap_or(0);
    let violations = &report.verdict.violations;
    if !violations.is_empty() {
        let mut kinds: Vec<_> = violations.iter().map(|v| v.kind()).collect();
        kinds.sort_unstable();
        kinds.dedup();
        CaseOutcome::Failed(format!(
            "{} violations ({}); {kills} kills fired",
            violations.len(),
            kinds.join(", ")
        ))
    } else if kills == 0 {
        CaseOutcome::Failed("no kill fired".to_owned())
    } else {
        CaseOutcome::Passed(format!("the run passed; {kills} kills fired"))
    }
}

/// Detected only as a failed run, after the sabotage fired, with one of the
/// violations that [`detected_by`] names.
pub fn judge(report: &Report, sabotage: Sabotage) -> CaseOutcome {
    let fired = report.verdict.stats.faults.get("sabotage").copied().unwrap_or(0);
    let expected = detected_by(sabotage);
    let mut found: BTreeMap<&str, usize> = BTreeMap::new();
    for violation in &report.verdict.violations {
        if expected.contains(&violation.kind()) {
            *found.entry(violation.kind()).or_default() += 1;
        }
    }
    if fired > 0 && !found.is_empty() {
        let found: Vec<_> = found.iter().map(|(kind, n)| format!("{n} {kind}")).collect();
        return CaseOutcome::Detected(format!(
            "{}; the sabotage fired {fired} times",
            found.join(", ")
        ));
    }
    if report.passed {
        CaseOutcome::Missed(format!("the run passed; the sabotage fired {fired} times"))
    } else if fired == 0 {
        CaseOutcome::Missed("the sabotage never fired".to_owned())
    } else {
        CaseOutcome::Missed(format!(
            "no {} among {} violations; the sabotage fired {fired} times",
            expected.join(" or "),
            report.verdict.violations.len()
        ))
    }
}

/// A sabotaged repository can be too broken for the oracle to read; that
/// counts as detected once the sabotage fired. Any other `verify` error is the
/// harness's.
pub fn judge_verify_error(err: &anyhow::Error, fired: u64) -> CaseOutcome {
    if err.downcast_ref::<RepositoryUnreadable>().is_some() && fired > 0 {
        CaseOutcome::Detected(format!(
            "verify failed: {err:#}; the sabotage fired {fired} times"
        ))
    } else {
        CaseOutcome::Error(format!("verify: {err:#}"))
    }
}

fn sabotage_fired(root: &RunRoot) -> anyhow::Result<u64> {
    let logs = read_all_logs(root)?;
    let fired = logs
        .values()
        .flatten()
        .filter(|record| {
            matches!(record, Record::Fault { action: FaultAction::Sabotage, .. })
        })
        .count();
    Ok(u64::try_from(fired)?)
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::{
        oracle::{Verdict, Violation},
        report::Participants,
    };

    fn report(violations: Vec<Violation>, fired: u64) -> Report {
        let mut verdict = Verdict { violations, ..Verdict::default() };
        verdict.stats.faults.insert("sabotage".to_owned(), fired);
        Report::new(
            verdict,
            case_config(
                Mode::Storage,
                CaseKind::Sabotage(Sabotage::CreateOverwrites),
                Duration::from_secs(1),
            ),
            Participants::default(),
            vec![],
            vec![],
            None,
            vec![],
        )
    }

    fn lost() -> Violation {
        Violation::LostUpdate {
            id: Uuid::new_v4(),
            detail: "not on the chain".to_owned(),
        }
    }

    fn stall() -> Violation {
        Violation::Stall { from_ms: 0, to_ms: 10_000 }
    }

    fn broken() -> Violation {
        Violation::BrokenChain { detail: "root 3 is missing".to_owned() }
    }

    /// A violation of `kind`, one of those [`detected_by`] names.
    fn violation(kind: &str) -> Violation {
        let detail = String::new;
        let violation = match kind {
            "LostUpdate" => lost(),
            "BrokenChain" => broken(),
            "BrokenHistory" => Violation::BrokenHistory { detail: detail() },
            "DoubleAck" => Violation::DoubleAck { n: 1, ids: vec![] },
            "FalseConflict" => {
                Violation::FalseConflict { id: Uuid::nil(), landed_twice: false }
            }
            "DeletedYoungStaging" => Violation::DeletedYoungStaging { names: vec![] },
            "CatalogCorrupted" => Violation::CatalogCorrupted { detail: detail() },
            "MisreportedCreate" => {
                Violation::MisreportedCreate { id: Uuid::nil(), detail: detail() }
            }
            "ReaderWentBack" => Violation::ReaderWentBack { detail: detail() },
            "StaleRead" => Violation::StaleRead { detail: detail() },
            "ListedStaging" => Violation::ListedStaging { names: vec![] },
            other => panic!("no example of {other}"),
        };
        assert_eq!(violation.kind(), kind);
        violation
    }

    #[test]
    fn each_sabotage_is_detected_by_its_violations_after_it_fired() {
        for sabotage in SABOTAGES.into_iter().filter(|s| !s.crash_only()) {
            for &kind in detected_by(sabotage) {
                assert!(
                    matches!(
                        judge(&report(vec![violation(kind), stall()], 2), sabotage),
                        CaseOutcome::Detected(detail) if detail.contains(kind) && detail.contains("fired 2 times")
                    ),
                    "{sabotage:?} {kind}"
                );
                let never_fired = judge(&report(vec![violation(kind)], 0), sabotage);
                assert!(
                    !matches!(never_fired, CaseOutcome::Detected(_)),
                    "{sabotage:?} {kind}"
                );
            }
            for (others, fired) in [
                (vec![], 0),
                (vec![], 2),
                (vec![stall()], 2),
                (vec![Violation::Recovery { detail: "no".to_owned() }], 2),
            ] {
                let outcome = judge(&report(others, fired), sabotage);
                assert!(
                    matches!(outcome, CaseOutcome::Missed(_)),
                    "{sabotage:?}: {outcome:?}"
                );
            }
        }
        // Another sabotage's violation detects nothing.
        let outcome =
            judge(&report(vec![violation("FalseConflict")], 2), Sabotage::ReaderNoProbe);
        assert!(
            matches!(outcome, CaseOutcome::Missed(detail) if detail.contains("ReaderWentBack or StaleRead"))
        );
        assert_eq!(
            judge(
                &report(vec![lost(), stall(), broken()], 2),
                Sabotage::CreateOverwrites
            ),
            CaseOutcome::Detected(
                "1 BrokenChain, 1 LostUpdate; the sabotage fired 2 times".to_owned()
            )
        );
    }

    #[test]
    fn only_an_unreadable_repository_counts_as_detected() {
        let unreadable =
            anyhow::anyhow!("listing branches").context(RepositoryUnreadable);
        assert!(matches!(judge_verify_error(&unreadable, 1), CaseOutcome::Detected(_)));
        assert!(matches!(judge_verify_error(&unreadable, 0), CaseOutcome::Error(_)));
        let wrapped = unreadable.context("verifying");
        assert!(matches!(judge_verify_error(&wrapped, 1), CaseOutcome::Detected(_)));
        let other = anyhow::anyhow!("writing report.json");
        assert!(matches!(judge_verify_error(&other, 1), CaseOutcome::Error(_)));
    }

    #[test]
    fn case_configs_are_valid() {
        let duration = Duration::from_secs(15);
        for mode in [Mode::Storage, Mode::Repository] {
            for kind in cases(mode) {
                let config = case_config(mode, kind, duration);
                config.validate().unwrap();
                assert_eq!(config.external_kill_every, None);
                assert_eq!(config.fault_floor, FaultFloor::ZERO);
                assert!(config.faults.pause_probability > 0.0);
                match kind {
                    CaseKind::Sabotage(sabotage) => {
                        assert_eq!(config.sabotage, Some(sabotage));
                        assert_eq!(config.faults.kill_probability, 0.0);
                    }
                    CaseKind::KillAfterLink => {
                        assert_eq!(config.sabotage, None);
                        assert_eq!(config.faults.points, [PointName::Placed]);
                        assert_eq!(config.faults.kill_probability, KILL_AFTER_LINK_P);
                    }
                }
                let plants = matches!(
                    kind,
                    CaseKind::Sabotage(
                        Sabotage::SweepIgnoresCutoff | Sabotage::ListingShowsStaging
                    )
                );
                assert_eq!(config.gc.is_some(), plants, "{kind:?}");
                // GC deletes only leftovers: its cutoff is before the run started.
                assert!(config.gc.is_none_or(|gc| gc.margin > duration), "{kind:?}");
            }
        }
    }

    #[test]
    fn cases_cover_every_detectable_sabotage_in_its_modes_then_the_control() {
        let distinct: std::collections::HashSet<_> = SABOTAGES.into_iter().collect();
        assert_eq!(distinct.len(), SABOTAGES.len());
        for sabotage in SABOTAGES {
            let detectable = !sabotage.crash_only();
            assert_eq!(!modes(sabotage).is_empty(), detectable, "{sabotage:?}");
            assert_eq!(!detected_by(sabotage).is_empty(), detectable, "{sabotage:?}");
        }
        let names = |mode| cases(mode).map(case_name).collect::<Vec<_>>();
        assert_eq!(
            names(Mode::Storage),
            [
                "create-overwrites",
                "create-ignores-existing",
                "create-reports-exists",
                "reader-no-probe",
                "kill-after-link"
            ]
        );
        assert_eq!(
            names(Mode::Repository),
            [
                "create-overwrites",
                "sweep-ignores-cutoff",
                "listing-shows-staging",
                "kill-after-link"
            ]
        );
        assert_eq!(
            crash_only().map(sabotage_name).collect::<Vec<_>>(),
            [
                "skip-settle",
                "skip-second-read",
                "skip-list-check",
                "skip-top-confirm",
                "fixed-token"
            ]
        );
    }

    #[test]
    fn the_control_passes_only_a_passed_run_with_kills() {
        let control = |violations, kills| {
            let mut report = report(violations, 0);
            report.verdict.stats.faults.insert("in_window_kill".to_owned(), kills);
            judge_control(&report)
        };
        assert_eq!(
            control(vec![], 7),
            CaseOutcome::Passed("the run passed; 7 kills fired".to_owned())
        );
        assert_eq!(control(vec![], 0), CaseOutcome::Failed("no kill fired".to_owned()));
        assert_eq!(
            control(vec![lost(), stall(), lost()], 3),
            CaseOutcome::Failed(
                "3 violations (LostUpdate, Stall); 3 kills fired".to_owned()
            )
        );
    }

    #[test]
    fn only_cases_that_behaved_as_expected_lose_their_root() {
        assert!(!keep_root(&CaseOutcome::Detected("3 LostUpdate".to_owned())));
        assert!(!keep_root(&CaseOutcome::Passed("the run passed".to_owned())));
        assert!(keep_root(&CaseOutcome::Missed("the run passed".to_owned())));
        assert!(keep_root(&CaseOutcome::Missed("no LostUpdate".to_owned())));
        assert!(keep_root(&CaseOutcome::Failed("no kill fired".to_owned())));
        assert!(keep_root(&CaseOutcome::Error("verify: boom".to_owned())));
    }

    #[test]
    fn exit_code_and_summary_cover_every_case() {
        let case = |kind, outcome: CaseOutcome| SelftestCase {
            mode: Mode::Storage,
            kind,
            kept_root: keep_root(&outcome).then(|| PathBuf::from("kept-root")),
            outcome,
        };
        let detected = |kind| case(kind, CaseOutcome::Detected("ok".to_owned()));
        let all = SelftestReport { cases: cases(Mode::Storage).map(detected).collect() };
        assert_eq!(all.exit_code(), 0);
        let summary = all.summary();
        assert_eq!(summary.lines().count(), 7, "{summary}");
        assert!(summary.ends_with("PASS"), "{summary}");
        assert!(summary.contains("storage create-reports-exists: detected"), "{summary}");
        assert!(
            summary.contains(
                "\nskip-settle, skip-second-read, skip-list-check, skip-top-confirm, \
                 fixed-token: crash only, not run\nPASS"
            ),
            "{summary}"
        );
        assert!(!summary.contains("kept-root"), "{summary}");

        let mut missed = all.clone();
        missed.cases[1] = case(
            CaseKind::Sabotage(Sabotage::CreateIgnoresExisting),
            CaseOutcome::Missed("the run passed".to_owned()),
        );
        missed.cases[2].outcome = CaseOutcome::Error("boom".to_owned());
        assert_eq!(missed.exit_code(), 1);
        let summary = missed.summary();
        assert!(summary.ends_with("FAIL"), "{summary}");
        assert!(
            summary.contains(
                "storage create-ignores-existing: MISSED: the run passed (kept-root)"
            ),
            "{summary}"
        );

        let mut failed = all.clone();
        failed.cases[3] = case(
            CaseKind::KillAfterLink,
            CaseOutcome::Failed("no kill fired".to_owned()),
        );
        assert_eq!(failed.exit_code(), 1);
        assert!(
            failed.summary().contains("storage kill-after-link: FAILED: no kill fired"),
            "{}",
            failed.summary()
        );

        let mut errored = all;
        errored.cases[0].outcome = CaseOutcome::Error("boom".to_owned());
        assert_eq!(errored.exit_code(), 3);
    }
}
