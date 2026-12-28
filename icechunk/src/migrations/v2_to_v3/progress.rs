//! Progress of an upgrade: its phases, its counters and where they are shown.

use std::{
    collections::VecDeque,
    fmt,
    io::IsTerminal as _,
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak,
        atomic::{AtomicU8, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use chrono::{Local, NaiveDateTime};
use tracing::{error, info, level_filters::LevelFilter, warn};

#[cfg(not(target_family = "wasm"))]
use super::display::Terminal;
use super::{
    CheckScope, UpgradeOptions,
    cleanup::{CleanupOptions, CleanupProgress},
    display::{
        Alerted, Frame, Screen, cleanup_log_line, log_line, planned_phases, render,
        render_cleanup, render_cleanup_final, render_final,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    Plan,
    Convert,
    Check,
    Switch,
}

impl Phase {
    /// 1 to 4.
    pub fn number(self) -> u8 {
        match self {
            Phase::Plan => 1,
            Phase::Convert => 2,
            Phase::Check => 3,
            Phase::Switch => 4,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Phase::Plan => "plan",
            Phase::Convert => "convert",
            Phase::Check => "check",
            Phase::Switch => "switch",
        }
    }
}

/// What a `progress` callback receives.
#[derive(Debug, Clone, PartialEq)]
pub struct UpgradeProgress {
    pub phase: Phase,
    pub snapshots_done: u64,
    pub snapshots_total: u64,
    pub refs_done: u64,
    pub refs_total: u64,
    pub refs_per_second: Option<f64>,
    pub phase_elapsed: Duration,
    pub phase_remaining: Option<Duration>,
    pub total_elapsed: Duration,
    pub total_remaining: Option<Duration>,
    /// Work done by the convert, check and switch phases out of all their work, a
    /// snapshot counting as [`SNAPSHOT_COST_IN_REFS`] chunk refs. `None` until the
    /// plan phase has given the totals of the convert and check phases. Never
    /// decreases.
    pub total_fraction: Option<f64>,
    /// 0 before the switch phase.
    pub switch_attempt: u32,
    pub warnings: u64,
    pub latest_warning: Option<String>,
}

pub type ProgressCallback = Arc<dyn Fn(&UpgradeProgress) + Send + Sync>;

/// Called when a phase starts or ends, or when a cleanup's listing ends: the
/// callback gets the value of that moment.
pub(crate) type EdgeHook = Box<dyn Fn() + Send + Sync>;

/// The rate is measured over this much time, ending now.
pub(crate) const RATE_WINDOW: Duration = Duration::from_secs(300);
/// No rate, and so no estimate, before a phase has run this long.
pub(crate) const MIN_RATE_SPAN: Duration = Duration::from_secs(5);
const SAMPLE_EVERY: Duration = Duration::from_secs(1);
/// A snapshot takes time even when it has no chunk refs to read. In the estimates and
/// in the fractions it counts as this many refs. With 0, only refs count.
pub const SNAPSHOT_COST_IN_REFS: u64 = 10_000;

pub(crate) const PHASES: [Phase; 4] =
    [Phase::Plan, Phase::Convert, Phase::Check, Phase::Switch];
const NO_PHASE: u8 = u8::MAX;

/// Time since the counters were created.
pub(crate) type Clock = Arc<dyn Fn() -> Duration + Send + Sync>;

pub(crate) fn index(phase: Phase) -> usize {
    usize::from(phase.number() - 1)
}

/// Work in refs: the unit of the rate, the estimates and the fractions.
fn units(snapshots: u64, refs: u64) -> u64 {
    refs.saturating_add(snapshots.saturating_mul(SNAPSHOT_COST_IN_REFS))
}

/// Units per second between two `(time, units)` readings. `None` before
/// `MIN_RATE_SPAN` has passed or when nothing moved.
fn rate(from: (Duration, u64), to: (Duration, u64)) -> Option<f64> {
    let span = to.0.checked_sub(from.0)?;
    if span < MIN_RATE_SPAN || to.1 <= from.1 {
        return None;
    }
    Some((to.1 - from.1) as f64 / span.as_secs_f64())
}

fn time_for(units: u64, rate: f64) -> Duration {
    Duration::try_from_secs_f64(units as f64 / rate).unwrap_or(Duration::MAX)
}

/// What a phase did, updated without the lock.
#[derive(Debug, Default)]
struct Counter {
    snapshots: AtomicU64,
    refs: AtomicU64,
}

#[derive(Debug, Clone, Default)]
struct PhaseTimes {
    started: Option<Duration>,
    finished: Option<Duration>,
    /// Ended by a failure or an interruption.
    stopped: bool,
    result: Option<String>,
    snapshots_total: u64,
    refs_total: u64,
}

/// The running phase's counters at one moment.
#[derive(Debug, Clone, Copy)]
struct Sample {
    at: Duration,
    units: u64,
    refs: u64,
}

#[derive(Debug)]
struct State {
    /// The running phase, or the one that ran last.
    last_phase: Phase,
    phases: [PhaseTimes; 4],
    work_known: bool,
    /// Of the running phase, oldest first, no older than `RATE_WINDOW`.
    samples: VecDeque<Sample>,
    /// Units per second, the latest measured in a phase after the plan phase.
    last_rate: Option<f64>,
    switch_attempt: u32,
    switch_note: Option<String>,
    warnings: u64,
    latest_warning: Option<String>,
    /// The [`Progress::alerts`] number of `latest_warning`.
    latest_warning_at: u64,
    best_fraction: f64,
}

/// Warnings and errors other code logged while a display showed.
#[derive(Debug, Default)]
struct Outside {
    warnings: u64,
    errors: u64,
    /// The number `record` got (for an upgrade, [`Progress::alerts`]) and the
    /// message of the latest one.
    latest: Option<(u64, String)>,
}

impl Outside {
    fn record(&mut self, at: u64, level: tracing::Level, message: &str) {
        if level == tracing::Level::ERROR {
            self.errors += 1;
        } else {
            self.warnings += 1;
        }
        self.latest = Some((at, message.to_string()));
    }

    fn alerted(&self) -> Alerted<'_> {
        Alerted {
            warnings: self.warnings,
            errors: self.errors,
            latest: self.latest.as_ref().map(|(_, message)| message.as_str()),
        }
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PhaseState {
    Pending,
    Running,
    Done {
        result: String,
        took: Duration,
    },
    /// Ended by a failure or an interruption.
    Stopped {
        took: Duration,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PhaseView {
    pub(crate) phase: Phase,
    pub(crate) state: PhaseState,
    pub(crate) snapshots_total: u64,
    pub(crate) refs_total: u64,
    /// Work done out of the phase's work. `None` for a phase without work.
    pub(crate) fraction: Option<f64>,
}

/// What a display shows: `now`, and what `now` doesn't say about the other phases.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ProgressView {
    pub(crate) now: UpgradeProgress,
    /// Whether a phase is running.
    pub(crate) running: bool,
    /// In the order of [`PHASES`].
    pub(crate) phases: [PhaseView; 4],
    /// Whether the totals of the convert and check phases are known.
    pub(crate) work_known: bool,
    pub(crate) switch_note: Option<String>,
    /// Errors other code logged while the display showed. Its warnings are in
    /// `now.warnings`.
    pub(crate) errors: u64,
}

/// Counters the phases update from any task. Call `add_refs` per batch, not per ref.
pub(crate) struct Progress {
    clock: Clock,
    /// The index of the running phase, or `NO_PHASE`.
    running: AtomicU8,
    done: [Counter; 4],
    state: Mutex<State>,
    /// Numbers the warnings and errors, to know the latest.
    alerts: AtomicU64,
    /// Taken after `state` when both are. Its writer, [`Progress::alert`], takes
    /// nothing else.
    outside: Mutex<Outside>,
    /// The phases the call runs, in order; the display numbers them by this list.
    planned: Mutex<Vec<Phase>>,
    on_edge: OnceLock<EdgeHook>,
}

impl fmt::Debug for Progress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Progress")
            .field("running", &self.running())
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl Progress {
    pub(crate) fn new() -> Arc<Self> {
        let started = Instant::now();
        Self::with_clock(Arc::new(move || started.elapsed()))
    }

    /// Tests pass a clock they move by hand.
    pub(crate) fn with_clock(clock: Clock) -> Arc<Self> {
        Arc::new(Self {
            clock,
            running: AtomicU8::new(NO_PHASE),
            done: Default::default(),
            state: Mutex::new(State {
                last_phase: Phase::Plan,
                phases: Default::default(),
                work_known: false,
                samples: VecDeque::new(),
                last_rate: None,
                switch_attempt: 0,
                switch_note: None,
                warnings: 0,
                latest_warning: None,
                latest_warning_at: 0,
                best_fraction: 0.0,
            }),
            alerts: AtomicU64::new(0),
            outside: Mutex::default(),
            planned: Mutex::new(PHASES.to_vec()),
            on_edge: OnceLock::new(),
        })
    }

    /// Set once, by the reporting of the call.
    pub(crate) fn on_edge(&self, hook: EdgeHook) {
        let _ = self.on_edge.set(hook);
    }

    /// Takes no lock of its own: the hook takes `state`.
    fn edge(&self) {
        if let Some(hook) = self.on_edge.get() {
            hook();
        }
    }

    pub(crate) fn set_planned(&self, planned: Vec<Phase>) {
        *locked(&self.planned) = planned;
    }

    pub(crate) fn planned(&self) -> Vec<Phase> {
        locked(&self.planned).clone()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn outside(&self) -> MutexGuard<'_, Outside> {
        locked(&self.outside)
    }

    /// Records a warning or an error that other code logged. Logs nothing and doesn't
    /// take the `state` lock: it runs inside a tracing dispatch, on any thread.
    pub(crate) fn alert(&self, level: tracing::Level, message: &str) {
        let at = self.alerts.fetch_add(1, Ordering::Relaxed) + 1;
        self.outside().record(at, level, message);
    }

    fn counts(&self, phase: Phase) -> (u64, u64) {
        let counter = &self.done[index(phase)];
        (counter.snapshots.load(Ordering::Relaxed), counter.refs.load(Ordering::Relaxed))
    }

    fn running(&self) -> Option<Phase> {
        PHASES.get(usize::from(self.running.load(Ordering::Relaxed))).copied()
    }

    /// Stops the measurements of `phase`, which is running.
    fn close(&self, state: &mut State, phase: Phase, at: Duration) {
        self.running.store(NO_PHASE, Ordering::Relaxed);
        let (snapshots, refs) = self.counts(phase);
        let measured = state.samples.front().and_then(|first| {
            rate((first.at, first.units), (at, units(snapshots, refs)))
        });
        if phase != Phase::Plan && measured.is_some() {
            state.last_rate = measured;
        }
        state.phases[index(phase)].finished = Some(at);
    }

    /// Starting a phase again keeps what it did and its start time.
    pub(crate) fn start_phase(
        &self,
        phase: Phase,
        snapshots_total: u64,
        refs_total: u64,
    ) {
        let at = (self.clock)();
        let mut state = self.state();
        if let Some(open) = self.running().filter(|open| *open != phase) {
            self.close(&mut state, open, at);
        }
        let (snapshots, refs) = self.counts(phase);
        let times = &mut state.phases[index(phase)];
        times.started.get_or_insert(at);
        times.finished = None;
        times.stopped = false;
        times.snapshots_total = snapshots_total;
        times.refs_total = refs_total;
        state.last_phase = phase;
        if phase == Phase::Switch {
            state.switch_attempt = state.switch_attempt.max(1);
        }
        state.samples.clear();
        state.samples.push_back(Sample { at, units: units(snapshots, refs), refs });
        self.running.store(phase.number() - 1, Ordering::Relaxed);
        drop(state);
        info!(
            phase = phase.name(),
            snapshots_total, refs_total, "upgrade: phase started"
        );
        self.edge();
    }

    /// `result` is the phase's line in the phase list.
    pub(crate) fn finish_phase(&self, phase: Phase, result: String) {
        let at = (self.clock)();
        let mut state = self.state();
        if self.running() == Some(phase) {
            self.close(&mut state, phase, at);
        }
        let times = &mut state.phases[index(phase)];
        times.stopped = false;
        let started = *times.started.get_or_insert(at);
        let finished = *times.finished.get_or_insert(at);
        let took = finished.saturating_sub(started);
        let result = times.result.insert(result).clone();
        drop(state);
        info!(phase = phase.name(), %result, ?took, "upgrade: phase finished");
        self.edge();
    }

    /// Ends the running phase, if any, as stopped by a failure or an interruption.
    pub(crate) fn stop_running(&self) {
        let at = (self.clock)();
        let mut state = self.state();
        if let Some(phase) = self.running() {
            self.close(&mut state, phase, at);
            state.phases[index(phase)].stopped = true;
        }
    }

    /// The totals of the convert and check phases, known when the plan phase ends.
    pub(crate) fn set_work(
        &self,
        convert_snapshots: u64,
        convert_refs: u64,
        check_snapshots: u64,
        check_refs: u64,
    ) {
        let mut state = self.state();
        state.work_known = true;
        for (phase, snapshots, refs) in [
            (Phase::Convert, convert_snapshots, convert_refs),
            (Phase::Check, check_snapshots, check_refs),
        ] {
            let times = &mut state.phases[index(phase)];
            if times.started.is_none() {
                times.snapshots_total = snapshots;
                times.refs_total = refs;
            }
        }
    }

    pub(crate) fn add_snapshots(&self, n: u64) {
        if let Some(phase) = self.running() {
            self.done[index(phase)].snapshots.fetch_add(n, Ordering::Relaxed);
        }
    }

    pub(crate) fn add_refs(&self, n: u64) {
        if let Some(phase) = self.running() {
            self.done[index(phase)].refs.fetch_add(n, Ordering::Relaxed);
        }
    }

    /// Raises the running phase's totals: the switch found new snapshots.
    pub(crate) fn add_work(&self, snapshots: u64, refs: u64) {
        if let Some(phase) = self.running() {
            let mut state = self.state();
            let times = &mut state.phases[index(phase)];
            times.snapshots_total = times.snapshots_total.saturating_add(snapshots);
            times.refs_total = times.refs_total.saturating_add(refs);
        }
    }

    pub(crate) fn switch_attempt(&self, attempt: u32, note: String) {
        info!(attempt, %note, "upgrade: switch attempt");
        let mut state = self.state();
        state.switch_attempt = attempt;
        state.switch_note = (!note.is_empty()).then_some(note);
    }

    pub(crate) fn warn(&self, message: String) {
        warn!("upgrade: {message}");
        let at = self.alerts.fetch_add(1, Ordering::Relaxed) + 1;
        let mut state = self.state();
        state.warnings += 1;
        state.latest_warning = Some(message);
        state.latest_warning_at = at;
    }

    /// Refs handled after the plan phase: by the convert and check phases, and by
    /// the conversions and checks a switch attempt repeats.
    pub(crate) fn refs_done_overall(&self) -> u64 {
        [Phase::Convert, Phase::Check, Phase::Switch]
            .into_iter()
            .map(|phase| self.counts(phase).1)
            .sum()
    }

    /// The counters, the rate and the estimates now.
    pub(crate) fn now(&self) -> UpgradeProgress {
        self.view().now
    }

    /// `now`, with the state of every phase. Each call may add a sample to the rate
    /// window, so the rate needs a call every few seconds: the reporter makes them.
    pub(crate) fn view(&self) -> ProgressView {
        let at = (self.clock)();
        let mut state = self.state();
        let running = self.running();
        let phase = running.unwrap_or(state.last_phase);
        let (snapshots_done, refs_done) = self.counts(phase);
        let units_done = units(snapshots_done, refs_done);

        let mut units_rate = None;
        let mut refs_per_second = None;
        if running.is_some() {
            if state
                .samples
                .back()
                .is_none_or(|last| at.saturating_sub(last.at) >= SAMPLE_EVERY)
            {
                state.samples.push_back(Sample {
                    at,
                    units: units_done,
                    refs: refs_done,
                });
            }
            // Keeps one sample at least as old as the window, when there is one.
            while state.samples.len() > 1
                && at.saturating_sub(state.samples[1].at) >= RATE_WINDOW
            {
                state.samples.pop_front();
            }
            if let Some(first) = state.samples.front().copied() {
                units_rate = rate((first.at, first.units), (at, units_done));
                refs_per_second = rate((first.at, first.refs), (at, refs_done));
            }
            if phase != Phase::Plan && units_rate.is_some() {
                state.last_rate = units_rate;
            }
        }

        let times = state.phases[index(phase)].clone();
        let units_total = units(times.snapshots_total, times.refs_total);
        let units_left = units_total.saturating_sub(units_done);
        let phase_remaining = match (running, units_rate) {
            (Some(_), Some(rate)) if units_total > 0 => Some(time_for(units_left, rate)),
            _ => None,
        };

        let total_remaining = match units_rate.or(state.last_rate) {
            Some(rate) if state.work_known && phase != Phase::Plan => {
                let left_now = if running.is_some() { units_left } else { 0 };
                let left_later: u64 = [Phase::Convert, Phase::Check]
                    .into_iter()
                    .map(|later| &state.phases[index(later)])
                    .filter(|later| later.started.is_none())
                    .map(|later| units(later.snapshots_total, later.refs_total))
                    .sum();
                Some(time_for(left_now.saturating_add(left_later), rate))
            }
            _ => None,
        };

        let total_fraction = if state.work_known {
            let (done, total) = [Phase::Convert, Phase::Check, Phase::Switch]
                .into_iter()
                .map(|p| {
                    let (snapshots, refs) = self.counts(p);
                    let t = &state.phases[index(p)];
                    (units(snapshots, refs), units(t.snapshots_total, t.refs_total))
                })
                .fold((0u64, 0u64), |(done, total), (phase_done, phase_total)| {
                    (
                        done.saturating_add(phase_done.min(phase_total)),
                        total.saturating_add(phase_total),
                    )
                });
            let fraction = if total == 0 { 1.0 } else { done as f64 / total as f64 };
            state.best_fraction = state.best_fraction.max(fraction);
            Some(state.best_fraction)
        } else {
            None
        };

        let phases = PHASES.map(|p| {
            let t = &state.phases[index(p)];
            let (snapshots, refs) = self.counts(p);
            let total = units(t.snapshots_total, t.refs_total);
            PhaseView {
                phase: p,
                state: match (t.started, t.finished) {
                    (Some(started), Some(finished)) if t.stopped => {
                        PhaseState::Stopped { took: finished.saturating_sub(started) }
                    }
                    (Some(started), Some(finished)) => PhaseState::Done {
                        result: t.result.clone().unwrap_or_default(),
                        took: finished.saturating_sub(started),
                    },
                    (Some(_), None) => PhaseState::Running,
                    (None, _) => PhaseState::Pending,
                },
                snapshots_total: t.snapshots_total,
                refs_total: t.refs_total,
                fraction: (total > 0)
                    .then(|| (units(snapshots, refs) as f64 / total as f64).min(1.0)),
            }
        });

        let outside = self.outside();
        let latest_warning = match &outside.latest {
            Some((seq, message)) if *seq > state.latest_warning_at => {
                Some(message.clone())
            }
            _ => state.latest_warning.clone(),
        };
        let (outside_warnings, errors) = (outside.warnings, outside.errors);
        drop(outside);

        let phase_end = if running.is_some() { at } else { times.finished.unwrap_or(at) };
        ProgressView {
            now: UpgradeProgress {
                phase,
                snapshots_done,
                snapshots_total: times.snapshots_total,
                refs_done,
                refs_total: times.refs_total,
                refs_per_second,
                phase_elapsed: times
                    .started
                    .map_or(Duration::ZERO, |started| phase_end.saturating_sub(started)),
                phase_remaining,
                total_elapsed: at,
                total_remaining,
                total_fraction,
                switch_attempt: state.switch_attempt,
                warnings: state.warnings.saturating_add(outside_warnings),
                latest_warning,
            },
            running: running.is_some(),
            phases,
            work_known: state.work_known,
            switch_note: state.switch_note.clone(),
            errors,
        }
    }
}

/// What the running phase does, whether clients notice, and whether it can be
/// interrupted. The display shows the first line after "Now: ".
pub fn phase_description(phase: Phase, check: CheckScope, dry_run: bool) -> Vec<String> {
    let lines: &[&str] = match (phase, dry_run, check) {
        (Phase::Plan, true, _) => &[
            "reading the snapshot list to measure the work.",
            "This is a dry run: nothing is written. Safe to interrupt.",
        ],
        (Phase::Plan, false, _) => &[
            "reading the snapshot list to measure the work.",
            "Garbage collection and expiration are turned off for the upgrade.",
            "Nothing else is written. Safe to interrupt.",
        ],
        (Phase::Convert, _, _) => &[
            "writing the Icechunk 3 form of each snapshot next to the existing files.",
            "The repository keeps working as Icechunk 2 for readers and writers.",
            "Safe to interrupt: running the upgrade again continues from here.",
        ],
        (Phase::Check, _, CheckScope::All) => &[
            "reading each snapshot as Icechunk 2 and as Icechunk 3 and comparing them.",
            "Nothing is written. A difference stops the upgrade before anything changes.",
            "Safe to interrupt.",
        ],
        (Phase::Check, _, CheckScope::Tips) => &[
            "reading each branch and tag tip as Icechunk 2 and as Icechunk 3 and comparing them.",
            "Nothing is written. A difference stops the upgrade before anything changes.",
            "Safe to interrupt.",
        ],
        (Phase::Check, _, CheckScope::None) => &[
            "skipping the check, as asked: the converted snapshots are not compared.",
            "Nothing is written. Safe to interrupt.",
        ],
        (Phase::Switch, _, _) => &[
            "making the repository Icechunk 3.",
            "From this point Icechunk 2.x clients can't open it. This takes seconds.",
            "If it is interrupted, run the upgrade again to finish.",
        ],
    };
    lines.iter().map(|line| (*line).to_string()).collect()
}

/// What the caller sees when a call ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Summary {
    pub(crate) ok: bool,
    pub(crate) headline: String,
    pub(crate) lines: Vec<String>,
}

/// How often the display is redrawn.
const DISPLAY_TICK: Duration = Duration::from_millis(500);
/// The upgrade's own messages, at info level.
pub const OWN_LOG_DIRECTIVES: &str =
    "icechunk::migrations=info,icechunk::ic3::convert=info";
const PROGRESS_LOG_TARGET: &str = "icechunk::migrations::v2_to_v3::progress";

/// Where progress goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Callback,
    Display,
    Lines,
}

pub(crate) fn mode(has_callback: bool, stderr_is_terminal: bool) -> Mode {
    match (has_callback, stderr_is_terminal) {
        (true, _) => Mode::Callback,
        (false, true) => Mode::Display,
        (false, false) => Mode::Lines,
    }
}

fn stderr_is_terminal() -> bool {
    cfg!(not(target_family = "wasm")) && std::io::stderr().is_terminal()
}

/// The filter while the call runs: the current one, plus the upgrade's messages at
/// info level as [`missing_own_log_directives`] says.
#[cfg(any(feature = "logs", test))]
pub(crate) fn log_directive_during(current: Option<&str>) -> String {
    let base = current.filter(|d| !d.is_empty() && *d != "off").unwrap_or("warn");
    let mut directive = base.to_string();
    for own in missing_own_log_directives(base) {
        directive.push(',');
        directive.push_str(own);
    }
    directive
}

/// The directives of [`OWN_LOG_DIRECTIVES`] that `current` lacks to log the upgrade's
/// messages at info level: those whose target `current` neither names nor enables at
/// info or finer. Adding them never lowers a level.
pub fn missing_own_log_directives(current: &str) -> Vec<&'static str> {
    OWN_LOG_DIRECTIVES
        .split(',')
        .filter(|own| {
            own.split_once('=').is_some_and(|(target, _)| {
                directive_for(current, target).is_none_or(|(prefix, level)| {
                    prefix.len() < target.len() && level < LevelFilter::INFO
                })
            })
        })
        .collect()
}

/// The directive of `directives` that sets the level of `target`: the one with the
/// longest target that starts it, as in `EnvFilter`. Directives with span or field
/// filters are skipped.
fn directive_for<'a>(
    directives: &'a str,
    target: &str,
) -> Option<(&'a str, LevelFilter)> {
    directives
        .split(',')
        .map(str::trim)
        .filter(|directive| !directive.is_empty() && !directive.contains('['))
        .filter_map(|directive| match directive.split_once('=') {
            Some((prefix, level)) => Some((prefix, level.parse().ok()?)),
            None => Some(match directive.parse() {
                Ok(level) => ("", level),
                Err(_) => (directive, LevelFilter::TRACE),
            }),
        })
        .filter(|(prefix, _)| target.starts_with(prefix))
        .max_by_key(|(prefix, _)| prefix.len())
}

/// Logs stay where the process sends them, with the upgrade's messages raised to info
/// level there: no callback, no display and no log file.
fn raises_in_place(mode: Mode, log_file: Option<&Path>) -> bool {
    mode == Mode::Lines && log_file.is_none()
}

/// Whether an upgrade or a cleanup call with a callback or not, and with `log_file`,
/// raises the upgrade's messages to info level where the process logs. Only then does
/// a caller whose logs bypass the console filter raise its own filter.
pub fn raises_logs_in_place(has_callback: bool, log_file: Option<&Path>) -> bool {
    raises_in_place(mode(has_callback, stderr_is_terminal()), log_file)
}

/// `./icechunk-upgrade-20261207T141233.log`
pub(crate) fn default_log_file(prefix: &str, at: NaiveDateTime) -> PathBuf {
    PathBuf::from(format!("./{prefix}-{}.log", at.format("%Y%m%dT%H%M%S")))
}

pub(crate) fn summary_lines(summary: &Summary, log_file: Option<&str>) -> Vec<String> {
    let glyph = if summary.ok { '✔' } else { '✖' };
    let mut lines = vec![format!("{glyph} {}", summary.headline)];
    lines.extend(summary.lines.iter().map(|line| format!("  {line}")));
    lines.extend(log_file.map(|path| format!("  Logs: {path}")));
    lines
}

pub(crate) enum Sink {
    /// The caller's callback, in [`Shared::call`].
    Callback,
    Screen(Box<dyn Screen>),
    /// Called outside the lock: a log event may wait for the lock of the caller's
    /// interpreter.
    Lines(Arc<dyn Fn(&str) + Send + Sync>),
    /// The call ended: nothing more is shown.
    Closed,
}

type Lines = Box<dyn Fn() -> Vec<String> + Send + Sync>;

/// A value taken at some moment, handed to the callback when called.
type Delivery = Box<dyn FnOnce() + Send>;

/// What the reporter thread and [`Reporting`] share.
struct Shared {
    frame: Lines,
    /// What stays on the screen at the end, above the summary.
    last_frame: Lines,
    line: Box<dyn Fn() -> String + Send + Sync>,
    /// Takes the value now, for the callback.
    take: Option<Box<dyn Fn() -> Delivery + Send + Sync>>,
    /// Values taken at edges, oldest first, not yet handed to the callback.
    pending: Mutex<VecDeque<Delivery>>,
    /// Held while the callback runs: it gets the values one at a time, in order.
    delivering: Mutex<()>,
    /// Wakes the reporter thread. Dropping it ends the thread.
    wake: Mutex<Option<mpsc::Sender<()>>>,
    /// Marks the running phase as stopped, so the last frame shows no running bar.
    stop_running: Box<dyn Fn() + Send + Sync>,
    sink: Mutex<Sink>,
}

impl Shared {
    fn sink(&self) -> MutexGuard<'_, Sink> {
        self.sink.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn tick(&self) {
        let mut sink = self.sink();
        match &mut *sink {
            Sink::Closed => {}
            Sink::Screen(screen) => screen.show(&(self.frame)()),
            Sink::Lines(emit) => {
                let emit = Arc::clone(emit);
                drop(sink);
                emit(&(self.line)());
            }
            Sink::Callback => {
                drop(sink);
                self.deliver(true);
            }
        }
    }

    /// Hands the pending values to the callback, then with `fresh` one taken now.
    /// Outside the `sink` lock: closing the display doesn't wait for a slow callback,
    /// which may need the lock of the caller's interpreter.
    fn deliver(&self, fresh: bool) {
        let _one_at_a_time = locked(&self.delivering);
        self.deliver_held(fresh);
    }

    /// The last value: once it is handed over, the callback is not called again,
    /// not even by a tick of the reporter that waits for `delivering`.
    fn last_tick(&self) {
        if !matches!(*self.sink(), Sink::Callback) {
            return self.tick();
        }
        let _one_at_a_time = locked(&self.delivering);
        self.deliver_held(true);
        *self.sink() = Sink::Closed;
    }

    /// [`Shared::deliver`], with `delivering` held by the caller.
    fn deliver_held(&self, mut fresh: bool) {
        let Some(take) = &self.take else { return };
        loop {
            if !matches!(*self.sink(), Sink::Callback) {
                return;
            }
            let next = {
                let mut pending = locked(&self.pending);
                match pending.pop_front() {
                    Some(next) => next,
                    // taken under the `pending` lock: no edge can be older and later
                    None if fresh => {
                        fresh = false;
                        take()
                    }
                    None => return,
                }
            };
            if catch_unwind(AssertUnwindSafe(next)).is_err() {
                warn!("the progress callback panicked: it is not called again");
                *self.sink() = Sink::Closed;
                return;
            }
        }
    }

    /// Takes the value now and wakes the reporter to hand it to the callback. Only a
    /// callback hears edges: a display and log lines keep their pace.
    fn edge(&self) {
        let Some(take) = &self.take else { return };
        if !matches!(*self.sink(), Sink::Callback) {
            return;
        }
        locked(&self.pending).push_back(take());
        if let Some(wake) = &*locked(&self.wake) {
            let _ = wake.send(());
        }
    }
}

/// Called by the log file's redirect with each warning and error.
type Alerts = Arc<dyn Fn(tracing::Level, &str, &str) + Send + Sync>;

/// A display's alerts: what other code warns about. The upgrade's own warnings go
/// through [`Progress::warn`], and the reporter's own lines are its summary.
fn alerts_hook(record: impl Fn(tracing::Level, &str) + Send + Sync + 'static) -> Alerts {
    Arc::new(move |level, target, message| {
        if target != module_path!() {
            record(level, message);
        }
    })
}

fn display_alerts(progress: &Arc<Progress>) -> Alerts {
    let progress = Arc::downgrade(progress);
    alerts_hook(move |level, message| {
        if let Some(progress) = progress.upgrade() {
            progress.alert(level, message);
        }
    })
}

fn cleanup_alerts(outside: &Arc<Mutex<Outside>>) -> Alerts {
    let outside = Arc::clone(outside);
    alerts_hook(move |level, message| locked(&outside).record(0, level, message))
}

/// The log file of the call, or the raised filter, until it drops.
#[derive(Debug, Default)]
struct Logs {
    path: Option<PathBuf>,
    #[cfg(feature = "logs")]
    _redirect: Option<crate::LogRedirect>,
}

/// The upgrade's messages at info level on the console, unless the filter is off or
/// unset (Python logging).
#[cfg(feature = "logs")]
fn raised_filter(current: Option<&str>) -> Logs {
    match current.filter(|d| !d.is_empty() && *d != "off") {
        Some(current) => Logs {
            path: None,
            _redirect: Some(crate::LogRedirect::with_filter(&log_directive_during(
                Some(current),
            ))),
        },
        None => Logs::default(),
    }
}

#[cfg(feature = "logs")]
fn open_logs(
    mode: Mode,
    wanted: Option<&Path>,
    default: PathBuf,
    alerts: Option<Alerts>,
) -> Logs {
    let current = crate::log_directive();
    let instead = if mode == Mode::Display {
        "progress is logged as lines instead of the display"
    } else {
        "logs stay on the console"
    };
    let path = match (wanted, mode) {
        (Some(path), _) => Some(path.to_path_buf()),
        (None, Mode::Display) => Some(default),
        (None, Mode::Callback | Mode::Lines) => None,
    };
    match path {
        Some(path) => {
            let directive = log_directive_during(current.as_deref());
            let redirect = match alerts {
                Some(alerts) => {
                    crate::LogRedirect::to_file_with_alerts(&path, &directive, alerts)
                }
                None => crate::LogRedirect::to_file(&path, &directive),
            };
            match redirect {
                Ok(redirect) if redirect.is_active() => {
                    Logs { path: Some(path), _redirect: Some(redirect) }
                }
                Ok(_) => {
                    warn!(
                        "the log file {} is not written because the process logs \
                         through a subscriber that is not Icechunk's: {instead}",
                        path.display()
                    );
                    Logs::default()
                }
                Err(err) => {
                    warn!(
                        "can't write the log file {}: {err}. {instead}",
                        path.display()
                    );
                    match mode {
                        Mode::Display | Mode::Lines => raised_filter(current.as_deref()),
                        Mode::Callback => Logs::default(),
                    }
                }
            }
        }
        None if raises_in_place(mode, wanted) => raised_filter(current.as_deref()),
        None => Logs::default(),
    }
}

#[cfg(not(feature = "logs"))]
fn open_logs(
    _mode: Mode,
    _wanted: Option<&Path>,
    _default: PathBuf,
    _alerts: Option<Alerts>,
) -> Logs {
    Logs::default()
}

/// A display needs its log file: without one, logs would draw over it.
fn sink_of(
    mode: Mode,
    #[cfg_attr(target_family = "wasm", expect(unused_variables))] logs: &Logs,
) -> Sink {
    match mode {
        Mode::Callback => Sink::Callback,
        #[cfg(not(target_family = "wasm"))]
        Mode::Display if logs.path.is_some() || cfg!(not(feature = "logs")) => {
            Sink::Screen(Box::new(Terminal::new()))
        }
        Mode::Display | Mode::Lines => Sink::Lines(Arc::new(|line| {
            info!(target: PROGRESS_LOG_TARGET, "{line}");
        })),
    }
}

/// A screen is redrawn often; log lines and callbacks come every `interval`.
fn every(sink: &Sink, interval: Duration) -> Duration {
    if matches!(sink, Sink::Screen(_)) { DISPLAY_TICK } else { interval }
}

fn path_text(path: Option<&Path>) -> Option<String> {
    path.map(|p| p.display().to_string())
}

/// Ticks every `every`, and hands over the values of edges as they come; an edge
/// restarts the wait. Ends when the sender drops. Not joined: a callback in flight
/// may hold it a while.
#[cfg(not(target_family = "wasm"))]
fn reporter(shared: Arc<Shared>, every: Duration) -> Option<mpsc::Sender<()>> {
    let (wake, woken) = mpsc::channel::<()>();
    std::thread::Builder::new()
        .name("icechunk-progress".to_string())
        .spawn(move || {
            loop {
                match woken.recv_timeout(every) {
                    Ok(()) => shared.deliver(false),
                    Err(mpsc::RecvTimeoutError::Timeout) => shared.tick(),
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
        })
        .ok()
        .map(|_| wake)
}

/// No threads: the caller gets the first value, and the values of the edges with
/// the last one.
#[cfg(target_family = "wasm")]
fn reporter(_shared: Arc<Shared>, _every: Duration) -> Option<mpsc::Sender<()>> {
    None
}

fn upgrade_shared(
    title: String,
    options: &UpgradeOptions,
    progress: Arc<Progress>,
    log_file: Option<String>,
    sink: Sink,
) -> Arc<Shared> {
    progress.set_planned(planned_phases(options.dry_run, options.switch, options.check));
    let (check, dry_run) = (options.check, options.dry_run);
    let lines = |render: fn(&Frame<'_>) -> Vec<String>,
                 title: String,
                 log_file: Option<String>|
     -> Lines {
        let progress = Arc::clone(&progress);
        Box::new(move || {
            render(&Frame {
                title: &title,
                log_file: log_file.as_deref(),
                planned: &progress.planned(),
                check,
                dry_run,
                view: &progress.view(),
            })
        })
    };
    let frame = lines(render, title.clone(), log_file.clone());
    let last_frame = lines(render_final, title, log_file);
    let line = {
        let progress = Arc::clone(&progress);
        Box::new(move || log_line(&progress.planned(), &progress.now()))
    };
    let stop_running = {
        let progress = Arc::clone(&progress);
        Box::new(move || progress.stop_running())
    };
    let take = options.progress.clone().map(move |callback| {
        Box::new(move || {
            let value = progress.now();
            let callback = Arc::clone(&callback);
            Box::new(move || callback(&value)) as Delivery
        }) as Box<dyn Fn() -> Delivery + Send + Sync>
    });
    Arc::new(Shared {
        frame,
        last_frame,
        line,
        take,
        pending: Mutex::default(),
        delivering: Mutex::default(),
        wake: Mutex::default(),
        stop_running,
        sink: Mutex::new(sink),
    })
}

/// `outside`: what the display's alert hook records.
fn cleanup_shared(
    title: String,
    options: &CleanupOptions,
    now: Arc<dyn Fn() -> CleanupProgress + Send + Sync>,
    outside: Arc<Mutex<Outside>>,
    log_file: Option<String>,
    sink: Sink,
) -> Arc<Shared> {
    let dry_run = options.dry_run;
    let frame: Lines = {
        let (title, log_file, now) = (title.clone(), log_file.clone(), Arc::clone(&now));
        let outside = Arc::clone(&outside);
        Box::new(move || {
            let now = now();
            let outside = locked(&outside);
            render_cleanup(&title, log_file.as_deref(), dry_run, &now, outside.alerted())
        })
    };
    let last_frame: Lines = Box::new(move || {
        render_cleanup_final(&title, log_file.as_deref(), locked(&outside).alerted())
    });
    let line = {
        let now = Arc::clone(&now);
        Box::new(move || cleanup_log_line(&now()))
    };
    let take = options.progress.clone().map(move |callback| {
        Box::new(move || {
            let value = now();
            let callback = Arc::clone(&callback);
            Box::new(move || callback(&value)) as Delivery
        }) as Box<dyn Fn() -> Delivery + Send + Sync>
    });
    Arc::new(Shared {
        frame,
        last_frame,
        line,
        take,
        pending: Mutex::default(),
        delivering: Mutex::default(),
        wake: Mutex::default(),
        stop_running: Box::new(|| {}),
        sink: Mutex::new(sink),
    })
}

/// The reporter, the display and the log file of one call. Dropping it stops the
/// reporter, clears the display and restores logging.
pub(crate) struct Reporting {
    shared: Arc<Shared>,
    /// `finish` ran, or the display was closed.
    ended: bool,
    logs: Logs,
}

impl fmt::Debug for Reporting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reporting").field("logs", &self.logs).finish_non_exhaustive()
    }
}

impl Reporting {
    pub(crate) fn start(
        title: String,
        options: &UpgradeOptions,
        progress: Arc<Progress>,
    ) -> Self {
        let mode = mode(options.progress.is_some(), stderr_is_terminal());
        let default = default_log_file("icechunk-upgrade", Local::now().naive_local());
        let alerts = (mode == Mode::Display).then(|| display_alerts(&progress));
        let logs = open_logs(mode, options.log_file.as_deref(), default, alerts);
        info!("{title}");
        let log_file = path_text(logs.path.as_deref());
        let sink = sink_of(mode, &logs);
        let every = every(&sink, options.progress_interval);
        let hooked = Arc::clone(&progress);
        let shared = upgrade_shared(title, options, progress, log_file, sink);
        let reporting = Self::assemble(shared, Some(every), logs);
        hooked.on_edge(reporting.edge_hook());
        reporting
    }

    pub(crate) fn start_cleanup(
        title: String,
        options: &CleanupOptions,
        now: Arc<dyn Fn() -> CleanupProgress + Send + Sync>,
    ) -> Self {
        let mode = mode(options.progress.is_some(), stderr_is_terminal());
        let default = default_log_file("icechunk-cleanup", Local::now().naive_local());
        let outside = Arc::default();
        let alerts = (mode == Mode::Display).then(|| cleanup_alerts(&outside));
        let logs = open_logs(mode, options.log_file.as_deref(), default, alerts);
        info!("{title}");
        let log_file = path_text(logs.path.as_deref());
        let sink = sink_of(mode, &logs);
        let every = every(&sink, options.progress_interval);
        let shared = cleanup_shared(title, options, now, outside, log_file, sink);
        Self::assemble(shared, Some(every), logs)
    }

    /// `every`: `None` starts no reporter, for tests that tick by hand.
    fn assemble(shared: Arc<Shared>, every: Option<Duration>, logs: Logs) -> Self {
        shared.tick();
        *locked(&shared.wake) =
            every.and_then(|every| reporter(Arc::clone(&shared), every));
        Self { shared, ended: false, logs }
    }

    /// For the code that knows when a phase starts or ends.
    pub(crate) fn edge_hook(&self) -> EdgeHook {
        let shared: Weak<Shared> = Arc::downgrade(&self.shared);
        Box::new(move || {
            if let Some(shared) = shared.upgrade() {
                shared.edge();
            }
        })
    }

    pub(crate) fn log_file(&self) -> Option<&Path> {
        self.logs.path.as_deref()
    }

    /// The values of the edges not yet handed over, one last value, then the
    /// summary: in the logs, and on the terminal under the phase list. A callback
    /// gets its values in order and none after this returns, so this waits for one
    /// in flight on the reporter.
    pub(crate) fn finish(mut self, summary: &Summary) {
        if !summary.ok {
            (self.shared.stop_running)();
        }
        self.shared.last_tick();
        let lines = summary_lines(summary, path_text(self.log_file()).as_deref());
        for line in &lines {
            if summary.ok {
                info!("{line}");
            } else {
                error!("{line}");
            }
        }
        self.close(Some(lines));
    }

    fn close(&mut self, summary: Option<Vec<String>>) {
        self.ended = true;
        *locked(&self.shared.wake) = None;
        let mut sink = self.shared.sink();
        if let Sink::Screen(screen) = &mut *sink {
            let mut lines = (self.shared.last_frame)();
            if let Some(summary) = summary {
                lines.push(String::new());
                lines.extend(summary);
            }
            screen.close(&lines);
        }
        *sink = Sink::Closed;
    }
}

impl Drop for Reporting {
    fn drop(&mut self) {
        if !self.ended {
            (self.shared.stop_running)();
            self.close(None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Phase, Progress};

    #[test]
    fn phases_are_numbered_and_named() {
        let phases = [Phase::Plan, Phase::Convert, Phase::Check, Phase::Switch];
        assert_eq!(phases.map(Phase::number), [1, 2, 3, 4]);
        assert_eq!(phases.map(Phase::name), ["plan", "convert", "check", "switch"]);
    }

    #[test]
    fn counters_follow_the_phases() {
        let p = Progress::new();
        p.start_phase(Phase::Plan, 10, 0);
        p.add_snapshots(4);
        p.add_refs(7);
        let now = p.now();
        assert_eq!(
            (now.phase, now.snapshots_done, now.snapshots_total),
            (Phase::Plan, 4, 10)
        );
        assert_eq!(now.total_fraction, None);
        assert_eq!(p.refs_done_overall(), 0);

        p.finish_phase(Phase::Plan, "10 snapshots to convert".to_string());
        p.set_work(10, 1_000, 2, 1_000);
        p.start_phase(Phase::Convert, 10, 1_000);
        p.add_refs(500);
        p.warn("retried manifest 7QW3 after a timeout".to_string());
        let now = p.now();
        assert_eq!((now.snapshots_done, now.refs_done, now.refs_total), (0, 500, 1_000));
        // 500 refs out of 1,000 + 1,000 refs and 10 + 2 snapshots
        assert_eq!(now.total_fraction, Some(500.0 / 122_000.0));
        assert_eq!(now.warnings, 1);
        assert_eq!(
            now.latest_warning.as_deref(),
            Some("retried manifest 7QW3 after a timeout")
        );
        assert_eq!(now.switch_attempt, 0);

        p.add_work(1, 1_000);
        let now = p.now();
        assert_eq!((now.snapshots_total, now.refs_total), (11, 2_000));

        p.start_phase(Phase::Check, 2, 1_000);
        p.add_refs(1_000);
        assert_eq!(p.refs_done_overall(), 1_500);

        p.start_phase(Phase::Switch, 0, 0);
        assert_eq!(p.now().switch_attempt, 1);
        p.switch_attempt(2, "3 new snapshots arrived, converting them first".to_string());
        assert_eq!(p.now().switch_attempt, 2);
    }
}

#[cfg(test)]
mod estimate_tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        },
        time::Duration,
    };

    use super::{Clock, PHASES, Phase, PhaseState, Progress};

    fn clock() -> (Clock, Arc<AtomicU64>) {
        let millis = Arc::new(AtomicU64::new(0));
        let read = Arc::clone(&millis);
        (Arc::new(move || Duration::from_millis(read.load(Ordering::SeqCst))), millis)
    }

    fn advance(millis: &AtomicU64, seconds: u64) {
        millis.fetch_add(seconds * 1000, Ordering::SeqCst);
    }

    #[test]
    fn no_estimate_before_a_rate_is_measured() {
        let (clock, t) = clock();
        let progress = Progress::with_clock(clock);
        progress.start_phase(Phase::Convert, 0, 1_000_000);
        advance(&t, 4);
        progress.add_refs(40_000);
        let now = progress.now();
        assert_eq!(now.phase, Phase::Convert);
        assert_eq!(now.refs_done, 40_000);
        assert_eq!(now.refs_per_second, None);
        assert_eq!(now.phase_remaining, None);
        assert_eq!(now.phase_elapsed, Duration::from_secs(4));
    }

    #[test]
    fn phase_estimate_is_the_work_left_over_the_rate() {
        let (clock, t) = clock();
        let progress = Progress::with_clock(clock);
        progress.start_phase(Phase::Convert, 0, 1_000_000);
        advance(&t, 10);
        progress.add_refs(100_000);
        let now = progress.now();
        assert_eq!(now.refs_per_second, Some(10_000.0));
        assert_eq!(now.phase_remaining, Some(Duration::from_secs(90)));
    }

    #[test]
    fn the_rate_covers_the_last_five_minutes() {
        let (clock, t) = clock();
        let progress = Progress::with_clock(clock);
        progress.start_phase(Phase::Convert, 0, 10_500_000);
        for _ in 0..60 {
            advance(&t, 10);
            progress.add_refs(10_000);
            progress.now();
        }
        for _ in 0..30 {
            advance(&t, 10);
            progress.add_refs(30_000);
            progress.now();
        }
        let now = progress.now();
        assert_eq!(now.refs_per_second, Some(3_000.0));
        // 10,500,000 - 600,000 - 900,000 refs left at 3,000 refs/s
        assert_eq!(now.phase_remaining, Some(Duration::from_secs(3_000)));
    }

    #[test]
    fn snapshots_without_refs_count_as_work() {
        let (clock, t) = clock();
        let progress = Progress::with_clock(clock);
        progress.start_phase(Phase::Convert, 100, 0);
        advance(&t, 20);
        progress.add_snapshots(10);
        let now = progress.now();
        assert_eq!(now.refs_per_second, None);
        assert_eq!(now.phase_remaining, Some(Duration::from_secs(180)));
    }

    #[test]
    fn total_is_unknown_during_the_plan_phase() {
        let (clock, t) = clock();
        let progress = Progress::with_clock(clock);
        progress.start_phase(Phase::Plan, 50, 0);
        advance(&t, 10);
        progress.add_snapshots(25);
        let now = progress.now();
        assert_eq!(now.phase_remaining, Some(Duration::from_secs(10)));
        assert_eq!(now.total_remaining, None);
        assert_eq!(now.total_fraction, None);
        assert_eq!(now.total_elapsed, Duration::from_secs(10));
    }

    #[test]
    fn total_adds_the_phases_not_started() {
        let (clock, t) = clock();
        let progress = Progress::with_clock(clock);
        progress.start_phase(Phase::Plan, 50, 0);
        advance(&t, 10);
        progress.add_snapshots(50);
        progress.set_work(0, 1_000_000, 0, 500_000);
        progress.finish_phase(Phase::Plan, "50 snapshots to convert".to_string());
        progress.start_phase(Phase::Convert, 0, 1_000_000);
        assert_eq!(progress.now().total_remaining, None);
        assert_eq!(progress.now().total_fraction, Some(0.0));
        advance(&t, 10);
        progress.add_refs(100_000);
        let now = progress.now();
        assert_eq!(now.phase_remaining, Some(Duration::from_secs(90)));
        assert_eq!(now.total_remaining, Some(Duration::from_secs(140)));
        assert_eq!(now.total_fraction, Some(100_000.0 / 1_500_000.0));
        assert_eq!(now.total_elapsed, Duration::from_secs(20));

        // The check phase starts with the convert phase's rate.
        progress.add_refs(900_000);
        advance(&t, 90);
        progress.finish_phase(Phase::Convert, "done".to_string());
        progress.start_phase(Phase::Check, 0, 500_000);
        let now = progress.now();
        assert_eq!(now.phase_remaining, None);
        assert_eq!(now.total_remaining, Some(Duration::from_secs(50)));
    }

    #[test]
    fn total_fraction_never_decreases() {
        let (clock, t) = clock();
        let progress = Progress::with_clock(clock);
        progress.set_work(0, 1_000, 0, 0);
        progress.start_phase(Phase::Convert, 0, 1_000);
        advance(&t, 10);
        progress.add_refs(800);
        assert_eq!(progress.now().total_fraction, Some(0.8));
        progress.add_work(0, 1_000);
        assert_eq!(progress.now().total_fraction, Some(0.8));
        progress.add_refs(1_000);
        assert_eq!(progress.now().total_fraction, Some(0.9));
        assert_eq!(progress.refs_done_overall(), 1_800);
    }

    #[test]
    fn view_lists_every_phase() {
        let (clock, t) = clock();
        let progress = Progress::with_clock(clock);
        progress.start_phase(Phase::Plan, 3, 0);
        advance(&t, 125);
        progress.set_work(3, 100, 2, 50);
        progress.finish_phase(Phase::Plan, "3 snapshots to convert".to_string());
        progress.start_phase(Phase::Convert, 3, 100);
        progress.warn("retried a manifest".to_string());
        progress.switch_attempt(2, "3 new snapshots arrived".to_string());
        let view = progress.view();
        assert_eq!(
            view.phases[0].state,
            PhaseState::Done {
                result: "3 snapshots to convert".to_string(),
                took: Duration::from_secs(125)
            }
        );
        assert_eq!(view.phases[1].state, PhaseState::Running);
        assert_eq!(view.phases[2].state, PhaseState::Pending);
        assert_eq!((view.phases[2].snapshots_total, view.phases[2].refs_total), (2, 50));
        assert_eq!(view.phases[3].fraction, None);
        assert!(view.running && view.work_known);
        assert_eq!(view.now.warnings, 1);
        assert_eq!(view.now.latest_warning.as_deref(), Some("retried a manifest"));
        assert_eq!(view.now.switch_attempt, 2);
        assert_eq!(view.switch_note.as_deref(), Some("3 new snapshots arrived"));
        assert_eq!(view.phases.map(|p| p.phase), PHASES);
    }
}

#[cfg(test)]
mod reporting_tests {
    use std::{
        panic::panic_any,
        path::{Path, PathBuf},
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, Ordering},
        },
        time::Duration,
    };

    use chrono::NaiveDate;

    use super::{
        DISPLAY_TICK, Logs, Mode, OWN_LOG_DIRECTIVES, Phase, PhaseState, Progress,
        Reporting, Screen, Shared, Sink, Summary, UpgradeProgress, cleanup_alerts,
        cleanup_shared, default_log_file, display_alerts, every, log_directive_during,
        missing_own_log_directives, mode, raises_in_place, raises_logs_in_place,
        stderr_is_terminal, summary_lines, upgrade_shared,
    };
    #[cfg(feature = "logs")]
    use super::{open_logs, sink_of};
    use crate::migrations::v2_to_v3::{
        CheckScope, UpgradeOptions,
        cleanup::{CleanupOptions, CleanupProgress},
        progress::phase_description,
    };

    fn planning() -> Arc<Progress> {
        let progress = Progress::with_clock(Arc::new(|| Duration::from_secs(3)));
        progress.start_phase(Phase::Plan, 3, 0);
        progress
    }

    /// Ticks only when the test calls `tick`.
    fn by_hand(shared: Arc<Shared>) -> Reporting {
        Reporting::assemble(shared, None, Logs::default())
    }

    #[derive(Default)]
    struct Shown {
        frames: Vec<Vec<String>>,
        closed: Option<Vec<String>>,
    }

    struct Captured(Arc<Mutex<Shown>>);

    impl Screen for Captured {
        fn show(&mut self, lines: &[String]) {
            self.0.lock().unwrap().frames.push(lines.to_vec());
        }

        fn close(&mut self, lines: &[String]) {
            self.0.lock().unwrap().closed = Some(lines.to_vec());
        }
    }

    #[test]
    fn where_progress_goes() {
        assert_eq!(mode(true, true), Mode::Callback);
        assert_eq!(mode(true, false), Mode::Callback);
        assert_eq!(mode(false, true), Mode::Display);
        assert_eq!(mode(false, false), Mode::Lines);
    }

    #[test]
    fn the_log_filter_of_a_call() {
        let own = "icechunk::migrations=info,icechunk::ic3::convert=info";
        assert_eq!(log_directive_during(None), format!("warn,{own}"));
        assert_eq!(log_directive_during(Some("")), format!("warn,{own}"));
        assert_eq!(log_directive_during(Some("off")), format!("warn,{own}"));
        assert_eq!(
            log_directive_during(Some("icechunk=error")),
            format!("icechunk=error,{own}")
        );
        assert_eq!(
            log_directive_during(Some("warn,icechunk::migrations=trace")),
            "warn,icechunk::migrations=trace,icechunk::ic3::convert=info"
        );
        // finer levels stay: nothing is lowered
        assert_eq!(log_directive_during(Some("icechunk=debug")), "icechunk=debug");
        assert_eq!(log_directive_during(Some("trace")), "trace");
        assert_eq!(
            log_directive_during(Some("icechunk::migrations::v2_to_v3=debug")),
            format!("icechunk::migrations::v2_to_v3=debug,{own}")
        );
    }

    #[test]
    fn the_own_directives_a_filter_lacks() {
        let own: Vec<_> = OWN_LOG_DIRECTIVES.split(',').collect();
        assert_eq!(missing_own_log_directives("warn"), own);
        assert_eq!(missing_own_log_directives("off"), own);
        assert_eq!(missing_own_log_directives(""), own);
        assert!(missing_own_log_directives("icechunk=debug").is_empty());
        assert!(missing_own_log_directives("info").is_empty());
        // a sub-target directive keeps its level; the rest of the target is raised
        assert_eq!(
            missing_own_log_directives("icechunk::migrations::v2_to_v3=debug"),
            own
        );
        // a named target is left alone, also when it is off
        assert_eq!(
            missing_own_log_directives("warn,icechunk::migrations=off"),
            vec!["icechunk::ic3::convert=info"]
        );
        assert_eq!(
            missing_own_log_directives("icechunk::migrations,icechunk::ic3=error"),
            vec!["icechunk::ic3::convert=info"]
        );
        assert!(missing_own_log_directives("warn,icechunk=info").is_empty());
        // span filters are not understood: the raise still applies
        assert_eq!(missing_own_log_directives("icechunk[upgrade]=debug"), own);
    }

    #[test]
    fn logs_are_raised_in_place_only_for_lines_without_a_file() {
        let file = Path::new("upgrade.log");
        assert!(raises_in_place(Mode::Lines, None));
        assert!(!raises_in_place(Mode::Lines, Some(file)));
        assert!(!raises_in_place(Mode::Callback, None));
        assert!(!raises_in_place(Mode::Display, None));
        assert!(!raises_in_place(Mode::Display, Some(file)));
        // tests run without a terminal: only a callback or a file changes the answer
        if !stderr_is_terminal() {
            assert!(raises_logs_in_place(false, None));
            assert!(!raises_logs_in_place(true, None));
            assert!(!raises_logs_in_place(false, Some(file)));
        }
    }

    #[test]
    fn the_default_log_file() {
        let at = NaiveDate::from_ymd_opt(2026, 12, 7)
            .and_then(|d| d.and_hms_opt(14, 12, 33))
            .unwrap();
        assert_eq!(
            default_log_file("icechunk-upgrade", at),
            PathBuf::from("./icechunk-upgrade-20261207T141233.log")
        );
    }

    #[test]
    fn the_summary() {
        let summary = Summary {
            ok: true,
            headline: "Upgraded to Icechunk 3 in 3h 31m.".to_string(),
            lines: vec![
                "Icechunk 2 files were kept. Delete them with ic.delete_icechunk_2_files(repo)"
                    .to_string(),
                "when you no longer need them.".to_string(),
            ],
        };
        assert_eq!(
            summary_lines(&summary, Some("./icechunk-upgrade-20261207T141233.log"))
                .join("\n"),
            "\
✔ Upgraded to Icechunk 3 in 3h 31m.
  Icechunk 2 files were kept. Delete them with ic.delete_icechunk_2_files(repo)
  when you no longer need them.
  Logs: ./icechunk-upgrade-20261207T141233.log"
        );
        let failed = Summary {
            ok: false,
            headline: "Upgrade stopped in phase 2/4 (Convert) after 1h 12m.".to_string(),
            lines: vec![],
        };
        assert_eq!(
            summary_lines(&failed, None),
            ["✖ Upgrade stopped in phase 2/4 (Convert) after 1h 12m."]
        );
    }

    #[test]
    fn a_callback_gets_every_tick_and_a_last_value() {
        let seen: Arc<Mutex<Vec<UpgradeProgress>>> = Arc::default();
        let mut options = UpgradeOptions::new(false);
        let sink = Arc::clone(&seen);
        options.progress = Some(Arc::new(move |p| sink.lock().unwrap().push(p.clone())));
        let reporting = by_hand(upgrade_shared(
            "t".to_string(),
            &options,
            planning(),
            None,
            Sink::Callback,
        ));
        reporting.shared.tick();
        assert_eq!(seen.lock().unwrap().len(), 2);
        assert_eq!(seen.lock().unwrap()[0].phase, Phase::Plan);
        assert_eq!(seen.lock().unwrap()[0].snapshots_total, 3);
        reporting.finish(&Summary {
            ok: true,
            headline: "done".to_string(),
            lines: vec![],
        });
        assert_eq!(seen.lock().unwrap().len(), 3);
    }

    #[test]
    fn a_callback_without_a_log_file_leaves_logging_alone() {
        let calls = Arc::new(AtomicU64::new(0));
        let mut options = UpgradeOptions::new(false);
        let count = Arc::clone(&calls);
        options.progress = Some(Arc::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        }));
        let reporting = Reporting::start("t".to_string(), &options, planning());
        assert_eq!(reporting.log_file(), None);
        reporting.finish(&Summary {
            ok: true,
            headline: "done".to_string(),
            lines: vec![],
        });
        assert!(calls.load(Ordering::SeqCst) >= 2);
    }

    #[test]
    fn a_panicking_callback_is_not_called_again() {
        let calls = Arc::new(AtomicU64::new(0));
        let mut options = UpgradeOptions::new(false);
        let count = Arc::clone(&calls);
        options.progress = Some(Arc::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            panic_any("a bug in the callback");
        }));
        let reporting = by_hand(upgrade_shared(
            "t".to_string(),
            &options,
            planning(),
            None,
            Sink::Callback,
        ));
        reporting.shared.tick();
        reporting.shared.tick();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        reporting.finish(&Summary {
            ok: true,
            headline: "done".to_string(),
            lines: vec![],
        });
    }

    #[test]
    fn a_screen_gets_frames_then_the_summary() {
        let shown: Arc<Mutex<Shown>> = Arc::default();
        let reporting = by_hand(upgrade_shared(
            "Upgrading memory to Icechunk 3".to_string(),
            &UpgradeOptions::new(false),
            planning(),
            Some("./x.log".to_string()),
            Sink::Screen(Box::new(Captured(Arc::clone(&shown)))),
        ));
        {
            let shown = shown.lock().unwrap();
            assert_eq!(shown.frames.len(), 1);
            assert_eq!(shown.frames[0][0], "Upgrading memory to Icechunk 3");
            assert_eq!(shown.frames[0][1], "Logs: ./x.log");
            assert!(shown.frames[0][4].starts_with("  ▶ 1/4 Plan"));
            assert!(shown.closed.is_none());
        }
        reporting.finish(&Summary {
            ok: false,
            headline: "Upgrade stopped in phase 1/4 (Plan) after 3s.".to_string(),
            lines: vec![
                "The repository is unchanged and works as Icechunk 2.".to_string(),
            ],
        });
        let shown = shown.lock().unwrap();
        let closed = shown.closed.clone().unwrap();
        assert_eq!(closed[0], "Upgrading memory to Icechunk 3");
        assert_eq!(
            closed[4],
            "  ✖ 1/4 Plan      stopped                                                        0s"
        );
        assert_eq!(
            &closed[closed.len() - 3..],
            [
                "",
                "✖ Upgrade stopped in phase 1/4 (Plan) after 3s.",
                "  The repository is unchanged and works as Icechunk 2.",
            ]
        );
    }

    #[test]
    fn warnings_reach_the_screen_and_stay() {
        let shown: Arc<Mutex<Shown>> = Arc::default();
        let progress = planning();
        let reporting = by_hand(upgrade_shared(
            "t".to_string(),
            &UpgradeOptions::new(false),
            Arc::clone(&progress),
            Some("./x.log".to_string()),
            Sink::Screen(Box::new(Captured(Arc::clone(&shown)))),
        ));
        progress.warn("retried a manifest".to_string());
        reporting.shared.tick();
        let latest = "  1 warning (see log). Latest: retried a manifest";
        assert_eq!(
            shown
                .lock()
                .unwrap()
                .frames
                .last()
                .and_then(|f| f.last())
                .map(String::as_str),
            Some(latest)
        );
        progress.finish_phase(Phase::Plan, "3 snapshots".to_string());
        reporting.finish(&Summary {
            ok: true,
            headline: "Done.".to_string(),
            lines: vec![],
        });
        let closed = shown.lock().unwrap().closed.clone().unwrap();
        assert_eq!(&closed[closed.len() - 3..], [latest, "", "✔ Done."]);
    }

    #[test]
    fn dropping_clears_the_screen_for_good() {
        let shown: Arc<Mutex<Shown>> = Arc::default();
        let progress = planning();
        let reporting = by_hand(upgrade_shared(
            "t".to_string(),
            &UpgradeOptions::new(false),
            Arc::clone(&progress),
            None,
            Sink::Screen(Box::new(Captured(Arc::clone(&shown)))),
        ));
        let shared = Arc::clone(&reporting.shared);
        drop(reporting);
        let frames = shown.lock().unwrap().frames.len();
        assert!(shown.lock().unwrap().closed.is_some());
        assert_eq!(
            progress.view().phases[0].state,
            PhaseState::Stopped { took: Duration::ZERO }
        );
        shared.tick();
        assert_eq!(shown.lock().unwrap().frames.len(), frames);
    }

    #[test]
    fn log_lines_without_a_terminal() {
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = Arc::clone(&lines);
        let reporting = by_hand(upgrade_shared(
            "t".to_string(),
            &UpgradeOptions::new(false),
            planning(),
            None,
            Sink::Lines(Arc::new(move |line| {
                sink.lock().unwrap().push(line.to_string());
            })),
        ));
        assert_eq!(*lines.lock().unwrap(), ["upgrade: phase 1/4 plan, 0/3 snapshots"]);
        drop(reporting);
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn a_run_shorter_than_the_interval_reports_every_phase() {
        use Phase::{Check, Convert, Plan, Switch};

        let seen: Arc<Mutex<Vec<UpgradeProgress>>> = Arc::default();
        let sink = Arc::clone(&seen);
        let mut options = UpgradeOptions::new(false);
        options.progress_interval = Duration::from_secs(3600);
        options.progress = Some(Arc::new(move |p| sink.lock().unwrap().push(p.clone())));
        let progress = Progress::new();
        let reporting =
            Reporting::start("t".to_string(), &options, Arc::clone(&progress));
        for (phase, snapshots) in [(Plan, 5), (Convert, 4), (Check, 3), (Switch, 1)] {
            progress.start_phase(phase, snapshots, 0);
            progress.add_snapshots(snapshots);
            progress.finish_phase(phase, String::new());
        }
        reporting.finish(&Summary {
            ok: true,
            headline: "done".to_string(),
            lines: vec![],
        });

        let seen = seen.lock().unwrap();
        // the first value, the start and the end of each phase, the last value
        let phases: Vec<Phase> = seen.iter().map(|p| p.phase).collect();
        assert_eq!(
            phases,
            [Plan, Plan, Plan, Convert, Convert, Check, Check, Switch, Switch, Switch]
        );
        let check: Vec<(u64, u64)> = seen
            .iter()
            .filter(|p| p.phase == Check)
            .map(|p| (p.snapshots_done, p.snapshots_total))
            .collect();
        assert_eq!(check, [(0, 3), (3, 3)]);
        assert!(seen.windows(2).all(|w| w[0].total_elapsed <= w[1].total_elapsed));
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn no_value_reaches_the_callback_after_finish() {
        let done = || Summary { ok: true, headline: "done".to_string(), lines: vec![] };
        for _ in 0..100 {
            let calls = Arc::new(AtomicU64::new(0));
            let count = Arc::clone(&calls);
            let slow = move || {
                std::thread::sleep(Duration::from_millis(2));
                count.fetch_add(1, Ordering::SeqCst);
            };

            let mut options = UpgradeOptions::new(false);
            options.progress_interval = Duration::from_millis(1);
            let call = slow.clone();
            options.progress = Some(Arc::new(move |_| call()));
            let progress = Progress::new();
            let reporting =
                Reporting::start("t".to_string(), &options, Arc::clone(&progress));
            progress.start_phase(Phase::Plan, 1, 0);
            std::thread::sleep(Duration::from_millis(3));
            reporting.finish(&done());
            let returned = calls.load(Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(10));
            assert_eq!(calls.load(Ordering::SeqCst), returned);

            calls.store(0, Ordering::SeqCst);
            let mut options = CleanupOptions::new(false);
            options.progress_interval = Duration::from_millis(1);
            let call = slow.clone();
            options.progress = Some(Arc::new(move |_| call()));
            let now = Arc::new(|| CleanupProgress {
                listing: false,
                objects_done: 0,
                objects_total: 0,
                bytes_done: 0,
                bytes_total: 0,
                elapsed: Duration::ZERO,
                remaining: None,
            });
            let reporting = Reporting::start_cleanup("t".to_string(), &options, now);
            std::thread::sleep(Duration::from_millis(3));
            reporting.finish(&done());
            let returned = calls.load(Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(10));
            assert_eq!(calls.load(Ordering::SeqCst), returned);
        }
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn the_reporter_stops_with_its_owner() {
        let calls = Arc::new(AtomicU64::new(0));
        let mut options = UpgradeOptions::new(false);
        let count = Arc::clone(&calls);
        options.progress = Some(Arc::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        }));
        let shared =
            upgrade_shared("t".to_string(), &options, planning(), None, Sink::Callback);
        let reporting =
            Reporting::assemble(shared, Some(Duration::from_millis(5)), Logs::default());
        std::thread::sleep(Duration::from_millis(200));
        assert!(calls.load(Ordering::SeqCst) >= 3);
        drop(reporting);
        std::thread::sleep(Duration::from_millis(50));
        let after = calls.load(Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(calls.load(Ordering::SeqCst), after);
    }

    #[test]
    fn cleanup_reports_the_same_way() {
        let seen: Arc<Mutex<Vec<CleanupProgress>>> = Arc::default();
        let sink = Arc::clone(&seen);
        let mut options = CleanupOptions::new(true);
        options.progress = Some(Arc::new(move |p| sink.lock().unwrap().push(p.clone())));
        let now = Arc::new(|| CleanupProgress {
            listing: true,
            objects_done: 0,
            objects_total: 7,
            bytes_done: 0,
            bytes_total: 700,
            elapsed: Duration::from_secs(1),
            remaining: None,
        });
        let reporting = by_hand(cleanup_shared(
            "t".to_string(),
            &options,
            now,
            Arc::default(),
            None,
            Sink::Callback,
        ));
        assert_eq!(seen.lock().unwrap()[0].objects_total, 7);
        assert_eq!((reporting.shared.line)(), "cleanup: listing, 7 objects found, 700 B");
        assert_eq!((reporting.shared.last_frame)(), ["t"]);
        drop(reporting);

        let started = Reporting::start_cleanup(
            "Deleting".to_string(),
            &options,
            Arc::new(|| CleanupProgress {
                listing: false,
                objects_done: 7,
                objects_total: 7,
                bytes_done: 700,
                bytes_total: 700,
                elapsed: Duration::from_secs(2),
                remaining: None,
            }),
        );
        assert_eq!(started.log_file(), None);
        started.finish(&Summary {
            ok: true,
            headline: "Deleted.".to_string(),
            lines: vec![],
        });
        assert_eq!(seen.lock().unwrap().last().map(|p| p.objects_done), Some(7));
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn debug_takes_no_lock() {
        let progress = planning();
        let state = progress.state();
        let (sent, received) = std::sync::mpsc::channel();
        let formatted = Arc::clone(&progress);
        std::thread::spawn(move || sent.send(format!("{formatted:?}")));
        let text = received.recv_timeout(Duration::from_secs(5));
        drop(state);
        assert!(text.unwrap().starts_with("Progress { running: Some(Plan)"));
    }

    #[test]
    fn only_a_screen_ticks_fast() {
        let interval = Duration::from_secs(5);
        let screen = Sink::Screen(Box::new(Captured(Arc::default())));
        assert_eq!(every(&screen, interval), DISPLAY_TICK);
        assert_eq!(every(&Sink::Lines(Arc::new(|_| {})), interval), interval);
        assert_eq!(every(&Sink::Callback, interval), interval);
        // The display without its log file falls back to log lines.
        #[cfg(feature = "logs")]
        assert_eq!(every(&sink_of(Mode::Display, &Logs::default()), interval), interval);
    }

    #[test]
    fn outside_warnings_and_errors_reach_the_view() {
        let progress = planning();
        let alerts = display_alerts(&progress);
        alerts(tracing::Level::WARN, "icechunk::storage", "retried a request");
        progress.warn("retried a manifest".to_string());
        // `Progress::warn` logs too; the hook must not count it again.
        let own = "icechunk::migrations::v2_to_v3::progress";
        alerts(tracing::Level::WARN, own, "upgrade: retried a manifest");
        let view = progress.view();
        assert_eq!((view.now.warnings, view.errors), (2, 0));
        assert_eq!(view.now.latest_warning.as_deref(), Some("retried a manifest"));
        alerts(tracing::Level::ERROR, "icechunk::storage", "a request failed");
        let view = progress.view();
        assert_eq!((view.now.warnings, view.errors), (2, 1));
        assert_eq!(view.now.latest_warning.as_deref(), Some("a request failed"));
    }

    #[test]
    fn a_check_that_is_skipped_says_so() {
        let lines = phase_description(Phase::Check, CheckScope::None, false);
        assert!(lines[0].starts_with("skipping the check"));
    }

    #[cfg(feature = "logs")]
    #[test]
    fn a_given_log_file_gets_the_upgrade_messages() {
        if std::env::var_os("NEXTEST").is_none() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.log");
        crate::initialize_tracing(Some("error"));
        let mut options = UpgradeOptions::new(false);
        options.progress = Some(Arc::new(|_| {}));
        options.log_file = Some(path.clone());
        let reporting =
            Reporting::start("Upgrading memory".to_string(), &options, planning());
        assert_eq!(reporting.log_file(), Some(path.as_path()));
        planning().warn("retried a manifest".to_string());
        reporting.finish(&Summary {
            ok: true,
            headline: "Done.".to_string(),
            lines: vec![],
        });
        assert_eq!(crate::log_directive().as_deref(), Some("error"));
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("Upgrading memory"));
        assert!(text.contains("retried a manifest"));
        assert!(text.contains("✔ Done."));
    }

    #[cfg(feature = "logs")]
    #[test]
    fn the_display_counts_what_other_code_logs() {
        if std::env::var_os("NEXTEST").is_none() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.log");
        crate::initialize_tracing(Some("warn"));
        let progress = planning();
        let logs = open_logs(
            Mode::Display,
            Some(&path),
            PathBuf::from("unused.log"),
            Some(display_alerts(&progress)),
        );
        assert_eq!(logs.path.as_deref(), Some(path.as_path()));
        tracing::warn!(target: "icechunk::storage", "retried a request");
        progress.warn("retried a manifest".to_string());
        tracing::error!(target: "icechunk::storage", "a request failed");
        let view = progress.view();
        assert_eq!((view.now.warnings, view.errors), (2, 1));
        assert_eq!(view.now.latest_warning.as_deref(), Some("a request failed"));
        drop(logs);
        tracing::warn!(target: "icechunk::storage", "after the call");
        assert_eq!(progress.view().now.warnings, 2);
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("retried a request"));
        assert!(text.contains("a request failed"));
    }

    #[cfg(feature = "logs")]
    #[test]
    fn a_display_without_its_log_file_logs_lines_at_info() {
        if std::env::var_os("NEXTEST").is_none() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        crate::initialize_tracing(Some("warn"));
        let logs = open_logs(
            Mode::Display,
            Some(&dir.path().join("missing").join("upgrade.log")),
            PathBuf::from("unused.log"),
            None,
        );
        assert_eq!(logs.path, None);
        let raised = crate::log_directive().unwrap_or_default();
        assert!(raised.contains("icechunk::migrations=info"), "{raised}");
        let interval = Duration::from_secs(5);
        assert_eq!(every(&sink_of(Mode::Display, &logs), interval), interval);
        drop(logs);
        assert_eq!(crate::log_directive().as_deref(), Some("warn"));
    }

    #[test]
    fn the_cleanup_display_shows_outside_warnings() {
        let shown: Arc<Mutex<Shown>> = Arc::default();
        let outside = Arc::default();
        let alerts = cleanup_alerts(&outside);
        let now = Arc::new(|| CleanupProgress {
            listing: false,
            objects_done: 1,
            objects_total: 7,
            bytes_done: 100,
            bytes_total: 700,
            elapsed: Duration::from_secs(1),
            remaining: None,
        });
        let reporting = by_hand(cleanup_shared(
            "Deleting".to_string(),
            &CleanupOptions::new(false),
            now,
            Arc::clone(&outside),
            Some("./x.log".to_string()),
            Sink::Screen(Box::new(Captured(Arc::clone(&shown)))),
        ));
        let own = "icechunk::migrations::v2_to_v3::progress";
        alerts(tracing::Level::ERROR, own, "the summary, not counted");
        alerts(tracing::Level::WARN, "icechunk::storage", "throttled by the store");
        alerts(tracing::Level::ERROR, "icechunk::storage", "a delete failed");
        reporting.shared.tick();
        let line = "  1 warning, 1 error (see log). Latest: a delete failed";
        assert_eq!(
            shown
                .lock()
                .unwrap()
                .frames
                .last()
                .and_then(|f| f.last())
                .map(String::as_str),
            Some(line)
        );
        reporting.finish(&Summary {
            ok: true,
            headline: "Deleted.".to_string(),
            lines: vec![],
        });
        let closed = shown.lock().unwrap().closed.clone().unwrap();
        assert_eq!(&closed[closed.len() - 3..], [line, "", "✔ Deleted."]);
    }

    #[cfg(feature = "logs")]
    #[test]
    fn the_cleanup_display_counts_what_other_code_logs() {
        if std::env::var_os("NEXTEST").is_none() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cleanup.log");
        crate::initialize_tracing(Some("warn"));
        let outside = Arc::default();
        let logs = open_logs(
            Mode::Display,
            Some(&path),
            PathBuf::from("unused.log"),
            Some(cleanup_alerts(&outside)),
        );
        assert_eq!(logs.path.as_deref(), Some(path.as_path()));
        tracing::warn!(target: "icechunk::storage", "throttled by the store");
        tracing::error!(target: "icechunk::storage", error = %"access denied");
        {
            let outside = outside.lock().unwrap();
            let alerted = outside.alerted();
            assert_eq!((alerted.warnings, alerted.errors), (1, 1));
            assert_eq!(alerted.latest, Some("error=access denied"));
        }
        drop(logs);
        tracing::warn!(target: "icechunk::storage", "after the call");
        assert_eq!(outside.lock().unwrap().alerted().warnings, 1);
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("throttled by the store"));
        assert!(text.contains("access denied"));
    }
}
