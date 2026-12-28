//! The progress display of an upgrade on a terminal, and the progress log lines.

use std::time::Duration;
#[cfg(not(target_family = "wasm"))]
use std::{fmt, io::Write as _};

#[cfg(not(target_family = "wasm"))]
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};

use super::{
    CheckScope,
    cleanup::CleanupProgress,
    progress::{
        Phase, PhaseState, ProgressView, UpgradeProgress, index, phase_description,
    },
};

pub(crate) const WIDTH: usize = 83;
const BAR_CELLS: usize = 32;
const INDENT: &str = "                  ";

/// `9,870`.
pub(crate) fn grouped(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `3.1B`, `410M`; below a million, the digits alone.
pub(crate) fn compact(n: u64) -> String {
    const UNITS: [(u64, &str); 3] =
        [(1_000_000_000_000, "T"), (1_000_000_000, "B"), (1_000_000, "M")];
    for (size, suffix) in UNITS {
        if n >= size {
            let value = n as f64 / size as f64;
            return if value < 99.95 {
                format!("{value:.1}{suffix}")
            } else {
                format!("{value:.0}{suffix}")
            };
        }
    }
    n.to_string()
}

/// `9,870` below a million, `3.1B` from there.
pub(crate) fn count(n: u64) -> String {
    if n < 1_000_000 { grouped(n) } else { compact(n) }
}

/// A rate to three significant digits: `17,300`.
pub(crate) fn rounded_rate(per_second: f64) -> String {
    if !per_second.is_finite() || per_second < 1.0 {
        return "0".to_string();
    }
    let magnitude = 10f64.powi(per_second.log10().floor() as i32 - 2).max(1.0);
    count(((per_second / magnitude).round() * magnitude) as u64)
}

/// `1.2 GB`.
pub(crate) fn bytes(n: u64) -> String {
    const UNITS: [(u64, &str); 4] = [
        (1_000_000_000_000, "TB"),
        (1_000_000_000, "GB"),
        (1_000_000, "MB"),
        (1_000, "kB"),
    ];
    for (size, suffix) in UNITS {
        if n >= size {
            return format!("{:.1} {suffix}", n as f64 / size as f64);
        }
    }
    format!("{n} B")
}

fn parts(d: Duration) -> (u64, u64, u64, u64) {
    let s = d.as_secs();
    (s / 86_400, s % 86_400 / 3_600, s % 3_600 / 60, s % 60)
}

/// `2d 03h`, `1h 12m`, `2m 05s`, `45s`.
pub(crate) fn duration(d: Duration) -> String {
    match parts(d) {
        (0, 0, 0, s) => format!("{s}s"),
        (0, 0, m, s) => format!("{m}m {s:02}s"),
        (0, h, m, _) => format!("{h}h {m:02}m"),
        (days, h, _, _) => format!("{days}d {h:02}h"),
    }
}

/// [`duration`] without the space: `1h50m`.
pub(crate) fn duration_compact(d: Duration) -> String {
    duration(d).replace(' ', "")
}

fn bar(fraction: f64) -> String {
    let filled =
        ((fraction.clamp(0.0, 1.0) * BAR_CELLS as f64).round() as usize).min(BAR_CELLS);
    format!("{}{}", "█".repeat(filled), "░".repeat(BAR_CELLS - filled))
}

fn percent(fraction: f64) -> String {
    format!("{:.0}%", fraction.clamp(0.0, 1.0) * 100.0)
}

/// `text` cut to `width` characters, with `…` in place of what was cut.
fn fit(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_string();
    }
    let mut out: String = text.chars().take(width.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// The phases a call runs, in order. A phase's number in the display and in the log
/// lines is its place in this list.
pub(crate) fn planned_phases(
    dry_run: bool,
    switch: bool,
    check: CheckScope,
) -> Vec<Phase> {
    let mut phases = vec![Phase::Plan];
    if !dry_run {
        phases.push(Phase::Convert);
        if check != CheckScope::None {
            phases.push(Phase::Check);
        }
        if switch {
            phases.push(Phase::Switch);
        }
    }
    phases
}

fn title_case(phase: Phase) -> &'static str {
    match phase {
        Phase::Plan => "Plan",
        Phase::Convert => "Convert",
        Phase::Check => "Check",
        Phase::Switch => "Switch",
    }
}

/// One frame of the upgrade display.
#[derive(Debug, Clone)]
pub(crate) struct Frame<'a> {
    pub(crate) title: &'a str,
    pub(crate) log_file: Option<&'a str>,
    pub(crate) planned: &'a [Phase],
    pub(crate) check: CheckScope,
    pub(crate) dry_run: bool,
    pub(crate) view: &'a ProgressView,
}

fn header(frame: &Frame<'_>) -> Vec<String> {
    let mut lines = vec![frame.title.to_string()];
    lines.extend(frame.log_file.map(|path| format!("Logs: {path}")));
    lines
}

fn label(frame: &Frame<'_>, glyph: char, phase: Phase) -> String {
    let position = frame.planned.iter().position(|p| *p == phase).map_or(0, |i| i + 1);
    format!("  {glyph} {position}/{} {:<10}", frame.planned.len(), title_case(phase))
}

fn counts_line(now: &UpgradeProgress) -> Option<String> {
    let mut items = Vec::new();
    if now.snapshots_total > 0 {
        items.push(format!(
            "{} / {} snapshots",
            count(now.snapshots_done),
            count(now.snapshots_total)
        ));
    }
    if now.refs_total > 0 {
        items.push(format!("{} / {} refs", count(now.refs_done), count(now.refs_total)));
        items.extend(now.refs_per_second.map(|r| format!("{} refs/s", rounded_rate(r))));
    }
    (!items.is_empty()).then(|| format!("{INDENT}{}", items.join(" · ")))
}

/// A phase that ended: its result on the left, its duration on the right.
fn ended_line(
    frame: &Frame<'_>,
    glyph: char,
    phase: Phase,
    result: &str,
    took: Duration,
) -> String {
    let took = duration(took);
    let head = label(frame, glyph, phase);
    let room = WIDTH.saturating_sub(head.chars().count() + took.chars().count() + 2);
    let result = fit(result, room);
    let pad = WIDTH.saturating_sub(
        head.chars().count() + result.chars().count() + took.chars().count(),
    );
    format!("{head}{result}{}{took}", " ".repeat(pad.max(2)))
}

fn phase_lines(frame: &Frame<'_>) -> Vec<String> {
    let view = frame.view;
    let mut done = Vec::new();
    let mut running = Vec::new();
    let mut pending = Vec::new();
    for phase in frame.planned {
        let p = &view.phases[index(*phase)];
        match &p.state {
            PhaseState::Done { result, took } => {
                done.push(ended_line(frame, '✔', *phase, result, *took));
            }
            PhaseState::Stopped { took } => {
                done.push(ended_line(frame, '✖', *phase, "stopped", *took));
            }
            PhaseState::Running => {
                let head = label(frame, '▶', *phase);
                let note = (*phase == Phase::Switch)
                    .then_some(view.switch_note.as_deref())
                    .flatten();
                match (note, p.fraction) {
                    (Some(note), _) => running.push(format!(
                        "{head}attempt {}: {note}",
                        view.now.switch_attempt
                    )),
                    (None, Some(fraction)) => {
                        running.push(format!(
                            "{head}{}  {}",
                            bar(fraction),
                            percent(fraction)
                        ));
                    }
                    (None, None) => running.push(head.trim_end().to_string()),
                }
                running.extend(counts_line(&view.now));
                let elapsed = duration(view.now.phase_elapsed);
                running.push(match view.now.phase_remaining {
                    Some(left) => format!(
                        "{INDENT}This phase: {elapsed} elapsed, about {} left",
                        duration(left)
                    ),
                    None => format!("{INDENT}This phase: {elapsed} elapsed"),
                });
            }
            PhaseState::Pending => {
                let head = label(frame, ' ', *phase);
                let what = match (*phase, view.work_known, frame.check) {
                    (Phase::Check, true, CheckScope::Tips) => format!(
                        "{} branch and tag tips, {} refs",
                        count(p.snapshots_total),
                        count(p.refs_total)
                    ),
                    (Phase::Check, true, _) => format!(
                        "{} snapshots, {} refs",
                        count(p.snapshots_total),
                        count(p.refs_total)
                    ),
                    _ => String::new(),
                };
                pending.push(format!("{head}{what}").trim_end().to_string());
            }
        }
    }
    let mut lines = Vec::new();
    for block in [done, running, pending] {
        if block.is_empty() {
            continue;
        }
        if !lines.is_empty() {
            lines.push(String::new());
        }
        lines.extend(block);
    }
    lines
}

fn now_lines(frame: &Frame<'_>) -> Vec<String> {
    if !frame.view.running {
        return Vec::new();
    }
    phase_description(frame.view.now.phase, frame.check, frame.dry_run)
        .into_iter()
        .enumerate()
        .map(
            |(i, line)| {
                if i == 0 { format!("  Now: {line}") } else { format!("       {line}") }
            },
        )
        .collect()
}

fn total_lines(frame: &Frame<'_>) -> Vec<String> {
    if frame.dry_run {
        return Vec::new();
    }
    let now = &frame.view.now;
    let elapsed = duration(now.total_elapsed);
    let label = format!("  {:<16}", "Total");
    match now.total_fraction {
        None => vec![
            format!("{label}{}  estimating…", bar(0.0)),
            format!("{INDENT}{elapsed} elapsed"),
        ],
        Some(fraction) => vec![
            format!("{label}{}  {}", bar(fraction), percent(fraction)),
            match now.total_remaining {
                Some(left) => format!(
                    "{INDENT}{elapsed} elapsed, about {} left (estimate)",
                    duration(left)
                ),
                None => format!("{INDENT}{elapsed} elapsed"),
            },
        ],
    }
}

/// `2 warnings`, `1 error`.
fn counted(n: u64, noun: &str) -> Option<String> {
    match n {
        0 => None,
        1 => Some(format!("1 {noun}")),
        n => Some(format!("{} {noun}s", grouped(n))),
    }
}

/// The warnings and errors of a call, and the latest one's message.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Alerted<'a> {
    pub(crate) warnings: u64,
    pub(crate) errors: u64,
    pub(crate) latest: Option<&'a str>,
}

/// `  2 warnings, 1 error (see log). Latest: …`, once there is one.
fn alert_lines(alerted: Alerted<'_>, log_file: Option<&str>) -> Vec<String> {
    let counts: Vec<String> =
        [counted(alerted.warnings, "warning"), counted(alerted.errors, "error")]
            .into_iter()
            .flatten()
            .collect();
    let Some(latest) = alerted.latest.filter(|_| !counts.is_empty()) else {
        return Vec::new();
    };
    let log = if log_file.is_some() { " (see log)" } else { "" };
    let first_line = latest.lines().next().unwrap_or_default();
    vec![fit(&format!("  {}{log}. Latest: {first_line}", counts.join(", ")), WIDTH)]
}

fn warning_lines(frame: &Frame<'_>) -> Vec<String> {
    let now = &frame.view.now;
    let alerted = Alerted {
        warnings: now.warnings,
        errors: frame.view.errors,
        latest: now.latest_warning.as_deref(),
    };
    alert_lines(alerted, frame.log_file)
}

fn join_sections(sections: Vec<Vec<String>>) -> Vec<String> {
    let mut lines = Vec::new();
    for section in sections.into_iter().filter(|s| !s.is_empty()) {
        if !lines.is_empty() {
            lines.extend([String::new(), String::new()]);
        }
        lines.extend(section);
    }
    lines
}

/// The lines of the display while the upgrade runs.
pub(crate) fn render(frame: &Frame<'_>) -> Vec<String> {
    join_sections(vec![
        header(frame),
        phase_lines(frame),
        now_lines(frame),
        total_lines(frame),
        warning_lines(frame),
    ])
}

/// What stays on the screen when the call ends: the header, the phase list and the
/// warnings, if any: while the display shows, they go only to the log file.
pub(crate) fn render_final(frame: &Frame<'_>) -> Vec<String> {
    join_sections(vec![header(frame), phase_lines(frame), warning_lines(frame)])
}

/// `upgrade: phase 2/4 convert, 3412/9870 snapshots, 1.2B/3.1B refs, phase left ~1h50m, total left ~2h20m`
pub(crate) fn log_line(planned: &[Phase], now: &UpgradeProgress) -> String {
    let position = planned.iter().position(|p| *p == now.phase).map_or(0, |i| i + 1);
    let mut line =
        format!("upgrade: phase {position}/{} {}", planned.len(), now.phase.name());
    if now.snapshots_total > 0 {
        line.push_str(&format!(
            ", {}/{} snapshots",
            now.snapshots_done, now.snapshots_total
        ));
    }
    if now.refs_total > 0 {
        line.push_str(&format!(
            ", {}/{} refs",
            compact(now.refs_done),
            compact(now.refs_total)
        ));
    }
    if let Some(left) = now.phase_remaining {
        line.push_str(&format!(", phase left ~{}", duration_compact(left)));
    }
    if let Some(left) = now.total_remaining {
        line.push_str(&format!(", total left ~{}", duration_compact(left)));
    }
    line
}

/// The lines of the cleanup display.
fn cleanup_header(title: &str, log_file: Option<&str>) -> Vec<String> {
    let mut head = vec![title.to_string()];
    head.extend(log_file.map(|path| format!("Logs: {path}")));
    head
}

/// What stays on the screen when a cleanup ends, above its summary.
pub(crate) fn render_cleanup_final(
    title: &str,
    log_file: Option<&str>,
    alerted: Alerted<'_>,
) -> Vec<String> {
    join_sections(vec![cleanup_header(title, log_file), alert_lines(alerted, log_file)])
}

pub(crate) fn render_cleanup(
    title: &str,
    log_file: Option<&str>,
    dry_run: bool,
    now: &CleanupProgress,
    alerted: Alerted<'_>,
) -> Vec<String> {
    let head = cleanup_header(title, log_file);
    let elapsed = duration(now.elapsed);
    let body = if now.listing {
        vec![
            format!(
                "  {:<16}{} objects found, {}",
                "Listing",
                count(now.objects_total),
                bytes(now.bytes_total)
            ),
            format!("{INDENT}{elapsed} elapsed"),
        ]
    } else {
        let fraction = if now.objects_total == 0 {
            1.0
        } else {
            now.objects_done as f64 / now.objects_total as f64
        };
        vec![
            format!("  {:<16}{}  {}", "Deleting", bar(fraction), percent(fraction)),
            format!(
                "{INDENT}{} / {} objects · {} / {}",
                count(now.objects_done),
                count(now.objects_total),
                bytes(now.bytes_done),
                bytes(now.bytes_total)
            ),
            match now.remaining {
                Some(left) => {
                    format!("{INDENT}{elapsed} elapsed, about {} left", duration(left))
                }
                None => format!("{INDENT}{elapsed} elapsed"),
            },
        ]
    };
    let what = if dry_run {
        vec![
            "  Now: listing the Icechunk 2 files this would delete.".to_string(),
            "       This is a dry run: nothing is deleted. Safe to interrupt."
                .to_string(),
        ]
    } else {
        vec![
            "  Now: deleting the Icechunk 2 files. Chunks are kept.".to_string(),
            "       Icechunk 2.x sessions still open stop working.".to_string(),
            "       Safe to interrupt: running it again deletes the rest.".to_string(),
        ]
    };
    join_sections(vec![head, body, what, alert_lines(alerted, log_file)])
}

/// `cleanup: deleted 3412/9870 objects, 1.2 GB/3.1 GB, left ~20m05s`
pub(crate) fn cleanup_log_line(now: &CleanupProgress) -> String {
    if now.listing {
        return format!(
            "cleanup: listing, {} objects found, {}",
            now.objects_total,
            bytes(now.bytes_total)
        );
    }
    let mut line = format!(
        "cleanup: deleted {}/{} objects, {}/{}",
        now.objects_done,
        now.objects_total,
        bytes(now.bytes_done),
        bytes(now.bytes_total)
    );
    if let Some(left) = now.remaining {
        line.push_str(&format!(", left ~{}", duration_compact(left)));
    }
    line
}

/// Where a display is drawn.
pub(crate) trait Screen: Send {
    /// Replaces what is shown with `lines`.
    fn show(&mut self, lines: &[String]);
    /// Clears what is shown and prints `lines`, which stay.
    fn close(&mut self, lines: &[String]);
}

/// The display on standard error. Lines longer than the terminal wrap.
#[cfg(not(target_family = "wasm"))]
pub(crate) struct Terminal {
    bar: ProgressBar,
}

#[cfg(not(target_family = "wasm"))]
impl fmt::Debug for Terminal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Terminal").finish_non_exhaustive()
    }
}

#[cfg(not(target_family = "wasm"))]
impl Terminal {
    pub(crate) fn new() -> Self {
        Self::with_draw_target(ProgressDrawTarget::stderr_with_hz(4))
    }

    pub(crate) fn with_draw_target(target: ProgressDrawTarget) -> Self {
        let bar = ProgressBar::with_draw_target(None, target);
        // "{msg}" is a valid template: the fallback is never used.
        bar.set_style(
            ProgressStyle::with_template("{msg}")
                .unwrap_or_else(|_| ProgressStyle::default_spinner()),
        );
        Self { bar }
    }
}

#[cfg(not(target_family = "wasm"))]
impl Screen for Terminal {
    fn show(&mut self, lines: &[String]) {
        self.bar.set_message(lines.join("\n"));
    }

    fn close(&mut self, lines: &[String]) {
        self.bar.finish_and_clear();
        let text = lines.join("\n");
        // A hidden bar (standard error is not a terminal) prints nothing.
        if self.bar.is_hidden() {
            // Nothing to do if standard error is gone.
            let _ = writeln!(std::io::stderr().lock(), "{text}");
        } else {
            self.bar.println(text);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::migrations::v2_to_v3::progress::{PHASES, PhaseView};

    #[test]
    fn numbers() {
        assert_eq!(grouped(0), "0");
        assert_eq!(grouped(999), "999");
        assert_eq!(grouped(9_870), "9,870");
        assert_eq!(grouped(1_234_567), "1,234,567");
        assert_eq!(count(999_999), "999,999");
        assert_eq!(count(1_180_000_000), "1.2B");
        assert_eq!(count(3_100_000_000), "3.1B");
        assert_eq!(count(410_000_000), "410M");
        assert_eq!(count(12_500_000), "12.5M");
        assert_eq!(compact(5_321), "5321");
        assert_eq!(compact(2_000_000_000_000), "2.0T");
        assert_eq!(rounded_rate(17_312.4), "17,300");
        assert_eq!(rounded_rate(999.6), "1,000");
        assert_eq!(rounded_rate(42.4), "42");
        assert_eq!(rounded_rate(0.2), "0");
        assert_eq!(rounded_rate(2_345_678.0), "2.4M");
        assert_eq!(bytes(999), "999 B");
        assert_eq!(bytes(1_200_000_000), "1.2 GB");
        assert_eq!(bytes(3_100_000), "3.1 MB");
    }

    #[test]
    fn durations() {
        let s = Duration::from_secs;
        assert_eq!(duration(s(0)), "0s");
        assert_eq!(duration(s(45)), "45s");
        assert_eq!(duration(s(125)), "2m 05s");
        assert_eq!(duration(s(100)), "1m 40s");
        assert_eq!(duration(s(72 * 60 + 30)), "1h 12m");
        assert_eq!(duration(s(3 * 3600 + 5 * 60)), "3h 05m");
        assert_eq!(duration(s(51 * 3600)), "2d 03h");
        assert_eq!(duration_compact(s(110 * 60)), "1h50m");
        assert_eq!(duration_compact(s(125)), "2m05s");
    }

    const TITLE: &str = "Upgrading s3://my-bucket/era5 to Icechunk 3";
    const LOG: &str = "./icechunk-upgrade-20261207T141233.log";
    const ALL: [Phase; 4] = PHASES;

    fn phase(
        phase: Phase,
        state: PhaseState,
        totals: (u64, u64),
        fraction: Option<f64>,
    ) -> PhaseView {
        PhaseView {
            phase,
            state,
            snapshots_total: totals.0,
            refs_total: totals.1,
            fraction,
        }
    }

    fn secs(h: u64, m: u64, s: u64) -> Duration {
        Duration::from_secs(h * 3600 + m * 60 + s)
    }

    /// The state of the mock-up the user approved.
    fn converting() -> ProgressView {
        ProgressView {
            now: UpgradeProgress {
                phase: Phase::Convert,
                snapshots_done: 3_412,
                snapshots_total: 9_870,
                refs_done: 1_180_000_000,
                refs_total: 3_100_000_000,
                refs_per_second: Some(17_312.0),
                phase_elapsed: secs(1, 12, 20),
                phase_remaining: Some(secs(1, 50, 10)),
                total_elapsed: secs(1, 14, 25),
                total_remaining: Some(secs(2, 20, 0)),
                total_fraction: Some(0.336),
                switch_attempt: 0,
                warnings: 0,
                latest_warning: None,
            },
            running: true,
            phases: [
                phase(
                    Phase::Plan,
                    PhaseState::Done {
                        result: "9,870 snapshots to convert, 3.1B chunk refs to read"
                            .to_string(),
                        took: secs(0, 2, 5),
                    },
                    (9_870, 0),
                    Some(1.0),
                ),
                phase(
                    Phase::Convert,
                    PhaseState::Running,
                    (9_870, 3_100_000_000),
                    Some(0.38),
                ),
                phase(Phase::Check, PhaseState::Pending, (31, 410_000_000), Some(0.0)),
                phase(Phase::Switch, PhaseState::Pending, (0, 0), None),
            ],
            work_known: true,
            switch_note: None,
            errors: 0,
        }
    }

    fn frame<'a>(view: &'a ProgressView, planned: &'a [Phase]) -> Frame<'a> {
        Frame {
            title: TITLE,
            log_file: Some(LOG),
            planned,
            check: CheckScope::Tips,
            dry_run: false,
            view,
        }
    }

    #[test]
    fn the_approved_display() {
        let mut view = converting();
        view.now.warnings = 1;
        view.now.latest_warning =
            Some("retried manifest 7QW3… after a timeout".to_string());
        let expected = "\
Upgrading s3://my-bucket/era5 to Icechunk 3
Logs: ./icechunk-upgrade-20261207T141233.log


  ✔ 1/4 Plan      9,870 snapshots to convert, 3.1B chunk refs to read        2m 05s

  ▶ 2/4 Convert   ████████████░░░░░░░░░░░░░░░░░░░░  38%
                  3,412 / 9,870 snapshots · 1.2B / 3.1B refs · 17,300 refs/s
                  This phase: 1h 12m elapsed, about 1h 50m left

    3/4 Check     31 branch and tag tips, 410M refs
    4/4 Switch


  Now: writing the Icechunk 3 form of each snapshot next to the existing files.
       The repository keeps working as Icechunk 2 for readers and writers.
       Safe to interrupt: running the upgrade again continues from here.


  Total           ███████████░░░░░░░░░░░░░░░░░░░░░  34%
                  1h 14m elapsed, about 2h 20m left (estimate)


  1 warning (see log). Latest: retried manifest 7QW3… after a timeout";
        assert_eq!(render(&frame(&view, &ALL)).join("\n"), expected);
    }

    #[test]
    fn a_run_without_warnings_ends_at_the_total() {
        let view = converting();
        let lines = render(&frame(&view, &ALL));
        assert_eq!(
            lines.last().map(String::as_str),
            Some("                  1h 14m elapsed, about 2h 20m left (estimate)")
        );
    }

    #[test]
    fn the_plan_phase_shows_no_total_yet() {
        let mut view = converting();
        view.now = UpgradeProgress {
            phase: Phase::Plan,
            snapshots_done: 412,
            snapshots_total: 9_870,
            refs_done: 0,
            refs_total: 0,
            refs_per_second: None,
            phase_elapsed: secs(0, 1, 40),
            phase_remaining: None,
            total_elapsed: secs(0, 1, 40),
            total_remaining: None,
            total_fraction: None,
            switch_attempt: 0,
            warnings: 0,
            latest_warning: None,
        };
        view.work_known = false;
        view.phases[0] =
            phase(Phase::Plan, PhaseState::Running, (9_870, 0), Some(0.0417));
        view.phases[1] = phase(Phase::Convert, PhaseState::Pending, (0, 0), None);
        view.phases[2] = phase(Phase::Check, PhaseState::Pending, (0, 0), None);
        let expected = "\
Upgrading s3://my-bucket/era5 to Icechunk 3
Logs: ./icechunk-upgrade-20261207T141233.log


  ▶ 1/4 Plan      █░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░  4%
                  412 / 9,870 snapshots
                  This phase: 1m 40s elapsed

    2/4 Convert
    3/4 Check
    4/4 Switch


  Now: reading the snapshot list to measure the work.
       Garbage collection and expiration are turned off for the upgrade.
       Nothing else is written. Safe to interrupt.


  Total           ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░  estimating…
                  1m 40s elapsed";
        assert_eq!(render(&frame(&view, &ALL)).join("\n"), expected);
    }

    #[test]
    fn the_switch_shows_its_attempt() {
        let mut view = converting();
        view.now.phase = Phase::Switch;
        view.now.snapshots_done = 0;
        view.now.snapshots_total = 3;
        view.now.refs_done = 0;
        view.now.refs_total = 0;
        view.now.refs_per_second = None;
        view.now.phase_elapsed = secs(0, 0, 12);
        view.now.phase_remaining = None;
        view.now.switch_attempt = 2;
        view.switch_note =
            Some("3 new snapshots arrived, converting them first".to_string());
        view.phases[1].state = PhaseState::Done {
            result: "9,870 snapshots".to_string(),
            took: secs(3, 5, 0),
        };
        view.phases[2].state = PhaseState::Done {
            result: "31 tips, no differences".to_string(),
            took: secs(0, 24, 0),
        };
        view.phases[3].state = PhaseState::Running;
        let lines = render(&frame(&view, &ALL));
        assert_eq!(
            &lines[4..12],
            [
                "  ✔ 1/4 Plan      9,870 snapshots to convert, 3.1B chunk refs to read        2m 05s",
                "  ✔ 2/4 Convert   9,870 snapshots                                            3h 05m",
                "  ✔ 3/4 Check     31 tips, no differences                                   24m 00s",
                "",
                "  ▶ 4/4 Switch    attempt 2: 3 new snapshots arrived, converting them first",
                "                  0 / 3 snapshots",
                "                  This phase: 12s elapsed",
                "",
            ]
        );
        assert_eq!(lines[13], "  Now: making the repository Icechunk 3.");
    }

    #[test]
    fn a_convert_only_run_has_three_phases() {
        let view = converting();
        let planned = planned_phases(false, false, CheckScope::Tips);
        assert_eq!(planned, [Phase::Plan, Phase::Convert, Phase::Check]);
        let lines = render(&frame(&view, &planned));
        assert!(lines[4].starts_with("  ✔ 1/3 Plan "));
        assert!(lines[6].starts_with("  ▶ 2/3 Convert "));
        assert_eq!(lines[10], "    3/3 Check     31 branch and tag tips, 410M refs");
        assert_eq!(planned_phases(true, true, CheckScope::Tips), [Phase::Plan]);
        assert_eq!(
            planned_phases(false, true, CheckScope::None),
            [Phase::Plan, Phase::Convert, Phase::Switch]
        );
    }

    #[test]
    fn a_dry_run_has_no_total() {
        let mut view = converting();
        view.now.phase = Phase::Plan;
        view.now.total_fraction = None;
        view.phases[0].state = PhaseState::Running;
        let planned = planned_phases(true, true, CheckScope::Tips);
        let mut f = frame(&view, &planned);
        f.dry_run = true;
        let lines = render(&f);
        assert_eq!(
            &lines[lines.len() - 2..],
            [
                "  Now: reading the snapshot list to measure the work.",
                "       This is a dry run: nothing is written. Safe to interrupt.",
            ]
        );
    }

    #[test]
    fn long_text_is_cut_to_the_width() {
        let mut view = converting();
        view.now.warnings = 1_200;
        view.now.latest_warning = Some(format!("{}\nsecond line", "x".repeat(200)));
        let lines = render(&frame(&view, &ALL));
        let last = lines.last().cloned().unwrap_or_default();
        assert!(last.starts_with("  1,200 warnings (see log). Latest: xxx"));
        view.errors = 1;
        let lines = render(&frame(&view, &ALL));
        let last = lines.last().cloned().unwrap_or_default();
        assert!(last.starts_with("  1,200 warnings, 1 error (see log). Latest: xxx"));
        assert!(last.ends_with('…'));
        assert_eq!(last.chars().count(), WIDTH);
    }

    #[test]
    fn the_final_frame_is_the_header_and_the_phases() {
        let view = converting();
        let lines = render_final(&frame(&view, &ALL));
        assert_eq!(lines.len(), 12);
        assert_eq!(lines[11], "    4/4 Switch");
    }

    #[test]
    fn the_final_frame_after_a_failure() {
        let mut view = converting();
        view.running = false;
        view.phases[1].state = PhaseState::Stopped { took: secs(1, 12, 20) };
        view.now.warnings = 2;
        view.now.latest_warning = Some("retried manifest 7QW3".to_string());
        let lines = render_final(&frame(&view, &ALL));
        assert_eq!(
            &lines[4..],
            [
                "  ✔ 1/4 Plan      9,870 snapshots to convert, 3.1B chunk refs to read        2m 05s",
                "  ✖ 2/4 Convert   stopped                                                    1h 12m",
                "",
                "    3/4 Check     31 branch and tag tips, 410M refs",
                "    4/4 Switch",
                "",
                "",
                "  2 warnings (see log). Latest: retried manifest 7QW3",
            ]
        );
    }

    #[test]
    fn log_lines() {
        let view = converting();
        assert_eq!(
            log_line(&ALL, &view.now),
            "upgrade: phase 2/4 convert, 3412/9870 snapshots, 1.2B/3.1B refs, phase left ~1h50m, total left ~2h20m"
        );
        let mut plan = view.now.clone();
        plan.phase = Phase::Plan;
        plan.snapshots_done = 412;
        plan.refs_total = 0;
        plan.phase_remaining = None;
        plan.total_remaining = None;
        assert_eq!(log_line(&ALL, &plan), "upgrade: phase 1/4 plan, 412/9870 snapshots");
    }

    #[test]
    fn cleanup_frames() {
        let title = "Deleting the Icechunk 2 files of s3://my-bucket/era5";
        let log = "./icechunk-cleanup-20261207T141233.log";
        let listing = CleanupProgress {
            listing: true,
            objects_done: 0,
            objects_total: 12_345,
            bytes_done: 0,
            bytes_total: 3_100_000_000,
            elapsed: secs(0, 0, 40),
            remaining: None,
        };
        let expected = "\
Deleting the Icechunk 2 files of s3://my-bucket/era5
Logs: ./icechunk-cleanup-20261207T141233.log


  Listing         12,345 objects found, 3.1 GB
                  40s elapsed


  Now: deleting the Icechunk 2 files. Chunks are kept.
       Icechunk 2.x sessions still open stop working.
       Safe to interrupt: running it again deletes the rest.";
        assert_eq!(
            render_cleanup(title, Some(log), false, &listing, Alerted::default())
                .join("\n"),
            expected
        );
        assert_eq!(
            cleanup_log_line(&listing),
            "cleanup: listing, 12345 objects found, 3.1 GB"
        );

        let deleting = CleanupProgress {
            listing: false,
            objects_done: 4_691,
            objects_total: 12_345,
            bytes_done: 1_200_000_000,
            bytes_total: 3_100_000_000,
            elapsed: secs(0, 12, 5),
            remaining: Some(secs(0, 20, 5)),
        };
        let lines = render_cleanup(title, Some(log), true, &deleting, Alerted::default());
        assert_eq!(
            &lines[4..7],
            [
                "  Deleting        ████████████░░░░░░░░░░░░░░░░░░░░  38%",
                "                  4,691 / 12,345 objects · 1.2 GB / 3.1 GB",
                "                  12m 05s elapsed, about 20m 05s left",
            ]
        );
        assert_eq!(lines[9], "  Now: listing the Icechunk 2 files this would delete.");
        let alerted =
            Alerted { warnings: 3, errors: 1, latest: Some("throttled by the store") };
        let lines = render_cleanup(title, Some(log), true, &deleting, alerted);
        assert_eq!(
            &lines[lines.len() - 3..],
            ["", "", "  3 warnings, 1 error (see log). Latest: throttled by the store"]
        );
        assert_eq!(
            render_cleanup_final(title, None, alerted),
            [title, "", "", "  3 warnings, 1 error. Latest: throttled by the store"]
        );
        assert_eq!(
            cleanup_log_line(&deleting),
            "cleanup: deleted 4691/12345 objects, 1.2 GB/3.1 GB, left ~20m05s"
        );
    }

    #[cfg(not(target_family = "wasm"))]
    mod terminal {
        use std::{
            io,
            sync::{Arc, Mutex, MutexGuard},
        };

        use indicatif::{ProgressDrawTarget, TermLike};

        use super::super::{Screen, Terminal};

        const COLUMNS: u16 = 20;

        /// What a terminal `COLUMNS` wide shows. A full row leaves the cursor past
        /// its end; the next character wraps.
        #[derive(Debug, Default)]
        struct Grid {
            rows: Vec<Vec<char>>,
            row: usize,
            col: usize,
        }

        impl Grid {
            fn put(&mut self, c: char) {
                let columns = usize::from(COLUMNS);
                match c {
                    '\r' => self.col = 0,
                    '\n' => {
                        self.row += 1;
                        self.col = 0;
                    }
                    c => {
                        if self.col == columns {
                            self.row += 1;
                            self.col = 0;
                        }
                        if self.rows.len() <= self.row {
                            self.rows.resize(self.row + 1, Vec::new());
                        }
                        let line = &mut self.rows[self.row];
                        if line.len() <= self.col {
                            line.resize(self.col + 1, ' ');
                        }
                        line[self.col] = c;
                        self.col += 1;
                    }
                }
            }

            fn moved(&mut self, row: usize) {
                self.row = row;
                self.col = self.col.min(usize::from(COLUMNS) - 1);
            }
        }

        #[derive(Debug, Clone, Default)]
        struct Recorder(Arc<Mutex<Grid>>);

        impl Recorder {
            fn grid(&self) -> MutexGuard<'_, Grid> {
                self.0.lock().unwrap()
            }

            /// The rows shown, without trailing blanks and trailing empty rows.
            fn text(&self) -> Vec<String> {
                let mut rows: Vec<String> = self
                    .grid()
                    .rows
                    .iter()
                    .map(|row| row.iter().collect::<String>().trim_end().to_string())
                    .collect();
                while rows.last().is_some_and(String::is_empty) {
                    rows.pop();
                }
                rows
            }
        }

        impl TermLike for Recorder {
            fn width(&self) -> u16 {
                COLUMNS
            }

            fn height(&self) -> u16 {
                100
            }

            fn move_cursor_up(&self, n: usize) -> io::Result<()> {
                let mut grid = self.grid();
                let row = grid.row.saturating_sub(n);
                grid.moved(row);
                Ok(())
            }

            fn move_cursor_down(&self, n: usize) -> io::Result<()> {
                let mut grid = self.grid();
                let row = grid.row + n;
                grid.moved(row);
                Ok(())
            }

            fn move_cursor_right(&self, n: usize) -> io::Result<()> {
                let mut grid = self.grid();
                grid.col = (grid.col + n).min(usize::from(COLUMNS) - 1);
                Ok(())
            }

            fn move_cursor_left(&self, n: usize) -> io::Result<()> {
                let mut grid = self.grid();
                grid.col = grid.col.saturating_sub(n);
                Ok(())
            }

            fn write_line(&self, s: &str) -> io::Result<()> {
                let mut grid = self.grid();
                s.chars().chain(['\n']).for_each(|c| grid.put(c));
                Ok(())
            }

            fn write_str(&self, s: &str) -> io::Result<()> {
                let mut grid = self.grid();
                s.chars().for_each(|c| grid.put(c));
                Ok(())
            }

            fn clear_line(&self) -> io::Result<()> {
                let mut grid = self.grid();
                let row = grid.row;
                if let Some(line) = grid.rows.get_mut(row) {
                    line.clear();
                }
                grid.col = 0;
                Ok(())
            }

            fn flush(&self) -> io::Result<()> {
                Ok(())
            }
        }

        fn lines(text: &[&str]) -> Vec<String> {
            text.iter().map(|line| (*line).to_string()).collect()
        }

        #[test]
        fn the_terminal_replaces_frames_and_keeps_the_last_text() {
            let term = Recorder::default();
            let mut screen: Box<dyn Screen> = Box::new(Terminal::with_draw_target(
                ProgressDrawTarget::term_like(Box::new(term.clone())),
            ));

            screen.show(&lines(&["first frame", "", "a line longer than twenty", "end"]));
            assert_eq!(
                term.text(),
                ["first frame", "", "a line longer than t", "wenty", "end"]
            );

            screen.show(&lines(&["second", "frame"]));
            assert_eq!(term.text(), ["second", "frame"]);

            screen.close(&lines(&["done", "", "all phases"]));
            assert_eq!(term.text(), ["done", "", "all phases"]);
        }
    }
}
