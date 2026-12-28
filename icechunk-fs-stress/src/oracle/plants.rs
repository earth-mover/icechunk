//! The sweep under load: the GC worker's plants (see [`crate::plants`]) against
//! the GCs it acknowledged.

use std::{collections::HashMap, fs, io, path::Path, time::Duration};

use icechunk_fs::{FilesystemStorage, fault_injection::nudge};
use uuid::Uuid;

use crate::{
    log::{Op, OpResult, Record},
    oracle::{History, Verdict, Violation, gc_cutoff::died_by_ms},
    plants::Plants,
    supervisor::{GC_SLOT, WIND_DOWN_SLACK},
};

/// Checks the plants against the storage root `storage`, before `verify` sweeps it:
/// - an aged staging file is gone once a GC acknowledged after it was planted
///   ([`Violation::UnsweptStaging`]);
/// - every young staging file is still there, unless a GC on its host, acknowledged
///   or not, ended at least the sweep's floor
///   ([`FilesystemStorage::SWEEP_MIN_AGE`]), less [`SWEEP_SLACK`], after it was
///   planted: GC sweeps minutes after it starts, and the plants carry the file
///   server's times. A GC killed before its outcome ended by the next GC
///   incarnation's start, or the host's wind-down (its stop, `pause` and the
///   slack); with neither it excuses them ([`Violation::DeletedYoungStaging`]);
/// - no listing showed a staging file ([`Violation::ListedStaging`]).
///
/// Counts the checked plants and the leftovers the GCs swept. The canaries are
/// checked after `verify`'s sweep, see [`run_canaries`].
pub fn check_plants(
    storage: &Path,
    history: &History,
    pause: Duration,
    verdict: &mut Verdict,
) {
    let mut unswept = Vec::new();
    let mut deleted_young = Vec::new();
    let mut listed = Vec::new();
    let floor_ms =
        millis(FilesystemStorage::SWEEP_MIN_AGE).saturating_sub(millis(SWEEP_SLACK));
    for (tag, t_ms, plants) in planted(history) {
        listed.extend(plants.listed.iter().cloned());
        let gcs = gc_spans(history, tag, pause);
        // A GC still running that late may sweep the young plants: they aged past
        // its floor.
        let swept_at = t_ms.saturating_add(floor_ms);
        let young_judged = gcs.iter().all(|gc| gc.end.is_some_and(|end| end < swept_at));
        if young_judged {
            verdict.stats.young_plants_checked += plants.young.len() as u64;
        }
        for key in plants.young.iter().filter(|_| young_judged) {
            match exists(storage, key) {
                Ok(true) => {}
                Ok(false) => deleted_young.push(key.clone()),
                Err(err) => harness(verdict, key, &err),
            }
        }
        if !gcs.iter().any(|gc| gc.acked && gc.start >= t_ms) {
            continue;
        }
        verdict.stats.aged_plants_checked += plants.aged.len() as u64;
        for key in &plants.aged {
            match exists(storage, key) {
                Ok(false) => {}
                Ok(true) => unswept.push(key.clone()),
                Err(err) => harness(verdict, key, &err),
            }
        }
    }
    verdict.stats.leftovers_swept = gc_records(history)
        .map(|(_, record)| match record {
            Record::Swept { leftovers, .. } => *leftovers,
            _ => 0,
        })
        .sum();
    if !unswept.is_empty() {
        verdict.violations.push(Violation::UnsweptStaging { names: unswept });
    }
    if !deleted_young.is_empty() {
        verdict.violations.push(Violation::DeletedYoungStaging { names: deleted_young });
    }
    if !listed.is_empty() {
        verdict.violations.push(Violation::ListedStaging { names: listed });
    }
}

/// The canaries the GC worker planted during the run, which no sweep may delete.
pub fn run_canaries(history: &History) -> Vec<String> {
    planted(history).flat_map(|(_, _, plants)| plants.canaries.iter().cloned()).collect()
}

fn harness(verdict: &mut Verdict, key: &str, err: &io::Error) {
    verdict
        .violations
        .push(Violation::Harness { detail: format!("checking the plant {key}: {err}") });
}

/// The records of the GC worker's logs, with each log's host tag.
fn gc_records(history: &History) -> impl Iterator<Item = (&str, &Record)> {
    history
        .worker_records()
        .filter(|(name, _)| name.slot == GC_SLOT)
        .map(|(name, record)| (name.tag.as_str(), record))
}

/// Every round of plants, with its host tag and when it was logged.
fn planted(history: &History) -> impl Iterator<Item = (&str, i64, &Plants)> {
    gc_records(history).filter_map(|(tag, record)| match record {
        Record::Planted { t_ms, plants } => Some((tag, *t_ms, plants)),
        _ => None,
    })
}

/// How much earlier than the sweep's floor a GC may sweep a young plant: the file
/// server's clock against the host's.
pub const SWEEP_SLACK: Duration = Duration::from_secs(3600);

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// A GC of the GC worker, by its host's clock.
struct GcSpan {
    start: i64,
    /// When its outcome was logged or, killed before that, when it ended at the
    /// latest; `None` if nothing bounds it.
    end: Option<i64>,
    acked: bool,
}

/// Every GC on host `tag`. The supervisor reaps a GC incarnation before it starts
/// the next, so a GC without an outcome ended by the time its process died
/// ([`died_by_ms`]), or else by the host's wind-down deadline: its stop, `pause`
/// and [`WIND_DOWN_SLACK`]. That deadline can be early by the supervisor's tick
/// and its kill's latency, far less than [`SWEEP_SLACK`].
fn gc_spans(history: &History, tag: &str, pause: Duration) -> Vec<GcSpan> {
    let incarnations =
        history.logs.iter().filter(|(name, _)| name.tag == tag && name.slot == GC_SLOT);
    let wind_down =
        history.done.iter().find(|done| done.tag == tag).map(|done| {
            done.stopped_at_ms.saturating_add(millis(pause + WIND_DOWN_SLACK))
        });
    let mut spans = Vec::new();
    for (name, records) in incarnations {
        let reaped_by = died_by_ms(history, name).or(wind_down);
        let mut gcs: HashMap<Uuid, GcSpan> = HashMap::new();
        for record in records.iter() {
            match record {
                Record::Intent { id, op: Op::Gc { .. }, t_ms } => {
                    gcs.insert(
                        *id,
                        GcSpan { start: *t_ms, end: reaped_by, acked: false },
                    );
                }
                Record::Outcome { id, result, t_ms } => {
                    if let Some(gc) = gcs.get_mut(id) {
                        gc.end = Some(*t_ms);
                        gc.acked = matches!(result, OpResult::Ack { .. });
                    }
                }
                _ => {}
            }
        }
        spans.extend(gcs.into_values());
    }
    spans
}

/// Whether `key` exists, after nudging its directory: on a network filesystem the
/// GC that deleted it may have run on another host.
fn exists(storage: &Path, key: &str) -> io::Result<bool> {
    let path = storage.join(key);
    if let Some(dir) = path.parent() {
        nudge(dir);
    }
    match fs::symlink_metadata(&path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{env_info::HostDone, log::LogName};

    fn gc_log(incarnation: u32) -> LogName {
        LogName {
            tag: "h".to_owned(),
            slot: GC_SLOT.to_owned(),
            incarnation: Some(incarnation),
        }
    }

    fn planted(t_ms: i64, plants: &Plants) -> Record {
        Record::Planted { t_ms, plants: plants.clone() }
    }

    /// A GC that began at `t_ms`, acknowledged if `acked`.
    fn gc(t_ms: i64, acked: bool) -> Vec<Record> {
        let id = Uuid::new_v4();
        let result = if acked {
            OpResult::Ack { snapshot: None }
        } else {
            OpResult::Error { message: "boom".to_owned() }
        };
        vec![
            Record::Intent { t_ms, id, op: Op::Gc { older_than_ms: Some(0) } },
            Record::Outcome { t_ms: t_ms + 1, id, result },
            Record::Swept { t_ms: t_ms + 1, id, leftovers: if acked { 2 } else { 0 } },
        ]
    }

    fn storage_with(keys: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for key in keys {
            let path = dir.path().join(key);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, b"p").unwrap();
        }
        dir
    }

    fn plants(aged: &[&str], young: &[&str]) -> Plants {
        let owned = |keys: &[&str]| keys.iter().map(|key| (*key).to_owned()).collect();
        Plants {
            aged: owned(aged),
            young: owned(young),
            canaries: vec!["chunks/AB/stress-canary.c".to_owned()],
            listed: vec![],
        }
    }

    const PAUSE: Duration = Duration::from_secs(2);

    fn checked(storage: &Path, logs: Vec<(LogName, Vec<Record>)>) -> Verdict {
        checked_with(storage, logs, vec![])
    }

    fn checked_with(
        storage: &Path,
        logs: Vec<(LogName, Vec<Record>)>,
        done: Vec<HostDone>,
    ) -> Verdict {
        let history =
            History { logs: logs.into_iter().collect(), done, ..History::default() };
        let mut verdict = Verdict::default();
        check_plants(storage, &history, PAUSE, &mut verdict);
        verdict
    }

    fn start(t_ms: i64, incarnation: u32) -> Record {
        Record::Start {
            t_ms,
            host: "h".to_owned(),
            slot: GC_SLOT.to_owned(),
            incarnation,
            pid: 1,
        }
    }

    fn killed_gc(t_ms: i64) -> Record {
        Record::Intent { t_ms, id: Uuid::new_v4(), op: Op::Gc { older_than_ms: Some(0) } }
    }

    #[test]
    fn a_killed_gc_ended_by_the_next_incarnation_or_the_hosts_wind_down() {
        let storage = storage_with(&[]);
        let round = plants(&[], &["young"]);
        let deleted =
            [Violation::DeletedYoungStaging { names: vec!["young".to_owned()] }];
        let killed = vec![start(5, 0), planted(10, &round), killed_gc(20)];

        // the next incarnation started long before the plants' floor
        let logs = vec![
            (gc_log(0), killed.clone()),
            (gc_log(1), [vec![start(1000, 1)], gc(2000, true)].concat()),
        ];
        let verdict = checked(storage.path(), logs);
        assert_eq!(verdict.violations, deleted);
        assert_eq!(verdict.stats.young_plants_checked, 1);

        // a next incarnation that started past the floor may have followed a GC that
        // swept them
        let floor = 23 * 3600 * 1000;
        let logs =
            vec![(gc_log(0), killed.clone()), (gc_log(1), vec![start(10 + floor, 1)])];
        let verdict = checked(storage.path(), logs);
        assert_eq!(verdict.violations, []);
        assert_eq!(verdict.stats.young_plants_checked, 0);

        // the last incarnation: the host's wind-down ends it
        let done = |stopped_at_ms| HostDone {
            tag: "h".to_owned(),
            go_seen_at_ms: 0,
            stopped_at_ms,
            workers: 1,
            incarnations_spawned: 1,
            external_kills: 0,
            stragglers: 0,
        };
        let logs = || vec![(gc_log(0), killed.clone())];
        assert_eq!(
            checked_with(storage.path(), logs(), vec![done(5000)]).violations,
            deleted
        );
        let slack = millis(PAUSE + WIND_DOWN_SLACK);
        assert_eq!(
            checked_with(storage.path(), logs(), vec![done(10 + floor - slack)])
                .violations,
            []
        );
        // without a `done/` entry nothing ends it
        assert_eq!(checked(storage.path(), logs()).violations, []);
    }

    #[test]
    fn a_gc_acked_after_the_plants_swept_the_aged_ones_and_kept_the_young() {
        let storage = storage_with(&["chunks/AB/young"]);
        let round = plants(&["chunks/AB/aged"], &["chunks/AB/young"]);
        let log = [vec![planted(10, &round)], gc(20, true)].concat();
        let verdict = checked(storage.path(), vec![(gc_log(0), log)]);
        assert_eq!(verdict.violations, []);
        assert_eq!(verdict.stats.aged_plants_checked, 1);
        assert_eq!(verdict.stats.young_plants_checked, 1);
        assert_eq!(verdict.stats.leftovers_swept, 2);
    }

    #[test]
    fn an_aged_plant_a_later_acked_gc_left_is_unswept() {
        let storage = storage_with(&["aged", "chunks/AB/young"]);
        let round = plants(&["aged"], &["chunks/AB/young"]);
        // planted by an incarnation killed before its GC; the next one's GC landed
        let logs =
            vec![(gc_log(0), vec![planted(10, &round)]), (gc_log(1), gc(20, true))];
        let verdict = checked(storage.path(), logs);
        assert_eq!(
            verdict.violations,
            [Violation::UnsweptStaging { names: vec!["aged".to_owned()] }]
        );
    }

    #[test]
    fn aged_plants_without_a_later_acked_gc_are_not_judged() {
        let storage = storage_with(&["aged", "young"]);
        let round = plants(&["aged"], &["young"]);
        for gcs in [vec![], gc(5, true), gc(20, false)] {
            let log = [gcs, vec![planted(10, &round)]].concat();
            let verdict = checked(storage.path(), vec![(gc_log(0), log)]);
            assert_eq!(verdict.violations, []);
            assert_eq!(verdict.stats.aged_plants_checked, 0);
        }
    }

    #[test]
    fn a_deleted_young_plant_and_a_listed_one_are_violations() {
        let storage = storage_with(&[]);
        let mut round = plants(&[], &["catalog/roots/AB/CD/young"]);
        round.listed = vec!["chunks/AB/stress-plant.staging.x".to_owned()];
        let verdict =
            checked(storage.path(), vec![(gc_log(0), vec![planted(10, &round)])]);
        assert_eq!(
            verdict.violations,
            [
                Violation::DeletedYoungStaging {
                    names: vec!["catalog/roots/AB/CD/young".to_owned()]
                },
                Violation::ListedStaging { names: round.listed.clone() },
            ]
        );
    }

    #[test]
    fn a_gc_that_ends_nearly_a_day_after_the_plants_may_sweep_the_young_ones() {
        let storage = storage_with(&[]);
        let round = plants(&[], &["young"]);
        let floor = 23 * 3600 * 1000;
        let deleted =
            [Violation::DeletedYoungStaging { names: vec!["young".to_owned()] }];
        let judged = |gcs: Vec<Record>| {
            let log = [vec![planted(10, &round)], gcs].concat();
            checked(storage.path(), vec![(gc_log(0), log)]).violations
        };
        // `gc(start, _)` ends 1 ms after it starts
        assert_eq!(judged(gc(20, true)), deleted);
        assert_eq!(judged(gc(10 + floor - 2, true)), deleted);
        assert_eq!(judged(gc(10 + floor - 1, true)), []);
        // acknowledged or not: a GC sweeps before it can fail
        assert_eq!(judged([gc(20, true), gc(10 + floor - 1, false)].concat()), []);
        // a GC killed before its outcome may have run for any time
        let killed = Record::Intent {
            t_ms: 20,
            id: Uuid::new_v4(),
            op: Op::Gc { older_than_ms: Some(0) },
        };
        assert_eq!(judged([gc(15, true), vec![killed]].concat()), []);
        // only the plant's host's GCs count
        let other = LogName { tag: "h2".to_owned(), ..gc_log(0) };
        let logs = vec![
            (gc_log(0), [vec![planted(10, &round)], gc(20, true)].concat()),
            (other, gc(10 + floor, true)),
        ];
        assert_eq!(checked(storage.path(), logs).violations, deleted);
    }

    #[test]
    fn run_canaries_are_every_rounds() {
        let round = plants(&[], &[]);
        let history = History {
            logs: [
                (gc_log(0), vec![planted(1, &round)]),
                (gc_log(1), vec![planted(2, &round)]),
            ]
            .into(),
            ..History::default()
        };
        assert_eq!(
            run_canaries(&history),
            [round.canaries.clone(), round.canaries].concat()
        );
    }
}
