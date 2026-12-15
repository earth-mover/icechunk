//! Faults injected at the storage's write steps: kills, pauses and, for the
//! self-test, a sabotage.

use std::sync::{Arc, Mutex, PoisonError};

use icechunk_fs::fault_injection::{Point, ProtocolHooks, Sabotage as ProtocolSabotage};
use rand::{RngExt as _, rngs::StdRng};

use crate::{
    config::{FaultConfig, PointName, Sabotage},
    log::{FaultAction, LogWriter, Record, now_ms},
};

#[derive(Debug)]
pub struct FaultHooks {
    config: FaultConfig,
    sabotage: Option<Sabotage>,
    log: Arc<LogWriter>,
    rng: Mutex<StdRng>,
}

impl FaultHooks {
    pub fn new(
        config: &FaultConfig,
        sabotage: Option<Sabotage>,
        log: Arc<LogWriter>,
    ) -> Self {
        Self { config: config.clone(), sabotage, log, rng: Mutex::new(rand::make_rng()) }
    }

    /// No kills or pauses, only `sabotage` and its records.
    pub fn sabotage_only(sabotage: Option<Sabotage>, log: Arc<LogWriter>) -> Self {
        let config = FaultConfig {
            points: vec![],
            kill_probability: 0.0,
            pause_probability: 0.0,
            pause: std::time::Duration::ZERO,
        };
        Self::new(&config, sabotage, log)
    }

    /// A failed append only lowers the fault count, so it never stops the fault.
    fn record(&self, action: FaultAction, point: PointName) {
        let record = Record::Fault { t_ms: now_ms(), action, point };
        if let Err(err) = self.log.append(&record) {
            tracing::warn!("failed to log {record:?}: {err}");
        }
    }
}

impl ProtocolHooks for FaultHooks {
    fn at(&self, point: Point, _key: &str) {
        let point = PointName::from(point);
        if !self.config.points.contains(&point) {
            return;
        }
        let u: f64 = self.rng.lock().unwrap_or_else(PoisonError::into_inner).random();
        if u < self.config.kill_probability {
            self.record(FaultAction::Kill, point);
            kill_self();
        } else if u < self.config.kill_probability + self.config.pause_probability {
            self.record(FaultAction::Pause, point);
            // Hooks run on the storage's blocking threads.
            std::thread::sleep(self.config.pause);
        }
    }

    fn sabotage(&self) -> Option<ProtocolSabotage> {
        self.sabotage.and_then(Sabotage::protocol)
    }

    /// Records each sabotage the storage applied: it calls this only where the
    /// sabotage changed what the storage did.
    fn applied(&self, sabotage: ProtocolSabotage) {
        self.applied_own(Sabotage::from(sabotage));
    }
}

impl FaultHooks {
    /// Whether `sabotage`, one of storage mode's own, is on.
    pub fn sabotage_on(&self, sabotage: Sabotage) -> bool {
        self.sabotage == Some(sabotage)
    }

    /// Records that storage mode applied its own `sabotage`.
    pub fn applied_own(&self, sabotage: Sabotage) {
        self.record(FaultAction::Sabotage, sabotage.point());
    }
}

/// Dies by `SIGKILL`, as a crash would: no destructors, no buffered output.
pub fn kill_self() -> ! {
    // SAFETY: `kill` and `getpid` take and return plain integers.
    #[expect(unsafe_code)]
    unsafe {
        libc::kill(libc::getpid(), libc::SIGKILL);
    }
    // The signal may be delivered after `kill` returns.
    loop {
        std::thread::park();
    }
}

#[cfg(test)]
mod tests {
    use std::{path::Path, time::Duration};

    use super::*;
    use crate::log::read_log;

    fn hooks(
        dir: &Path,
        config: &FaultConfig,
        sabotage: Option<Sabotage>,
    ) -> (FaultHooks, std::path::PathBuf) {
        let path = dir.join("h.0.0.log");
        let log = Arc::new(LogWriter::create(&path).unwrap());
        (FaultHooks::new(config, sabotage, log), path)
    }

    fn no_faults() -> FaultConfig {
        FaultConfig {
            points: vec![],
            kill_probability: 0.0,
            pause_probability: 0.0,
            pause: Duration::from_millis(10),
        }
    }

    fn faults(path: &Path) -> Vec<(FaultAction, PointName)> {
        read_log(path)
            .unwrap()
            .into_iter()
            .map(|record| match record {
                Record::Fault { action, point, .. } => (action, point),
                other => panic!("unexpected record {other:?}"),
            })
            .collect()
    }

    #[test]
    fn pauses_only_at_configured_points() {
        let dir = tempfile::tempdir().unwrap();
        let config = FaultConfig {
            points: vec![PointName::Placed],
            pause_probability: 1.0,
            ..no_faults()
        };
        let (hooks, path) = hooks(dir.path(), &config, None);
        for point in [Point::Staged, Point::NamesSynced, Point::Confirmed] {
            hooks.at(point, "k");
        }
        assert_eq!(faults(&path), []);

        let started = std::time::Instant::now();
        hooks.at(Point::Placed, "k");
        hooks.at(Point::Placed, "k");
        assert!(started.elapsed() >= 2 * config.pause);
        assert_eq!(faults(&path), [(FaultAction::Pause, PointName::Placed); 2]);
    }

    #[test]
    fn only_the_configured_sabotage_is_on_and_each_use_is_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let (hooks, path) =
            hooks(dir.path(), &no_faults(), Some(Sabotage::CreateOverwrites));
        assert_eq!(hooks.sabotage(), Some(ProtocolSabotage::CreateOverwrites));
        assert_eq!(faults(&path), []);
        hooks.applied(ProtocolSabotage::CreateOverwrites);
        hooks.applied(ProtocolSabotage::CreateOverwrites);
        assert_eq!(faults(&path), [(FaultAction::Sabotage, PointName::Placed); 2]);
    }

    #[test]
    fn storage_mode_sabotages_are_not_the_storages() {
        let dir = tempfile::tempdir().unwrap();
        let (hooks, path) = hooks(dir.path(), &no_faults(), Some(Sabotage::FixedToken));
        assert_eq!(hooks.sabotage(), None);
        assert!(hooks.sabotage_on(Sabotage::FixedToken));
        assert!(!hooks.sabotage_on(Sabotage::ReaderNoProbe));
        hooks.applied_own(Sabotage::FixedToken);
        assert_eq!(faults(&path), [(FaultAction::Sabotage, PointName::Staged)]);
    }

    #[test]
    fn without_sabotage_nothing_is_sabotaged() {
        let dir = tempfile::tempdir().unwrap();
        let (hooks, path) = hooks(dir.path(), &no_faults(), None);
        assert_eq!(hooks.sabotage(), None);
        assert_eq!(faults(&path), []);
    }

    #[test]
    fn sabotage_only_hooks_neither_kill_nor_pause() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.0.0.log");
        let log = Arc::new(LogWriter::create(&path).unwrap());
        let hooks = FaultHooks::sabotage_only(Some(Sabotage::ListingShowsStaging), log);
        for point in [Point::Staged, Point::Placed, Point::NamesSynced, Point::Confirmed]
        {
            hooks.at(point, "k");
        }
        assert_eq!(hooks.sabotage(), Some(ProtocolSabotage::ListingShowsStaging));
        assert_eq!(faults(&path), []);
    }
}
