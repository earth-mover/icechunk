//! The filesystem steps of writes and confirms. Tests record them, in order, and
//! inject errors or actions before them; other builds run each step as is.

#[cfg(not(test))]
use std::{io, path::Path};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// Nudges the directories of a key's path.
    Nudge,
    /// Opens and reads a whole file.
    Read,
    /// fsyncs a file opened for reading.
    SyncFile,
    SyncDir,
    /// Creates, fsyncs and unlinks a file in a directory.
    Settle,
    /// Lists a directory.
    List,
    /// `stat` of a written object.
    Stat,
    /// Creates a file in a directory to read its mtime.
    Time,
}

/// Runs `op`, the step `step` on `path`.
#[cfg(not(test))]
#[inline]
pub(crate) fn traced<T>(
    _step: Step,
    _path: &Path,
    op: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    op()
}

#[cfg(test)]
pub(crate) use recorder::*;

#[cfg(test)]
mod recorder {
    use std::{
        io,
        path::{Path, PathBuf},
        sync::{Arc, Mutex, MutexGuard, PoisonError},
    };

    use super::Step;

    type Action = Arc<dyn Fn(&Path) -> io::Result<()> + Send + Sync>;

    /// Every step that succeeded, in every test of the process.
    static STEPS: Mutex<Vec<(Step, PathBuf)>> = Mutex::new(Vec::new());
    /// Run before each step on a path under the given directory.
    static ACTIONS: Mutex<Vec<(Step, PathBuf, Action)>> = Mutex::new(Vec::new());

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs the actions installed for `step` on `path`, then `op`; records the step if
    /// both succeed. An action's error is the step's.
    pub(crate) fn traced<T>(
        step: Step,
        path: &Path,
        op: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        let actions: Vec<Action> = lock(&ACTIONS)
            .iter()
            .filter(|(at, under, _)| *at == step && path.starts_with(under))
            .map(|(_, _, action)| Arc::clone(action))
            .collect();
        actions.iter().try_for_each(|action| action(path))?;
        let result = op()?;
        lock(&STEPS).push((step, path.to_path_buf()));
        Ok(result)
    }

    /// Runs `action` before every `step` on a path under `under`.
    pub(crate) fn before(
        step: Step,
        under: &Path,
        action: impl Fn(&Path) -> io::Result<()> + Send + Sync + 'static,
    ) {
        lock(&ACTIONS).push((step, under.to_path_buf(), Arc::new(action)));
    }

    /// Fails every `step` on a path under `under` with `errno`, before it runs.
    pub(crate) fn fail(step: Step, under: &Path, errno: i32) {
        before(step, under, move |_| Err(io::Error::from_raw_os_error(errno)));
    }

    /// Removes the actions for paths under `under`.
    pub(crate) fn clear(under: &Path) {
        lock(&ACTIONS).retain(|(_, dir, _)| !dir.starts_with(under));
    }

    /// Removes and returns the steps on paths under `under`.
    pub(crate) fn take(under: &Path) -> Vec<(Step, PathBuf)> {
        let mut steps = lock(&STEPS);
        let (mine, others) =
            steps.drain(..).partition(|(_, path)| path.starts_with(under));
        *steps = others;
        mine
    }

    /// Removes and returns the paths of the `step`s on paths under `under`; drops
    /// the other steps under it.
    pub(crate) fn take_paths(step: Step, under: &Path) -> Vec<PathBuf> {
        take(under)
            .into_iter()
            .filter(|(at, _)| *at == step)
            .map(|(_, path)| path)
            .collect()
    }

    /// Whether a `step` on exactly `path` was recorded and not taken.
    pub(crate) fn recorded(step: Step, path: &Path) -> bool {
        lock(&STEPS).iter().any(|(at, recorded)| *at == step && recorded == path)
    }
}
