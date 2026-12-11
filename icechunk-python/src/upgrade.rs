//! The Python side of the Icechunk 2 to 3 upgrade and of its cleanup: the options, the
//! values the `progress` callbacks receive, and a runner Ctrl-C can stop.

use std::{
    future::Future,
    num::NonZeroU16,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use icechunk::migrations::v2_to_v3::{
    CheckScope, CleanupOptions, CleanupProgress, CleanupProgressCallback, CleanupReport,
    DirectoryReport, ProgressCallback, UpgradeOptions, UpgradeProgress,
};
use pyo3::{exceptions::PyValueError, prelude::*};
use serde::{Deserialize, Serialize};

use crate::{
    display::{PyRepr, ReprMode, py_bool, py_option, py_option_str},
    errors::PyIcechunkStoreError,
    impl_pickle,
    merge::error_text,
};

/// How long the calling thread waits before it lets Python handle signals.
const SIGNAL_POLL: Duration = Duration::from_millis(200);

/// What [`run_interruptible`] runs, for the error when its task stops unexpectedly.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Work {
    Upgrade,
    Cleanup,
}

impl Work {
    fn stopped_text(self, error: &tokio::task::JoinError) -> String {
        match self {
            Work::Upgrade => format!(
                "the upgrade stopped unexpectedly: {error}. The snapshots converted so far are kept. Run the upgrade again, giving it the storage if the repository can't be opened, or report an issue: https://github.com/earth-mover/icechunk/issues"
            ),
            Work::Cleanup => format!(
                "deleting the Icechunk 2 files stopped unexpectedly: {error}. The repository is not affected: it is Icechunk 3 and doesn't need the files deleted so far. Run delete_icechunk_2_files again to delete the rest, or report an issue: https://github.com/earth-mover/icechunk/issues"
            ),
        }
    }
}

/// Runs `work` as a task on the runtime. The calling thread waits without the GIL, in
/// slices, and lets Python handle signals between them. On Ctrl-C the task is aborted,
/// which drops the future and stops its work, and the `KeyboardInterrupt` is returned,
/// unless the task had already finished successfully.
pub(crate) fn run_interruptible<T, F>(py: Python<'_>, what: Work, work: F) -> PyResult<T>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: Send + 'static,
{
    let runtime = pyo3_async_runtimes::tokio::get_runtime();
    let mut task = runtime.spawn(work);
    loop {
        let waited = py.detach(|| {
            runtime.block_on(async { tokio::time::timeout(SIGNAL_POLL, &mut task).await })
        });
        match waited {
            Ok(Ok(result)) => return result,
            Ok(Err(join_error)) => {
                return Err(PyIcechunkStoreError::UnkownError(
                    what.stopped_text(&join_error),
                )
                .into());
            }
            Err(_still_running) => {
                if let Err(signal) = py.check_signals() {
                    task.abort();
                    // the work has stopped when the aborted task is done
                    return match py.detach(|| runtime.block_on(&mut task)) {
                        Ok(Ok(finished)) => Ok(finished),
                        _ => Err(signal),
                    };
                }
            }
        }
    }
}

/// A Python `progress` callable. Its first exception is logged with its traceback and
/// later ones are dropped: a failing callback never stops the work.
struct Callback {
    callable: Py<PyAny>,
    failed: AtomicBool,
}

impl Callback {
    fn new(callable: Py<PyAny>) -> Self {
        Self { callable, failed: AtomicBool::new(false) }
    }

    /// Waits for the GIL. The thread that started the work holds it only between two
    /// waits, for one signal check.
    fn call(&self, value: impl FnOnce(Python<'_>) -> PyResult<Py<PyAny>>) {
        Python::attach(|py| {
            let failure =
                value(py).and_then(|value| self.callable.call1(py, (value,))).err();
            let first = failure.filter(|_| !self.failed.swap(true, Ordering::Relaxed));
            if let Some(error) = first {
                tracing::warn!(
                    "the progress callback raised an exception. The work goes on. Later exceptions of the callback are not logged.\n{}",
                    error_text(py, &error)
                );
            }
        });
    }
}

fn upgrade_callback(callable: Py<PyAny>) -> ProgressCallback {
    let callback = Callback::new(callable);
    Arc::new(move |progress: &UpgradeProgress| {
        callback
            .call(|py| Ok(Py::new(py, PyUpgradeProgress::from(progress))?.into_any()));
    })
}

fn cleanup_callback(callable: Py<PyAny>) -> CleanupProgressCallback {
    let callback = Callback::new(callable);
    Arc::new(move |progress: &CleanupProgress| {
        callback
            .call(|py| Ok(Py::new(py, PyCleanupProgress::from(progress))?.into_any()));
    })
}

fn parse_check(check: &str) -> PyResult<CheckScope> {
    match check {
        "tips" => Ok(CheckScope::Tips),
        "all" => Ok(CheckScope::All),
        "none" => Ok(CheckScope::None),
        other => Err(PyValueError::new_err(format!(
            "check must be \"tips\", \"all\" or \"none\", not {other:?}"
        ))),
    }
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn upgrade_options(
    dry_run: bool,
    switch: bool,
    check: &str,
    discard_converted: bool,
    no_other_writers: bool,
    progress: Option<Py<PyAny>>,
    log_file: Option<PathBuf>,
    read_ahead_bytes: Option<u64>,
    concurrency: Option<u16>,
) -> PyResult<UpgradeOptions> {
    let mut options = UpgradeOptions::new(dry_run);
    if let Some(bytes) = read_ahead_bytes {
        if bytes == 0 {
            return Err(PyValueError::new_err("read_ahead_bytes must be positive"));
        }
        options.read_ahead_bytes = bytes;
    }
    if let Some(n) = concurrency {
        options.concurrency = NonZeroU16::new(n)
            .ok_or_else(|| PyValueError::new_err("concurrency must be positive"))?;
    }
    options.switch = switch;
    options.check = parse_check(check)?;
    options.discard_converted = discard_converted;
    options.no_other_writers = no_other_writers;
    options.progress = progress.map(upgrade_callback);
    options.log_file = log_file;
    Ok(options)
}

pub(crate) fn cleanup_options(
    dry_run: bool,
    progress: Option<Py<PyAny>>,
    log_file: Option<PathBuf>,
) -> CleanupOptions {
    let mut options = CleanupOptions::new(dry_run);
    options.progress = progress.map(cleanup_callback);
    options.log_file = log_file;
    options
}

fn seconds(duration: Duration) -> String {
    format!("{:.1}s", duration.as_secs_f64())
}

#[pyclass(name = "UpgradeProgress", module = "icechunk", eq)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct PyUpgradeProgress {
    #[pyo3(get)]
    pub phase: String,
    #[pyo3(get)]
    pub phase_number: u8,
    #[pyo3(get)]
    pub snapshots_done: u64,
    #[pyo3(get)]
    pub snapshots_total: u64,
    #[pyo3(get)]
    pub refs_done: u64,
    #[pyo3(get)]
    pub refs_total: u64,
    #[pyo3(get)]
    pub refs_per_second: Option<f64>,
    #[pyo3(get)]
    pub phase_elapsed: Duration,
    #[pyo3(get)]
    pub phase_remaining: Option<Duration>,
    #[pyo3(get)]
    pub total_elapsed: Duration,
    #[pyo3(get)]
    pub total_remaining: Option<Duration>,
    #[pyo3(get)]
    pub total_fraction: Option<f64>,
    #[pyo3(get)]
    pub switch_attempt: u32,
    #[pyo3(get)]
    pub warnings: u64,
    #[pyo3(get)]
    pub latest_warning: Option<String>,
}

impl From<&UpgradeProgress> for PyUpgradeProgress {
    fn from(progress: &UpgradeProgress) -> Self {
        Self {
            phase: progress.phase.name().to_string(),
            phase_number: progress.phase.number(),
            snapshots_done: progress.snapshots_done,
            snapshots_total: progress.snapshots_total,
            refs_done: progress.refs_done,
            refs_total: progress.refs_total,
            refs_per_second: progress.refs_per_second,
            phase_elapsed: progress.phase_elapsed,
            phase_remaining: progress.phase_remaining,
            total_elapsed: progress.total_elapsed,
            total_remaining: progress.total_remaining,
            total_fraction: progress.total_fraction,
            switch_attempt: progress.switch_attempt,
            warnings: progress.warnings,
            latest_warning: progress.latest_warning.clone(),
        }
    }
}

impl PyRepr for PyUpgradeProgress {
    const EXECUTABLE: bool = false;
    fn cls_name() -> &'static str {
        "icechunk.ops.UpgradeProgress"
    }
    fn fields(&self, _mode: ReprMode) -> Vec<(&str, String)> {
        vec![
            ("phase", format!("{:?}", self.phase)),
            ("phase_number", self.phase_number.to_string()),
            ("snapshots_done", self.snapshots_done.to_string()),
            ("snapshots_total", self.snapshots_total.to_string()),
            ("refs_done", self.refs_done.to_string()),
            ("refs_total", self.refs_total.to_string()),
            (
                "refs_per_second",
                py_option(&self.refs_per_second.map(|rate| format!("{rate:.0}"))),
            ),
            ("phase_elapsed", seconds(self.phase_elapsed)),
            ("phase_remaining", py_option(&self.phase_remaining.map(seconds))),
            ("total_elapsed", seconds(self.total_elapsed)),
            ("total_remaining", py_option(&self.total_remaining.map(seconds))),
            (
                "total_fraction",
                py_option(&self.total_fraction.map(|done| format!("{done:.3}"))),
            ),
            ("switch_attempt", self.switch_attempt.to_string()),
            ("warnings", self.warnings.to_string()),
            ("latest_warning", py_option_str(&self.latest_warning)),
        ]
    }
}

#[pymethods]
impl PyUpgradeProgress {
    pub(crate) fn __repr__(&self) -> String {
        <Self as PyRepr>::__repr__(self)
    }

    pub(crate) fn __str__(&self) -> String {
        <Self as PyRepr>::__str__(self)
    }

    pub(crate) fn _repr_html_(&self) -> String {
        <Self as PyRepr>::_repr_html_(self)
    }
}

impl_pickle!(PyUpgradeProgress);

#[pyclass(name = "CleanupProgress", module = "icechunk", eq)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PyCleanupProgress {
    #[pyo3(get)]
    pub listing: bool,
    #[pyo3(get)]
    pub objects_done: u64,
    #[pyo3(get)]
    pub objects_total: u64,
    #[pyo3(get)]
    pub bytes_done: u64,
    #[pyo3(get)]
    pub bytes_total: u64,
    #[pyo3(get)]
    pub elapsed: Duration,
    #[pyo3(get)]
    pub remaining: Option<Duration>,
}

impl From<&CleanupProgress> for PyCleanupProgress {
    fn from(progress: &CleanupProgress) -> Self {
        Self {
            listing: progress.listing,
            objects_done: progress.objects_done,
            objects_total: progress.objects_total,
            bytes_done: progress.bytes_done,
            bytes_total: progress.bytes_total,
            elapsed: progress.elapsed,
            remaining: progress.remaining,
        }
    }
}

impl PyRepr for PyCleanupProgress {
    const EXECUTABLE: bool = false;
    fn cls_name() -> &'static str {
        "icechunk.ops.CleanupProgress"
    }
    fn fields(&self, _mode: ReprMode) -> Vec<(&str, String)> {
        vec![
            ("listing", py_bool(self.listing)),
            ("objects_done", self.objects_done.to_string()),
            ("objects_total", self.objects_total.to_string()),
            ("bytes_done", self.bytes_done.to_string()),
            ("bytes_total", self.bytes_total.to_string()),
            ("elapsed", seconds(self.elapsed)),
            ("remaining", py_option(&self.remaining.map(seconds))),
        ]
    }
}

#[pymethods]
impl PyCleanupProgress {
    pub(crate) fn __repr__(&self) -> String {
        <Self as PyRepr>::__repr__(self)
    }

    pub(crate) fn __str__(&self) -> String {
        <Self as PyRepr>::__str__(self)
    }

    pub(crate) fn _repr_html_(&self) -> String {
        <Self as PyRepr>::_repr_html_(self)
    }
}

impl_pickle!(PyCleanupProgress);

#[pyclass(name = "CleanupDirectory", module = "icechunk", eq)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PyCleanupDirectory {
    #[pyo3(get)]
    pub directory: String,
    #[pyo3(get)]
    pub objects: u64,
    #[pyo3(get)]
    pub bytes: u64,
    #[pyo3(get)]
    pub failed: u64,
}

impl From<DirectoryReport> for PyCleanupDirectory {
    fn from(report: DirectoryReport) -> Self {
        Self {
            directory: report.directory,
            objects: report.objects,
            bytes: report.bytes,
            failed: report.failed,
        }
    }
}

impl PyRepr for PyCleanupDirectory {
    const EXECUTABLE: bool = false;
    fn cls_name() -> &'static str {
        "icechunk.ops.CleanupDirectory"
    }
    fn fields(&self, _mode: ReprMode) -> Vec<(&str, String)> {
        vec![
            ("directory", format!("{:?}", self.directory)),
            ("objects", self.objects.to_string()),
            ("bytes", self.bytes.to_string()),
            ("failed", self.failed.to_string()),
        ]
    }
}

#[pymethods]
impl PyCleanupDirectory {
    pub(crate) fn __repr__(&self) -> String {
        <Self as PyRepr>::__repr__(self)
    }

    pub(crate) fn __str__(&self) -> String {
        <Self as PyRepr>::__str__(self)
    }

    pub(crate) fn _repr_html_(&self) -> String {
        <Self as PyRepr>::_repr_html_(self)
    }
}

impl_pickle!(PyCleanupDirectory);

#[pyclass(name = "CleanupReport", module = "icechunk", eq)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PyCleanupReport {
    #[pyo3(get)]
    pub dry_run: bool,
    pub directories: Vec<PyCleanupDirectory>,
    #[pyo3(get)]
    pub elapsed: Duration,
    #[pyo3(get)]
    pub log_file: Option<String>,
}

impl From<CleanupReport> for PyCleanupReport {
    fn from(report: CleanupReport) -> Self {
        Self {
            dry_run: report.dry_run,
            directories: report.directories.into_iter().map(Into::into).collect(),
            elapsed: report.elapsed,
            log_file: report.log_file.map(|path| path.to_string_lossy().into_owned()),
        }
    }
}

impl PyRepr for PyCleanupReport {
    const EXECUTABLE: bool = false;
    fn cls_name() -> &'static str {
        "icechunk.ops.CleanupReport"
    }
    fn fields(&self, _mode: ReprMode) -> Vec<(&str, String)> {
        let directories = self
            .directories
            .iter()
            .map(|d| format!("{}: {} objects, {} bytes", d.directory, d.objects, d.bytes))
            .collect::<Vec<_>>();
        vec![
            ("dry_run", py_bool(self.dry_run)),
            ("objects", self.objects().to_string()),
            ("bytes", self.bytes().to_string()),
            ("failed", self.failed().to_string()),
            ("directories", format!("{directories:?}")),
            ("elapsed", seconds(self.elapsed)),
            ("log_file", py_option_str(&self.log_file)),
        ]
    }
}

#[pymethods]
impl PyCleanupReport {
    #[getter]
    fn directories(&self) -> Vec<PyCleanupDirectory> {
        self.directories.clone()
    }

    #[getter]
    fn objects(&self) -> u64 {
        self.directories.iter().map(|d| d.objects).sum()
    }

    #[getter]
    fn bytes(&self) -> u64 {
        self.directories.iter().map(|d| d.bytes).sum()
    }

    #[getter]
    fn failed(&self) -> u64 {
        self.directories.iter().map(|d| d.failed).sum()
    }

    pub(crate) fn __repr__(&self) -> String {
        <Self as PyRepr>::__repr__(self)
    }

    pub(crate) fn __str__(&self) -> String {
        <Self as PyRepr>::__str__(self)
    }

    pub(crate) fn _repr_html_(&self) -> String {
        <Self as PyRepr>::_repr_html_(self)
    }
}

impl_pickle!(PyCleanupReport);
