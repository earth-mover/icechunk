//! The bridge between R's single thread and icechunk's async API.
//!
//! One multi-thread Tokio runtime serves the process. It is created lazily on the first call.
//! The R thread enters the runtime context once, and then every call drives its future to
//! completion *on the R thread* with the `futures` executor. Tokio's worker threads only poll
//! I/O and run tasks that icechunk spawns internally; they never call into R.
//!
//! Interrupts (Ctrl-C). Futures are polled in short slices. Between slices,
//! [`block_on`] (used by operations that only read) reads R's interrupt flag directly, because
//! `R_CheckUserInterrupt()` would longjmp over Rust frames, and cancels the call with an
//! `icechunk_interrupted_error`. [`block_on_to_completion`] (used by every operation that
//! changes a repository, a session or a store) lets the operation finish after a first
//! interrupt, and R handles that interrupt after the call has returned. A second interrupt,
//! or the first one plus `ICECHUNK_R_INTERRUPT_TIMEOUT` seconds, cancels the operation with
//! an `icechunk_interrupted_error` of kind `write-cancelled`. Icechunk's commits and ref
//! updates are atomic, so a cancelled operation leaves the repository as it was or as it
//! would have been, plus at most unreferenced objects that garbage collection removes.
//! Interrupts suspended by R (`R_interrupts_suspended`, e.g. inside `suspendInterrupts()`)
//! are left for R to handle.

use std::{
    cell::Cell,
    future::Future,
    sync::OnceLock,
    time::{Duration, Instant},
};

use extendr_api::prelude::*;
use tokio::runtime::Runtime;

use crate::error::{Class, IcError};

const SLICE: Duration = Duration::from_millis(200);
const DEFAULT_WORKER_THREADS: usize = 4;

struct ProcessRuntime {
    pid: u32,
    runtime: Runtime,
}

static RUNTIME: OnceLock<ProcessRuntime> = OnceLock::new();

thread_local! {
    static ENTERED: Cell<bool> = const { Cell::new(false) };
}

fn worker_threads(setting: Option<&str>) -> usize {
    setting
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| (1..=64).contains(n))
        .unwrap_or(DEFAULT_WORKER_THREADS)
}

/// The runtime does not survive `fork()`: a child must not use the parent's runtime.
fn same_process(created_by: u32, current: u32) -> Result<(), IcError> {
    if created_by == current {
        return Ok(());
    }
    Err(IcError::new(
        Class::Root,
        "unknown",
        "icechunk was used in a forked process (for example parallel::mclapply) after the \
         parent process had already used it. The Tokio runtime does not survive fork(); \
         use a PSOCK cluster (parallel::makeCluster) or callr instead.",
    ))
}

/// The process-wide runtime, created on first use.
pub fn runtime() -> Result<&'static Runtime, IcError> {
    let rt = RUNTIME.get_or_init(|| ProcessRuntime {
        pid: std::process::id(),
        runtime: tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads(
                std::env::var("ICECHUNK_R_WORKER_THREADS").ok().as_deref(),
            ))
            .thread_name("icechunk-r-tokio")
            .enable_all()
            .build()
            .expect("failed to build the tokio runtime"),
    });
    same_process(rt.pid, std::process::id())?;
    Ok(&rt.runtime)
}

/// Enter the runtime context on this thread (creating the runtime if needed) before an
/// exported function runs, so that futures built eagerly in argument position (for example
/// `tokio::time::sleep(..)`) and clients built eagerly (the AWS SDK's) find a reactor. Errors
/// (a forked child) are reported later by [`block_on`].
pub fn enter() {
    if let Ok(rt) = runtime() {
        ENTERED.with(|entered| {
            if !entered.get() {
                std::mem::forget(rt.enter());
                entered.set(true);
            }
        });
    }
}

/// R's flag for a pending user interrupt: set by R's SIGINT handler (Ctrl-C) on Unix, and by
/// the console on Windows.
#[cfg(unix)]
fn interrupt_flag() -> *mut std::os::raw::c_int {
    unsafe extern "C" {
        static mut R_interrupts_pending: std::os::raw::c_int;
    }
    std::ptr::addr_of_mut!(R_interrupts_pending)
}

#[cfg(windows)]
fn interrupt_flag() -> *mut std::os::raw::c_int {
    unsafe extern "C" {
        static mut UserBreak: std::os::raw::c_int;
    }
    std::ptr::addr_of_mut!(UserBreak)
}

/// Whether R has suspended interrupts (Unix; R's Windows console has no such flag).
#[cfg(unix)]
fn interrupts_suspended() -> bool {
    unsafe extern "C" {
        static mut R_interrupts_suspended: std::os::raw::c_int;
    }
    // SAFETY: a read of R's `Rboolean` global on the R main thread, which is the only thread
    // that changes it.
    unsafe {
        std::ptr::read_volatile(std::ptr::addr_of_mut!(R_interrupts_suspended)) != 0
    }
}

#[cfg(windows)]
fn interrupts_suspended() -> bool {
    false
}

/// Read and clear R's interrupt flag, unless R has suspended interrupts.
fn take_interrupt() -> bool {
    if interrupts_suspended() {
        return false;
    }
    let flag = interrupt_flag();
    // SAFETY: called on the R main thread (the only thread that drives futures here). The flag
    // is an `int` that R's signal handler may set at any time, hence the volatile accesses.
    unsafe {
        if std::ptr::read_volatile(flag) != 0 {
            std::ptr::write_volatile(flag, 0);
            true
        } else {
            false
        }
    }
}

/// Set R's interrupt flag, as R's SIGINT handler does when the user presses Ctrl-C.
pub fn raise_interrupt() {
    // SAFETY: a single volatile write of an `int`, which is what R's signal handler does
    // asynchronously to the R thread.
    unsafe { std::ptr::write_volatile(interrupt_flag(), 1) }
}

/// Drive `fut` to completion on the calling (R) thread.
///
/// While waiting, the R thread also runs R credential callbacks that icechunk requests
/// (see `callbacks.rs`): a request wakes the loop at once, and the callback runs here, between
/// polls and outside the `futures` executor, so it may itself call into R safely.
fn drive<F: Future>(fut: F, interruptible: bool) -> Result<F::Output, IcError> {
    use futures::future::{Either, select};

    runtime()?;
    enter();
    let mut fut = std::pin::pin!(fut);
    // when a write was first interrupted, and how long it may then still run
    let mut deferred: Option<Instant> = None;
    let timeout = if interruptible { None } else { write_interrupt_timeout() };
    loop {
        crate::callbacks::service_pending();
        let wake = async {
            let notified = std::pin::pin!(crate::callbacks::notifier().notified());
            let slice = std::pin::pin!(tokio::time::sleep(SLICE));
            select(notified, slice).await;
        };
        match futures::executor::block_on(select(fut.as_mut(), std::pin::pin!(wake))) {
            Either::Left((out, _)) => {
                if deferred.is_some() {
                    // hand the interrupt the operation waited for back to R
                    raise_interrupt();
                }
                return Ok(out);
            }
            Either::Right(_) => {
                let interrupted = take_interrupt();
                if interruptible && interrupted {
                    return Err(IcError::new(
                        Class::Interrupted,
                        "interrupted",
                        "interrupted by the user",
                    ));
                }
                match deferred {
                    None if interrupted => deferred = Some(Instant::now()),
                    Some(at)
                        if interrupted || timeout.is_some_and(|t| at.elapsed() >= t) =>
                    {
                        return Err(write_cancelled());
                    }
                    _ => {}
                }
            }
        }
    }
}

/// After a first interrupt, how long a write may still run (`ICECHUNK_R_INTERRUPT_TIMEOUT`,
/// in seconds); unset means until it finishes or a second interrupt. Read once per call; an
/// invalid value is ignored with an R warning.
fn write_interrupt_timeout() -> Option<Duration> {
    let value = std::env::var("ICECHUNK_R_INTERRUPT_TIMEOUT").ok()?;
    match value.parse::<f64>() {
        Ok(seconds) if seconds.is_finite() && seconds >= 0.0 => {
            Some(Duration::from_secs_f64(seconds))
        }
        _ => {
            warn_in_r(&format!(
                "ignoring ICECHUNK_R_INTERRUPT_TIMEOUT={value:?}: it must be a number of \
                 seconds, 0 or more"
            ));
            None
        }
    }
}

thread_local! {
    /// Warnings for R, raised by the R helper `.ic()` after the call (see `ic_take_warnings`).
    static WARNINGS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn warn_in_r(message: &str) {
    WARNINGS.with(|w| w.borrow_mut().push(message.to_string()));
}

/// The warnings collected during the last calls, for `.ic()` to signal; clears them.
/// R warnings cannot be signalled from inside a call: R_tryEval hides the caller's handlers.
#[extendr]
fn ic_take_warnings() -> Vec<String> {
    WARNINGS.with(|w| std::mem::take(&mut *w.borrow_mut()))
}

extendr_module! {
    mod runtime;
    fn ic_take_warnings;
}

fn write_cancelled() -> IcError {
    IcError::new(
        Class::Interrupted,
        "write-cancelled",
        "a write was cancelled by a second interrupt (or ICECHUNK_R_INTERRUPT_TIMEOUT). \
         Icechunk commits and ref updates are atomic: the repository is either unchanged or \
         updated, and at most unreferenced objects (removed by garbage collection) remain. \
         A session that was being written to may hold part of the change; discard it.",
    )
}

/// Block until `fut` completes or the user interrupts. For operations that only read.
pub fn block_on<F: Future>(fut: F) -> Result<F::Output, IcError> {
    drive(fut, true)
}

/// Block until `fut` completes; a first interrupt waits for it, a second one (or the
/// timeout) cancels it. For operations that change a repository, session or store.
pub fn block_on_to_completion<F: Future>(fut: F) -> Result<F::Output, IcError> {
    drive(fut, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_futures_on_the_calling_thread_with_tokio_io() {
        let _serial = crate::callbacks::TEST_BRIDGE.lock();
        let caller = std::thread::current().id();
        let (thread, slept) = block_on_to_completion(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            (std::thread::current().id(), true)
        })
        .unwrap();
        assert_eq!(thread, caller);
        assert!(slept);
    }

    #[test]
    fn spawned_tasks_run_on_workers() {
        let _serial = crate::callbacks::TEST_BRIDGE.lock();
        let out = block_on_to_completion(async {
            tokio::spawn(async { std::thread::current().name().map(String::from) }).await
        })
        .unwrap()
        .unwrap();
        assert_eq!(out.as_deref(), Some("icechunk-r-tokio"));
    }

    #[test]
    fn worker_thread_setting() {
        assert_eq!(worker_threads(None), DEFAULT_WORKER_THREADS);
        assert_eq!(worker_threads(Some("8")), 8);
        assert_eq!(worker_threads(Some("0")), DEFAULT_WORKER_THREADS);
        assert_eq!(worker_threads(Some("lots")), DEFAULT_WORKER_THREADS);
    }

    #[test]
    fn a_forked_child_is_refused() {
        assert!(same_process(7, 7).is_ok());
        let err = same_process(7, 8).unwrap_err();
        assert!(err.message.contains("forked process"));
    }

    #[test]
    fn icechunk_in_memory_round_trip() {
        let _serial = crate::callbacks::TEST_BRIDGE.lock();
        use icechunk::{Repository, Store, new_in_memory_storage};
        use std::sync::Arc;
        let exists = block_on_to_completion(async {
            let storage = new_in_memory_storage().await.unwrap();
            let repo = Repository::create(storage).execute().await.unwrap();
            let session = repo.writable_session("main").await.unwrap();
            let store =
                Store::from_session(Arc::new(tokio::sync::RwLock::new(session))).await;
            store
                .set(
                    "zarr.json",
                    bytes::Bytes::from_static(
                        br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#,
                    ),
                )
                .await
                .unwrap();
            store.exists("zarr.json").await.unwrap()
        })
        .unwrap();
        assert!(exists);
    }
}
