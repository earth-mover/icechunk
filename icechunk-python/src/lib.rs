// PyO3 extracts Python objects into owned Rust types (String, Vec<u8>, etc.),
// so #[pymethods] signatures inherently take arguments by value.
#![allow(clippy::needless_pass_by_value)]

mod config;
mod conflicts;
mod display;
mod errors;
mod merge;
mod pickle;
mod python_logs;
mod repository;
mod session;
mod stats;
mod store;
mod streams;
mod virtualrefs;

use std::env;

use config::{
    PyAttribution, PyAzureCredentials, PyAzureRefreshableCredential,
    PyAzureStaticCredentials, PyCachingConfig, PyChecksumAlgorithm,
    PyCompressionAlgorithm, PyCompressionConfig, PyCredentials, PyFilesystemStorage,
    PyGcsBearerCredential, PyGcsCredentials, PyGcsStaticCredentials, PyLatencyStorage,
    PyManifestConfig, PyManifestPreloadCondition, PyManifestPreloadConfig,
    PyManifestVirtualChunkLocationCompressionConfig, PyMeteredStorage,
    PyObjectStoreConfig, PyPublishOutcome, PyRepoUpdateRetryConfig, PyRepositoryConfig,
    PyS3Credentials, PyS3Options, PyS3StaticCredentials, PyStorage,
    PyStorageConcurrencySettings, PyStorageObjectInfo, PyStorageRetriesSettings,
    PyStorageSettings, PyStorageTimeoutSettings, PyVirtualChunkContainer,
};
use config::{
    PyManifestSplitCondition, PyManifestSplitDimCondition, PyManifestSplittingConfig,
};
use conflicts::{
    PyBasicConflictSolver, PyConflict, PyConflictDetector, PyConflictSolver,
    PyConflictType, PyVersionSelection,
};
use display::PyAncestryGraph;
use errors::{
    _all_error_kinds, IcechunkError, PyCommitDurableButRepositoryForkedError,
    PyConflictError, PyMergeFailedError, PyRebaseFailedError, PyRepositoryForkedError,
    PyUpdateDurableButRepositoryForkedError,
};
use icechunk::format::format_constants::SpecVersionBin;
use merge::{
    PyCause, PyChunkResolution, PyChunksResolution, PyMetadataResolution,
    PyNodeResolution, PySide,
};
use pyo3::prelude::*;
use pyo3::types::PyMapping;
use pyo3::wrap_pyfunction;
use repository::{
    PyDiff, PyFeatureFlag, PyGCSummary, PyManifestFileInfo, PyRepoAvailability,
    PyRepoStatus, PyRepository, PySnapshotInfo, PySpecVersion, PyUpdate, PyUpdateType,
};
use session::{ChunkType, PySession, PySessionMode};
use stats::PyChunkStorageStats;
use store::{NativeChunkSpec, PyStore, VirtualChunkSpec};

#[cfg(feature = "cli")]
use clap::Parser as _;
#[cfg(feature = "cli")]
use icechunk::cli::interface::{IcechunkCLI, run_cli};

#[cfg(feature = "cli")]
#[pyfunction]
#[expect(clippy::exit)] // CLI entrypoint must exit the process on error
fn cli_entrypoint(py: Python<'_>) -> PyResult<()> {
    let sys = py.import("sys")?;
    let args: Vec<String> = sys.getattr("argv")?.extract()?;
    match IcechunkCLI::try_parse_from(args.clone()) {
        Ok(cli_args) => pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
            if let Err(e) = run_cli(cli_args).await {
                eprintln!("{e}");
                std::process::exit(1);
            }
            Ok(())
        }),
        Err(e) => {
            if e.use_stderr() {
                eprintln!("{e}");
                std::process::exit(e.exit_code());
            } else {
                println!("{e}");
                Ok(())
            }
        }
    }
}

#[cfg(not(feature = "cli"))]
#[pyfunction]
fn cli_entrypoint(_py: Python<'_>) -> PyResult<()> {
    println!("Must install the optional `cli` feature to use the Icechunk CLI.");
    Ok(())
}

fn log_filters_from_env(py: Python<'_>) -> PyResult<Option<String>> {
    let os = py.import("os")?;
    let environ = os.getattr("environ")?;
    let environ: &Bound<'_, PyMapping> = environ.cast()?;
    let value = environ.get_item("ICECHUNK_LOG").ok().and_then(|v| v.extract().ok());
    Ok(value)
}

#[pyfunction]
fn initialize_logs(py: Python<'_>) -> PyResult<()> {
    if env::var("ICECHUNK_NO_LOGS").is_err() {
        let log_filter_directive = log_filters_from_env(py)?;
        // The OTLP exporter must be built inside a Tokio runtime
        // Bind it to Icechunk's long-lived global runtime so it lives for the life of the process
        // and can flush the last spans on shutdown
        let _rt_guard = pyo3_async_runtimes::tokio::get_runtime().enter();
        let destination = env::var("ICECHUNK_LOG_DESTINATION").ok();
        python_logs::initialize(py, log_filter_directive, destination.as_deref())?;

        // The final span batch must be flushed before process shutdown
        register_telemetry_shutdown(py)?;
    }
    Ok(())
}

/// Flush and shut down OpenTelemetry trace export. A no-op unless the library
/// was built with the `otel` feature and an OTLP endpoint was configured.
#[pyfunction]
fn shutdown_telemetry() {
    icechunk::shutdown_telemetry();
}

fn register_telemetry_shutdown(py: Python<'_>) -> PyResult<()> {
    let atexit = py.import("atexit")?;
    let shutdown = wrap_pyfunction!(shutdown_telemetry, py)?;
    atexit.call_method1("register", (shutdown,))?;
    Ok(())
}

fn check_filter_for_misspellings(filter: &str) {
    filter
        .split(',')
        .filter_map(|part| {
            let trimmed = part.trim();
            // Extract and validate module name from "module:level" format
            let module = trimmed.find(':').and_then(|idx| {
                let module = &trimmed[..idx];
                (!module.is_empty()).then_some(module)
            })?;

            // Get base module name (before "::") and check if it's a likely misspelling
            let base_module = module.split("::").next().unwrap_or(module);
            let distance = strsim::levenshtein("icechunk", base_module);

            (distance > 0 && distance <= 2 && base_module.len() >= 6).then(|| {
                base_module.chars().filter(|c| !c.is_control()).collect::<String>()
            })
        })
        .for_each(|sanitized| {
            eprintln!(
                "WARNING: Did you mean 'icechunk' instead of '{sanitized}' in log filter?"
            );
        });
}

#[pyfunction]
fn set_logs_filter(py: Python<'_>, log_filter_directive: Option<String>) -> PyResult<()> {
    let log_filter_directive =
        log_filter_directive.or_else(|| log_filters_from_env(py).ok().flatten());

    if let Some(ref filter) = log_filter_directive {
        check_filter_for_misspellings(filter);
    }

    python_logs::set_filter(log_filter_directive);
    Ok(())
}

#[pyfunction]
/// The spec version that this version of the Icechunk library
/// uses to write metadata files
fn spec_version() -> PySpecVersion {
    SpecVersionBin::current().into()
}

#[pyfunction]
/// The user-agent string sent with icechunk storage requests
fn user_agent() -> &'static str {
    icechunk::user_agent()
}

#[pyfunction]
#[pyo3(signature = (repo, *, dry_run = true, delete_unused_v1_files = true, prefetch_concurrency = None))]
fn _upgrade_icechunk_repository(
    py: Python<'_>,
    repo: &PyRepository,
    dry_run: bool,
    delete_unused_v1_files: bool,
    prefetch_concurrency: Option<usize>,
) -> PyResult<PyRepository> {
    repo.migrate_1_to_2(py, dry_run, delete_unused_v1_files, prefetch_concurrency)
}

fn pep440_version() -> String {
    let cargo_version = env!("CARGO_PKG_VERSION");
    cargo_version.replace("-rc.", "rc").replace("-alpha.", "a").replace("-beta.", "b")
}

/// The icechunk Python module implemented in Rust.
#[pymodule]
fn _icechunk_python(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_class::<PyRepository>()?;
    m.add_class::<PyRepositoryConfig>()?;
    m.add_class::<PySession>()?;
    m.add_class::<ChunkType>()?;
    m.add_class::<PySessionMode>()?;
    m.add_class::<PyStore>()?;
    m.add_class::<streams::PyAsyncCloseableIterator>()?;
    m.add_class::<PySnapshotInfo>()?;
    m.add_class::<PyAncestryGraph>()?;
    m.add_class::<PyManifestFileInfo>()?;
    m.add_class::<PyChunkStorageStats>()?;
    m.add_class::<PyConflictSolver>()?;
    m.add_class::<PyBasicConflictSolver>()?;
    m.add_class::<PyConflictDetector>()?;
    m.add_class::<PyVersionSelection>()?;
    m.add_class::<PySide>()?;
    m.add_class::<PyCause>()?;
    m.add_class::<PyNodeResolution>()?;
    m.add_class::<PyChunksResolution>()?;
    m.add_class::<PyChunkResolution>()?;
    m.add_class::<PyMetadataResolution>()?;
    m.add_class::<PyS3StaticCredentials>()?;
    m.add_class::<PyS3Credentials>()?;
    m.add_class::<PyGcsCredentials>()?;
    m.add_class::<PyGcsBearerCredential>()?;
    m.add_class::<PyGcsStaticCredentials>()?;
    m.add_class::<PyAzureRefreshableCredential>()?;
    m.add_class::<PyAzureCredentials>()?;
    m.add_class::<PyAzureStaticCredentials>()?;
    m.add_class::<PyCredentials>()?;
    m.add_class::<PyS3Options>()?;
    m.add_class::<PyChecksumAlgorithm>()?;
    m.add_class::<PyObjectStoreConfig>()?;
    m.add_class::<PyStorageObjectInfo>()?;
    m.add_class::<PyPublishOutcome>()?;
    m.add_class::<PyStorage>()?;
    m.add_class::<PyLatencyStorage>()?;
    m.add_class::<PyMeteredStorage>()?;
    m.add_class::<PyFilesystemStorage>()?;
    m.add_class::<PyVirtualChunkContainer>()?;
    m.add_class::<PyCompressionAlgorithm>()?;
    m.add_class::<PyCompressionConfig>()?;
    m.add_class::<PyAttribution>()?;
    m.add_class::<PyCachingConfig>()?;
    m.add_class::<PyStorageConcurrencySettings>()?;
    m.add_class::<PyStorageRetriesSettings>()?;
    m.add_class::<PyStorageTimeoutSettings>()?;
    m.add_class::<PyRepoUpdateRetryConfig>()?;
    m.add_class::<PyManifestPreloadConfig>()?;
    m.add_class::<PyManifestPreloadCondition>()?;
    m.add_class::<PyManifestConfig>()?;
    m.add_class::<PyManifestVirtualChunkLocationCompressionConfig>()?;
    m.add_class::<PyManifestSplitDimCondition>()?;
    m.add_class::<PyManifestSplitCondition>()?;
    m.add_class::<PyManifestSplittingConfig>()?;
    m.add_class::<PyStorageSettings>()?;
    m.add_class::<PyGCSummary>()?;
    m.add_class::<PyDiff>()?;
    m.add_class::<PyRepoAvailability>()?;
    m.add_class::<PyRepoStatus>()?;
    m.add_class::<PySpecVersion>()?;
    m.add_class::<PyUpdateType>()?;
    m.add_class::<PyUpdate>()?;
    m.add_class::<PyFeatureFlag>()?;
    m.add_class::<VirtualChunkSpec>()?;
    m.add_class::<NativeChunkSpec>()?;
    m.add_function(wrap_pyfunction!(initialize_logs, m)?)?;
    m.add_function(wrap_pyfunction!(set_logs_filter, m)?)?;
    m.add_function(wrap_pyfunction!(python_logs::set_logs_destination, m)?)?;
    m.add_function(wrap_pyfunction!(python_logs::flush_python_logs, m)?)?;
    m.add_function(wrap_pyfunction!(shutdown_telemetry, m)?)?;
    m.add_function(wrap_pyfunction!(spec_version, m)?)?;
    m.add_function(wrap_pyfunction!(user_agent, m)?)?;
    m.add_function(wrap_pyfunction!(cli_entrypoint, m)?)?;
    m.add_function(wrap_pyfunction!(_upgrade_icechunk_repository, m)?)?;
    m.add("__version__", pep440_version())?;

    // Exceptions
    m.add("IcechunkError", py.get_type::<IcechunkError>())?;
    m.add("ConflictError", py.get_type::<PyConflictError>())?;
    m.add("RebaseFailedError", py.get_type::<PyRebaseFailedError>())?;
    m.add("MergeFailedError", py.get_type::<PyMergeFailedError>())?;
    m.add("RepositoryForkedError", py.get_type::<PyRepositoryForkedError>())?;
    m.add(
        "UpdateDurableButRepositoryForkedError",
        py.get_type::<PyUpdateDurableButRepositoryForkedError>(),
    )?;
    m.add(
        "CommitDurableButRepositoryForkedError",
        py.get_type::<PyCommitDurableButRepositoryForkedError>(),
    )?;
    m.add_function(wrap_pyfunction!(_all_error_kinds, m)?)?;
    m.add_class::<PyConflictType>()?;
    m.add_class::<PyConflict>()?;

    Ok(())
}
