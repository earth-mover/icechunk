//! A transactional storage engine for Zarr.
//!
//! Icechunk provides version-controlled, transactional access to Zarr data on cloud
//! object storage. It adds a layer of indirection between Zarr keys and on-disk storage,
//! enabling:
//!
//! - **Serializable isolation** - Reads are isolated from concurrent writes and always
//!   use a committed snapshot. Writes are committed atomically and never partially visible.
//! - **Time travel** - Previous snapshots remain accessible after new ones are written.
//! - **Version control** - Repositories support branches (mutable) and tags (immutable)
//!   that reference snapshots.
//!
//! # Core concepts
//!
//! A **repository** contains a Zarr hierarchy (groups and arrays) with full version history.
//! Each update creates a new **snapshot** with a unique ID. **Branches** are mutable
//! references to snapshots (like Git branches), while **tags** are immutable references
//! (like Git tags). The default branch is `main`.
//!
//! # Key types
//!
//! - [`Repository`] - Handle to a versioned data store
//! - [`session::Session`] - Transaction context for reading/writing data
//! - [`Store`] - Zarr-compatible key-value interface backed by a Session
//!
//! # Architecture
//!
//! ```text
//! Repository ─creates─► Session
//!                           ├── ChangeSet (uncommitted modifications)
//!                           └── AssetManager (typed I/O with caching)
//!                                   └── Storage (S3, GCS, Azure, local, etc.)
//! ```
//!

#[cfg(feature = "shuttle")]
extern crate shuttle_tokio as tokio;

pub mod asset_manager;
pub mod change_set;
pub mod cli;
pub mod clock_drift;
pub mod compat;
pub mod config;
pub mod conflicts;
pub mod diff;
pub mod display;
pub mod error;
pub mod feature_flags;
pub mod ic3;
pub use icechunk_format as format;
pub mod inspect;
pub mod migrations;
pub mod ops;
pub mod refs;
pub mod repository;
pub mod rt;
pub mod session;
pub mod storage;
pub mod store;
#[cfg(test)]
pub mod strategies;
pub mod virtual_chunks;

pub use config::{Freshness, ObjectStoreConfig, RepositoryConfig};
pub use repository::Repository;
pub use storage::Attribution;
#[cfg(feature = "object-store-fs")]
pub use storage::new_local_filesystem_storage;
#[cfg(feature = "object-store-s3")]
pub use storage::new_s3_object_store_storage;
#[cfg(feature = "s3")]
pub use storage::new_s3_storage;
pub use storage::{ObjectStorage, Storage, StorageError, new_in_memory_storage};
pub use store::Store;

pub use icechunk_types::user_agent;
pub use icechunk_types::user_agent_product;

#[cfg(test)]
pub(crate) mod test_utils {
    #[expect(unused_imports)]
    use rstest::rstest;
    use rstest_reuse::{self, *};

    use std::sync::Arc;

    use bytes::Bytes;

    use crate::{
        Repository, Storage, asset_manager::AssetManager, format::Path, storage,
        storage::logging::LoggingStorage,
    };

    use crate::format::format_constants::SpecVersionBin;

    #[template]
    #[rstest]
    #[case::v1(SpecVersionBin::V1)]
    #[case::v2(SpecVersionBin::V2)]
    #[case::v3(SpecVersionBin::V3)]
    pub fn spec_version_cases(#[case] spec_version: SpecVersionBin) {}

    /// Tests of Icechunk 2 internals (manifests, tx logs, `Session::rebase`) not in V3.
    #[template]
    #[rstest]
    #[case::v1(SpecVersionBin::V1)]
    #[case::v2(SpecVersionBin::V2)]
    pub fn ic2_spec_version_cases(#[case] spec_version: SpecVersionBin) {}

    /// The tests that run on both spec versions 2 and 3.
    #[template]
    #[rstest]
    #[case::v2(SpecVersionBin::V2)]
    #[case::v3(SpecVersionBin::V3)]
    pub fn v2_and_v3(#[case] spec_version: SpecVersionBin) {}

    /// A minimal group `zarr.json`, compact with sorted keys as spec version 3 stores
    /// it, so it reads back byte-identical in every spec version.
    pub(crate) fn group_zarr_json() -> Bytes {
        Bytes::from_static(br#"{"attributes":{},"node_type":"group","zarr_format":3}"#)
    }

    /// A minimal array `zarr.json`, in the same form as [`group_zarr_json`].
    pub(crate) fn array_zarr_json() -> Bytes {
        Bytes::from_static(br#"{"attributes":{},"node_type":"array","zarr_format":3}"#)
    }

    /// A `zarr.json` of `node_type` with attribute `"tag": tag`, for tests that need
    /// distinct documents; same form as [`group_zarr_json`].
    pub(crate) fn tagged_zarr_json(node_type: &str, tag: &str) -> Bytes {
        let (node_type, tag) =
            (serde_json::Value::from(node_type), serde_json::Value::from(tag));
        format!(
            r#"{{"attributes":{{"tag":{tag}}},"node_type":{node_type},"zarr_format":3}}"#
        )
        .into()
    }

    /// A V2 repo whose history is `INITIAL -> c0 -> .. -> c4` on `main`, with a
    /// tag at `c2` and both a tag and a branch at `c4`, so the ancestries of
    /// the three refs converge.
    pub(crate) async fn repo_with_converging_refs(
        backend: &Arc<dyn Storage + Send + Sync>,
    ) -> Result<Repository, Box<dyn std::error::Error>> {
        let repo = Repository::create(Arc::clone(backend))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        for i in 0..5u32 {
            let mut session = repo.writable_session("main").await?;
            let path: Path = format!("/g{i}").as_str().try_into().unwrap();
            session
                .add_group(
                    path,
                    Bytes::from_static(br#"{"zarr_format":3,"node_type":"group"}"#),
                )
                .await?;
            let snap = session.commit("commit").max_concurrent_nodes(8).execute().await?;
            if i == 2 {
                repo.create_tag("mid", &snap).await?;
            }
            if i == 4 {
                repo.create_tag("tip", &snap).await?;
                repo.create_branch("other", &snap).await?;
            }
        }
        Ok(repo)
    }

    /// An `AssetManager` over `backend` that caches nothing, so every fetch
    /// reaches storage, paired with the [`LoggingStorage`] recording those
    /// fetches. For tests that count reads.
    pub(crate) fn logging_asset_manager(
        backend: &Arc<dyn Storage + Send + Sync>,
        storage_settings: storage::Settings,
        spec_version: SpecVersionBin,
    ) -> (Arc<LoggingStorage>, Arc<AssetManager>) {
        logging_asset_manager_inner(backend, storage_settings, spec_version, None)
    }

    /// Like [`logging_asset_manager`], but the wrapper claims native id-prefix
    /// listing whatever the backend says, so `AssetManager` takes the fan-out
    /// path instead of the single listing it uses for backends that only filter.
    pub(crate) fn fanning_out_logging_asset_manager(
        backend: &Arc<dyn Storage + Send + Sync>,
        storage_settings: storage::Settings,
        spec_version: SpecVersionBin,
    ) -> (Arc<LoggingStorage>, Arc<AssetManager>) {
        logging_asset_manager_inner(backend, storage_settings, spec_version, Some(true))
    }

    fn logging_asset_manager_inner(
        backend: &Arc<dyn Storage + Send + Sync>,
        storage_settings: storage::Settings,
        spec_version: SpecVersionBin,
        native_id_prefixes: Option<bool>,
    ) -> (Arc<LoggingStorage>, Arc<AssetManager>) {
        let logging = LoggingStorage::new(Arc::clone(backend));
        let logging = Arc::new(match native_id_prefixes {
            Some(native) => logging.with_native_id_prefixes(native),
            None => logging,
        });
        let logging_dyn: Arc<dyn Storage + Send + Sync> = Arc::clone(&logging) as _;
        let asset_manager = Arc::new(AssetManager::new_no_cache(
            logging_dyn,
            storage_settings,
            spec_version,
            1,
            100,
        ));
        (logging, asset_manager)
    }
}

mod private {
    /// Used to seal traits we don't want user code to implement, to maintain compatibility.
    /// See <https://rust-lang.github.io/api-guidelines/future-proofing.html#sealed-traits-protect-against-downstream-implementations-c-sealed>
    pub trait Sealed {}
}

#[cfg(feature = "logs")]
type BaseSubscriber = tracing_subscriber::layer::Layered<
    Option<
        Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync>,
    >,
    tracing_subscriber::Registry,
>;

#[cfg(feature = "logs")]
#[expect(clippy::type_complexity)]
static LOG_FILTER: std::sync::LazyLock<
    std::sync::Mutex<
        Option<
            tracing_subscriber::reload::Handle<
                tracing_subscriber::EnvFilter,
                tracing_subscriber::layer::Layered<
                    tracing_error::ErrorLayer<BaseSubscriber>,
                    BaseSubscriber,
                >,
            >,
        >,
    >,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(None));

/// The file a live [`LogRedirect`] sends the console layer's output to.
#[cfg(feature = "logs")]
static LOG_FILE: std::sync::RwLock<Option<std::sync::Arc<std::fs::File>>> =
    std::sync::RwLock::new(None);

/// Called with the level, the target and the message of each warning and error while
/// the console layer writes to a file, so a display can still show them. It runs
/// inside the tracing dispatch: it must not log.
#[cfg(feature = "logs")]
pub type LogAlerts = std::sync::Arc<dyn Fn(tracing::Level, &str, &str) + Send + Sync>;

/// The hook of the live [`LogRedirect`] whose file the console layer writes to.
#[cfg(feature = "logs")]
static LOG_ALERTS: std::sync::RwLock<Option<LogAlerts>> = std::sync::RwLock::new(None);

/// Passes warnings and errors to [`LOG_ALERTS`]. It sits under the console's filter,
/// so the hook gets exactly the warnings and errors the file gets.
#[cfg(feature = "logs")]
struct AlertLayer;

/// The `message` field of an event, else its first field as `name=value`.
#[cfg(feature = "logs")]
#[derive(Default)]
struct MessageVisitor {
    message: Option<String>,
    first: Option<String>,
}

#[cfg(feature = "logs")]
impl MessageVisitor {
    fn text(self) -> String {
        self.message.or(self.first).unwrap_or_default()
    }
}

#[cfg(feature = "logs")]
impl tracing::field::Visit for MessageVisitor {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else if self.first.is_none() {
            self.first = Some(format!("{}={value}", field.name()));
        }
    }

    fn record_debug(
        &mut self,
        field: &tracing::field::Field,
        value: &dyn std::fmt::Debug,
    ) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        } else if self.first.is_none() {
            self.first = Some(format!("{}={value:?}", field.name()));
        }
    }
}

#[cfg(feature = "logs")]
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AlertLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if *event.metadata().level() > tracing::Level::WARN {
            return;
        }
        let alerts = LOG_ALERTS
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(std::sync::Arc::clone);
        if let Some(alerts) = alerts {
            let mut message = MessageVisitor::default();
            event.record(&mut message);
            let metadata = event.metadata();
            alerts(*metadata.level(), metadata.target(), &message.text());
        }
    }
}

/// The writer of the console layer: the file of a live [`LogRedirect`], else stderr,
/// or stdout if `ICECHUNK_LOG_TO_STDOUT` is set.
#[cfg(feature = "logs")]
#[derive(Debug, Clone, Copy)]
struct ConsoleWriter {
    to_stdout: bool,
}

#[cfg(feature = "logs")]
#[derive(Debug)]
enum ConsoleOutput {
    File { file: std::sync::Arc<std::fs::File>, escape: Escape },
    Stdout(std::io::Stdout),
    Stderr(std::io::Stderr),
}

/// Where a writer is inside an ANSI escape sequence.
#[cfg(feature = "logs")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Escape {
    Text,
    Started,
    Sequence,
}

/// Appends `input` to `out` without its ANSI escape sequences: a file gets no colours.
#[cfg(feature = "logs")]
fn strip_ansi(state: &mut Escape, input: &[u8], out: &mut Vec<u8>) {
    for &byte in input {
        *state = match (*state, byte) {
            (Escape::Text, 0x1b) => Escape::Started,
            (Escape::Text, _) => {
                out.push(byte);
                Escape::Text
            }
            (Escape::Started, b'[') => Escape::Sequence,
            (Escape::Started, _) => Escape::Text,
            (Escape::Sequence, 0x40..=0x7e) => Escape::Text,
            (Escape::Sequence, _) => Escape::Sequence,
        };
    }
}

#[cfg(feature = "logs")]
impl std::io::Write for ConsoleOutput {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            ConsoleOutput::File { file, escape } => {
                let mut plain = Vec::with_capacity(buf.len());
                strip_ansi(escape, buf, &mut plain);
                let mut file: &std::fs::File = file;
                file.write_all(&plain)?;
                Ok(buf.len())
            }
            ConsoleOutput::Stdout(out) => out.write(buf),
            ConsoleOutput::Stderr(out) => out.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ConsoleOutput::File { file, .. } => {
                let mut file: &std::fs::File = file;
                file.flush()
            }
            ConsoleOutput::Stdout(out) => out.flush(),
            ConsoleOutput::Stderr(out) => out.flush(),
        }
    }
}

#[cfg(feature = "logs")]
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for ConsoleWriter {
    type Writer = ConsoleOutput;

    fn make_writer(&'a self) -> Self::Writer {
        let file = LOG_FILE
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(std::sync::Arc::clone);
        match file {
            Some(file) => ConsoleOutput::File { file, escape: Escape::Text },
            None if self.to_stdout => ConsoleOutput::Stdout(std::io::stdout()),
            None => ConsoleOutput::Stderr(std::io::stderr()),
        }
    }
}

/// The filter directive of the console layer. `None` when Icechunk's tracing is not
/// what the process logs through.
#[cfg(feature = "logs")]
pub fn log_directive() -> Option<String> {
    let guard = LOG_FILTER.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.as_ref()?.with_current(ToString::to_string).ok()
}

/// Gives the console layer the filter `directive`.
#[cfg(feature = "logs")]
fn set_log_filter(directive: &str) {
    let guard = LOG_FILTER.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(handle) = guard.as_ref()
        && let Err(err) = handle.reload(tracing_subscriber::EnvFilter::new(directive))
    {
        eprintln!("Error reloading log settings: {err}");
    }
}

#[cfg(feature = "logs")]
struct LiveRedirect {
    id: u64,
    file: Option<std::sync::Arc<std::fs::File>>,
    /// Only with a file.
    alerts: Option<LogAlerts>,
    directive: String,
}

#[cfg(feature = "logs")]
impl std::fmt::Debug for LiveRedirect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveRedirect")
            .field("id", &self.id)
            .field("file", &self.file)
            .field("alerts", &self.alerts.as_ref().map(|_| "hook"))
            .field("directive", &self.directive)
            .finish()
    }
}

/// The live redirects, oldest first. The console writes to the file of the newest one
/// that has a file and filters with the directive of the newest one; with none live,
/// it has what it had when the oldest started.
#[cfg(feature = "logs")]
#[derive(Debug)]
struct Redirects {
    next_id: u64,
    base_file: Option<std::sync::Arc<std::fs::File>>,
    base_directive: Option<String>,
    live: Vec<LiveRedirect>,
}

#[cfg(feature = "logs")]
static REDIRECTS: std::sync::Mutex<Redirects> = std::sync::Mutex::new(Redirects {
    next_id: 0,
    base_file: None,
    base_directive: None,
    live: Vec::new(),
});

#[cfg(feature = "logs")]
impl Redirects {
    fn lock() -> std::sync::MutexGuard<'static, Self> {
        REDIRECTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Adds a redirect and applies it. `None` when the process doesn't log through
    /// Icechunk's tracing.
    fn push(
        &mut self,
        file: Option<std::sync::Arc<std::fs::File>>,
        alerts: Option<LogAlerts>,
        directive: &str,
    ) -> Option<u64> {
        let current = log_directive()?;
        if self.live.is_empty() {
            self.base_directive = Some(current);
            self.base_file = LOG_FILE
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
        }
        let id = self.next_id;
        self.next_id += 1;
        self.live.push(LiveRedirect {
            id,
            file,
            alerts,
            directive: directive.to_string(),
        });
        self.apply_file();
        set_log_filter(directive);
        Some(id)
    }

    fn remove(&mut self, id: u64) {
        let Some(position) = self.live.iter().position(|redirect| redirect.id == id)
        else {
            return;
        };
        let was_newest = position + 1 == self.live.len();
        self.live.remove(position);
        self.apply_file();
        if was_newest {
            let directive = match self.live.last() {
                Some(newest) => Some(newest.directive.clone()),
                None => self.base_directive.take(),
            };
            if let Some(directive) = directive {
                set_log_filter(&directive);
            }
        }
        if self.live.is_empty() {
            self.base_file = None;
        }
    }

    /// The file and the alert hook of the newest live redirect that has a file.
    fn apply_file(&self) {
        let newest = self.live.iter().rev().find(|redirect| redirect.file.is_some());
        let file = newest
            .and_then(|redirect| redirect.file.clone())
            .or_else(|| self.base_file.clone());
        let alerts = newest.and_then(|redirect| redirect.alerts.clone());
        *LOG_FILE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = file;
        *LOG_ALERTS.write().unwrap_or_else(std::sync::PoisonError::into_inner) = alerts;
    }
}

/// While it lives, the console layer writes to a file, or filters with another
/// directive, or both. Redirects may overlap and be dropped in any order: the newest
/// live one decides; when the last one is dropped, logging goes back to what it was
/// when the first one started.
#[cfg(feature = "logs")]
#[derive(Debug)]
#[must_use = "logging goes back to where it was when the redirect is dropped"]
pub struct LogRedirect {
    /// The entry in `REDIRECTS`; `None` when this redirect changed nothing.
    id: Option<u64>,
}

#[cfg(feature = "logs")]
impl LogRedirect {
    /// Sends the console layer's output to `path`, appending, with `directive` as its
    /// filter. Initializes tracing if the process has no subscriber yet.
    ///
    /// When the process logs through a subscriber that is not Icechunk's, nothing
    /// changes, no file is created and [`LogRedirect::is_active`] is false.
    pub fn to_file(path: &std::path::Path, directive: &str) -> std::io::Result<Self> {
        Self::open(path, directive, None)
    }

    /// [`LogRedirect::to_file`], and while the file is the console's, `alerts` is
    /// called for each warning and error.
    pub fn to_file_with_alerts(
        path: &std::path::Path,
        directive: &str,
        alerts: LogAlerts,
    ) -> std::io::Result<Self> {
        Self::open(path, directive, Some(alerts))
    }

    fn open(
        path: &std::path::Path,
        directive: &str,
        alerts: Option<LogAlerts>,
    ) -> std::io::Result<Self> {
        let no_subscriber = tracing::dispatcher::get_default(|dispatch| {
            dispatch.is::<tracing::subscriber::NoSubscriber>()
        });
        if no_subscriber {
            initialize_tracing(None);
        }
        if log_directive().is_none() {
            return Ok(Self { id: None });
        }
        let file = std::sync::Arc::new(
            std::fs::OpenOptions::new().create(true).append(true).open(path)?,
        );
        Ok(Self { id: Redirects::lock().push(Some(file), alerts, directive) })
    }

    /// Changes only the filter of the console layer. Does nothing when the process
    /// doesn't log through Icechunk's tracing.
    pub fn with_filter(directive: &str) -> Self {
        Self { id: Redirects::lock().push(None, None, directive) }
    }

    /// Whether this redirect changed anything.
    pub fn is_active(&self) -> bool {
        self.id.is_some()
    }
}

#[cfg(feature = "logs")]
impl Drop for LogRedirect {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            Redirects::lock().remove(id);
        }
    }
}

/// Holds the OTLP tracer provider so spans can be flushed at shutdown.
#[cfg(feature = "otel")]
static TRACER_PROVIDER: std::sync::OnceLock<opentelemetry_sdk::trace::SdkTracerProvider> =
    std::sync::OnceLock::new();

/// Set once `shutdown_telemetry` has run, so repeated calls are a no-op.
#[cfg(feature = "otel")]
static TELEMETRY_SHUTDOWN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Build the OTLP span exporter and tracer when an endpoint is configured.
///
/// Returns `None` when no endpoint env var is set (export disabled) or when the
/// exporter fails to build. The icechunk-specific `ICECHUNK_OTLP_ENDPOINT` takes
/// precedence over the standard `OTEL_EXPORTER_OTLP_ENDPOINT`, so a global
/// collector can be overridden just for icechunk.
///
/// Must be called from within a Tokio runtime context: the tonic channel spawns
/// a background driver task on the current runtime, which must stay alive for
/// spans to be exported and flushed.
#[cfg(feature = "otel")]
fn build_otel_tracer() -> Option<opentelemetry_sdk::trace::SdkTracer> {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::{SpanExporter, WithExportConfig as _};
    use opentelemetry_sdk::{Resource, trace::SdkTracerProvider};

    let endpoint = std::env::var("ICECHUNK_OTLP_ENDPOINT")
        .or_else(|_| std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT"))
        .ok()?;

    let exporter =
        match SpanExporter::builder().with_tonic().with_endpoint(endpoint).build() {
            Ok(exporter) => exporter,
            Err(err) => {
                eprintln!("Error building OpenTelemetry exporter: {err}");
                return None;
            }
        };

    let service_name = std::env::var("ICECHUNK_OTEL_SERVICE_NAME")
        .or_else(|_| std::env::var("OTEL_SERVICE_NAME"))
        .unwrap_or_else(|_| "icechunk".to_string());
    let resource = Resource::builder().with_service_name(service_name).build();
    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();

    let tracer = provider.tracer("icechunk");
    // Keep the provider alive so `shutdown_telemetry` can flush it.
    let _ = TRACER_PROVIDER.set(provider);
    Some(tracer)
}

/// The filter controlling which spans are exported over OTLP. Fixed at startup.
#[cfg(feature = "otel")]
fn otel_export_filter() -> tracing_subscriber::EnvFilter {
    // TODO: allow changing this at runtime
    std::env::var("ICECHUNK_OTEL_FILTER")
        .ok()
        .map(tracing_subscriber::EnvFilter::new)
        .unwrap_or_else(|| tracing_subscriber::EnvFilter::new("icechunk=info"))
}

/// Flush and shut down the OpenTelemetry exporter, if one is active.
///
/// Call before process exit so the final batch of spans is exported. Idempotent,
/// and a no-op when the `otel` feature is disabled or no exporter was started.
#[cfg(feature = "otel")]
pub fn shutdown_telemetry() {
    use std::sync::atomic::Ordering;
    if TELEMETRY_SHUTDOWN.swap(true, Ordering::SeqCst) {
        return;
    }
    if let Some(provider) = TRACER_PROVIDER.get()
        && let Err(err) = provider.shutdown()
    {
        eprintln!("Error shutting down telemetry: {err}");
    }
}

/// No-op operation for callers with otel feature disabled
#[cfg(not(feature = "otel"))]
pub fn shutdown_telemetry() {}

/// Parses `log_filter_directive`.
/// If it is `None`, reads `ICECHUNK_LOG` with a `warn` default.
#[cfg(feature = "logs")]
pub fn log_filter(log_filter_directive: Option<&str>) -> tracing_subscriber::EnvFilter {
    use tracing::Level;
    use tracing_subscriber::EnvFilter;

    log_filter_directive.map(EnvFilter::new).unwrap_or_else(|| {
        EnvFilter::from_env("ICECHUNK_LOG").add_directive(Level::WARN.into())
    })
}

#[cfg(feature = "logs")]
pub fn initialize_tracing(log_filter_directive: Option<&str>) {
    initialize_tracing_with_layer(log_filter_directive, None);
}

/// Does [`initialize_tracing`]. The first call also puts `layer` at the stack bottom.
/// Later calls only reload the console filter and drop `layer`.
#[cfg(feature = "logs")]
pub fn initialize_tracing_with_layer(
    log_filter_directive: Option<&str>,
    layer: Option<
        Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync>,
    >,
) {
    use tracing_error::ErrorLayer;
    use tracing_subscriber::{
        Layer as _, Registry, layer::SubscriberExt as _, reload,
        util::SubscriberInitExt as _,
    };

    // We have two Layers. One keeps track of the spans to feed the ICError instances.
    // The other writes human-readable logs to the console (stderr by default, or
    // stdout if ICECHUNK_LOG_TO_STDOUT is set, or the file of a live `LogRedirect`).
    // Filtering only applies to the second Layer.

    let filter = log_filter(log_filter_directive);
    match LOG_FILTER.lock() {
        Ok(mut guard) => match guard.as_ref() {
            Some(handle) => {
                if let Err(err) = handle.reload(filter) {
                    eprintln!("Error reloading log settings: {err}");
                }
            }
            None => {
                let (filter, handle) = reload::Layer::new(filter);
                *guard = Some(handle);

                let writer = ConsoleWriter {
                    to_stdout: std::env::var("ICECHUNK_LOG_TO_STDOUT").is_ok(),
                };
                let console_layer = tracing_subscriber::fmt::layer()
                    .pretty()
                    .with_writer(writer)
                    .and_then(AlertLayer)
                    .with_filter(filter);

                let error_span_layer = ErrorLayer::default();

                // Appended last so the console filter's `S` type — and thus the
                // `LOG_FILTER` reload handle stored above — is unchanged. A `None`
                // layer is a no-op, so "OTel disabled" needs no separate path.
                #[cfg(feature = "otel")]
                let otel_layer = build_otel_tracer().map(|tracer| {
                    tracing_opentelemetry::OpenTelemetryLayer::new(tracer)
                        .with_filter(otel_export_filter())
                });
                #[cfg(not(feature = "otel"))]
                let otel_layer: Option<
                    tracing_subscriber::layer::Identity,
                > = None;

                if let Err(err) = Registry::default()
                    .with(layer)
                    .with(error_span_layer)
                    .with(console_layer)
                    .with(otel_layer)
                    .try_init()
                {
                    eprintln!("Error initializing logs: {err}");
                }
            }
        },
        Err(err) => {
            eprintln!("Error setting up logs: {err}");
        }
    }
}

/// Each test changes the process's subscriber, so each needs a process of its own.
/// `just test` (cargo-nextest) gives that; under plain `cargo test` they do nothing.
#[cfg(all(test, feature = "logs"))]
mod log_redirect_tests {
    use std::{fs, panic::catch_unwind};

    use tracing::{info, warn};

    use super::{
        Escape, LogAlerts, LogRedirect, initialize_tracing, log_directive, strip_ansi,
    };

    fn own_process() -> bool {
        std::env::var_os("NEXTEST").is_some()
    }

    #[test]
    fn ansi_sequences_are_stripped() {
        let mut state = Escape::Text;
        let mut out = Vec::new();
        strip_ansi(&mut state, b"\x1b[2m2026-12-07\x1b[0m \x1b[33m WARN\x1b", &mut out);
        strip_ansi(&mut state, b"[0m done", &mut out);
        assert_eq!(String::from_utf8(out).unwrap(), "2026-12-07  WARN done");
        assert_eq!(state, Escape::Text);
    }

    #[test]
    fn events_go_to_the_file_and_come_back() {
        if !own_process() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.log");
        initialize_tracing(Some("warn"));
        assert_eq!(log_directive().as_deref(), Some("warn"));

        let redirect = LogRedirect::to_file(&path, "warn,icechunk=info").unwrap();
        assert!(redirect.is_active());
        info!("written to the file");
        warn!("a warning in the file");
        drop(redirect);

        assert_eq!(log_directive().as_deref(), Some("warn"));
        info!("filtered out again");
        warn!("back on the console");

        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("written to the file"));
        assert!(text.contains("a warning in the file"));
        assert!(!text.contains("filtered out again"));
        assert!(!text.contains("back on the console"));
        assert!(!text.contains('\u{1b}'));
    }

    #[test]
    fn to_file_initializes_tracing() {
        if !own_process() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.log");
        assert_eq!(log_directive(), None);
        let redirect = LogRedirect::to_file(&path, "info").unwrap();
        assert!(redirect.is_active());
        info!("first event");
        drop(redirect);
        assert!(log_directive().is_some());
        assert!(fs::read_to_string(&path).unwrap().contains("first event"));
    }

    #[test]
    fn a_panic_restores_logging() {
        if !own_process() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.log");
        initialize_tracing(Some("error"));
        let unwound = catch_unwind(|| {
            let _redirect = LogRedirect::to_file(&path, "info").unwrap();
            info!("before the panic");
            panic!("the upgrade failed");
        });
        assert!(unwound.is_err());
        assert_eq!(log_directive().as_deref(), Some("error"));
        tracing::error!("after the panic");
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("before the panic"));
        assert!(!text.contains("after the panic"));
    }

    #[test]
    fn redirects_nest() {
        if !own_process() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let (outer_path, inner_path) =
            (dir.path().join("outer.log"), dir.path().join("inner.log"));
        initialize_tracing(Some("warn"));
        let outer = LogRedirect::to_file(&outer_path, "info").unwrap();
        let inner = LogRedirect::to_file(&inner_path, "debug").unwrap();
        info!("to the inner file");
        drop(inner);
        assert_eq!(log_directive().as_deref(), Some("info"));
        info!("to the outer file");
        drop(outer);
        assert_eq!(log_directive().as_deref(), Some("warn"));
        assert!(fs::read_to_string(&inner_path).unwrap().contains("to the inner file"));
        let outer_text = fs::read_to_string(&outer_path).unwrap();
        assert!(outer_text.contains("to the outer file"));
        assert!(!outer_text.contains("to the inner file"));
    }

    #[test]
    fn with_filter_changes_only_the_filter() {
        if !own_process() {
            return;
        }
        assert!(!LogRedirect::with_filter("info").is_active());
        initialize_tracing(Some("warn"));
        let redirect = LogRedirect::with_filter("off,icechunk=info");
        assert!(redirect.is_active());
        assert_eq!(log_directive().as_deref(), Some("icechunk=info,off"));
        drop(redirect);
        assert_eq!(log_directive().as_deref(), Some("warn"));
    }

    #[test]
    fn another_subscriber_is_left_alone() {
        if !own_process() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.log");
        tracing::subscriber::set_global_default(tracing_subscriber::registry()).unwrap();
        let redirect = LogRedirect::to_file(&path, "info").unwrap();
        assert!(!redirect.is_active());
        assert!(!path.exists());
        assert_eq!(log_directive(), None);
    }

    #[test]
    fn redirects_dropped_out_of_order() {
        if !own_process() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let (older_path, newer_path) =
            (dir.path().join("older.log"), dir.path().join("newer.log"));
        initialize_tracing(Some("warn"));
        let older = LogRedirect::to_file(&older_path, "info").unwrap();
        let newer = LogRedirect::to_file(&newer_path, "debug").unwrap();
        drop(older);
        assert_eq!(log_directive().as_deref(), Some("debug"));
        tracing::debug!("the newer redirect still holds");
        drop(newer);
        assert_eq!(log_directive().as_deref(), Some("warn"));
        warn!("back on the console");

        let newer_text = fs::read_to_string(&newer_path).unwrap();
        assert!(newer_text.contains("the newer redirect still holds"));
        assert!(!newer_text.contains("back on the console"));
        let older_text = fs::read_to_string(&older_path).unwrap();
        assert!(!older_text.contains("the newer redirect still holds"));
        assert!(!older_text.contains("back on the console"));
    }

    #[test]
    fn a_filter_redirect_keeps_an_older_file_and_outlives_it() {
        if !own_process() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.log");
        initialize_tracing(Some("warn"));
        let to_file = LogRedirect::to_file(&path, "info").unwrap();
        let filter = LogRedirect::with_filter("debug");
        tracing::debug!("to the file under the newer filter");
        drop(to_file);
        assert_eq!(log_directive().as_deref(), Some("debug"));
        tracing::debug!("on the console under the newer filter");
        drop(filter);
        assert_eq!(log_directive().as_deref(), Some("warn"));

        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("to the file under the newer filter"));
        assert!(!text.contains("on the console under the newer filter"));
    }

    #[test]
    fn warnings_reach_the_alert_hook_while_the_file_is_live() {
        if !own_process() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("upgrade.log");
        initialize_tracing(Some("warn"));
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::clone(&seen);
        let alerts: LogAlerts = std::sync::Arc::new(move |level, target, message| {
            sink.lock().unwrap().push((level, target.to_string(), message.to_string()));
        });
        let redirect =
            LogRedirect::to_file_with_alerts(&path, "info,filtered=error", alerts)
                .unwrap();
        info!("not an alert");
        warn!(target: "icechunk::storage", "retried a request");
        warn!(target: "filtered", "not in the file, not an alert");
        warn!(target: "icechunk::storage", status = 503);
        tracing::error!(target: "icechunk::storage", error = %"throttled");
        let warn = tracing::Level::WARN;
        let storage = "icechunk::storage".to_string();
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (warn, storage.clone(), "retried a request".to_string()),
                (warn, storage.clone(), "status=503".to_string()),
                (tracing::Level::ERROR, storage, "error=throttled".to_string()),
            ]
        );
        seen.lock().unwrap().clear();
        drop(redirect);
        tracing::error!("after the redirect");
        assert!(seen.lock().unwrap().is_empty());
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("retried a request"));
        assert!(!text.contains("after the redirect"));
    }
}
