//! Core storage trait and shared types.

use chrono::{DateTime, Utc};
use core::fmt;
use futures::{
    Stream, StreamExt as _, TryStreamExt as _,
    future::ready,
    stream::{self, BoxStream, FuturesOrdered},
};
use icechunk_format::format_constants::SpecVersionBin;
use itertools::Itertools as _;
use serde::{Deserialize, Serialize};
use std::{
    cmp::{max, min},
    ffi::OsString,
    fmt::Display,
    iter,
    num::{NonZeroU16, NonZeroU64},
    ops::Range,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::io::AsyncBufRead;
use tokio_util::io::StreamReader;
use tracing::{instrument, warn};

use bytes::Bytes;
use thiserror::Error;

use crate::ICError;
use crate::attribution::{AttributionLabels, RequestAttribution, UNATTRIBUTED_LABELS};
use crate::sealed;

/// Storage operation error types.
#[derive(Debug, Error)]
pub enum StorageErrorKind {
    #[error("object not found")]
    ObjectNotFound,
    #[error("access denied: {0}")]
    AccessDenied(String),
    #[error("bad object store prefix {0:?}")]
    BadPrefix(OsString),
    #[error("object store error {0}")]
    ObjectStore(#[from] Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("I/O error: {0}")]
    IOError(#[from] std::io::Error),
    #[error("storage configuration error: {0}")]
    R2ConfigurationError(String),
    #[error("error parsing URL: {url:?}")]
    CannotParseUrl {
        #[source]
        cause: url::ParseError,
        url: String,
    },
    #[error("Redirect Storage error: {0}")]
    BadRedirect(String),
    /// The store asked us to slow down (S3 `SlowDown` / HTTP 503 / 429). Retry with backoff.
    #[error("storage throttled the request: {code}: {message}")]
    Throttled { code: String, message: String },
    /// A [`Storage::confirm`] needs a directory fsync and the filesystem refuses it
    /// (`EINVAL`, `ENOSYS`, `ENOTSUP`).
    #[error(
        "this filesystem doesn't support directory fsync, so commits can't be made durable on it"
    )]
    DirectoryFsyncUnsupported,
    #[error("storage error: {0}")]
    Other(String),
}

impl StorageErrorKind {
    pub fn is_throttled(&self) -> bool {
        matches!(self, StorageErrorKind::Throttled { .. })
    }
}

pub type StorageError = ICError<StorageErrorKind>;

pub type StorageResult<A> = Result<A, StorageError>;

pub fn obj_store_error_res<T>(
    err: impl std::error::Error + Send + Sync + 'static,
) -> StorageResult<T> {
    Err(obj_store_error(err))
}

pub fn obj_store_error(
    err: impl std::error::Error + Send + Sync + 'static,
) -> StorageError {
    StorageError::capture(StorageErrorKind::ObjectStore(Box::new(err)))
}

pub fn obj_not_found_res<T>() -> StorageResult<T> {
    Err(StorageError::capture(StorageErrorKind::ObjectNotFound))
}

pub fn other_error(s: impl Into<String>) -> StorageError {
    StorageError::capture(StorageErrorKind::Other(s.into()))
}

/// The store refused the request and asked for a lower request rate.
pub fn throttled_error(
    code: impl Into<String>,
    message: impl Into<String>,
) -> StorageError {
    StorageError::capture(StorageErrorKind::Throttled {
        code: code.into(),
        message: message.into(),
    })
}

#[derive(Debug)]
pub struct ListInfo<A> {
    pub id: A,
    pub created_at: DateTime<Utc>,
    pub size_bytes: u64,
}

pub use icechunk_types::ETag;
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Default)]
pub struct Generation(pub String);

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone)]
pub struct VersionInfo {
    pub etag: Option<ETag>,
    pub generation: Option<Generation>,
}

impl VersionInfo {
    pub fn for_creation() -> Self {
        Self { etag: None, generation: None }
    }

    pub fn from_etag_only(etag: String) -> Self {
        Self { etag: Some(ETag(etag)), generation: None }
    }

    pub fn is_create(&self) -> bool {
        self.etag.is_none() && self.generation.is_none()
    }

    pub fn etag(&self) -> Option<&String> {
        self.etag.as_ref().map(|e| &e.0)
    }

    pub fn generation(&self) -> Option<&String> {
        self.generation.as_ref().map(|e| &e.0)
    }
}

impl Display for VersionInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (&self.etag, &self.generation) {
            (Some(etag), Some(generation)) => {
                write!(f, "etag={}, generation={}", etag.0, generation.0)
            }
            (Some(etag), None) => write!(f, "etag={}", etag.0),
            (None, Some(generation)) => write!(f, "generation={}", generation.0),
            (None, None) => write!(f, "new"),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Copy, Default)]
pub struct RetriesSettings {
    pub max_tries: Option<NonZeroU16>,
    pub initial_backoff_ms: Option<u32>,
    pub max_backoff_ms: Option<u32>,
}

impl RetriesSettings {
    pub fn max_tries(&self) -> NonZeroU16 {
        self.max_tries.unwrap_or_else(|| NonZeroU16::new(10).unwrap_or(NonZeroU16::MIN))
    }

    pub fn initial_backoff_ms(&self) -> u32 {
        self.initial_backoff_ms.unwrap_or(100)
    }

    pub fn max_backoff_ms(&self) -> u32 {
        self.max_backoff_ms.unwrap_or(3 * 60 * 1000)
    }

    pub fn merge(&self, other: Self) -> Self {
        Self {
            max_tries: other.max_tries.or(self.max_tries),
            initial_backoff_ms: other.initial_backoff_ms.or(self.initial_backoff_ms),
            max_backoff_ms: other.max_backoff_ms.or(self.max_backoff_ms),
        }
    }
}

/// Request timeouts in milliseconds. `None` keeps the client default and
/// `Some(0)` disables the timeout.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Copy, Default)]
pub struct TimeoutSettings {
    pub connect_timeout_ms: Option<u32>,
    pub read_timeout_ms: Option<u32>,
    pub operation_timeout_ms: Option<u32>,
    pub operation_attempt_timeout_ms: Option<u32>,
}

/// A [`TimeoutSettings`] field, decoded.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Timeout {
    /// Use the client default.
    Unset,
    Disabled,
    After(Duration),
}

impl From<Option<u32>> for Timeout {
    fn from(ms: Option<u32>) -> Self {
        match ms {
            None => Timeout::Unset,
            Some(0) => Timeout::Disabled,
            Some(ms) => Timeout::After(Duration::from_millis(ms.into())),
        }
    }
}

impl TimeoutSettings {
    pub fn connect_timeout(&self) -> Timeout {
        self.connect_timeout_ms.into()
    }

    pub fn read_timeout(&self) -> Timeout {
        self.read_timeout_ms.into()
    }

    pub fn operation_timeout(&self) -> Timeout {
        self.operation_timeout_ms.into()
    }

    pub fn operation_attempt_timeout(&self) -> Timeout {
        self.operation_attempt_timeout_ms.into()
    }

    pub fn merge(&self, other: Self) -> Self {
        Self {
            connect_timeout_ms: other.connect_timeout_ms.or(self.connect_timeout_ms),
            read_timeout_ms: other.read_timeout_ms.or(self.read_timeout_ms),
            operation_timeout_ms: other
                .operation_timeout_ms
                .or(self.operation_timeout_ms),
            operation_attempt_timeout_ms: other
                .operation_attempt_timeout_ms
                .or(self.operation_attempt_timeout_ms),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Copy, Default)]
pub struct ConcurrencySettings {
    pub max_concurrent_requests_for_object: Option<NonZeroU16>,
    pub ideal_concurrent_request_size: Option<NonZeroU64>,
}

impl ConcurrencySettings {
    // AWS recommendations: https://docs.aws.amazon.com/whitepapers/latest/s3-optimizing-performance-best-practices/horizontal-scaling-and-request-parallelization-for-high-throughput.html
    // 8-16 MB requests
    // 85-90 MB/s per request
    // these numbers would saturate a 12.5 Gbps network

    pub fn max_concurrent_requests_for_object(&self) -> NonZeroU16 {
        self.max_concurrent_requests_for_object
            .unwrap_or_else(|| NonZeroU16::new(18).unwrap_or(NonZeroU16::MIN))
    }
    pub fn ideal_concurrent_request_size(&self) -> NonZeroU64 {
        self.ideal_concurrent_request_size.unwrap_or_else(|| {
            NonZeroU64::new(12 * 1024 * 1024).unwrap_or(NonZeroU64::MIN)
        })
    }

    pub fn merge(&self, other: Self) -> Self {
        Self {
            max_concurrent_requests_for_object: other
                .max_concurrent_requests_for_object
                .or(self.max_concurrent_requests_for_object),
            ideal_concurrent_request_size: other
                .ideal_concurrent_request_size
                .or(self.ideal_concurrent_request_size),
        }
    }
}

/// Configuration for storage operations (retries, concurrency, storage classes).
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Default)]
pub struct Settings {
    #[serde(default)]
    pub concurrency: Option<ConcurrencySettings>,

    #[serde(default)]
    pub retries: Option<RetriesSettings>,

    #[serde(default)]
    pub timeouts: Option<TimeoutSettings>,

    #[serde(default)]
    pub unsafe_use_conditional_update: Option<bool>,

    #[serde(default)]
    pub unsafe_use_conditional_create: Option<bool>,

    /// Whether to stamp objects with user metadata. Defaults to `true`.
    ///
    /// Disabling this while leaving `unsafe_use_conditional_*` enabled
    /// silently neutralises the lost-response recovery for conditional
    /// PUTs: the conditional headers still go out, but with no write-id
    /// stamped a transient PUT failure can surface as a spurious
    /// `NotOnLatestVersion` even when the write landed. Only disable for
    /// backends that genuinely don't support user metadata.
    #[serde(default)]
    pub unsafe_use_metadata: Option<bool>,

    #[serde(default)]
    pub storage_class: Option<String>,

    #[serde(default)]
    pub metadata_storage_class: Option<String>,

    #[serde(default)]
    pub chunks_storage_class: Option<String>,

    #[serde(default)]
    pub minimum_size_for_multipart_upload: Option<u64>,
}

static DEFAULT_CONCURRENCY: OnceLock<ConcurrencySettings> = OnceLock::new();
static DEFAULT_RETRIES: OnceLock<RetriesSettings> = OnceLock::new();

impl Settings {
    pub fn concurrency(&self) -> &ConcurrencySettings {
        self.concurrency
            .as_ref()
            .unwrap_or_else(|| DEFAULT_CONCURRENCY.get_or_init(Default::default))
    }

    pub fn retries(&self) -> &RetriesSettings {
        self.retries
            .as_ref()
            .unwrap_or_else(|| DEFAULT_RETRIES.get_or_init(Default::default))
    }

    pub fn timeouts(&self) -> Option<&TimeoutSettings> {
        self.timeouts.as_ref()
    }

    pub fn unsafe_use_conditional_create(&self) -> bool {
        self.unsafe_use_conditional_create.unwrap_or(true)
    }

    pub fn unsafe_use_conditional_update(&self) -> bool {
        self.unsafe_use_conditional_update.unwrap_or(true)
    }

    pub fn unsafe_use_metadata(&self) -> bool {
        self.unsafe_use_metadata.unwrap_or(true)
    }

    pub fn metadata_storage_class(&self) -> Option<&String> {
        self.metadata_storage_class.as_ref().or(self.storage_class.as_ref())
    }

    pub fn storage_class(&self) -> Option<&String> {
        self.storage_class.as_ref()
    }

    pub fn chunks_storage_class(&self) -> Option<&String> {
        self.chunks_storage_class.as_ref().or(self.storage_class.as_ref())
    }

    pub fn minimum_size_for_multipart_upload(&self) -> u64 {
        // per AWS  recommendation: 100 MB
        self.minimum_size_for_multipart_upload.unwrap_or(100 * 1024 * 1024)
    }

    pub fn merge(&self, other: Self) -> Self {
        Self {
            concurrency: match (&self.concurrency, other.concurrency) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(*c),
                (Some(mine), Some(theirs)) => Some(mine.merge(theirs)),
            },
            retries: match (&self.retries, other.retries) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(*c),
                (Some(mine), Some(theirs)) => Some(mine.merge(theirs)),
            },
            timeouts: match (&self.timeouts, other.timeouts) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(*c),
                (Some(mine), Some(theirs)) => Some(mine.merge(theirs)),
            },
            unsafe_use_conditional_create: match (
                &self.unsafe_use_conditional_create,
                other.unsafe_use_conditional_create,
            ) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(*c),
                (Some(_), Some(theirs)) => Some(theirs),
            },
            unsafe_use_conditional_update: match (
                &self.unsafe_use_conditional_update,
                other.unsafe_use_conditional_update,
            ) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(*c),
                (Some(_), Some(theirs)) => Some(theirs),
            },
            unsafe_use_metadata: match (
                &self.unsafe_use_metadata,
                other.unsafe_use_metadata,
            ) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(*c),
                (Some(_), Some(theirs)) => Some(theirs),
            },
            storage_class: match (&self.storage_class, other.storage_class) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(c.clone()),
                (Some(_), Some(theirs)) => Some(theirs),
            },
            metadata_storage_class: match (
                &self.metadata_storage_class,
                other.metadata_storage_class,
            ) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(c.clone()),
                (Some(_), Some(theirs)) => Some(theirs),
            },
            chunks_storage_class: match (
                &self.chunks_storage_class,
                other.chunks_storage_class,
            ) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(c.clone()),
                (Some(_), Some(theirs)) => Some(theirs),
            },
            minimum_size_for_multipart_upload: match (
                &self.minimum_size_for_multipart_upload,
                other.minimum_size_for_multipart_upload,
            ) {
                (None, None) => None,
                (None, Some(c)) => Some(c),
                (Some(c), None) => Some(*c),
                (Some(_), Some(theirs)) => Some(theirs),
            },
        }
    }
}

/// Everything a [`Storage`] implementation needs to know about the calling
/// context of a single operation.
#[derive(Debug, Clone, Copy)]
pub struct StorageContext<'a> {
    pub settings: &'a Settings,
    pub attribution: RequestAttribution<'a>,
}

impl<'a> StorageContext<'a> {
    pub fn new(settings: &'a Settings, attribution: RequestAttribution<'a>) -> Self {
        Self { settings, attribution }
    }

    /// A context for a request that is not about any node.
    pub fn without_node(settings: &'a Settings, labels: &'a AttributionLabels) -> Self {
        Self::new(settings, RequestAttribution::without_node(labels))
    }

    /// A context for code that drives a [`Storage`] directly, with no
    /// repository behind it: tests, examples, and tools that list or inspect
    /// a bucket. Requests carry only the icechunk product token.
    ///
    /// Anything that goes through a repository has labels and must use the
    /// asset manager's `storage_context` or [`StorageContext::without_node`]
    /// instead, so that no repository request goes out unattributed.
    pub fn unattributed(settings: &'a Settings) -> Self {
        Self::without_node(settings, &UNATTRIBUTED_LABELS)
    }
}

/// The condition for [`Storage::put_object_conditional`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutCondition<'a> {
    /// Write only if the object doesn't exist.
    Create,
    /// Write only if the object's current version is this one.
    IfVersion(&'a VersionInfo),
}

/// What the caller guarantees about an unconditional write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WriteHint {
    /// No guarantee: the name may exist and be read concurrently, so the
    /// write must be all-or-nothing.
    #[default]
    Atomic,
    /// The caller's promise: the name is new and written by nobody else, and
    /// nothing reads the object before `put_object` returns. Backends may then
    /// write in place, without staging. Backends whose PUTs are all-or-nothing
    /// ignore it.
    NewObject,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionedUpdateResult {
    Updated { new_version: VersionInfo },
    NotOnLatestVersion,
}

impl VersionedUpdateResult {
    pub fn must_write(self) -> StorageResult<VersionInfo> {
        match self {
            VersionedUpdateResult::Updated { new_version } => Ok(new_version),
            VersionedUpdateResult::NotOnLatestVersion => {
                Err(StorageError::capture(StorageErrorKind::ObjectNotFound))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeleteObjectsResult {
    pub deleted_objects: u64,
    pub deleted_bytes: u64,
}

impl DeleteObjectsResult {
    pub fn merge(&mut self, other: &Self) {
        self.deleted_objects += other.deleted_objects;
        self.deleted_bytes += other.deleted_bytes;
    }
}

pub enum GetModifiedResult {
    Modified { data: Pin<Box<dyn AsyncBufRead + Send>>, new_version: VersionInfo },
    OnLatestVersion,
}

impl fmt::Debug for GetModifiedResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Modified { new_version, .. } => {
                f.debug_struct("Modified").field("new_version", new_version).finish()
            }
            Self::OnLatestVersion => write!(f, "OnLatestVersion"),
        }
    }
}

/// Result of [`Storage::get_object_range_if_match`].
pub enum GetIfMatchResult {
    /// The object's etag is the expected one.
    Matched(Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>),
    /// The object has a different etag.
    Modified,
}

impl fmt::Debug for GetIfMatchResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Matched(_) => write!(f, "Matched"),
            Self::Modified => write!(f, "Modified"),
        }
    }
}

impl Display for GetModifiedResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Modified { new_version, .. } => {
                write!(f, "Modified(new_version={new_version})")
            }
            Self::OnLatestVersion => write!(f, "OnLatestVersion"),
        }
    }
}

/// Fetch and write the parquet files that represent the repository in object store
///
/// Different implementation can cache the files differently, or not at all.
/// Structured metadata about a storage backend, for display/repr purposes.
#[derive(Debug, Clone)]
pub struct StorageInfo {
    /// Human-readable backend type, e.g. "S3", "GCS", "in-memory".
    pub backend_type: &'static str,
    /// Key-value pairs of relevant configuration (bucket, prefix, path, etc.).
    pub fields: Vec<(&'static str, String)>,
}

/// Who a [`Storage::confirm`] is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Confirmer {
    /// Uses what it reads, never builds on it.
    Reader,
    /// May build on what it reads, or acknowledge it.
    Writer,
}

/// What a [`Storage::confirm`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Confirmed {
    /// The object, as it survives an OS crash or power loss.
    Present(Bytes),
    /// The object as the caller holds it, without a read: only when asked with `held`.
    AsHeld,
    Absent,
    /// The object's two reads, or its listing, disagreed.
    Changed,
}

/// [`Storage::confirm`] for storages where reads and acknowledged writes are durable:
/// [`Confirmed::AsHeld`] if `held`, else one GET. Without create-only writes
/// ([`Settings::unsafe_use_conditional_create`]) a held object may have been replaced:
/// one GET.
pub async fn confirm_by_get(
    storage: &(impl Storage + ?Sized),
    ctx: &StorageContext<'_>,
    path: &str,
    held: bool,
) -> StorageResult<Confirmed> {
    use tokio::io::AsyncReadExt as _;
    if held && ctx.settings.unsafe_use_conditional_create() {
        return Ok(Confirmed::AsHeld);
    }
    match storage.get_object_conditional(ctx, path, None).await {
        Ok(GetModifiedResult::Modified { mut data, .. }) => {
            let mut bytes = Vec::new();
            data.read_to_end(&mut bytes)
                .await
                .map_err(|err| StorageError::capture(StorageErrorKind::IOError(err)))?;
            Ok(Confirmed::Present(bytes.into()))
        }
        Ok(GetModifiedResult::OnLatestVersion) => Err(other_error(format!(
            "storage answered an unconditional read of {path} with no data"
        ))),
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => {
            Ok(Confirmed::Absent)
        }
        Err(err) => Err(err),
    }
}

/// Whether a repository may be created at a storage location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepositoryCreation {
    /// A new repository may be created here.
    Allowed,
    /// Refused: this is a cloud object store addressed at an empty prefix (the
    /// bucket root). New empty-prefix repositories are no longer supported,
    /// pre-existing ones can still be opened and updated.
    RefusedEmptyPrefix,
}

/// Keeps the listed objects whose id starts with one of `id_prefixes`.
pub fn filter_ids_by_id_prefix<'a>(
    listing: BoxStream<'a, StorageResult<ListInfo<String>>>,
    id_prefixes: &[String],
) -> BoxStream<'a, StorageResult<ListInfo<String>>> {
    let id_prefixes = id_prefixes.to_vec();
    listing
        .try_filter(move |info| {
            ready(id_prefixes.iter().any(|p| info.id.starts_with(p.as_str())))
        })
        .boxed()
}

/// Keeps the listed objects whose id starts with one of `id_prefixes`, from a
/// full listing of `prefix`: [`Storage::list_objects_with_id_prefixes`] for
/// backends that can't list each prefix on the server.
pub async fn list_objects_filtered_by_id_prefix<'a>(
    storage: &'a (impl Storage + ?Sized),
    ctx: &StorageContext<'_>,
    prefix: &str,
    id_prefixes: &[String],
) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
    Ok(filter_ids_by_id_prefix(storage.list_objects(ctx, prefix).await?, id_prefixes))
}

/// Whether listing the storage root finds nothing: [`Storage::root_is_clean`]
/// for backends with no cheaper check.
pub async fn root_is_clean_by_listing(
    storage: &(impl Storage + ?Sized),
    ctx: &StorageContext<'_>,
) -> StorageResult<bool> {
    match storage.list_objects(ctx, "").await {
        Ok(mut stream) => match stream.next().await {
            None => Ok(true),
            Some(Ok(_)) => Ok(false),
            Some(Err(err)) => Err(err),
        },
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => Ok(true),
        Err(err) => Err(err),
    }
}

/// Implementations are free to assume files are never overwritten.
///
/// Methods that describe the backend itself (its settings, capabilities and
/// hooks) have no default, so a wrapper can't silently answer for itself
/// instead of forwarding to its backend.
#[crate::maybe_send_async_trait]
#[typetag::serde(tag = "type")]
pub trait Storage: fmt::Debug + Display + sealed::Sealed + Sync + Send {
    /// Return structured metadata about this storage backend for display/repr.
    fn storage_info(&self) -> StorageInfo;

    async fn default_settings(&self) -> StorageResult<Settings>;

    async fn can_write(&self) -> StorageResult<bool>;

    /// The lowest spec version this storage can hold.
    async fn minimum_spec_version(&self) -> StorageResult<SpecVersionBin>;

    /// Whether this storage can replace an object only if it still holds a given
    /// version (`PutCondition::IfVersion`).
    async fn supports_conditional_updates(&self) -> StorageResult<bool>;

    /// Reads `path` and makes what was read durable before returning it:
    /// [`Confirmed::Present`] only if the object survives an OS crash or power loss as
    /// read. `held`: the caller holds the object as stored, read at `path` or created
    /// there with an acknowledged create-only write, and nothing deletes or replaces
    /// it. Where reads and acknowledged writes are already durable, that is
    /// [`Confirmed::AsHeld`] without a read, and otherwise one GET
    /// ([`confirm_by_get`]). Other storages ignore `held` and never answer `AsHeld`.
    async fn confirm(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        who: Confirmer,
        held: bool,
    ) -> StorageResult<Confirmed>;

    /// Whether a repository may be created at this storage location.
    async fn can_create_repository(&self) -> StorageResult<RepositoryCreation>;

    /// Ensure the storage location is ready to receive writes.
    ///
    /// Called by [`Repository::create`] before any other I/O. Backends that
    /// need to materialize the location (e.g. the local filesystem creating
    /// the directory) do it here; others do nothing. Read paths like `open`
    /// never call it, so a missing location stays missing.
    async fn create_location_if_needed(&self) -> StorageResult<()>;

    async fn get_object(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
    ) -> StorageResult<Pin<Box<dyn AsyncBufRead + Send>>> {
        if let Some(range) = range {
            self.get_object_concurrently(ctx, path, range).await
        } else {
            self.get_object_range_read(ctx, path, range).await
        }
    }

    async fn get_object_range_read(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
    ) -> StorageResult<Pin<Box<dyn AsyncBufRead + Send>>> {
        let stream = self.get_object_range(ctx, path, range).await?;
        let reader = StreamReader::new(stream.map_err(std::io::Error::other));
        Ok(Box::pin(reader))
    }

    async fn get_object_range(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
    ) -> StorageResult<Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>>;

    /// Read `path`, or a range of it, only if its etag is `etag`.
    ///
    /// Returns [`GetIfMatchResult::Modified`] when the object has a different
    /// etag. Fails when the backend can't verify etags or the read returns no
    /// etag. Quotes around etags are ignored.
    async fn get_object_range_if_match(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
        etag: &ETag,
    ) -> StorageResult<GetIfMatchResult>;

    /// Write `path` unconditionally, replacing any existing object.
    ///
    /// Never reports a version conflict and returns no version. `hint` is
    /// advisory; see [`WriteHint`].
    async fn put_object(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        content_type: Option<&str>,
        metadata: Vec<(String, String)>,
        hint: WriteHint,
    ) -> StorageResult<()>;

    /// Write `path` only if `condition` holds.
    ///
    /// Returns [`VersionedUpdateResult::Updated`] with the new version on
    /// success, or [`VersionedUpdateResult::NotOnLatestVersion`] without
    /// writing when the condition fails: for [`PutCondition::Create`] the
    /// object exists, for [`PutCondition::IfVersion`] its current version is a
    /// different one or the object doesn't exist (on every backend; a missing
    /// object is never an error). For `Create`, a backend may return
    /// `Updated` when the object already holds exactly these bytes: a retried
    /// create whose first reply was lost is indistinguishable from that.
    /// The version in [`PutCondition::IfVersion`]
    /// must come from [`Storage::get_object_conditional`] or an earlier
    /// `put_object_conditional`. Backends honouring
    /// [`Settings::unsafe_use_conditional_create()`] and
    /// [`Settings::unsafe_use_conditional_update()`] skip the condition, and
    /// write unconditionally, when the corresponding setting disables it.
    async fn put_object_conditional(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        content_type: Option<&str>,
        metadata: Vec<(String, String)>,
        condition: PutCondition<'_>,
    ) -> StorageResult<VersionedUpdateResult>;

    /// Copy `from` to `to` only if `from`'s current version is `version`,
    /// which must come from [`Storage::get_object_conditional`] or
    /// [`Storage::put_object_conditional`]. On success it returns `version`
    /// unchanged, not a version of `to`. Backends honouring
    /// [`Settings::unsafe_use_conditional_update()`] skip the check, and copy
    /// unconditionally, when that setting disables it.
    async fn copy_object(
        &self,
        ctx: &StorageContext<'_>,
        from: &str,
        to: &str,
        content_type: Option<&str>,
        version: &VersionInfo,
    ) -> StorageResult<VersionedUpdateResult>;

    /// List objects in storage whose keys start with the given prefix.
    ///
    /// Returns a stream of [`ListInfo`] entries, each containing the object's key and size in bytes.
    /// Pass an empty prefix to list all objects in the repository's storage root.
    /// The order is unspecified; no backend guarantees one.
    async fn list_objects<'a>(
        &'a self,
        ctx: &StorageContext<'_>,
        prefix: &str,
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>>;

    /// Like [`Storage::list_objects`], limited to ids that start with one of `id_prefixes`.
    /// Unordered. Backends that can't list each prefix concurrently use
    /// [`list_objects_filtered_by_id_prefix`].
    async fn list_objects_with_id_prefixes<'a>(
        &'a self,
        ctx: &StorageContext<'_>,
        prefix: &str,
        id_prefixes: &[String],
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>>;

    /// Whether `list_objects_with_id_prefixes` lists each prefix on the server
    /// rather than filtering a full listing. Callers fan out only when true.
    fn lists_id_prefixes_natively(&self) -> bool;

    async fn delete_batch(
        &self,
        ctx: &StorageContext<'_>,
        prefix: &str,
        batch: Vec<(String, u64)>,
    ) -> StorageResult<DeleteObjectsResult>;

    /// Deletes files the backend's own write protocols leave behind after a
    /// crash or an abandoned write. Only files last modified
    /// before `older_than` are candidates; a backend may use an earlier cutoff
    /// to protect writes still in progress. With `dry_run`, deletes nothing and
    /// reports what it would delete.
    async fn sweep_leftovers(
        &self,
        ctx: &StorageContext<'_>,
        older_than: DateTime<Utc>,
        dry_run: bool,
    ) -> StorageResult<DeleteObjectsResult>;

    async fn get_object_last_modified(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
    ) -> StorageResult<DateTime<Utc>>;

    /// The storage's clock, from the `Date` header of a HEAD of `path`, which
    /// should exist (a 404 carries the time too, but shows as an error in the
    /// storage's logs), or on a filesystem from a new file in `path`'s directory.
    /// `None` if the storage doesn't report a time.
    async fn server_time(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
    ) -> StorageResult<Option<DateTime<Utc>>>;

    /// Read the object at `path`, skipping the download if the caller already
    /// has its current version.
    ///
    /// Returns [`GetModifiedResult::OnLatestVersion`], without data, if the
    /// object is still at `previous_version`. Otherwise returns
    /// [`GetModifiedResult::Modified`] with the data and the new version.
    /// With `previous_version = None` it always returns `Modified`.
    ///
    /// Object stores compare the object's `ETag` with `previous_version.etag`.
    /// Other backends may define versions differently; a backend whose
    /// listings can lag may also return `OnLatestVersion` when the version it
    /// sees is older than `previous_version`.
    async fn get_object_conditional(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        previous_version: Option<&VersionInfo>,
    ) -> StorageResult<GetModifiedResult>;

    /// Delete a stream of objects, by their id string representations
    /// Input stream includes sizes to get as result the total number of bytes deleted
    // FIXME: fixed 10-way concurrency, and per-batch errors are logged and
    // swallowed (the result under-counts silently). Migrations and ref
    // deletion still use this method and should move to the new
    // style using listing.rs
    #[instrument(skip(self, ctx, ids))]
    async fn delete_objects(
        &self,
        ctx: &StorageContext<'_>,
        prefix: &str,
        ids: BoxStream<'_, (String, u64)>,
    ) -> StorageResult<DeleteObjectsResult> {
        let res = Arc::new(Mutex::new(DeleteObjectsResult::default()));
        ids.chunks(1_000)
            // FIXME: configurable concurrency
            .for_each_concurrent(10, |batch| {
                let res = Arc::clone(&res);
                async move {
                    let new_deletes = self
                        .delete_batch(ctx, prefix, batch)
                        .await
                        .unwrap_or_else(|_| {
                            // FIXME: handle error instead of skipping
                            warn!("ignoring error in Storage::delete_batch");
                            Default::default()
                        });
                    #[expect(clippy::expect_used)]
                    res.lock().expect("Bug in delete objects").merge(&new_deletes);
                }
            })
            .await;
        #[expect(clippy::expect_used)]
        let res = res.lock().expect("Bug in delete objects");
        Ok(res.clone())
    }

    async fn root_is_clean(&self, ctx: &StorageContext<'_>) -> StorageResult<bool>;

    async fn get_object_concurrently_multiple(
        &self,
        ctx: &StorageContext<'_>,
        key: &str,
        parts: Vec<Range<u64>>,
    ) -> StorageResult<Pin<Box<dyn AsyncBufRead + Send>>> {
        let ctx = *ctx;
        let all_bytes = parts
            .into_iter()
            .map(move |range| async move {
                let stream = self.get_object_range(&ctx, key, Some(&range)).await?;
                let all_bytes: Vec<_> = stream.try_collect().await?;
                Ok::<_, StorageError>(all_bytes)
            })
            .collect::<FuturesOrdered<_>>()
            .map_ok(|all_bytes| stream::iter(all_bytes).map(Ok::<_, StorageError>))
            .try_flatten()
            .try_collect::<Vec<_>>()
            .await?;

        let res = StreamReader::new(stream::iter(all_bytes).map(Ok::<_, std::io::Error>));
        Ok(Box::pin(res))
    }

    async fn get_object_concurrently(
        &self,
        ctx: &StorageContext<'_>,
        key: &str,
        range: &Range<u64>,
    ) -> StorageResult<Pin<Box<dyn AsyncBufRead + Send>>> {
        let parts = split_in_multiple_requests(
            range,
            ctx.settings.concurrency().ideal_concurrent_request_size().get(),
            ctx.settings.concurrency().max_concurrent_requests_for_object().get(),
        )
        .collect::<Vec<_>>();

        let res: Pin<Box<dyn AsyncBufRead + Send>> = match parts.len() {
            0 => Box::pin(tokio::io::empty()),
            1 => self.get_object_range_read(ctx, key, Some(range)).await?,
            _ => self.get_object_concurrently_multiple(ctx, key, parts).await?,
        };
        Ok(res)
    }
}

/// Split an object request into multiple byte range requests
///
/// Returns tuples of Range for each request.
///
/// It generates requests that are as similar as possible in size, this means no more than 1 byte
/// difference between the requests.
///
/// It tries to generate `ceil(size/ideal_req_size)` requests, but never exceeds `max_requests`.
///
/// `ideal_req_size` and `max_requests` must be > 0
pub fn split_in_multiple_requests(
    range: &Range<u64>,
    ideal_req_size: u64,
    max_requests: u16,
) -> impl Iterator<Item = Range<u64>> + use<> {
    let size = max(0, range.end - range.start);
    // we do a ceiling division, rounding always up
    let num_parts = size.div_ceil(ideal_req_size);
    // no more than max_parts, so we limit
    let num_parts = max(1, min(num_parts, max_requests as u64));

    // we split the total size into request that are as similar as possible in size
    // this means, we are going to have a few requests that are 1 byte larger
    let big_parts = size % num_parts;
    let small_parts_size = size / num_parts;
    let big_parts_size = small_parts_size + 1;

    iter::successors(Some((1, range.start..range.start)), move |(index, prev_range)| {
        let size = if *index <= big_parts { big_parts_size } else { small_parts_size };
        Some((index + 1, prev_range.end..prev_range.end + size))
    })
    .dropping(1)
    .take(num_parts as usize)
    .map(|(_, range)| range)
}

/// Split an object request into multiple byte range requests ensuring only the last request is
/// smaller
///
/// Returns tuples of Range for each request.
///
/// It tries to generate `ceil(size/ideal_req_size)` requests, but never exceeds `max_requests`.
///
/// `ideal_req_size` and `max_requests` must be > 0
pub fn split_in_multiple_equal_requests(
    range: &Range<u64>,
    ideal_req_size: u64,
    max_requests: u16,
) -> impl Iterator<Item = Range<u64>> + use<> {
    let size = max(0, range.end - range.start);
    // we do a ceiling division, rounding always up
    let num_parts = size.div_ceil(ideal_req_size);
    // no more than max_parts, so we limit
    let num_parts = max(1, min(num_parts, max_requests as u64));

    let big_parts = num_parts - 1;
    let big_parts_size = size / max(1, big_parts);
    let small_part_size = size - big_parts_size * big_parts;

    iter::successors(Some((1, range.start..range.start)), move |(index, prev_range)| {
        let size = if *index <= big_parts { big_parts_size } else { small_part_size };
        Some((index + 1, prev_range.end..prev_range.end + size))
    })
    .dropping(1)
    .take(num_parts as usize)
    .map(|(_, range)| range)
}

/// The time in an HTTP `Date` header, or `None` if it isn't one.
pub fn parse_http_date(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc2822(value).ok().map(|date| date.with_timezone(&Utc))
}

pub fn strip_quotes(s: &str) -> &str {
    s.strip_prefix('"').and_then(|s| s.strip_suffix('"')).unwrap_or(s)
}

/// Whether `actual`, the etag a read returned, is `expected`, ignoring quotes.
/// A read without an etag is an error: there is nothing to verify.
pub fn etag_matches(expected: &ETag, actual: Option<&str>) -> StorageResult<bool> {
    let actual =
        actual.ok_or_else(|| other_error("the storage returned no ETag to verify"))?;
    Ok(strip_quotes(actual) == strip_quotes(&expected.0))
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone as _, Utc};
    use futures::executor::block_on;

    use super::*;

    #[test]
    fn parse_http_date_reads_imf_fixdate() {
        assert_eq!(
            parse_http_date("Thu, 10 Dec 2026 13:04:05 GMT"),
            Some(Utc.with_ymd_and_hms(2026, 12, 10, 13, 4, 5).unwrap())
        );
        assert_eq!(parse_http_date("yesterday"), None);
    }

    fn listing(ids: &[&str]) -> BoxStream<'static, StorageResult<ListInfo<String>>> {
        let infos: Vec<_> = ids
            .iter()
            .map(|id| {
                Ok(ListInfo {
                    id: (*id).to_string(),
                    created_at: Utc::now(),
                    size_bytes: 0,
                })
            })
            .collect();
        stream::iter(infos).boxed()
    }

    fn filtered(ids: &[&str], id_prefixes: &[&str]) -> Vec<String> {
        let id_prefixes: Vec<String> =
            id_prefixes.iter().map(|p| (*p).to_string()).collect();
        block_on(filter_ids_by_id_prefix(listing(ids), &id_prefixes).try_collect())
            .map(|infos: Vec<ListInfo<String>>| infos.into_iter().map(|i| i.id).collect())
            .expect("listing cannot fail")
    }

    /// Only a throttle is back-pressure; every other error is a real failure.
    #[test]
    fn throttled_errors_are_distinguishable() {
        assert!(throttled_error("SlowDown", "x").kind.is_throttled());
        assert!(!other_error("x").kind.is_throttled());
        assert!(
            throttled_error("SlowDown", "Please reduce your request rate.")
                .to_string()
                .contains("SlowDown")
        );
    }

    #[test]
    fn filters_ids_by_prefix() {
        let ids = ["0AB", "0AC", "0B", "ZZZ"];
        assert_eq!(filtered(&ids, &["0"]), vec!["0AB", "0AC", "0B"]);
        assert_eq!(filtered(&ids, &["0A"]), vec!["0AB", "0AC"]);
        assert_eq!(filtered(&ids, &["0AB", "Z"]), vec!["0AB", "ZZZ"]);
        // a prefix equal to an id keeps it, unlike the offset listing backends
        assert_eq!(filtered(&ids, &["0B"]), vec!["0B"]);
        assert!(filtered(&ids, &[]).is_empty());
        assert!(filtered(&ids, &["1"]).is_empty());
    }
}
