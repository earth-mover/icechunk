//! [`Storage`](icechunk_storage::Storage) implementation using the `object_store` crate.
//!
//! Supports local filesystem, in-memory, Azure Blob, and Google Cloud Storage.

pub use object_store;

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
pub mod attribution;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use futures::{
    Stream, StreamExt as _, TryStreamExt as _,
    stream::{self, BoxStream},
};
use http::header::{HeaderName, HeaderValue};
use icechunk_storage::Timeout;
#[cfg(any(feature = "gcs", feature = "azure"))]
use icechunk_storage::redact::Redacted;
#[cfg(any(feature = "gcs", feature = "azure", feature = "http"))]
use icechunk_storage::redact::RedactedValues;
#[cfg(any(feature = "s3", feature = "gcs"))]
use icechunk_storage::redact::redacted_headers;
#[cfg(feature = "s3")]
use icechunk_storage::s3_config::{S3Credentials, S3Options};
use icechunk_storage::{
    ClientSettingsKey, ConcurrencySettings, DeleteObjectsResult, ETag, Generation,
    GetModifiedResult, ListInfo, RepositoryCreation, RetriesSettings, Settings, Storage,
    StorageContext, StorageError, StorageErrorKind, StorageInfo, StorageResult,
    VersionInfo, VersionedUpdateResult,
    client_cache::ClientCache,
    filter_ids_by_id_prefix, obj_not_found_res, obj_store_error, obj_store_error_res,
    other_error,
    readback::{
        ReadbackOutcome, WRITE_ID_METADATA_KEY, resolve_lost_response,
        resolve_precondition, write_id_for,
    },
    sealed,
};
use icechunk_types::ICResultExt as _;
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
use object_store::ClientConfigKey;
#[cfg(feature = "s3")]
use object_store::aws::AmazonS3Builder;
#[cfg(feature = "azure")]
use object_store::azure::{
    AzureAccessKey, AzureConfigKey, AzureCredential, MicrosoftAzureBuilder,
};
#[cfg(feature = "gcs")]
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder, GoogleConfigKey};
#[cfg(feature = "http")]
use object_store::http::HttpBuilder;
#[cfg(feature = "fs")]
use object_store::local::LocalFileSystem;
use object_store::{
    Attribute, AttributeValue, Attributes, CopyOptions, GetOptions, ObjectMeta,
    ObjectStore, PutMode, PutOptions, UpdateVersion, memory::InMemory,
    path::Path as ObjectPath,
};
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
use object_store::{BackoffConfig, RetryConfig};
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
use object_store::{ClientOptions, HeaderMap};
#[cfg(any(feature = "gcs", feature = "azure"))]
use object_store::{CredentialProvider, StaticCredentialProvider};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fmt::{self, Debug, Display},
    future::ready,
    num::{NonZeroU16, NonZeroU64},
    ops::Range,
    path::{Path as StdPath, PathBuf},
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{OnceCell, RwLock};

use tokio_util::io::StreamReader;
use tracing::{instrument, warn};
use url::Url;
use uuid::Uuid;

/// Request extensions carrying `ctx`'s attribution to the `user-agent` header.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
fn request_extensions(ctx: &StorageContext<'_>) -> http::Extensions {
    attribution::extensions_for(ctx.attribution.user_agent_fragment())
}
#[cfg(not(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http")))]
fn request_extensions(_ctx: &StorageContext<'_>) -> http::Extensions {
    http::Extensions::new()
}

/// Whether a storage operation reads from or writes to the object store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Read,
    Write,
}

fn parse_header(k: &str, v: &str) -> Result<(HeaderName, HeaderValue), StorageError> {
    let name = k
        .parse::<HeaderName>()
        .map_err(|e| other_error(format!("invalid HTTP header name {k:?}: {e}")))?;
    let value = HeaderValue::from_str(v)
        .map_err(|e| other_error(format!("invalid HTTP header value for {k:?}: {e}")))?;
    Ok((name, value))
}

/// Validate that each name/value parses as a well-formed HTTP header, so invalid
/// input fails early (at storage construction) with a clear error rather than
/// surfacing mid-request. Used by the bindings layer before threading
/// user-supplied headers into a backend.
pub fn validate_extra_headers(headers: &[(String, String)]) -> Result<(), StorageError> {
    for (k, v) in headers {
        parse_header(k, v)?;
    }
    Ok(())
}

/// All [`ClientConfigKey`]s. The enum has no iterator, so this must be
/// kept in sync with `object_store`; a missing entry only means a newly-added
/// client option wouldn't be preserved when custom headers or timeouts are
/// set, so, not terrible
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
const CLIENT_CONFIG_KEYS: &[ClientConfigKey] = &[
    ClientConfigKey::AllowHttp,
    ClientConfigKey::AllowInvalidCertificates,
    ClientConfigKey::NoSystemCertificates,
    ClientConfigKey::ConnectTimeout,
    ClientConfigKey::DefaultContentType,
    ClientConfigKey::Http1Only,
    ClientConfigKey::Http2KeepAliveInterval,
    ClientConfigKey::Http2KeepAliveTimeout,
    ClientConfigKey::Http2KeepAliveWhileIdle,
    ClientConfigKey::Http2MaxFrameSize,
    ClientConfigKey::Http2Only,
    ClientConfigKey::PoolIdleTimeout,
    ClientConfigKey::PoolMaxIdlePerHost,
    ClientConfigKey::ProxyUrl,
    ClientConfigKey::ProxyCaCertificate,
    ClientConfigKey::ProxyExcludes,
    ClientConfigKey::RandomizeAddresses,
    ClientConfigKey::ReadTimeout,
    ClientConfigKey::Timeout,
    ClientConfigKey::UserAgent,
];

/// Apply client-baked timeouts to `opts`. Only the connect and per-attempt
/// timeouts have `object_store` equivalents; unset fields keep `opts` as is.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
fn with_timeouts(opts: ClientOptions, key: &ClientSettingsKey) -> ClientOptions {
    let opts = match key.connect_timeout() {
        Timeout::Unset => opts,
        Timeout::Disabled => opts.with_connect_timeout_disabled(),
        Timeout::After(duration) => opts.with_connect_timeout(duration),
    };
    match key.operation_attempt_timeout() {
        Timeout::Unset => opts,
        Timeout::Disabled => opts.with_timeout_disabled(),
        Timeout::After(duration) => opts.with_timeout(duration),
    }
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
fn retry_config(key: &ClientSettingsKey) -> RetryConfig {
    RetryConfig {
        backoff: BackoffConfig {
            init_backoff: core::time::Duration::from_millis(
                key.initial_backoff_ms() as u64
            ),
            max_backoff: core::time::Duration::from_millis(key.max_backoff_ms() as u64),
            base: 2.,
        },
        max_retries: key.max_tries().get() as usize - 1,
        retry_timeout: core::time::Duration::from_secs(5 * 60),
    }
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
fn sets_client_timeouts(key: &ClientSettingsKey) -> bool {
    key.connect_timeout() != Timeout::Unset
        || key.operation_attempt_timeout() != Timeout::Unset
}

/// Build a [`HeaderMap`] from name/value pairs, failing on invalid input so
/// the error surfaces at construction rather than mid-request.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
fn headers_to_header_map(
    headers: &[(String, String)],
) -> Result<HeaderMap, StorageError> {
    let mut map = HeaderMap::with_capacity(headers.len());
    for (k, v) in headers {
        let (name, value) = parse_header(k, v)?;
        map.insert(name, value);
    }
    Ok(map)
}

/// The builder's [`ClientOptions`] with `headers` as default headers and
/// client-baked timeouts applied, or `None` if there is nothing to apply.
///
/// `object_store` takes default headers and disabled timeouts only through
/// [`ClientOptions`], and applying it via `with_client_options` *replaces* the
/// builder's whole [`ClientOptions`] (no merge, no getter). To avoid dropping
/// env- or config-derived client options (e.g. a proxy set through `AWS_*`), we
/// read each known [`ClientConfigKey`] back through `read_config` and re-apply
/// it. The timeouts go last, so they win over the backend `config`.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
fn rebuilt_client_options<F>(
    headers: &[(String, String)],
    key: &ClientSettingsKey,
    read_config: F,
) -> Result<Option<ClientOptions>, StorageError>
where
    F: Fn(ClientConfigKey) -> Option<String>,
{
    if headers.is_empty() && !sets_client_timeouts(key) {
        return Ok(None);
    }
    let opts = CLIENT_CONFIG_KEYS.iter().fold(ClientOptions::new(), |opts, &key| {
        match read_config(key) {
            Some(value) => opts.with_config(key, value),
            None => opts,
        }
    });
    let opts = if headers.is_empty() {
        opts
    } else {
        opts.with_default_headers(headers_to_header_map(headers)?)
    };
    Ok(Some(with_timeouts(opts, key)))
}

/// Sort headers so equal sets compare equal regardless of order (see
/// `read_write_headers_differ`).
#[cfg(any(feature = "s3", feature = "gcs"))]
fn sorted_headers(mut headers: Vec<(String, String)>) -> Vec<(String, String)> {
    headers.sort_unstable();
    headers
}

// --- GCS credential types ---

#[cfg(feature = "gcs")]
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
// We need to adjacently tag because we more than one variant with matching inner types https://github.com/serde-rs/serde/issues/1307
#[serde(tag = "gcs_static_credential_type", content = "__field0")]
#[serde(rename_all = "snake_case")]
pub enum GcsStaticCredentials {
    ServiceAccount(PathBuf),
    ServiceAccountKey(String),
    ApplicationCredentials(PathBuf),
    BearerToken(GcsBearerCredential),
}

#[cfg(feature = "gcs")]
impl Debug for GcsStaticCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServiceAccount(path) => {
                f.debug_tuple("ServiceAccount").field(path).finish()
            }
            Self::ServiceAccountKey(_) => {
                f.debug_tuple("ServiceAccountKey").field(&Redacted).finish()
            }
            Self::ApplicationCredentials(path) => {
                f.debug_tuple("ApplicationCredentials").field(path).finish()
            }
            Self::BearerToken(credential) => {
                f.debug_tuple("BearerToken").field(credential).finish()
            }
        }
    }
}

#[cfg(feature = "gcs")]
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct GcsBearerCredential {
    pub bearer: String,
    pub expires_after: Option<DateTime<Utc>>,
}

#[cfg(feature = "gcs")]
impl Debug for GcsBearerCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Don't use `..`: a new field must be shown or redacted explicitly
        let Self { bearer: _, expires_after } = self;
        f.debug_struct("GcsBearerCredential")
            .field("bearer", &Redacted)
            .field("expires_after", expires_after)
            .finish()
    }
}

#[cfg(feature = "gcs")]
impl From<&GcsBearerCredential> for GcpCredential {
    fn from(value: &GcsBearerCredential) -> Self {
        GcpCredential { bearer: value.bearer.clone() }
    }
}

#[cfg(feature = "gcs")]
#[async_trait]
#[typetag::serde(tag = "gcs_credentials_fetcher_type")]
pub trait GcsCredentialsFetcher: Debug + Sync + Send {
    async fn get(&self) -> Result<GcsBearerCredential, String>;
}

/// Google Cloud Storage authentication credentials.
#[cfg(feature = "gcs")]
#[derive(Clone, Debug, Deserialize, Serialize, Default)]
#[serde(tag = "gcs_credential_type")]
#[serde(rename_all = "snake_case")]
pub enum GcsCredentials {
    #[default]
    FromEnv,
    Anonymous,
    Static(GcsStaticCredentials),
    Refreshable(Arc<dyn GcsCredentialsFetcher>),
}

// --- Azure credential types ---

#[cfg(feature = "azure")]
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
// We need to adjacently tag because we more than one variant with matching inner types https://github.com/serde-rs/serde/issues/1307
#[serde(tag = "az_static_credential_type", content = "__field0")]
#[serde(rename_all = "snake_case")]
pub enum AzureStaticCredentials {
    AccessKey(String),
    SASToken(String),
    BearerToken(String),
}

#[cfg(feature = "azure")]
impl Debug for AzureStaticCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let variant = match self {
            Self::AccessKey(_) => "AccessKey",
            Self::SASToken(_) => "SASToken",
            Self::BearerToken(_) => "BearerToken",
        };
        f.debug_tuple(variant).field(&Redacted).finish()
    }
}

/// A refreshable Azure credential with optional expiration.
///
/// Mirrors [`AzureStaticCredentials`] but includes an expiration time so the
/// credential provider knows when to call the fetcher again.
#[cfg(feature = "azure")]
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "az_refreshable_credential_type", content = "__field0")]
#[serde(rename_all = "snake_case")]
pub enum AzureRefreshableCredential {
    AccessKey { key: String, expires_after: Option<DateTime<Utc>> },
    SASToken { token: String, expires_after: Option<DateTime<Utc>> },
    BearerToken { bearer: String, expires_after: Option<DateTime<Utc>> },
}

#[cfg(feature = "azure")]
impl Debug for AzureRefreshableCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Don't use `..`: a new field must be shown or redacted explicitly
        let (variant, secret, expires_after) = match self {
            Self::AccessKey { key: _, expires_after } => {
                ("AccessKey", "key", expires_after)
            }
            Self::SASToken { token: _, expires_after } => {
                ("SASToken", "token", expires_after)
            }
            Self::BearerToken { bearer: _, expires_after } => {
                ("BearerToken", "bearer", expires_after)
            }
        };
        f.debug_struct(variant)
            .field(secret, &Redacted)
            .field("expires_after", expires_after)
            .finish()
    }
}

#[cfg(feature = "azure")]
impl AzureRefreshableCredential {
    pub fn expires_after(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::AccessKey { expires_after, .. }
            | Self::SASToken { expires_after, .. }
            | Self::BearerToken { expires_after, .. } => *expires_after,
        }
    }
}

#[cfg(feature = "azure")]
#[async_trait]
#[typetag::serde(tag = "az_credentials_fetcher_type")]
pub trait AzureCredentialsFetcher: Debug + Sync + Send {
    async fn get(&self) -> Result<AzureRefreshableCredential, String>;
}

/// Azure Blob Storage authentication credentials.
#[cfg(feature = "azure")]
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "az_credential_type")]
#[serde(rename_all = "snake_case")]
pub enum AzureCredentials {
    FromEnv,
    Anonymous,
    Static(AzureStaticCredentials),
    Refreshable(Arc<dyn AzureCredentialsFetcher>),
}

fn default_in_memory_store() -> Arc<InMemory> {
    Arc::new(InMemory::new())
}

async fn run_blocking<F, R>(f: F) -> StorageResult<R>
where
    F: FnOnce() -> StorageResult<R> + Send + 'static,
    R: Send + 'static,
{
    #[cfg(not(target_family = "wasm"))]
    {
        // Shuttle swaps out the executor so there is no Tokio reactor running;
        // run inline in that case rather than panicking in `spawn_blocking`.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle
                .spawn_blocking(f)
                .await
                .map_err(|e| other_error(format!("client builder task failed: {e}")))?
        } else {
            f()
        }
    }
    #[cfg(target_family = "wasm")]
    {
        f()
    }
}

#[derive(Serialize, Deserialize)]
pub struct ObjectStorage {
    backend: Arc<dyn ObjectStoreBackend>,
    /// Test/internal escape hatch permitting repository creation at an empty
    /// prefix.
    #[serde(skip)]
    allow_empty_prefix_creation: bool,
    /// Single cached store for backends whose client never depends on `Settings`
    /// (e.g. `LocalFileSystemObjectStoreBackend`).
    #[serde(skip)]
    fixed_client: OnceCell<Arc<dyn ObjectStore>>,
    /// Bounded cache of settings-keyed HTTP clients for read operations.
    /// Serves both read and write roles when headers do not differ.
    #[serde(skip)]
    read_clients: OnceLock<ClientCache<dyn ObjectStore>>,
    /// Lazily initialized only when read and write headers differ.
    #[serde(skip)]
    write_clients: OnceLock<ClientCache<dyn ObjectStore>>,
    #[serde(skip)]
    ignored_timeout_warned: AtomicBool,
}

impl Debug for ObjectStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The `Debug` output of the clients contains tokens and headers
        // Don't use `..`: a new field must be shown or redacted explicitly
        let Self {
            backend,
            allow_empty_prefix_creation,
            fixed_client: _,
            read_clients: _,
            write_clients: _,
            ignored_timeout_warned: _,
        } = self;
        f.debug_struct("ObjectStorage")
            .field("backend", backend)
            .field("allow_empty_prefix_creation", allow_empty_prefix_creation)
            .finish_non_exhaustive()
    }
}

impl ObjectStorage {
    fn from_backend(backend: Arc<dyn ObjectStoreBackend>) -> ObjectStorage {
        ObjectStorage {
            backend,
            allow_empty_prefix_creation: false,
            fixed_client: OnceCell::new(),
            read_clients: OnceLock::new(),
            write_clients: OnceLock::new(),
            ignored_timeout_warned: AtomicBool::new(false),
        }
    }

    /// Test/internal escape hatch: permit creating a new repository at an empty
    /// prefix (the bucket root) on a cloud object store, which
    /// [`Storage::can_create_repository`] would otherwise refuse.
    pub fn unsafe_allow_empty_prefix_creation(mut self) -> Self {
        self.allow_empty_prefix_creation = true;
        self
    }

    /// Create an in memory Storage implementation
    ///
    /// This implementation should not be used in production code.
    pub async fn new_in_memory() -> Result<ObjectStorage, StorageError> {
        let backend = Arc::new(InMemoryObjectStoreBackend::new());
        let storage = ObjectStorage::from_backend(backend);
        Ok(storage)
    }

    /// Create an local filesystem Storage implementation
    ///
    /// This implementation should not be used in production code.
    #[cfg(feature = "fs")]
    pub async fn new_local_filesystem(
        prefix: &StdPath,
    ) -> Result<ObjectStorage, StorageError> {
        tracing::warn!(
            "The LocalFileSystem storage is not safe for concurrent commits. If more than one thread/process will attempt to commit at the same time, prefer using object stores."
        );
        let backend =
            Arc::new(LocalFileSystemObjectStoreBackend { path: prefix.to_path_buf() });
        let storage = ObjectStorage::from_backend(backend);
        Ok(storage)
    }

    #[cfg(feature = "s3")]
    pub async fn new_s3(
        bucket: String,
        prefix: Option<String>,
        credentials: Option<S3Credentials>,
        config: Option<S3Options>,
        extra_read_headers: Vec<(String, String)>,
        extra_write_headers: Vec<(String, String)>,
    ) -> Result<ObjectStorage, StorageError> {
        let backend = Arc::new(S3ObjectStoreBackend {
            bucket,
            prefix,
            credentials,
            config,
            extra_read_headers: sorted_headers(extra_read_headers),
            extra_write_headers: sorted_headers(extra_write_headers),
        });
        let storage = ObjectStorage::from_backend(backend);

        Ok(storage)
    }

    #[cfg(feature = "azure")]
    pub async fn new_azure(
        account: String,
        container: String,
        prefix: Option<String>,
        credentials: Option<AzureCredentials>,
        config: Option<HashMap<AzureConfigKey, String>>,
    ) -> Result<ObjectStorage, StorageError> {
        let backend = Arc::new(AzureObjectStoreBackend {
            account,
            container,
            prefix,
            credentials,
            config,
        });
        let storage = ObjectStorage::from_backend(backend);

        Ok(storage)
    }

    #[cfg(feature = "gcs")]
    pub fn new_gcs(
        bucket: String,
        prefix: Option<String>,
        credentials: Option<GcsCredentials>,
        config: Option<HashMap<GoogleConfigKey, String>>,
        extra_read_headers: Vec<(String, String)>,
        extra_write_headers: Vec<(String, String)>,
    ) -> Result<ObjectStorage, StorageError> {
        let backend = Arc::new(GcsObjectStoreBackend {
            bucket,
            prefix,
            credentials,
            config,
            extra_read_headers: sorted_headers(extra_read_headers),
            extra_write_headers: sorted_headers(extra_write_headers),
        });
        let storage = ObjectStorage::from_backend(backend);

        Ok(storage)
    }

    #[cfg(feature = "http")]
    pub fn new_http(
        url: &Url,
        config: Option<HashMap<ClientConfigKey, String>>,
        headers: Option<HashMap<String, String>>,
    ) -> Result<ObjectStorage, StorageError> {
        let backend =
            Arc::new(HttpObjectStoreBackend { url: url.to_string(), config, headers });
        let storage = ObjectStorage::from_backend(backend);
        Ok(storage)
    }

    /// Get or lazily build an `object_store` client honoring `settings` and `role`.
    #[instrument(skip_all)]
    async fn get_client(
        &self,
        settings: &Settings,
        role: Role,
    ) -> StorageResult<Arc<dyn ObjectStore>> {
        if !self.backend.client_varies_with_settings() {
            return self
                .fixed_client
                .get_or_try_init(|| async {
                    let backend = Arc::clone(&self.backend);
                    let key =
                        ClientSettingsKey::from_settings(settings).for_object_store();
                    run_blocking(move || backend.mk_object_store(&key, Role::Read)).await
                })
                .await
                .map(Arc::clone);
        }

        let full_key = ClientSettingsKey::from_settings(settings);
        if (full_key.read_timeout() != Timeout::Unset
            || full_key.operation_timeout() != Timeout::Unset)
            && !self.ignored_timeout_warned.swap(true, Ordering::Relaxed)
        {
            warn!(
                "object_store backend ignores read_timeout_ms and operation_timeout_ms; \
                 only connect_timeout_ms and operation_attempt_timeout_ms apply"
            );
        }
        let key = full_key.for_object_store();

        let (cache, build_role) =
            if self.backend.read_write_headers_differ() && role == Role::Write {
                (self.write_clients.get_or_init(ClientCache::default), Role::Write)
            } else {
                (self.read_clients.get_or_init(ClientCache::default), Role::Read)
            };

        cache
            .get_or_try_init_async(&key, || async {
                let backend = Arc::clone(&self.backend);
                run_blocking(move || backend.mk_object_store(&key, build_role)).await
            })
            .await
    }

    /// We need this because `object_store`'s local file implementation doesn't sort refs. Since this
    /// implementation is used only for tests, it's OK to sort in memory.
    pub fn artificially_sort_refs_in_mem(&self) -> bool {
        self.backend.artificially_sort_refs_in_mem()
    }

    /// Return all keys in the store
    ///
    /// Intended for testing and debugging purposes only.
    pub async fn all_keys(&self) -> StorageResult<Vec<String>> {
        self.get_client(&self.backend.default_settings(), Role::Read)
            .await?
            .list(None)
            .map_ok(|obj| obj.location.to_string())
            .try_collect()
            .await
            .capture_box()
    }

    fn prefixed_path(&self, path: &str) -> ObjectPath {
        let path = format!("{}/{path}", self.backend.prefix());
        ObjectPath::from(path)
    }

    fn metadata_to_attributes(
        &self,
        settings: &Settings,
        metadata: Vec<(String, String)>,
    ) -> Attributes {
        if settings.unsafe_use_metadata() {
            Attributes::from_iter(metadata.into_iter().map(|(key, val)| {
                (
                    Attribute::Metadata(std::borrow::Cow::Owned(key)),
                    AttributeValue::from(val),
                )
            }))
        } else {
            Attributes::new()
        }
    }

    fn add_storage_class(&self, settings: &Settings, attributes: &mut Attributes) {
        if let Some(klass) = settings.storage_class()
            && self.backend.supports_storage_class()
        {
            attributes
                .insert(Attribute::StorageClass, AttributeValue::from(klass.clone()));
        }
    }

    fn get_put_mode(
        &self,
        settings: &Settings,
        previous_version: Option<&VersionInfo>,
    ) -> PutMode {
        if let Some(previous_version) = previous_version {
            match (
                previous_version.is_create(),
                settings.unsafe_use_conditional_create(),
                settings.unsafe_use_conditional_update(),
            ) {
                (true, true, _) => PutMode::Create,
                (true, false, _) => PutMode::Overwrite,

                (false, _, true) => PutMode::Update(UpdateVersion {
                    e_tag: previous_version.etag().cloned(),
                    version: previous_version.generation().cloned(),
                }),
                (false, _, false) => PutMode::Overwrite,
            }
        } else {
            PutMode::Overwrite
        }
    }
}

impl Display for ObjectStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ObjectStorage(backend={})", self.backend)
    }
}

impl sealed::Sealed for ObjectStorage {}

#[icechunk_storage::maybe_send_async_trait]
#[typetag::serde]
impl Storage for ObjectStorage {
    fn storage_info(&self) -> StorageInfo {
        self.backend.storage_info()
    }

    async fn can_write(&self) -> StorageResult<bool> {
        Ok(self.backend.can_write())
    }

    async fn can_create_repository(&self) -> StorageResult<RepositoryCreation> {
        if self.backend.prefix().is_empty()
            && !self.allow_empty_prefix_creation
            && self.backend.restricts_empty_prefix_creation()
        {
            Ok(RepositoryCreation::RefusedEmptyPrefix)
        } else {
            Ok(RepositoryCreation::Allowed)
        }
    }

    async fn create_location_if_needed(&self) -> StorageResult<()> {
        self.backend.create_location_if_needed()
    }

    #[instrument(skip_all)]
    async fn default_settings(&self) -> StorageResult<Settings> {
        Ok(self.backend.default_settings())
    }

    async fn put_object(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        content_type: Option<&str>,
        metadata: Vec<(String, String)>,
        previous_version: Option<&VersionInfo>,
    ) -> StorageResult<VersionedUpdateResult> {
        let path = self.prefixed_path(path);
        let mut attributes = Attributes::new();
        if ctx.settings.unsafe_use_metadata() {
            if let Some(content_type) = content_type {
                attributes.insert(
                    Attribute::ContentType,
                    AttributeValue::from(content_type.to_string()),
                );
            }
            for (att, value) in self.metadata_to_attributes(ctx.settings, metadata).iter()
            {
                attributes.insert(att.clone(), value.clone());
            }
        };
        self.add_storage_class(ctx.settings, &mut attributes);

        let mode = self.get_put_mode(ctx.settings, previous_version);
        let is_conditional = !matches!(mode, PutMode::Overwrite);
        let write_id =
            write_id_for(ctx.settings, is_conditional, || Uuid::new_v4().to_string());
        if let Some(id) = &write_id {
            attributes.insert(
                Attribute::Metadata(std::borrow::Cow::Borrowed(WRITE_ID_METADATA_KEY)),
                AttributeValue::from(id.clone()),
            );
        }

        let options = PutOptions {
            mode,
            attributes,
            extensions: request_extensions(ctx),
            ..PutOptions::default()
        };
        // FIXME: use multipart
        let res = self
            .get_client(ctx.settings, Role::Write)
            .await?
            .put_opts(&path, bytes.into(), options)
            .await;
        match res {
            Ok(res) => {
                let new_version = VersionInfo {
                    etag: res.e_tag.map(ETag),
                    generation: res.version.map(Generation),
                };
                Ok(VersionedUpdateResult::Updated { new_version })
            }
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => {
                let outcome = self
                    .read_back_after_conditional_failure(ctx, &path, write_id.as_deref())
                    .await;
                resolve_precondition(outcome, path.as_ref())
            }
            // Only `Generic` can hide a landed-but-ack-lost write as a transport
            // failure; `Precondition`/`AlreadyExists` have their own arm above.
            // Then only `OurWrite` flips to success; the rest propagate.
            Err(err) if matches!(err, object_store::Error::Generic { .. }) => {
                let outcome = self
                    .read_back_after_conditional_failure(ctx, &path, write_id.as_deref())
                    .await;
                resolve_lost_response(outcome, path.as_ref(), obj_store_error(err))
            }
            Err(err) => Err(obj_store_error(err)),
        }
    }

    async fn copy_object(
        &self,
        ctx: &StorageContext<'_>,
        from: &str,
        to: &str,
        _content_type: Option<&str>,
        version: &VersionInfo,
    ) -> StorageResult<VersionedUpdateResult> {
        let from = self.prefixed_path(from);
        let to = self.prefixed_path(to);

        if ctx.settings.unsafe_use_conditional_update() && version.etag().is_some() {
            // object_store has no conditional copy, so we do a conditional GET
            // (verifying the source etag) followed by a PUT.
            let opts = GetOptions {
                if_match: version.etag().map(|e| e.into()),
                extensions: request_extensions(ctx),
                ..Default::default()
            };
            let result = self
                .get_client(ctx.settings, Role::Write)
                .await?
                .get_opts(&from, opts)
                .await;
            match result {
                Ok(result) => {
                    let bytes = result
                        .bytes()
                        .await
                        .map_err(|e| StorageErrorKind::ObjectStore(Box::new(e)))
                        .capture()?;
                    let mut attributes = Attributes::new();
                    self.add_storage_class(ctx.settings, &mut attributes);
                    let options = PutOptions {
                        attributes,
                        extensions: request_extensions(ctx),
                        ..PutOptions::default()
                    };
                    self.get_client(ctx.settings, Role::Write)
                        .await?
                        .put_opts(&to, bytes.into(), options)
                        .await
                        .map_err(|e| StorageErrorKind::ObjectStore(Box::new(e)))
                        .capture()?;
                    Ok(VersionedUpdateResult::Updated { new_version: version.clone() })
                }
                Err(object_store::Error::Precondition { .. }) => {
                    Ok(VersionedUpdateResult::NotOnLatestVersion)
                }
                Err(object_store::Error::NotFound { .. }) => obj_not_found_res(),
                Err(err) => Err(obj_store_error(err)),
            }
        } else {
            // FIXME: `settings.storage_class()` is dropped, the copy lands in the
            // default class. object_store's `CopyOptions` has no attributes to carry it.
            let options =
                CopyOptions { extensions: request_extensions(ctx), ..Default::default() };
            match self
                .get_client(ctx.settings, Role::Write)
                .await?
                .copy_opts(&from, &to, options)
                .await
            {
                Ok(_) => {
                    Ok(VersionedUpdateResult::Updated { new_version: version.clone() })
                }
                Err(object_store::Error::NotFound { .. }) => obj_not_found_res(),
                Err(err) => Err(obj_store_error(err)),
            }
        }
    }

    #[instrument(skip(self, ctx))]
    async fn list_objects<'a>(
        &'a self,
        ctx: &StorageContext<'_>,
        prefix: &str,
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
        let prefix = ObjectPath::from(format!("{}/{}", self.backend.prefix(), prefix));
        let stream =
            self.get_client(ctx.settings, Role::Read).await?.list(Some(&prefix)).map(
                move |object| {
                    let prefix = prefix.clone();
                    object
                        .map_err(obj_store_error)
                        .and_then(|object| object_to_list_info(&prefix, &object))
                },
            );
        Ok(stream.boxed())
    }

    #[instrument(skip(self, ctx, id_prefixes))]
    async fn list_objects_with_id_prefixes<'a>(
        &'a self,
        ctx: &StorageContext<'_>,
        prefix: &str,
        id_prefixes: &[String],
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
        if !self.backend.ordered_offset_listing() {
            let listing = self.list_objects(ctx, prefix).await?;
            return Ok(filter_ids_by_id_prefix(listing, id_prefixes));
        }
        let root = ObjectPath::from(format!("{}/{}", self.backend.prefix(), prefix));
        let client = self.get_client(ctx.settings, Role::Read).await?;
        let listings: Vec<_> = id_prefixes
            .iter()
            .map(|id_prefix| {
                let offset = ObjectPath::from(format!("{root}/{id_prefix}"));
                let root = root.clone();
                let id_prefix = id_prefix.clone();
                client
                    .list_with_offset(Some(&root), &offset)
                    .map_err(obj_store_error)
                    .and_then(move |object| ready(object_to_list_info(&root, &object)))
                    // Keys arrive in order, so ids with this prefix are contiguous
                    // after the offset: the first miss ends this listing.
                    .try_take_while(move |info| {
                        ready(Ok(info.id.starts_with(id_prefix.as_str())))
                    })
                    .boxed()
            })
            .collect();
        Ok(stream::select_all(listings).boxed())
    }

    fn lists_id_prefixes_natively(&self) -> bool {
        self.backend.ordered_offset_listing()
    }

    #[instrument(skip(self, ctx, batch))]
    async fn delete_batch(
        &self,
        ctx: &StorageContext<'_>,
        prefix: &str,
        batch: Vec<(String, u64)>,
    ) -> StorageResult<DeleteObjectsResult> {
        let mut sizes = HashMap::new();
        let mut ids = Vec::new();
        for (id, size) in batch {
            let path = self.prefixed_path(format!("{prefix}/{}", id.as_str()).as_str());
            ids.push(Ok(path.clone()));
            sizes.insert(path, size);
        }
        let results = self
            .get_client(ctx.settings, Role::Write)
            .await?
            .delete_stream(stream::iter(ids).boxed());
        // FIXME: no throttle detection here. A key the store refused with a
        // 429/503 (or a per-key transient error in a bulk delete) is only
        // logged and shows up as a shortfall, which GC counts as a failure and
        // uses to skip dependent phases. The S3 SDK backend classifies those as
        // `StorageErrorKind::Throttled` so GC's deleter backs off and retries
        // the batch; GCS and Azure through object_store get no such signal,
        // because `delete_stream` yields untyped errors per key.
        let res = results
            .fold(DeleteObjectsResult::default(), |mut res, delete_result| {
                if let Ok(deleted_path) = delete_result {
                    if let Some(size) = sizes.get(&deleted_path) {
                        res.deleted_objects += 1;
                        res.deleted_bytes += *size;
                    }
                } else {
                    tracing::error!(
                        error = ?delete_result,
                        "Error deleting object",
                    );
                }
                ready(res)
            })
            .await;
        Ok(res)
    }

    #[instrument(skip(self, ctx))]
    async fn get_object_last_modified(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
    ) -> StorageResult<DateTime<Utc>> {
        let path = self.prefixed_path(path);
        let opts = GetOptions {
            head: true,
            extensions: request_extensions(ctx),
            ..Default::default()
        };
        let res = self
            .get_client(ctx.settings, Role::Read)
            .await?
            .get_opts(&path, opts)
            .await
            .map_err(Box::new)
            .capture_box()?;
        Ok(res.meta.last_modified)
    }

    #[instrument(skip(self, ctx))]
    async fn get_object_conditional(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        previous_version: Option<&VersionInfo>,
    ) -> StorageResult<GetModifiedResult> {
        match self.get_object_range_conditional(ctx, path, None, previous_version).await {
            Ok(Some((stream, new_version))) => {
                let reader = StreamReader::new(stream.map_err(std::io::Error::other));
                Ok(GetModifiedResult::Modified { data: Box::pin(reader), new_version })
            }
            Ok(None) => Ok(GetModifiedResult::OnLatestVersion),
            Err(e) => Err(e),
        }
    }

    #[instrument(skip(self, ctx))]
    async fn get_object_range(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
    ) -> StorageResult<(
        Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>,
        VersionInfo,
    )> {
        self.get_object_range_conditional(ctx, path, range, None).await.map(|v| {
            // If we got a result, then we can unwrap safely here:
            // Errors would be in the other branch, and None is only expected
            // if previous_version was passed in function call, but we set it to None
            #[expect(clippy::expect_used)]
            v.expect("Logic bug in get_object_range_conditional, should not get None")
        })
    }
}

impl ObjectStorage {
    /// HEAD `path` and classify it against our write-id. `Err` only on a HEAD
    /// failure. `head: true` keeps `GetResult::attributes`; bare `head()` drops
    /// user metadata.
    async fn read_back_after_conditional_failure(
        &self,
        ctx: &StorageContext<'_>,
        path: &ObjectPath,
        write_id: Option<&str>,
    ) -> StorageResult<ReadbackOutcome> {
        let Some(write_id) = write_id else { return Ok(ReadbackOutcome::NotOurs) };
        let client = self.get_client(ctx.settings, Role::Write).await?;
        let opts = GetOptions {
            head: true,
            extensions: request_extensions(ctx),
            ..Default::default()
        };
        let (stored_write_id, version) = match client.get_opts(path, opts).await {
            Ok(result) => (
                result
                    .attributes
                    .get(&Attribute::Metadata(std::borrow::Cow::Borrowed(
                        WRITE_ID_METADATA_KEY,
                    )))
                    .map(|v| v.as_ref().to_string()),
                VersionInfo {
                    etag: result.meta.e_tag.as_ref().cloned().map(ETag),
                    generation: result.meta.version.as_ref().cloned().map(Generation),
                },
            ),
            // Absent is conclusive (not a failed read-back): our write didn't land.
            Err(object_store::Error::NotFound { .. }) => {
                return Ok(ReadbackOutcome::NotOurs);
            }
            Err(err) => {
                warn!(
                    %path,
                    error = %err,
                    "readback HEAD failed; propagating the HEAD error"
                );
                return Err(obj_store_error(err));
            }
        };
        Ok(ReadbackOutcome::classify(write_id, stored_write_id.as_deref(), &version))
    }

    async fn get_object_range_conditional(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
        previous_version: Option<&VersionInfo>,
    ) -> StorageResult<
        Option<(
            Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>,
            VersionInfo,
        )>,
    > {
        let full_key = self.prefixed_path(path);
        let range = range.map(|range| {
            let usize_range = range.start..range.end;
            usize_range.into()
        });
        let opts = GetOptions {
            range,
            if_none_match: previous_version
                .as_ref()
                .and_then(|v| v.etag().map(|e| e.into())),
            extensions: request_extensions(ctx),
            ..Default::default()
        };
        let res = self
            .get_client(ctx.settings, Role::Read)
            .await?
            .get_opts(&full_key, opts)
            .await;

        match res {
            Ok(result) => {
                let version = VersionInfo {
                    etag: result.meta.e_tag.as_ref().cloned().map(ETag),
                    generation: result.meta.version.as_ref().cloned().map(Generation),
                };
                let stream = Box::pin(result.into_stream().map_err(obj_store_error));
                Ok(Some((stream, version)))
            }
            Err(object_store::Error::NotFound { .. }) => obj_not_found_res(),
            Err(object_store::Error::NotModified { .. }) => Ok(None),
            Err(err) => obj_store_error_res(err),
        }
    }
}

#[typetag::serde(tag = "object_store_provider_type")]
pub trait ObjectStoreBackend: Debug + Display + Sync + Send {
    /// Build the underlying `object_store` client for the given `role`.
    ///
    /// `role` selects which custom-header set (read vs write) the client carries.
    /// Backends without per-role headers (or without an HTTP layer) ignore it.
    fn mk_object_store(
        &self,
        key: &ClientSettingsKey,
        role: Role,
    ) -> Result<Arc<dyn ObjectStore>, StorageError>;

    /// Whether [`Self::mk_object_store`] varies with [`ClientSettingsKey`].
    fn client_varies_with_settings(&self) -> bool {
        true
    }

    /// Whether this backend's read and write header sets differ.
    ///
    /// When `false` (the default, and always the case with no custom headers),
    /// [`ObjectStorage`] uses a single shared client for both roles. When `true`,
    /// it builds two role-specific clients.
    fn read_write_headers_differ(&self) -> bool {
        false
    }

    /// The prefix for the object store.
    fn prefix(&self) -> String;

    /// Whether `list_with_offset` runs server side and returns keys in lexicographic
    /// order. Only then can [`ObjectStorage`] split an id listing by id prefix.
    fn ordered_offset_listing(&self) -> bool {
        false
    }

    /// Return structured metadata about this backend for display/repr.
    fn storage_info(&self) -> StorageInfo;

    /// We need this because `object_store`'s local file implementation doesn't sort refs. Since this
    /// implementation is used only for tests, it's OK to sort in memory.
    fn artificially_sort_refs_in_mem(&self) -> bool {
        false
    }

    fn default_settings(&self) -> Settings;

    fn can_write(&self) -> bool {
        true
    }

    /// Whether this backend should refuse creating a new repository at an empty
    /// prefix (the bucket root).
    fn restricts_empty_prefix_creation(&self) -> bool {
        false
    }

    /// Whether writes send `Settings::storage_class`. `false` only where
    /// `object_store` rejects the attribute: the local filesystem fails any put that has one.
    fn supports_storage_class(&self) -> bool {
        true
    }

    fn create_location_if_needed(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct InMemoryObjectStoreBackend {
    #[serde(skip, default = "default_in_memory_store")]
    store: Arc<InMemory>,
}

impl Default for InMemoryObjectStoreBackend {
    fn default() -> Self {
        Self { store: default_in_memory_store() }
    }
}

impl InMemoryObjectStoreBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Display for InMemoryObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InMemoryObjectStoreBackend")
    }
}

#[typetag::serde(name = "in_memory_object_store_provider")]
impl ObjectStoreBackend for InMemoryObjectStoreBackend {
    fn storage_info(&self) -> StorageInfo {
        StorageInfo { backend_type: "in-memory", fields: vec![] }
    }

    fn mk_object_store(
        &self,
        _key: &ClientSettingsKey,
        _role: Role,
    ) -> Result<Arc<dyn ObjectStore>, StorageError> {
        Ok(Arc::clone(&self.store) as Arc<dyn ObjectStore>)
    }

    fn client_varies_with_settings(&self) -> bool {
        false
    }

    fn prefix(&self) -> String {
        "".to_string()
    }

    fn default_settings(&self) -> Settings {
        Settings {
            concurrency: Some(ConcurrencySettings {
                // we do != 1 because we use this store for tests
                max_concurrent_requests_for_object: Some(
                    NonZeroU16::new(5).unwrap_or(NonZeroU16::MIN),
                ),
                ideal_concurrent_request_size: Some(
                    NonZeroU64::new(1).unwrap_or(NonZeroU64::MIN),
                ),
            }),
            retries: Some(RetriesSettings {
                max_tries: Some(NonZeroU16::MIN),
                initial_backoff_ms: Some(0),
                max_backoff_ms: Some(0),
            }),

            ..Default::default()
        }
    }
}

#[cfg(feature = "fs")]
#[derive(Debug, Serialize, Deserialize)]
pub struct LocalFileSystemObjectStoreBackend {
    path: PathBuf,
}

#[cfg(feature = "fs")]
impl Display for LocalFileSystemObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LocalFileSystemObjectStoreBackend(path={})", self.path.display())
    }
}

#[cfg(feature = "fs")]
#[typetag::serde(name = "local_file_system_object_store_provider")]
impl ObjectStoreBackend for LocalFileSystemObjectStoreBackend {
    fn storage_info(&self) -> StorageInfo {
        StorageInfo {
            backend_type: "local filesystem",
            fields: vec![("path", self.path.display().to_string())],
        }
    }

    fn mk_object_store(
        &self,
        _key: &ClientSettingsKey,
        _role: Role,
    ) -> Result<Arc<dyn ObjectStore>, StorageError> {
        let path = std::fs::canonicalize(&self.path).map_err(|err| {
            if err.kind() == std::io::ErrorKind::NotFound {
                StorageError::capture(StorageErrorKind::ObjectNotFound)
            } else {
                StorageError::capture(StorageErrorKind::IOError(err))
            }
        })?;
        let fs = LocalFileSystem::new_with_prefix(path).capture_box()?;
        Ok(Arc::new(fs))
    }

    fn prefix(&self) -> String {
        "".to_string()
    }

    fn artificially_sort_refs_in_mem(&self) -> bool {
        true
    }

    fn supports_storage_class(&self) -> bool {
        false
    }

    fn client_varies_with_settings(&self) -> bool {
        false
    }

    fn default_settings(&self) -> Settings {
        Settings {
            concurrency: Some(ConcurrencySettings {
                max_concurrent_requests_for_object: Some(
                    NonZeroU16::new(5).unwrap_or(NonZeroU16::MIN),
                ),
                ideal_concurrent_request_size: Some(
                    NonZeroU64::new(4 * 1024).unwrap_or(NonZeroU64::MIN),
                ),
            }),
            unsafe_use_conditional_update: Some(false),
            unsafe_use_metadata: Some(false),
            retries: Some(RetriesSettings {
                max_tries: Some(NonZeroU16::new(1).unwrap_or(NonZeroU16::MIN)),
                initial_backoff_ms: Some(0),
                max_backoff_ms: Some(0),
            }),
            ..Default::default()
        }
    }

    fn create_location_if_needed(&self) -> Result<(), StorageError> {
        std::fs::create_dir_all(&self.path).capture()?;
        Ok(())
    }
}

#[cfg(feature = "http")]
#[derive(Serialize, Deserialize)]
pub struct HttpObjectStoreBackend {
    pub url: String,
    pub config: Option<HashMap<ClientConfigKey, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,
}

#[cfg(feature = "http")]
impl Debug for HttpObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Don't use `..`: a new field must be shown or redacted explicitly
        let Self { url, config, headers } = self;
        f.debug_struct("HttpObjectStoreBackend")
            .field("url", url)
            .field("config", &config.as_ref().map(|c| RedactedValues(c.keys())))
            .field("headers", &headers.as_ref().map(|h| RedactedValues(h.keys())))
            .finish()
    }
}

#[cfg(feature = "http")]
impl Display for HttpObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let config_str = self
            .config
            .as_ref()
            .map(|c| {
                c.keys()
                    .map(|k| format!("{k:?}=<redacted>"))
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_else(|| "None".to_string());
        let headers_str = self
            .headers
            .as_ref()
            .map(|h| {
                h.keys().map(|k| format!("{k}=<redacted>")).collect::<Vec<_>>().join(", ")
            })
            .unwrap_or_else(|| "None".to_string());
        write!(
            f,
            "HttpObjectStoreBackend(url={}, config={}, headers=[{}])",
            self.url, config_str, headers_str
        )
    }
}

#[cfg(feature = "http")]
#[typetag::serde(name = "http_object_store_provider")]
impl ObjectStoreBackend for HttpObjectStoreBackend {
    fn storage_info(&self) -> StorageInfo {
        StorageInfo { backend_type: "HTTP", fields: vec![("url", self.url.clone())] }
    }

    fn mk_object_store(
        &self,
        key: &ClientSettingsKey,
        // HTTP storage is read-only; its `headers` apply to every (read) request.
        _role: Role,
    ) -> Result<Arc<dyn ObjectStore>, StorageError> {
        let empty = HashMap::new();
        let config = self.config.as_ref().unwrap_or(&empty);

        // Build a single ClientOptions accumulating all settings so that
        // with_client_options (which replaces, not merges) is called exactly once.
        // A user-supplied user_agent is kept by the attribution connector as a
        // prefix of the icechunk header.
        let mut client_opts =
            config.iter().fold(ClientOptions::new(), |opts, (key, value)| {
                opts.with_config(*key, value)
            });

        // Auto-enable AllowHttp for plain http:// URLs unless the user already set it.
        if !config.contains_key(&ClientConfigKey::AllowHttp)
            && self.url.starts_with("http:")
        {
            client_opts = client_opts.with_allow_http(true);
        }

        if let Some(hdrs) = &self.headers
            && !hdrs.is_empty()
        {
            let mut header_map = HeaderMap::new();
            for (k, v) in hdrs {
                let name = k.parse::<HeaderName>().map_err(|e| {
                    other_error(format!("invalid HTTP header name {k:?}: {e}"))
                })?;
                let value = HeaderValue::from_str(v).map_err(|e| {
                    other_error(format!("invalid HTTP header value for {k:?}: {e}"))
                })?;
                header_map.insert(name, value);
            }
            client_opts = client_opts.with_default_headers(header_map);
        }
        let client_opts = with_timeouts(client_opts, key);

        let builder = HttpBuilder::new()
            .with_url(&self.url)
            .with_client_options(client_opts)
            .with_retry(retry_config(key));

        let builder =
            builder.with_http_connector(attribution::AttributedHttpConnector::default());
        let store = builder.build().capture_box()?;

        Ok(Arc::new(store))
    }

    fn prefix(&self) -> String {
        "".to_string()
    }

    fn default_settings(&self) -> Settings {
        Default::default()
    }

    fn can_write(&self) -> bool {
        false
    }
}

#[cfg(feature = "s3")]
#[derive(Serialize, Deserialize)]
pub struct S3ObjectStoreBackend {
    pub bucket: String,
    pub prefix: Option<String>,
    pub credentials: Option<S3Credentials>,
    pub config: Option<S3Options>,
    /// Extra HTTP headers sent on read requests.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_read_headers: Vec<(String, String)>,
    /// Extra HTTP headers sent on write requests.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_write_headers: Vec<(String, String)>,
}

#[cfg(feature = "s3")]
impl Debug for S3ObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Don't use `..`: a new field must be shown or redacted explicitly
        let Self {
            bucket,
            prefix,
            credentials,
            config,
            extra_read_headers,
            extra_write_headers,
        } = self;
        f.debug_struct("S3ObjectStoreBackend")
            .field("bucket", bucket)
            .field("prefix", prefix)
            .field("credentials", credentials)
            .field("config", config)
            .field("extra_read_headers", &redacted_headers(extra_read_headers))
            .field("extra_write_headers", &redacted_headers(extra_write_headers))
            .finish()
    }
}

#[cfg(feature = "s3")]
impl Display for S3ObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "S3ObjectStoreBackend(bucket={}, prefix={}, config={})",
            self.bucket,
            self.prefix.as_deref().unwrap_or(""),
            self.config.as_ref().map(|c| c.to_string()).unwrap_or("None".to_string())
        )
    }
}

#[cfg(feature = "s3")]
#[typetag::serde(name = "s3_object_store_provider")]
impl ObjectStoreBackend for S3ObjectStoreBackend {
    fn storage_info(&self) -> StorageInfo {
        let mut fields = vec![("bucket", self.bucket.clone())];
        if let Some(prefix) = &self.prefix {
            fields.push(("prefix", prefix.clone()));
        }
        if let Some(config) = &self.config {
            fields.extend(config.info_fields());
        }
        StorageInfo { backend_type: "S3", fields }
    }

    fn mk_object_store(
        &self,
        key: &ClientSettingsKey,
        role: Role,
    ) -> Result<Arc<dyn ObjectStore>, StorageError> {
        let builder = AmazonS3Builder::new();

        let builder = match self.credentials.as_ref() {
            Some(S3Credentials::Static(credentials)) => {
                let builder = builder
                    .with_access_key_id(credentials.access_key_id.clone())
                    .with_secret_access_key(credentials.secret_access_key.clone());

                if let Some(session_token) = credentials.session_token.as_ref() {
                    builder.with_token(session_token.clone())
                } else {
                    builder
                }
            }
            Some(S3Credentials::Anonymous) => builder.with_skip_signature(true),
            // TODO: Support refreshable credentials
            _ => AmazonS3Builder::from_env(),
        };

        let builder = if let Some(config) = self.config.as_ref() {
            let builder = if let Some(region) = config.region.as_ref() {
                builder.with_region(region.clone())
            } else {
                builder
            };

            let builder = if let Some(endpoint) = config.endpoint_url.as_ref() {
                builder.with_endpoint(endpoint.clone())
            } else {
                builder
            };

            let builder = if config.requester_pays {
                builder.with_request_payer(true)
            } else {
                builder
            };

            builder
                .with_skip_signature(config.anonymous)
                .with_allow_http(config.allow_http)
        } else {
            builder
        };

        // Defaults
        let builder = builder
            .with_bucket_name(&self.bucket)
            .with_conditional_put(object_store::aws::S3ConditionalPut::ETagMatch);

        let builder = builder.with_retry(retry_config(key));

        // Apply custom headers and timeouts last: read every resolved client
        // option back out and re-pack it with them, so the replacing
        // `with_client_options` doesn't drop env/config-derived options.
        let headers = match role {
            Role::Read => &self.extra_read_headers,
            Role::Write => &self.extra_write_headers,
        };
        let opts = rebuilt_client_options(headers, key, |k| {
            builder.get_config_value(&object_store::aws::AmazonS3ConfigKey::Client(k))
        })?;
        let builder = match opts {
            Some(opts) => builder.with_client_options(opts),
            None => builder,
        };

        let builder =
            builder.with_http_connector(attribution::AttributedHttpConnector::default());
        let store = builder.build().capture_box()?;
        Ok(Arc::new(store))
    }

    // Headers are stored sorted (see `new_s3`/`new_gcs`), so this is order-insensitive.
    fn read_write_headers_differ(&self) -> bool {
        self.extra_read_headers != self.extra_write_headers
    }

    fn prefix(&self) -> String {
        self.prefix.clone().unwrap_or("".to_string())
    }

    fn restricts_empty_prefix_creation(&self) -> bool {
        true
    }

    fn ordered_offset_listing(&self) -> bool {
        true
    }

    fn default_settings(&self) -> Settings {
        Default::default()
    }
}

#[cfg(feature = "azure")]
#[derive(Serialize, Deserialize)]
pub struct AzureObjectStoreBackend {
    pub account: String,
    pub container: String,
    pub prefix: Option<String>,
    pub credentials: Option<AzureCredentials>,
    pub config: Option<HashMap<AzureConfigKey, String>>,
}

#[cfg(feature = "azure")]
impl Debug for AzureObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Don't use `..`: a new field must be shown or redacted explicitly
        let Self { account, container, prefix, credentials, config } = self;
        f.debug_struct("AzureObjectStoreBackend")
            .field("account", account)
            .field("container", container)
            .field("prefix", prefix)
            .field("credentials", credentials)
            .field("config", &config.as_ref().map(|c| RedactedValues(c.keys())))
            .finish()
    }
}

#[cfg(feature = "azure")]
impl Display for AzureObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "AzureObjectStoreBackend(account={}, container={}, prefix={})",
            self.account,
            self.container,
            self.prefix.as_deref().unwrap_or("")
        )
    }
}

#[cfg(feature = "azure")]
#[typetag::serde(name = "azure_object_store_provider")]
impl ObjectStoreBackend for AzureObjectStoreBackend {
    fn storage_info(&self) -> StorageInfo {
        let mut fields = vec![
            ("account", self.account.clone()),
            ("container", self.container.clone()),
        ];
        if let Some(prefix) = &self.prefix {
            fields.push(("prefix", prefix.clone()));
        }
        StorageInfo { backend_type: "Azure", fields }
    }

    fn mk_object_store(
        &self,
        key: &ClientSettingsKey,
        // TODO: Azure custom-header support
        _role: Role,
    ) -> Result<Arc<dyn ObjectStore>, StorageError> {
        let builder = MicrosoftAzureBuilder::new();

        let builder = match self.credentials.as_ref() {
            Some(AzureCredentials::Static(AzureStaticCredentials::AccessKey(key))) => {
                builder.with_access_key(key)
            }
            Some(AzureCredentials::Static(AzureStaticCredentials::SASToken(token))) => {
                builder.with_config(AzureConfigKey::SasKey, token)
            }
            Some(AzureCredentials::Static(AzureStaticCredentials::BearerToken(
                token,
            ))) => builder.with_bearer_token_authorization(token),
            Some(AzureCredentials::Refreshable(fetcher)) => {
                let credential_provider =
                    AzureRefreshableCredentialProvider::new(Arc::clone(fetcher));
                builder.with_credentials(Arc::new(credential_provider))
            }
            Some(AzureCredentials::Anonymous) => builder.with_skip_signature(true),
            None | Some(AzureCredentials::FromEnv) => MicrosoftAzureBuilder::from_env(),
        };

        // Either the account name should be provided or user_emulator should be set to true to use the default account
        let builder =
            builder.with_account(&self.account).with_container_name(&self.container);

        // Add options (user config takes precedence over defaults)
        let builder = self
            .config
            .as_ref()
            .unwrap_or(&HashMap::new())
            .iter()
            .fold(builder, |builder, (key, value)| builder.with_config(*key, value));
        // Apply timeouts last, preserving resolved client options. See the
        // matching block in `S3ObjectStoreBackend::mk_object_store` for rationale.
        let opts = rebuilt_client_options(&[], key, |k| {
            builder.get_config_value(&AzureConfigKey::Client(k))
        })?;
        let builder = match opts {
            Some(opts) => builder.with_client_options(opts),
            None => builder,
        };

        let builder = builder.with_retry(retry_config(key));

        let builder =
            builder.with_http_connector(attribution::AttributedHttpConnector::default());
        let store = builder.build().capture_box()?;
        Ok(Arc::new(store))
    }

    fn prefix(&self) -> String {
        self.prefix.clone().unwrap_or("".to_string())
    }

    fn restricts_empty_prefix_creation(&self) -> bool {
        true
    }

    fn default_settings(&self) -> Settings {
        Default::default()
    }
}

#[cfg(feature = "gcs")]
#[derive(Serialize, Deserialize)]
pub struct GcsObjectStoreBackend {
    pub bucket: String,
    pub prefix: Option<String>,
    pub credentials: Option<GcsCredentials>,
    pub config: Option<HashMap<GoogleConfigKey, String>>,
    /// Extra HTTP headers sent on read requests. Runtime-only: serialized on the
    /// struct (so they travel with pickled repos) but never persisted in the
    /// repository config. `skip_serializing_if` keeps the serialized form
    /// unchanged when unused, for back-compat with existing blobs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_read_headers: Vec<(String, String)>,
    /// Extra HTTP headers sent on write requests. See [`Self::extra_read_headers`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_write_headers: Vec<(String, String)>,
}

#[cfg(feature = "gcs")]
impl Debug for GcsObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Don't use `..`: a new field must be shown or redacted explicitly
        let Self {
            bucket,
            prefix,
            credentials,
            config,
            extra_read_headers,
            extra_write_headers,
        } = self;
        f.debug_struct("GcsObjectStoreBackend")
            .field("bucket", bucket)
            .field("prefix", prefix)
            .field("credentials", credentials)
            .field("config", &config.as_ref().map(|c| RedactedValues(c.keys())))
            .field("extra_read_headers", &redacted_headers(extra_read_headers))
            .field("extra_write_headers", &redacted_headers(extra_write_headers))
            .finish()
    }
}

#[cfg(feature = "gcs")]
impl Display for GcsObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "GcsObjectStoreBackend(bucket={}, prefix={})",
            self.bucket,
            self.prefix.as_deref().unwrap_or("")
        )
    }
}

#[cfg(feature = "gcs")]
#[typetag::serde(name = "gcs_object_store_provider")]
impl ObjectStoreBackend for GcsObjectStoreBackend {
    fn storage_info(&self) -> StorageInfo {
        let mut fields = vec![("bucket", self.bucket.clone())];
        if let Some(prefix) = &self.prefix {
            fields.push(("prefix", prefix.clone()));
        }
        StorageInfo { backend_type: "GCS", fields }
    }

    fn mk_object_store(
        &self,
        key: &ClientSettingsKey,
        role: Role,
    ) -> Result<Arc<dyn ObjectStore>, StorageError> {
        let builder = GoogleCloudStorageBuilder::new();

        let builder = match self.credentials.as_ref() {
            Some(GcsCredentials::Static(GcsStaticCredentials::ServiceAccount(path))) => {
                let path = path.clone().into_os_string().into_string().map_err(|_| {
                    other_error("invalid service account path".to_string())
                })?;
                builder.with_service_account_path(path)
            }
            Some(GcsCredentials::Static(GcsStaticCredentials::ServiceAccountKey(
                key,
            ))) => builder.with_service_account_key(key),
            Some(GcsCredentials::Static(
                GcsStaticCredentials::ApplicationCredentials(path),
            )) => {
                let path = path.clone().into_os_string().into_string().map_err(|_| {
                    other_error("invalid application credentials path".to_string())
                })?;
                builder.with_application_credentials(path)
            }
            Some(GcsCredentials::Static(GcsStaticCredentials::BearerToken(token))) => {
                let provider = StaticCredentialProvider::new(GcpCredential::from(token));
                builder.with_credentials(Arc::new(provider))
            }
            Some(GcsCredentials::Refreshable(fetcher)) => {
                let credential_provider =
                    GcsRefreshableCredentialProvider::new(Arc::clone(fetcher));
                builder.with_credentials(Arc::new(credential_provider))
            }
            Some(GcsCredentials::Anonymous) => builder.with_skip_signature(true),
            None | Some(GcsCredentials::FromEnv) => GoogleCloudStorageBuilder::from_env(),
        };

        let builder = builder.with_bucket_name(&self.bucket);

        // Delete objects one by one, each with its own retries. In a batch request a
        // key refused with a 429/503 is not retried, and GC counts it as a failed
        // delete. Some GCS-compatible endpoints don't support batches at all.
        // FIXME: batches would be faster. Enable them once `delete_batch` can detect
        // throttled keys and retry them.
        let builder = builder.with_disable_bulk_delete(true);

        // Add options (user config takes precedence over defaults)
        let builder = self
            .config
            .as_ref()
            .unwrap_or(&HashMap::new())
            .iter()
            .fold(builder, |builder, (key, value)| builder.with_config(*key, value));

        let builder = builder.with_retry(retry_config(key));

        // Apply custom headers and timeouts last, preserving resolved client
        // options. See the matching block in
        // `S3ObjectStoreBackend::mk_object_store` for rationale.
        let headers = match role {
            Role::Read => &self.extra_read_headers,
            Role::Write => &self.extra_write_headers,
        };
        let opts = rebuilt_client_options(headers, key, |k| {
            builder.get_config_value(&GoogleConfigKey::Client(k))
        })?;
        let builder = match opts {
            Some(opts) => builder.with_client_options(opts),
            None => builder,
        };

        let builder =
            builder.with_http_connector(attribution::AttributedHttpConnector::default());
        let store = builder.build().capture_box()?;
        Ok(Arc::new(store))
    }

    // Headers are stored sorted (see `new_s3`/`new_gcs`), so this is order-insensitive.
    fn read_write_headers_differ(&self) -> bool {
        self.extra_read_headers != self.extra_write_headers
    }

    fn prefix(&self) -> String {
        self.prefix.clone().unwrap_or("".to_string())
    }

    fn restricts_empty_prefix_creation(&self) -> bool {
        true
    }

    fn ordered_offset_listing(&self) -> bool {
        true
    }

    fn default_settings(&self) -> Settings {
        Default::default()
    }
}

#[cfg(feature = "gcs")]
#[derive(Debug)]
pub struct GcsRefreshableCredentialProvider {
    last_credential: Arc<RwLock<Option<GcsBearerCredential>>>,
    refresher: Arc<dyn GcsCredentialsFetcher>,
}

#[cfg(feature = "gcs")]
impl GcsRefreshableCredentialProvider {
    pub fn new(refresher: Arc<dyn GcsCredentialsFetcher>) -> Self {
        Self { last_credential: Arc::new(RwLock::new(None)), refresher }
    }

    pub async fn get_or_update_credentials(
        &self,
    ) -> Result<GcsBearerCredential, StorageError> {
        let last_credential = self.last_credential.read().await;

        // If we have a credential and it hasn't expired, return it
        if let Some(creds) = last_credential.as_ref()
            && let Some(expires_after) = creds.expires_after
            && expires_after
                > Utc::now() + TimeDelta::seconds(rand::random_range(120..=180))
        {
            return Ok(creds.clone());
        }

        drop(last_credential);
        let mut last_credential = self.last_credential.write().await;

        // Otherwise, refresh the credential and cache it
        let creds = self.refresher.get().await.map_err(other_error)?;
        *last_credential = Some(creds.clone());
        Ok(creds)
    }
}

#[async_trait]
#[cfg(feature = "gcs")]
impl CredentialProvider for GcsRefreshableCredentialProvider {
    type Credential = GcpCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<Self::Credential>> {
        let creds = self.get_or_update_credentials().await.map_err(|e| {
            object_store::Error::Generic { store: "gcp", source: Box::new(e) }
        })?;
        Ok(Arc::new(GcpCredential::from(&creds)))
    }
}

#[cfg(feature = "azure")]
#[derive(Debug)]
pub struct AzureRefreshableCredentialProvider {
    last_credential: Arc<RwLock<Option<AzureRefreshableCredential>>>,
    refresher: Arc<dyn AzureCredentialsFetcher>,
}

#[cfg(feature = "azure")]
impl AzureRefreshableCredentialProvider {
    pub fn new(refresher: Arc<dyn AzureCredentialsFetcher>) -> Self {
        Self { last_credential: Arc::new(RwLock::new(None)), refresher }
    }

    pub async fn get_or_update_credentials(
        &self,
    ) -> Result<AzureRefreshableCredential, StorageError> {
        let last_credential = self.last_credential.read().await;

        // If we have a credential and it hasn't expired, return it
        if let Some(creds) = last_credential.as_ref()
            && let Some(expires_after) = creds.expires_after()
            && expires_after
                > Utc::now() + TimeDelta::seconds(rand::random_range(120..=180))
        {
            return Ok(creds.clone());
        }

        drop(last_credential);
        let mut last_credential = self.last_credential.write().await;

        // Otherwise, refresh the credential and cache it
        let creds = self.refresher.get().await.map_err(other_error)?;
        *last_credential = Some(creds.clone());
        Ok(creds)
    }
}

#[cfg(feature = "azure")]
fn to_azure_credential(
    cred: &AzureRefreshableCredential,
) -> object_store::Result<AzureCredential> {
    match cred {
        AzureRefreshableCredential::BearerToken { bearer, .. } => {
            Ok(AzureCredential::BearerToken(bearer.clone()))
        }
        AzureRefreshableCredential::SASToken { token, .. } => {
            Ok(AzureCredential::SASToken(
                url::form_urlencoded::parse(token.as_bytes()).into_owned().collect(),
            ))
        }
        AzureRefreshableCredential::AccessKey { key, .. } => {
            Ok(AzureCredential::AccessKey(AzureAccessKey::try_new(key)?))
        }
    }
}

#[async_trait]
#[cfg(feature = "azure")]
impl CredentialProvider for AzureRefreshableCredentialProvider {
    type Credential = AzureCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<Self::Credential>> {
        let creds = self.get_or_update_credentials().await.map_err(|e| {
            object_store::Error::Generic { store: "azure", source: Box::new(e) }
        })?;
        Ok(Arc::new(to_azure_credential(&creds)?))
    }
}

fn object_to_list_info(
    prefix: &ObjectPath,
    object: &ObjectMeta,
) -> StorageResult<ListInfo<String>> {
    let created_at = object.last_modified;
    let parts = object.location.prefix_match(prefix).ok_or_else(|| {
        StorageError::capture(StorageErrorKind::BadPrefix(
            object.location.to_string().into(),
        ))
    })?;
    // `object_store` percent-encodes path parts, decode them so the id matches
    // the path the object was written with. A part that doesn't decode to UTF-8
    // wasn't written by us, keep it encoded so it doesn't fail the whole listing.
    let id = parts
        .map(|part| match percent_decode_str(part.as_ref()).decode_utf8() {
            Ok(decoded) => decoded.into_owned(),
            Err(_) => part.as_ref().to_string(),
        })
        .collect::<Vec<_>>()
        .join("/");
    let size_bytes = object.size;
    Ok(ListInfo { id, created_at, size_bytes })
}

#[cfg(all(test, feature = "fs"))]
mod tests {
    use std::path::PathBuf;

    use futures::{StreamExt as _, TryStreamExt as _, stream};
    use icechunk_macros::tokio_test;
    use tempfile::TempDir;

    use super::{
        Attribute, Attributes, Bytes, GetOptions, ObjectPath, ObjectStorage,
        ReadbackOutcome, Role, Settings, Storage as _, StorageContext,
        VersionedUpdateResult,
    };
    #[cfg(feature = "http")]
    use super::{NonZeroU16, RetriesSettings, Url};

    const SECRET: &str = "hunter2";

    #[cfg(feature = "gcs")]
    #[test]
    fn gcs_debug_hides_secrets() {
        use super::{GcsBearerCredential, GcsCredentials, GcsStaticCredentials};

        let bearer =
            GcsBearerCredential { bearer: SECRET.to_string(), expires_after: None };
        for (credentials, expected) in [
            (
                GcsStaticCredentials::ServiceAccountKey(SECRET.to_string()),
                "Static(ServiceAccountKey(****))",
            ),
            (
                GcsStaticCredentials::BearerToken(bearer),
                "Static(BearerToken(GcsBearerCredential { bearer: ****, expires_after: None }))",
            ),
            (
                GcsStaticCredentials::ServiceAccount("/key.json".into()),
                r#"Static(ServiceAccount("/key.json"))"#,
            ),
        ] {
            assert_eq!(format!("{:?}", GcsCredentials::Static(credentials)), expected);
        }
    }

    #[cfg(feature = "azure")]
    #[test]
    fn azure_debug_hides_secrets() {
        use super::{AzureRefreshableCredential, AzureStaticCredentials};

        let secret = || SECRET.to_string();
        for (credentials, expected) in [
            (AzureStaticCredentials::AccessKey(secret()), "AccessKey(****)"),
            (AzureStaticCredentials::SASToken(secret()), "SASToken(****)"),
            (AzureStaticCredentials::BearerToken(secret()), "BearerToken(****)"),
        ] {
            assert_eq!(format!("{credentials:?}"), expected);
        }
        for (credentials, expected) in [
            (
                AzureRefreshableCredential::AccessKey {
                    key: secret(),
                    expires_after: None,
                },
                "AccessKey { key: ****, expires_after: None }",
            ),
            (
                AzureRefreshableCredential::SASToken {
                    token: secret(),
                    expires_after: None,
                },
                "SASToken { token: ****, expires_after: None }",
            ),
            (
                AzureRefreshableCredential::BearerToken {
                    bearer: secret(),
                    expires_after: None,
                },
                "BearerToken { bearer: ****, expires_after: None }",
            ),
        ] {
            assert_eq!(format!("{credentials:?}"), expected);
        }
    }

    #[cfg(all(feature = "s3", feature = "gcs", feature = "azure", feature = "http"))]
    #[tokio_test]
    async fn storage_debug_and_display_hide_secrets() {
        use super::{
            AzureConfigKey, AzureObjectStoreBackend, ClientConfigKey,
            GcsBearerCredential, GcsCredentials, GcsObjectStoreBackend,
            GcsStaticCredentials, GoogleConfigKey, HttpObjectStoreBackend,
            ObjectStoreBackend, S3ObjectStoreBackend,
        };
        use std::{collections::HashMap, sync::Arc};

        let headers = || vec![("authorization".to_string(), SECRET.to_string())];
        let proxy = ClientConfigKey::ProxyUrl;
        let proxy_url = format!("http://user:{SECRET}@localhost");
        let backends: [Arc<dyn ObjectStoreBackend>; 4] = [
            Arc::new(HttpObjectStoreBackend {
                url: "https://example.com".to_string(),
                config: Some(HashMap::from([(proxy, proxy_url.clone())])),
                headers: Some(headers().into_iter().collect()),
            }),
            Arc::new(S3ObjectStoreBackend {
                bucket: "bucket".to_string(),
                prefix: None,
                credentials: None,
                config: None,
                extra_read_headers: headers(),
                extra_write_headers: headers(),
            }),
            Arc::new(AzureObjectStoreBackend {
                account: "account".to_string(),
                container: "container".to_string(),
                prefix: None,
                credentials: None,
                config: Some(HashMap::from([(
                    AzureConfigKey::Client(proxy),
                    proxy_url.clone(),
                )])),
            }),
            Arc::new(GcsObjectStoreBackend {
                bucket: "bucket".to_string(),
                prefix: None,
                credentials: Some(GcsCredentials::Static(
                    GcsStaticCredentials::BearerToken(GcsBearerCredential {
                        bearer: SECRET.to_string(),
                        expires_after: None,
                    }),
                )),
                config: Some(HashMap::from([(
                    GoogleConfigKey::Client(proxy),
                    proxy_url,
                )])),
                extra_read_headers: headers(),
                extra_write_headers: headers(),
            }),
        ];
        for backend in backends {
            let storage = ObjectStorage::from_backend(backend);
            // The clients hold credentials and headers too
            storage.get_client(&Settings::default(), Role::Read).await.unwrap();
            for text in [format!("{storage:?}"), storage.to_string()] {
                assert!(!text.contains(SECRET), "{text}");
            }
        }
    }

    /// GC fans listings out per id prefix only where the store lists a prefix
    /// natively. Backends that filter a full listing client-side must report
    /// `false`, or that fan-out repeats the full listing once per prefix; GCS
    /// must report `true`, or GC falls back to one serial listing.
    #[tokio_test]
    async fn native_prefix_listing_matches_the_backend() {
        let tmp_dir = TempDir::new().unwrap();
        let local = ObjectStorage::new_local_filesystem(tmp_dir.path()).await.unwrap();
        assert!(!local.lists_id_prefixes_natively());
        let memory = ObjectStorage::new_in_memory().await.unwrap();
        assert!(!memory.lists_id_prefixes_natively());
        #[cfg(feature = "gcs")]
        {
            // building the client makes no requests
            let gcs = super::new_gcs_storage(
                "bucket".to_string(),
                None,
                Some(super::GcsCredentials::Anonymous),
                None,
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            assert!(gcs.lists_id_prefixes_natively());
        }
    }

    #[tokio_test]
    async fn test_serialize_object_store() {
        let tmp_dir = TempDir::new().unwrap();
        let store = ObjectStorage::new_local_filesystem(tmp_dir.path()).await.unwrap();

        let serialized = serde_json::to_string(&store).unwrap();

        let deserialized: ObjectStorage = serde_json::from_str(&serialized).unwrap();
        assert_eq!(
            store.backend.as_ref().prefix(),
            deserialized.backend.as_ref().prefix()
        );
    }

    struct TestLocalPath(String);

    impl From<&TestLocalPath> for PathBuf {
        fn from(path: &TestLocalPath) -> Self {
            PathBuf::from(&path.0)
        }
    }

    impl Drop for TestLocalPath {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio_test]
    async fn test_canonicalize_path() {
        // Absolute path
        let tmp_dir = TempDir::new().unwrap();
        let store = ObjectStorage::new_local_filesystem(tmp_dir.path()).await;
        assert!(store.is_ok());

        // Relative path
        let rel_path = "relative/path";
        let store =
            ObjectStorage::new_local_filesystem(PathBuf::from(&rel_path).as_path()).await;
        assert!(store.is_ok());

        // Relative with leading ./
        let rel_path = TestLocalPath("./other/path".to_string());
        let store =
            ObjectStorage::new_local_filesystem(PathBuf::from(&rel_path).as_path()).await;
        assert!(store.is_ok());
    }

    #[tokio_test]
    async fn readback_of_absent_object_is_not_ours() {
        // Absent is conclusive: our write didn't land.
        let store = ObjectStorage::new_in_memory().await.unwrap();
        let outcome = store
            .read_back_after_conditional_failure(
                &StorageContext::unattributed(&Settings::default()),
                &ObjectPath::from("missing"),
                Some("some-write-id"),
            )
            .await
            .unwrap();
        assert_eq!(outcome, ReadbackOutcome::NotOurs);
    }

    #[tokio_test]
    async fn conditional_copy_and_get_roundtrip_etag() {
        // Etags must round-trip verbatim into if_match/if_none_match:
        // object_store compares them by exact string equality, so stripping
        // quotes turns every conditional copy into a spurious conflict.
        let store = ObjectStorage::new_in_memory().await.unwrap();
        let settings = store.default_settings().await.unwrap();
        let ctx = StorageContext::unattributed(&settings);
        let path = "conditional-roundtrip";
        let version = match store
            .put_object(
                &ctx,
                path,
                Bytes::from_static(b"payload"),
                None,
                Default::default(),
                None,
            )
            .await
            .unwrap()
        {
            VersionedUpdateResult::Updated { new_version } => new_version,
            VersionedUpdateResult::NotOnLatestVersion => {
                panic!("unconditional put must succeed")
            }
        };

        let copied = store
            .copy_object(&ctx, path, "conditional-roundtrip-copy", None, &version)
            .await
            .unwrap();
        assert!(matches!(copied, VersionedUpdateResult::Updated { .. }));

        let not_modified = store
            .get_object_range_conditional(&ctx, path, None, Some(&version))
            .await
            .unwrap();
        assert!(not_modified.is_none());
    }

    /// HEAD `path` on the underlying `object_store` and return the attributes
    /// it holds. The in-memory store keeps put attributes, so this observes
    /// exactly what `put_object` sent.
    #[expect(clippy::unwrap_used)]
    async fn stored_attributes(
        store: &ObjectStorage,
        settings: &Settings,
        path: &str,
    ) -> Attributes {
        let client = store.get_client(settings, Role::Read).await.unwrap();
        let opts = GetOptions { head: true, ..Default::default() };
        client.get_opts(&store.prefixed_path(path), opts).await.unwrap().attributes
    }

    #[tokio_test]
    async fn storage_class_is_sent_even_without_metadata() {
        // The storage class is not user metadata: it must reach the object
        // store even when `unsafe_use_metadata` is off.
        let store = ObjectStorage::new_in_memory().await.unwrap();
        let settings = Settings {
            storage_class: Some("STANDARD_IA".to_string()),
            unsafe_use_metadata: Some(false),
            ..Settings::default()
        };
        let ctx = StorageContext::unattributed(&settings);
        let path = "chunks/with-class";
        store
            .put_object(
                &ctx,
                path,
                Bytes::from_static(b"payload"),
                Some("application/octet-stream"),
                vec![("k".to_string(), "v".to_string())],
                None,
            )
            .await
            .unwrap()
            .must_write()
            .unwrap();

        let attributes = stored_attributes(&store, &settings, path).await;
        assert_eq!(
            attributes.get(&Attribute::StorageClass).map(|v| v.as_ref()),
            Some("STANDARD_IA")
        );
        // ...while everything that *is* metadata stayed behind the guard.
        assert_eq!(attributes.len(), 1);
    }

    #[tokio_test]
    async fn no_storage_class_attribute_when_unset() {
        let store = ObjectStorage::new_in_memory().await.unwrap();
        let settings = store.default_settings().await.unwrap();
        let ctx = StorageContext::unattributed(&settings);
        let path = "chunks/without-class";
        store
            .put_object(&ctx, path, Bytes::from_static(b"payload"), None, vec![], None)
            .await
            .unwrap()
            .must_write()
            .unwrap();

        let attributes = stored_attributes(&store, &settings, path).await;
        assert!(attributes.get(&Attribute::StorageClass).is_none());
    }

    #[tokio_test]
    async fn local_filesystem_ignores_storage_class() {
        // `object_store`'s `LocalFileSystem` rejects any put attribute with
        // `NotImplemented`, and a filesystem has no storage tiers anyway, so a
        // configured class must be dropped rather than fail every write.
        let tmp_dir = TempDir::new().unwrap();
        let store = ObjectStorage::new_local_filesystem(tmp_dir.path()).await.unwrap();
        let settings = Settings {
            storage_class: Some("STANDARD_IA".to_string()),
            ..store.default_settings().await.unwrap()
        };
        let ctx = StorageContext::unattributed(&settings);
        let path = "chunks/on-disk";
        store
            .put_object(&ctx, path, Bytes::from_static(b"payload"), None, vec![], None)
            .await
            .unwrap()
            .must_write()
            .unwrap();

        let on_disk =
            std::fs::read(tmp_dir.path().join("chunks").join("on-disk")).unwrap();
        assert_eq!(on_disk, b"payload");
    }

    #[tokio_test]
    async fn list_objects_returns_ids_as_they_were_written() {
        // Listed ids are used as ref names and passed back as paths. `é` is the
        // tag from #2521, `100%` has a literal `%`, and `%41` must not decode to `A`.
        let tmp_dir = TempDir::new().unwrap();
        let stores = [
            ObjectStorage::new_local_filesystem(tmp_dir.path()).await.unwrap(),
            ObjectStorage::new_in_memory().await.unwrap(),
        ];
        let ids = ["tag.é/ref.json", "tag.100%/ref.json", "tag.%41/ref.json"];
        for store in stores {
            let settings = store.default_settings().await.unwrap();
            let ctx = StorageContext::unattributed(&settings);
            for id in ids {
                store
                    .put_object(
                        &ctx,
                        &format!("refs/{id}"),
                        Bytes::from_static(b"{}"),
                        None,
                        vec![],
                        None,
                    )
                    .await
                    .unwrap()
                    .must_write()
                    .unwrap();
            }

            let mut listed: Vec<String> = store
                .list_objects(&ctx, "refs/")
                .await
                .unwrap()
                .map_ok(|info| info.id)
                .try_collect()
                .await
                .unwrap();
            listed.sort();
            let mut expected = ids.map(String::from);
            expected.sort();
            assert_eq!(listed, expected);

            for id in &listed {
                store.get_object(&ctx, &format!("refs/{id}"), None).await.unwrap();
            }
            let deleted = store
                .delete_objects(
                    &ctx,
                    "refs",
                    stream::iter(listed.into_iter().map(|id| (id, 2))).boxed(),
                )
                .await
                .unwrap();
            assert_eq!(deleted.deleted_objects, 3);
        }
    }

    #[tokio_test]
    async fn list_objects_keeps_keys_that_are_not_utf8() {
        // Objects written by other tools can have keys that don't decode to
        // UTF-8. They must not fail the listing.
        let tmp_dir = TempDir::new().unwrap();
        let store = ObjectStorage::new_local_filesystem(tmp_dir.path()).await.unwrap();
        let settings = store.default_settings().await.unwrap();
        let ctx = StorageContext::unattributed(&settings);
        std::fs::create_dir_all(tmp_dir.path().join("refs")).unwrap();
        std::fs::write(tmp_dir.path().join("refs").join("stray%FF"), b"").unwrap();

        let listed: Vec<String> = store
            .list_objects(&ctx, "refs/")
            .await
            .unwrap()
            .map_ok(|info| info.id)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed, ["stray%FF"]);
    }

    #[tokio_test]
    async fn conditional_copy_keeps_storage_class() {
        let store = ObjectStorage::new_in_memory().await.unwrap();
        let settings = Settings {
            storage_class: Some("STANDARD_IA".to_string()),
            ..store.default_settings().await.unwrap()
        };
        let ctx = StorageContext::unattributed(&settings);
        let version = store
            .put_object(
                &ctx,
                "config",
                Bytes::from_static(b"payload"),
                None,
                vec![],
                None,
            )
            .await
            .unwrap()
            .must_write()
            .unwrap();
        assert!(version.etag().is_some());

        store
            .copy_object(&ctx, "config", "config-backup", None, &version)
            .await
            .unwrap()
            .must_write()
            .unwrap();

        let attributes = stored_attributes(&store, &settings, "config-backup").await;
        assert_eq!(
            attributes.get(&Attribute::StorageClass).map(|v| v.as_ref()),
            Some("STANDARD_IA")
        );
    }

    #[cfg(feature = "http")]
    #[tokio_test]
    async fn readback_head_failure_propagates() {
        // Unreachable endpoint: the readback HEAD fails with a non-NotFound
        // error, which must propagate instead of faking a conflict.
        let store = ObjectStorage::new_http(
            &Url::parse("http://127.0.0.1:9").unwrap(),
            None,
            None,
        )
        .unwrap();
        let settings = Settings {
            retries: Some(RetriesSettings {
                max_tries: Some(NonZeroU16::new(1).unwrap()),
                initial_backoff_ms: Some(1),
                max_backoff_ms: Some(1),
            }),
            ..Default::default()
        };
        let ctx = StorageContext::unattributed(&settings);
        store
            .read_back_after_conditional_failure(
                &ctx,
                &ObjectPath::from("missing"),
                Some("some-write-id"),
            )
            .await
            .expect_err("HEAD against an unreachable endpoint must fail");
    }
}

// Factory functions

pub async fn new_in_memory_storage() -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    let st = ObjectStorage::new_in_memory().await?;
    Ok(Arc::new(st))
}

#[cfg(feature = "fs")]
pub async fn new_local_filesystem_storage(
    path: &StdPath,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    let st = ObjectStorage::new_local_filesystem(path).await?;
    Ok(Arc::new(st))
}

#[cfg(feature = "http")]
pub fn new_http_storage(
    base_url: &str,
    config: Option<HashMap<String, String>>,
    headers: Option<HashMap<String, String>>,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    use std::str::FromStr as _;
    let base_url = Url::parse(base_url)
        .map_err(|e| StorageErrorKind::CannotParseUrl {
            cause: e,
            url: base_url.to_string(),
        })
        .capture()?;
    let config = config
        .unwrap_or_default()
        .iter()
        .filter_map(|(k, v)| {
            ClientConfigKey::from_str(k).ok().map(|key| (key, v.clone()))
        })
        .collect();
    let st = ObjectStorage::new_http(&base_url, Some(config), headers)?;
    Ok(Arc::new(st))
}

#[cfg(feature = "s3")]
pub async fn new_s3_object_store_storage(
    config: S3Options,
    bucket: String,
    prefix: Option<String>,
    credentials: Option<S3Credentials>,
    extra_read_headers: Vec<(String, String)>,
    extra_write_headers: Vec<(String, String)>,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    if let Some(endpoint) = &config.endpoint_url
        && (endpoint.contains("fly.storage.tigris.dev")
            || endpoint.contains("t3.storage.dev"))
    {
        return Err(StorageError::from(other_error(
            "Tigris Storage is not S3 compatible, use the Tigris specific constructor instead"
                .to_string(),
        )));
    }
    if config.requester_pays {
        tracing::info!(
            "Requester pays: you pay for every request to s3://{bucket} and all the data downloaded from it"
        );
    }
    let storage = ObjectStorage::new_s3(
        bucket,
        prefix,
        credentials,
        Some(config),
        extra_read_headers,
        extra_write_headers,
    )
    .await?;
    Ok(Arc::new(storage))
}

#[cfg(feature = "azure")]
pub async fn new_azure_blob_storage(
    account: String,
    container: String,
    prefix: Option<String>,
    credentials: Option<AzureCredentials>,
    config: Option<HashMap<String, String>>,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    use object_store::azure::AzureConfigKey;
    let config = config
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(key, value)| key.parse::<AzureConfigKey>().map(|k| (k, value)).ok())
        .collect();
    let storage =
        ObjectStorage::new_azure(account, container, prefix, credentials, Some(config))
            .await?;
    Ok(Arc::new(storage))
}

#[cfg(feature = "gcs")]
pub fn new_gcs_storage(
    bucket: String,
    prefix: Option<String>,
    credentials: Option<GcsCredentials>,
    config: Option<HashMap<String, String>>,
    extra_read_headers: Vec<(String, String)>,
    extra_write_headers: Vec<(String, String)>,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    use object_store::gcp::GoogleConfigKey;
    let config = config
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(key, value)| {
            key.parse::<GoogleConfigKey>().map(|k| (k, value)).ok()
        })
        .collect();
    if let Some((_, project)) = extra_read_headers
        .iter()
        .chain(&extra_write_headers)
        .find(|(name, _)| name.eq_ignore_ascii_case("x-goog-user-project"))
    {
        tracing::info!(
            "Requester pays: you pay for every request to gs://{bucket} and all the data downloaded from it, billed to project {project}"
        );
    }
    let storage = ObjectStorage::new_gcs(
        bucket,
        prefix,
        credentials,
        Some(config),
        extra_read_headers,
        extra_write_headers,
    )?;
    Ok(Arc::new(storage))
}

#[cfg(all(test, feature = "s3"))]
mod s3_header_tests {
    use std::sync::Arc;

    use icechunk_macros::tokio_test;
    use icechunk_storage::{ClientSettingsKey, Settings, s3_config::S3Options};

    use super::{ObjectStorage, ObjectStoreBackend as _, Role, S3ObjectStoreBackend};

    fn backend(read: &[(&str, &str)], write: &[(&str, &str)]) -> S3ObjectStoreBackend {
        let to_vec = |hs: &[(&str, &str)]| {
            hs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
        };
        S3ObjectStoreBackend {
            bucket: "testbucket".to_string(),
            prefix: Some("p".to_string()),
            credentials: None,
            config: Some(S3Options::default().with_region("us-east-1")),
            extra_read_headers: to_vec(read),
            extra_write_headers: to_vec(write),
        }
    }

    /// Whether the read-role and write-role clients are the *same* `Arc`. Goes
    /// through `new_s3` so the construction-time header sort is exercised.
    #[expect(clippy::unwrap_used)]
    async fn read_and_write_share_client(
        read: &[(&str, &str)],
        write: &[(&str, &str)],
    ) -> bool {
        let to_vec = |hs: &[(&str, &str)]| {
            hs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
        };
        let storage = ObjectStorage::new_s3(
            "testbucket".to_string(),
            Some("p".to_string()),
            None,
            Some(S3Options::default().with_region("us-east-1")),
            to_vec(read),
            to_vec(write),
        )
        .await
        .unwrap();
        let settings = Settings::default();
        let read_client = storage.get_client(&settings, Role::Read).await.unwrap();
        let write_client = storage.get_client(&settings, Role::Write).await.unwrap();
        Arc::ptr_eq(&read_client, &write_client)
    }

    /// No headers, or equal read/write sets (in any order) -> a single shared
    /// client serves both roles (one connection pool).
    #[tokio_test]
    async fn test_equal_headers_share_one_client() {
        assert!(read_and_write_share_client(&[], &[]).await);
        let same = &[("x-amz-meta-a", "1")];
        assert!(read_and_write_share_client(same, same).await);
        // Same set, different order -> still one client (headers stored sorted).
        assert!(
            read_and_write_share_client(
                &[("x-amz-meta-a", "1"), ("x-amz-meta-b", "2")],
                &[("x-amz-meta-b", "2"), ("x-amz-meta-a", "1")],
            )
            .await
        );
    }

    /// Differing read/write sets -> two distinct, role-specific clients.
    #[tokio_test]
    async fn test_differing_headers_use_two_clients() {
        assert!(
            !read_and_write_share_client(
                &[],
                &[("x-amz-acl", "bucket-owner-full-control")]
            )
            .await
        );
        assert!(
            !read_and_write_share_client(
                &[("x-amz-meta-r", "1")],
                &[("x-amz-meta-w", "1")]
            )
            .await
        );
    }

    /// Building the client succeeds for each role when headers are set: this
    /// exercises the read-back + `with_client_options` path.
    #[test]
    fn test_mk_object_store_with_headers_builds() {
        let b = backend(
            &[("x-amz-meta-reader", "r")],
            &[("x-amz-acl", "bucket-owner-full-control")],
        );
        let key = ClientSettingsKey::from_settings(&Settings::default());
        assert!(b.mk_object_store(&key, Role::Read).is_ok());
        assert!(b.mk_object_store(&key, Role::Write).is_ok());
    }

    /// An invalid header name surfaces as an error at client-build time.
    #[test]
    fn test_mk_object_store_invalid_header_errs() {
        let b = backend(&[], &[("bad header", "v")]);
        let key = ClientSettingsKey::from_settings(&Settings::default());
        assert!(b.mk_object_store(&key, Role::Write).is_err());
    }

    /// Headers round-trip through serde, and `skip_serializing_if` keeps the
    /// serialized form unchanged when they are empty (back-compat).
    #[test]
    fn test_headers_serde_roundtrip() {
        let empty = backend(&[], &[]);
        let json = serde_json::to_string(&empty).unwrap();
        assert!(!json.contains("extra_read_headers"), "got: {json}");
        assert!(!json.contains("extra_write_headers"), "got: {json}");

        let with = backend(&[], &[("x-amz-acl", "bucket-owner-full-control")]);
        let json = serde_json::to_string(&with).unwrap();
        assert!(json.contains("x-amz-acl"), "got: {json}");
        let back: S3ObjectStoreBackend = serde_json::from_str(&json).unwrap();
        assert_eq!(back.extra_write_headers, with.extra_write_headers);
        assert!(back.extra_read_headers.is_empty());
    }
}

#[cfg(all(test, feature = "http"))]
mod http_tests {
    use std::collections::HashMap;

    use icechunk_storage::{ClientSettingsKey, Settings};

    use super::{HttpObjectStoreBackend, ObjectStoreBackend as _};

    #[expect(clippy::expect_used, reason = "test helper, panicking on bad input is fine")]
    fn backend(
        opts: &[(&str, &str)],
        headers: &[(&str, &str)],
    ) -> HttpObjectStoreBackend {
        let config = opts
            .iter()
            .map(|(k, v)| (k.parse().expect("valid ClientConfigKey"), (*v).to_string()))
            .collect();
        let headers = headers
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect::<HashMap<_, _>>();
        HttpObjectStoreBackend {
            url: "https://example.com/".to_string(),
            config: Some(config),
            headers: if headers.is_empty() { None } else { Some(headers) },
        }
    }

    /// Store builds with opts only (no headers).
    #[test]
    fn test_mk_object_store_opts_only() {
        let b = backend(&[("allow_http", "true")], &[]);
        let key = ClientSettingsKey::from_settings(&Settings::default());
        assert!(b.mk_object_store(&key, super::Role::Read).is_ok());
    }

    /// Store builds with headers only (no opts).
    #[test]
    fn test_mk_object_store_headers_only() {
        let b = backend(&[], &[("Authorization", "Bearer token123")]);
        let key = ClientSettingsKey::from_settings(&Settings::default());
        assert!(b.mk_object_store(&key, super::Role::Read).is_ok());
    }

    /// Store builds when both opts and headers are present — the opts-clobber
    /// bug would have caused `allow_http` to be silently dropped in this case.
    #[test]
    fn test_mk_object_store_opts_and_headers() {
        let b =
            backend(&[("allow_http", "true")], &[("Authorization", "Bearer token123")]);
        let key = ClientSettingsKey::from_settings(&Settings::default());
        assert!(b.mk_object_store(&key, super::Role::Read).is_ok());
    }

    /// A header name containing a space is invalid and must return Err.
    #[test]
    fn test_mk_object_store_invalid_header_name() {
        let b = backend(&[], &[("bad header", "value")]);
        let key = ClientSettingsKey::from_settings(&Settings::default());
        assert!(b.mk_object_store(&key, super::Role::Read).is_err());
    }

    /// A header value containing a newline is invalid and must return Err.
    #[test]
    fn test_mk_object_store_invalid_header_value() {
        let b = backend(&[], &[("X-Custom", "val\nue")]);
        let key = ClientSettingsKey::from_settings(&Settings::default());
        assert!(b.mk_object_store(&key, super::Role::Read).is_err());
    }
}

#[cfg(all(test, any(feature = "s3", feature = "gcs", feature = "azure")))]
mod timeout_tests {
    use icechunk_storage::{ClientSettingsKey, Settings, TimeoutSettings};
    use object_store::{ClientConfigKey, ClientOptions};

    use super::{rebuilt_client_options, with_timeouts};

    fn key(connect_ms: Option<u32>, attempt_ms: Option<u32>) -> ClientSettingsKey {
        let settings = Settings {
            timeouts: Some(TimeoutSettings {
                connect_timeout_ms: connect_ms,
                operation_attempt_timeout_ms: attempt_ms,
                ..Default::default()
            }),
            ..Default::default()
        };
        ClientSettingsKey::from_settings(&settings).for_object_store()
    }

    fn timeouts(opts: &ClientOptions) -> (Option<String>, Option<String>) {
        (
            opts.get_config_value(&ClientConfigKey::ConnectTimeout),
            opts.get_config_value(&ClientConfigKey::Timeout),
        )
    }

    #[test]
    fn settings_override_disable_or_keep_client_timeouts() {
        let config = ClientOptions::new()
            .with_config(ClientConfigKey::ConnectTimeout, "7s")
            .with_config(ClientConfigKey::Timeout, "5s");
        let kept = (Some("7s".to_string()), Some("5s".to_string()));
        let default_key = ClientSettingsKey::from_settings(&Settings::default());

        assert_eq!(timeouts(&with_timeouts(config.clone(), &default_key)), kept);
        assert_eq!(timeouts(&with_timeouts(config.clone(), &key(None, None))), kept);
        assert_eq!(
            timeouts(&with_timeouts(config.clone(), &key(Some(2_000), Some(3_000)))),
            (Some("2s".to_string()), Some("3s".to_string()))
        );
        assert_eq!(
            timeouts(&with_timeouts(config, &key(Some(0), Some(0)))),
            (None, None)
        );
    }

    #[test]
    fn rebuild_only_when_needed_and_keeps_other_options() {
        let read_config = |key| match key {
            ClientConfigKey::ProxyUrl => Some("http://proxy:3128".to_string()),
            ClientConfigKey::Timeout => Some("5s".to_string()),
            _ => None,
        };
        // Read and operation timeouts don't map to `object_store`, so they don't
        // need a rebuild either.
        let unmapped = Settings {
            timeouts: Some(TimeoutSettings {
                read_timeout_ms: Some(1_000),
                operation_timeout_ms: Some(1_000),
                ..Default::default()
            }),
            ..Default::default()
        };
        for no_rebuild in [
            ClientSettingsKey::from_settings(&Settings::default()),
            key(None, None),
            ClientSettingsKey::from_settings(&unmapped).for_object_store(),
        ] {
            assert!(
                rebuilt_client_options(&[], &no_rebuild, read_config).unwrap().is_none()
            );
        }

        let opts = rebuilt_client_options(&[], &key(None, Some(0)), read_config)
            .unwrap()
            .unwrap();
        assert_eq!(
            opts.get_config_value(&ClientConfigKey::ProxyUrl).as_deref(),
            Some("http://proxy:3128")
        );
        assert_eq!(opts.get_config_value(&ClientConfigKey::Timeout), None);
    }
}

#[cfg(test)]
mod client_cache_tests {
    use icechunk_macros::tokio_test;
    use icechunk_storage::{
        ConcurrencySettings, RetriesSettings, Settings, StorageContext, TimeoutSettings,
    };

    use super::*;

    #[tokio_test]
    async fn in_memory_preserves_state_and_pointer_across_settings() {
        let storage = ObjectStorage::new_in_memory().await.unwrap();
        let default_settings = Settings::default();
        let ctx1 = StorageContext::unattributed(&default_settings);
        storage
            .put_object(
                &ctx1,
                "repo",
                Bytes::from_static(b"hello-world"),
                None,
                Vec::new(),
                None,
            )
            .await
            .unwrap()
            .must_write()
            .unwrap();

        let custom = Settings {
            timeouts: Some(TimeoutSettings {
                operation_attempt_timeout_ms: Some(250),
                ..Default::default()
            }),
            retries: Some(RetriesSettings {
                max_tries: NonZeroU16::new(2),
                initial_backoff_ms: Some(5),
                max_backoff_ms: Some(10),
            }),
            ..Default::default()
        };

        let c1 = storage.get_client(&default_settings, Role::Read).await.unwrap();
        let c2 = storage.get_client(&custom, Role::Read).await.unwrap();
        assert!(Arc::ptr_eq(&c1, &c2));
        assert!(storage.read_clients.get().is_none());
        assert!(storage.write_clients.get().is_none());

        let ctx2 = StorageContext::unattributed(&custom);
        let (mut stream, _) =
            storage.get_object_range(&ctx2, "repo", None).await.unwrap();
        let mut buf = Vec::new();
        while let Some(chunk) = stream.next().await {
            buf.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(buf, b"hello-world");
    }

    #[cfg(feature = "http")]
    #[tokio_test]
    async fn http_storage_rebuilds_only_on_client_baked_settings() {
        let url = Url::parse("http://127.0.0.1:1").unwrap();
        let storage = ObjectStorage::new_http(&url, None, None).unwrap();

        let s_default = Settings::default();
        let s_per_request = Settings {
            concurrency: Some(ConcurrencySettings {
                max_concurrent_requests_for_object: NonZeroU16::new(9),
                ideal_concurrent_request_size: None,
            }),
            storage_class: Some("GLACIER".to_string()),
            ..Default::default()
        };
        let s_ignored_timeouts = Settings {
            timeouts: Some(TimeoutSettings {
                read_timeout_ms: Some(123),
                operation_timeout_ms: Some(456),
                ..Default::default()
            }),
            ..Default::default()
        };
        let s_custom_attempt = Settings {
            timeouts: Some(TimeoutSettings {
                operation_attempt_timeout_ms: Some(250),
                ..Default::default()
            }),
            ..Default::default()
        };

        let c1 = storage.get_client(&s_default, Role::Read).await.unwrap();
        let c2 = storage.get_client(&s_per_request, Role::Read).await.unwrap();
        let c3 = storage.get_client(&s_ignored_timeouts, Role::Read).await.unwrap();
        let c4 = storage.get_client(&s_custom_attempt, Role::Read).await.unwrap();

        assert!(Arc::ptr_eq(&c1, &c2));
        assert!(Arc::ptr_eq(&c1, &c3));
        assert!(!Arc::ptr_eq(&c1, &c4));
    }

    #[cfg(feature = "s3")]
    #[tokio_test]
    async fn role_specific_clients_refresh_on_settings_change() {
        let storage = ObjectStorage::new_s3(
            "testbucket".to_string(),
            Some("p".to_string()),
            None,
            Some(S3Options::default().with_region("us-east-1")),
            vec![("x-read".to_string(), "1".to_string())],
            vec![("x-write".to_string(), "1".to_string())],
        )
        .await
        .unwrap();

        let s1 = Settings::default();
        let s2 = Settings {
            timeouts: Some(TimeoutSettings {
                operation_attempt_timeout_ms: Some(300),
                ..Default::default()
            }),
            ..Default::default()
        };

        let r1 = storage.get_client(&s1, Role::Read).await.unwrap();
        let w1 = storage.get_client(&s1, Role::Write).await.unwrap();
        let r2 = storage.get_client(&s2, Role::Read).await.unwrap();
        let w2 = storage.get_client(&s2, Role::Write).await.unwrap();

        assert!(!Arc::ptr_eq(&r1, &w1));
        assert!(!Arc::ptr_eq(&r1, &r2));
        assert!(!Arc::ptr_eq(&w1, &w2));
        assert!(!Arc::ptr_eq(&r2, &w2));
    }
}
