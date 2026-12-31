//! References to external data sources.
//!
//! Virtual chunks allow arrays to reference data stored outside the Icechunk
//! repository (e.g., existing Parquet, `NetCDF`, or other files). Instead of
//! copying data, chunks store references to byte ranges in external files.

use std::{
    borrow::Cow,
    collections::HashMap,
    num::{NonZeroU16, NonZeroU64},
    ops::Range,
    str::FromStr as _,
    sync::Arc,
};

use bytes::{Buf, Bytes};
use futures::{TryStreamExt as _, stream::FuturesOrdered};
#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
use icechunk_arrow_object_store::object_store::ClientConfigKey;
#[cfg(feature = "object-store-azure")]
use icechunk_arrow_object_store::object_store::azure::AzureConfigKey;
#[cfg(feature = "object-store-gcs")]
use icechunk_arrow_object_store::object_store::gcp::GoogleConfigKey;
#[cfg(feature = "object-store-fs")]
use icechunk_arrow_object_store::object_store::local::LocalFileSystem;
#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-fs",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
use icechunk_arrow_object_store::object_store::{GetOptions, ObjectStore, path::Path};
#[cfg(feature = "s3")]
use icechunk_s3::aws_sdk_s3::{
    Client, error::SdkError, operation::get_object::GetObjectError, types::RequestPayer,
};
use icechunk_types::{ICError, ICResultExt as _};
use quick_cache::sync::Cache;
use serde::{Deserialize, Serialize};
use url::Url;

#[cfg(feature = "object-store-azure")]
use crate::config::AzureCredentials;
#[cfg(feature = "object-store-gcs")]
use crate::config::GcsCredentials;
use crate::config::{S3Credentials, S3Options};
#[cfg(feature = "object-store-azure")]
use crate::storage::AzureObjectStoreBackend;
#[cfg(feature = "object-store-gcs")]
use crate::storage::GcsObjectStoreBackend;
#[cfg(feature = "object-store-http")]
use crate::storage::HttpObjectStoreBackend;
#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
use crate::storage::ObjectStoreBackend as _;
#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
use crate::storage::Role;
#[cfg(feature = "object-store-s3")]
use crate::storage::S3ObjectStoreBackend;
use crate::{
    ObjectStoreConfig,
    config::Credentials,
    format::{
        ChunkOffset,
        manifest::{
            Checksum, SecondsSinceEpoch, VirtualChunkLocation, VirtualReferenceError,
            VirtualReferenceErrorKind,
        },
    },
    private,
    storage::{
        self, AttributionLabels, RequestAttribution, Storage, StorageContext,
        split_in_multiple_requests, strip_quotes,
    },
};
#[cfg(feature = "s3")]
use icechunk_s3::{mk_client, range_to_header};

pub type ContainerName = String;

/// Configuration for an external data source that virtual chunks can reference.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct VirtualChunkContainer {
    // name is no longer needed, but we keep it for compatibility with
    // old serialized configurations
    // We use default because for a while after 1.0 we were skipping
    // serialization if None. Then we learned rmp_serde doesn't really
    // support optional fields, so serialization was broken
    #[serde(default)]
    pub name: Option<ContainerName>,

    url_prefix: String,
    pub store: ObjectStoreConfig,
}

pub type VirtualChunkCredentialsError = String;

impl VirtualChunkContainer {
    pub fn new(url_prefix: String, store: ObjectStoreConfig) -> Result<Self, String> {
        Self::create(None, url_prefix, store)
    }

    pub fn new_named(
        name: ContainerName,
        url_prefix: String,
        store: ObjectStoreConfig,
    ) -> Result<Self, String> {
        if name.is_empty() || name.contains('/') {
            return Err(
                "VirtualChunkContainer name must be non-empty and not contain '/'"
                    .to_string(),
            );
        }
        Self::create(Some(name), url_prefix, store)
    }

    fn create(
        name: Option<ContainerName>,
        url_prefix: String,
        store: ObjectStoreConfig,
    ) -> Result<Self, String> {
        if !url_prefix.ends_with('/') {
            return Err(
                "VirtualChunkContainer url_prefix must end in a / character".to_string()
            );
        }

        let url = Url::parse(url_prefix.as_str()).map_err(|e| e.to_string())?;
        match (url.scheme(), &store) {
            (
                "s3",
                ObjectStoreConfig::S3(_)
                | ObjectStoreConfig::S3Compatible(_)
                | ObjectStoreConfig::Tigris(_),
            ) => {
                if !url.has_host() {
                    return Err(
                        "Url prefix for s3:// containers must include a host".to_string()
                    );
                }
            }
            #[cfg(feature = "object-store-gcs")]
            ("gcs" | "gs", ObjectStoreConfig::Gcs(_)) => {
                if !url.has_host() {
                    return Err(
                        "Url prefix for GCS containers must include a host".to_string()
                    );
                }
            }
            #[cfg(feature = "object-store-azure")]
            ("az" | "azure" | "abfs", ObjectStoreConfig::Azure(..)) => {
                if !url.has_host() {
                    return Err(
                        "Url prefix for Azure containers must include a host".to_string()
                    );
                }
            }
            ("tigris", ObjectStoreConfig::Tigris(_)) => {
                if !url.has_host() {
                    return Err(
                        "Url prefix for tigris:// containers must include a host"
                            .to_string(),
                    );
                }
            }
            ("http" | "https", ObjectStoreConfig::Http(_)) => {
                if !url.has_host() {
                    return Err(
                        "Url prefix for http(s):// containers must include a host"
                            .to_string(),
                    );
                }
            }
            #[cfg(feature = "object-store-fs")]
            ("file", ObjectStoreConfig::LocalFileSystem(_)) => {
                if !url.has_host() && url.path().len() < 2 {
                    return Err("Url prefix for file:// containers must include a path"
                        .to_string());
                }

                let mut segments = url.path_segments().ok_or_else(|| {
                    "Url prefix for file:// containers must include a path".to_string()
                })?;

                if segments.any(|s| s == ".." || s == ".") {
                    return Err(
                        "Url prefix for file:// containers must be a canonical url"
                            .to_string(),
                    );
                }
            }
            (scheme, store) => {
                return Err(format!(
                    "Invalid url prefix scheme ({scheme}) for this object store config: ({store:?})"
                ));
            }
        };

        Ok(Self { url_prefix, store, name })
    }

    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    pub fn url_prefix(&self) -> &str {
        self.url_prefix.as_str()
    }

    /// Whether the container declares its bucket requester pays. Readers must
    /// then agree to pay with requester-pays credentials.
    pub fn requester_pays(&self) -> bool {
        match &self.store {
            ObjectStoreConfig::S3(opts)
            | ObjectStoreConfig::S3Compatible(opts)
            | ObjectStoreConfig::Tigris(opts) => opts.requester_pays,
            #[cfg(feature = "object-store-gcs")]
            ObjectStoreConfig::Gcs(opts) => opts
                .get(GCS_REQUESTER_PAYS_OPTION)
                .is_some_and(|value| value.eq_ignore_ascii_case("true")),
            _ => false,
        }
    }

    /// Both sides must agree: the container declares requester pays, and the
    /// reader's credentials agree to pay. Either one alone is an error.
    pub fn validate_requester_pays(
        &self,
        cred: Option<&Credentials>,
    ) -> Result<(), VirtualChunkCredentialsError> {
        match (self.requester_pays(), agrees_to_pay(cred)) {
            (true, false) => Err(format!(
                "{} is a requester-pays virtual chunk container: you pay for every request and all the data you download. To agree to pay, authorize it with s3_credentials(..., requester_pays=True) or gcs_credentials(..., billing_project=...) (Python), or Credentials::S3RequesterPays or Credentials::GcsRequesterPays (Rust)",
                self.url_prefix
            )),
            (false, true) => Err(format!(
                "{} isn't a requester-pays virtual chunk container, so it doesn't take requester-pays credentials. Authorize it with plain credentials, or declare the container requester pays",
                self.url_prefix
            )),
            _ => Ok(()),
        }
    }

    pub fn validate_credentials(
        &self,
        cred: Option<&Credentials>,
    ) -> Result<(), VirtualChunkCredentialsError> {
        match (&self.store, cred) {
            (
                ObjectStoreConfig::S3Compatible(_)
                | ObjectStoreConfig::S3(_)
                | ObjectStoreConfig::Tigris(_),
                Some(Credentials::S3(_) | Credentials::S3RequesterPays(_)) | None,
            ) => Ok(()),
            #[cfg(feature = "object-store-gcs")]
            (
                ObjectStoreConfig::Gcs(_),
                Some(Credentials::Gcs(_) | Credentials::GcsRequesterPays { .. }) | None,
            ) => Ok(()),
            #[cfg(feature = "object-store-azure")]
            (ObjectStoreConfig::Azure(_), Some(Credentials::Azure(_))) => Ok(()),
            (ObjectStoreConfig::InMemory, None) => Ok(()),
            #[cfg(feature = "object-store-fs")]
            (
                ObjectStoreConfig::LocalFileSystem(_),
                Some(Credentials::LocalFileSystemAccess) | None,
            ) => Ok(()),
            (ObjectStoreConfig::Http(_), Some(Credentials::HttpAccess) | None) => Ok(()),

            (ObjectStoreConfig::InMemory, Some(_)) => {
                Err("in memory storage does not accept credentials".to_string())
            }
            #[cfg(feature = "object-store-fs")]
            (ObjectStoreConfig::LocalFileSystem(..), Some(_)) => {
                Err("local file storage does not accept credentials".to_string())
            }
            (ObjectStoreConfig::Http(_), Some(_)) => {
                // TODO: Support basic and bearer auth
                Err("http storage does not support credentials yet".to_string())
            }
            (store, cred) => Err(format!(
                "Virtual chunk container credentials do not match store type. store={store:?}, credentials={cred:?}"
            )),
        }?;
        self.validate_requester_pays(cred)
    }
}

/// The option that declares a GCS virtual chunk container requester pays. GCS
/// options are a plain map, so the flag is one of its keys.
#[cfg(feature = "object-store-gcs")]
pub const GCS_REQUESTER_PAYS_OPTION: &str = "requester_pays";

/// Whether the credentials agree to pay for a requester-pays bucket.
fn agrees_to_pay(cred: Option<&Credentials>) -> bool {
    match cred {
        Some(Credentials::S3RequesterPays(_)) => true,
        #[cfg(feature = "object-store-gcs")]
        Some(Credentials::GcsRequesterPays { .. }) => true,
        _ => false,
    }
}

/// Trait for fetching byte ranges from external data sources.
#[icechunk_storage::maybe_send_async_trait]
pub trait ChunkFetcher: std::fmt::Debug + private::Sealed + Send + Sync {
    fn ideal_concurrent_request_size(&self) -> NonZeroU64;
    fn max_concurrent_requests_for_object(&self) -> NonZeroU16;

    /// `key` is the resolved, percent-decoded object key (see `raw_object_key`).
    /// `chunk_location` is kept for the scheme/host/port and error messages.
    async fn fetch_part(
        &self,
        chunk_location: &Url,
        key: &str,
        range: Range<ChunkOffset>,
        checksum: Option<&Checksum>,
        attribution: RequestAttribution<'_>,
    ) -> Result<Box<dyn Buf + Unpin + Send>, VirtualReferenceError>;

    async fn fetch_chunk(
        &self,
        chunk_location: &Url,
        key: &str,
        range: &Range<ChunkOffset>,
        checksum: Option<&Checksum>,
        attribution: RequestAttribution<'_>,
    ) -> Result<Bytes, VirtualReferenceError> {
        let results = split_in_multiple_requests(
            range,
            self.ideal_concurrent_request_size().get(),
            self.max_concurrent_requests_for_object().get(),
        )
        .map(|range| self.fetch_part(chunk_location, key, range, checksum, attribution))
        .collect::<FuturesOrdered<_>>();

        let init: Box<dyn Buf + Unpin + Send> = Box::new(&[][..]);
        let mut buf = results
            .try_fold(init, |prev, agg_bytes| async {
                let res: Box<dyn Buf + Unpin + Send> = Box::new(prev.chain(agg_bytes));
                Ok(res)
            })
            .await?;

        let remaining = buf.remaining() as u64;
        let needed_bytes = range.end - range.start;
        if remaining != needed_bytes {
            Err(VirtualReferenceErrorKind::InvalidObjectSize {
                expected: needed_bytes,
                available: remaining,
            })
            .capture()
        } else {
            Ok(buf.copy_to_bytes(needed_bytes as usize))
        }
    }
}

/// Sort containers in reverse order of prefix length
pub(crate) fn sort_containers(containers: &mut [VirtualChunkContainer]) {
    containers.sort_by_key(|cont| -(cont.url_prefix.len() as i64));
}

type BucketName = String;
type CacheKey = (ContainerName, Option<BucketName>);

type ChunkFetcherCache = Cache<CacheKey, Arc<dyn ChunkFetcher>>;

/// Result of a custom HTTP virtual-chunk read.
///
/// If the reference records an `ETag`, return the response's `etag`. If it records
/// a modification-time check, return the response's `last_modified` timestamp.
/// The resolver rejects the read if the required value is missing or fails the
/// check. Both fields are optional when the reference has no checksum.
#[deprecated(
    note = "register a `Storage` for the container instead, with `VirtualChunkResolver::with_container_storage` or `Repository::set_virtual_chunk_storage`"
)]
#[derive(Debug)]
pub struct HttpVirtualChunkResponse {
    pub data: Bytes,
    pub etag: Option<String>,
    pub last_modified: Option<u32>,
}

/// HTTP transport supplied by an embedding runtime, for example browser fetch.
/// Implementations must return exactly the requested range from this URL and
/// must not follow redirects outside the authorized container.
///
/// Registered with [`VirtualChunkResolver::with_http_fetcher`], it serves every
/// HTTP container through [`VirtualChunkResolver::with_container_storage`].
/// `checksum` is always `None`: the resolver verifies the returned `etag` or
/// `last_modified` against the reference instead.
#[deprecated(
    note = "register a `Storage` for the container instead, with `VirtualChunkResolver::with_container_storage` or `Repository::set_virtual_chunk_storage`"
)]
#[icechunk_storage::maybe_send_async_trait]
pub trait HttpVirtualChunkFetcher: std::fmt::Debug + Send + Sync {
    #[expect(deprecated)]
    async fn fetch(
        &self,
        url: &str,
        range: &Range<ChunkOffset>,
        checksum: Option<&Checksum>,
        config: &crate::config::HttpConfig,
        user_agent: &str,
    ) -> Result<HttpVirtualChunkResponse, VirtualReferenceError>;
}

/// Resolves virtual chunk references to actual bytes from external sources.
#[derive(Debug, Serialize, Deserialize)]
pub struct VirtualChunkResolver {
    containers: Vec<VirtualChunkContainer>,
    // url_prefix to Credentials
    credentials: HashMap<String, Option<Credentials>>,
    settings: storage::Settings,
    #[serde(skip, default = "new_cache")]
    fetchers: ChunkFetcherCache,
    /// Runtime-supplied fetchers per container url prefix, overriding the
    /// container's configured backend; see
    /// [`VirtualChunkResolver::with_container_storage`].
    #[serde(skip)]
    container_fetchers: HashMap<String, Arc<dyn ChunkFetcher>>,
    #[serde(default)]
    attribution_labels: AttributionLabels,
}

fn new_cache() -> ChunkFetcherCache {
    // TODO: configurable
    ChunkFetcherCache::new(50)
}

impl VirtualChunkResolver {
    pub fn new(
        containers: impl Iterator<Item = VirtualChunkContainer>,
        credentials: HashMap<String, Option<Credentials>>,
        settings: storage::Settings,
    ) -> Self {
        fn add_trailing(s: String) -> String {
            if s.ends_with('/') { s } else { format!("{s}/") }
        }

        // we need to validate the containers because they can come from persisted config
        // they can be manipulated to have invalid url prefixes
        // We chose to silently filter out invalid containers

        let mut containers = containers
            .filter_map(|cont| {
                let url_prefix = add_trailing(cont.url_prefix);
                let result = match cont.name {
                    Some(name) => {
                        VirtualChunkContainer::new_named(name, url_prefix, cont.store)
                    }
                    None => VirtualChunkContainer::new(url_prefix, cont.store),
                };
                result
                    .inspect_err(|err| {
                        tracing::warn!(
                            "Invalid virtual chunk container, ignoring it: {err}"
                        );
                    })
                    .ok()
            })
            .collect::<Vec<_>>();
        sort_containers(&mut containers);
        let credentials =
            credentials.into_iter().map(|(k, v)| (add_trailing(k), v)).collect();
        VirtualChunkResolver {
            containers,
            credentials,
            settings,
            fetchers: new_cache(),
            container_fetchers: HashMap::new(),
            attribution_labels: AttributionLabels::default(),
        }
    }

    pub fn with_attribution(mut self, labels: AttributionLabels) -> Self {
        self.attribution_labels = labels;
        self
    }

    pub fn attribution_labels(&self) -> &AttributionLabels {
        &self.attribution_labels
    }

    /// Serve every HTTP container through `fetcher`, in a single request per
    /// chunk. Containers must still be authorized.
    #[deprecated(
        note = "register a `Storage` for the container instead, with `VirtualChunkResolver::with_container_storage` or `Repository::set_virtual_chunk_storage`"
    )]
    #[expect(deprecated)]
    #[expect(clippy::needless_pass_by_value, reason = "signature kept from 2.3.1")]
    pub fn with_http_fetcher(&self, fetcher: Arc<dyn HttpVirtualChunkFetcher>) -> Self {
        let mut container_fetchers = self.container_fetchers.clone();
        for cont in &self.containers {
            if let ObjectStoreConfig::Http(config) = &cont.store {
                let http = HttpCallbackChunkFetcher {
                    fetcher: Arc::clone(&fetcher),
                    config: config.clone(),
                };
                container_fetchers.insert(cont.url_prefix.clone(), Arc::new(http));
            }
        }
        self.with_container_fetchers(container_fetchers)
    }

    /// Read the virtual chunks of the container with this url prefix from
    /// `storage`, a runtime-supplied [`Storage`] (for example a JavaScript
    /// custom storage in the browser), instead of the container's configured
    /// backend. A chunk at `{url_prefix}{path}` is read as `path` from the
    /// storage, which brings its own transport and credentials. The container
    /// must still be authorized when opening the repository (any credential
    /// value). It is not persisted or serialized.
    pub fn with_container_storage(
        &self,
        url_prefix: &str,
        storage: Arc<dyn Storage + Send + Sync>,
    ) -> Result<Self, VirtualReferenceError> {
        let url_prefix = if url_prefix.ends_with('/') {
            url_prefix.to_string()
        } else {
            format!("{url_prefix}/")
        };
        if !self.containers.iter().any(|c| c.url_prefix == url_prefix) {
            return Err(VirtualReferenceErrorKind::NoContainerForUrl(url_prefix))
                .capture();
        }
        let fetcher = StorageChunkFetcher {
            storage,
            prefix_key: resolved_object_key(&url_prefix)?,
            // the storage's reads, not the repository's: use generic defaults
            settings: storage::Settings::default(),
        };
        let mut container_fetchers = self.container_fetchers.clone();
        container_fetchers.insert(url_prefix, Arc::new(fetcher));
        Ok(self.with_container_fetchers(container_fetchers))
    }

    fn with_container_fetchers(
        &self,
        container_fetchers: HashMap<String, Arc<dyn ChunkFetcher>>,
    ) -> Self {
        Self {
            containers: self.containers.clone(),
            credentials: self.credentials.clone(),
            settings: self.settings.clone(),
            fetchers: new_cache(),
            container_fetchers,
            attribution_labels: self.attribution_labels.clone(),
        }
    }

    pub fn matching_container(
        &self,
        chunk_location: &VirtualChunkLocation,
    ) -> Option<&VirtualChunkContainer> {
        if let Some((name, _)) = chunk_location.parse_vcc() {
            self.matching_container_by_name(name)
        } else {
            self.matching_container_by_url(chunk_location.url())
        }
    }

    fn matching_container_by_url(
        &self,
        chunk_location: &str,
    ) -> Option<&VirtualChunkContainer> {
        self.containers
            .iter()
            .find(|cont| chunk_location.starts_with(cont.url_prefix.as_str()))
    }

    fn matching_container_by_name(&self, name: &str) -> Option<&VirtualChunkContainer> {
        self.containers.iter().find(|c| c.name.as_deref() == Some(name))
    }

    /// Expand a chunk location to an absolute URL. For `vcc://name/path` locations,
    /// resolves the name to a container's `url_prefix`. For absolute URLs, returns as-is.
    pub fn expand_location(
        &self,
        location: &str,
    ) -> Result<String, VirtualReferenceError> {
        let Some(rest) =
            location.strip_prefix(crate::format::manifest::VCC_RELATIVE_URL_SCHEME)
        else {
            return Ok(location.to_string());
        };
        let Some(slash) = rest.find('/') else {
            return Err(Err(VirtualReferenceErrorKind::NoContainerForName(
                rest.to_string(),
            ))
            .capture()?);
        };
        let name = &rest[..slash];
        let relative_path = &rest[slash + 1..];
        let cont = self
            .matching_container_by_name(name)
            .ok_or_else(|| {
                VirtualReferenceErrorKind::NoContainerForName(name.to_string())
            })
            .capture()?;
        Ok(format!("{}{}", cont.url_prefix(), relative_path))
    }

    async fn get_fetcher(
        &self,
        chunk_location: &Url,
    ) -> Result<(Arc<dyn ChunkFetcher>, &VirtualChunkContainer), VirtualReferenceError>
    {
        let location = chunk_location.to_string();
        let location = urlencoding::decode(location.as_str()).capture()?;
        let cont = self
            .matching_container_by_url(location.as_ref())
            .ok_or_else(|| {
                VirtualReferenceErrorKind::NoContainerForUrl(chunk_location.to_string())
            })
            .capture()?;

        let cache_key = fetcher_cache_key(cont, chunk_location)?;
        // TODO: we shouldn't need to clone the container name
        match self.fetchers.get_value_or_guard_async(&cache_key).await {
            Ok(fetcher) => Ok((Arc::clone(&fetcher), cont)),
            Err(guard) => {
                let fetcher = self.mk_fetcher_for(cont, chunk_location).await?;
                let _fail_is_ok = guard.insert(Arc::clone(&fetcher));
                Ok((fetcher, cont))
            }
        }
    }

    /// Whether the reader agreed to pay for this container's requester-pays bucket.
    fn agreed_to_pay(&self, cont: &VirtualChunkContainer) -> bool {
        agrees_to_pay(self.credentials.get(&cont.url_prefix).and_then(Option::as_ref))
    }

    /// When GCS refuses a read because the bucket is requester pays and its
    /// container doesn't say so, explain it. S3 refuses with a plain 403, which
    /// can't be told apart from other denials.
    fn explain_requester_pays(
        &self,
        err: VirtualReferenceError,
        cont: &VirtualChunkContainer,
    ) -> VirtualReferenceError {
        if self.agreed_to_pay(cont) {
            return err;
        }
        let ICError { kind, context } = err;
        let kind = match (kind, &cont.store) {
            #[cfg(feature = "object-store-gcs")]
            (
                VirtualReferenceErrorKind::FetchError(source),
                ObjectStoreConfig::Gcs(_),
            ) if is_user_project_missing(source.as_ref()) => {
                VirtualReferenceErrorKind::GcsRequesterPaysBucket {
                    url_prefix: cont.url_prefix.clone(),
                    source,
                }
            }
            (kind, _) => kind,
        };
        ICError { kind, context }
    }

    pub async fn fetch_chunk(
        &self,
        chunk_location: &str,
        range: &Range<ChunkOffset>,
        checksum: Option<&Checksum>,
        attribution: RequestAttribution<'_>,
    ) -> Result<Bytes, VirtualReferenceError> {
        let location = self.expand_location(chunk_location)?;

        // The parsed `url` is used only for the scheme/host/port and for matching
        // a container.
        // For `file://` that normalization also resolves `/../`, which is what keeps
        // prefix confinement working; for object stores the key is taken verbatim
        // from `location` so opaque `//`, `.` and `..` reach the backend intact.
        let url = Url::parse(&location)
            .map_err(|e| VirtualReferenceErrorKind::CannotParseUrl {
                cause: e,
                url: location.clone(),
            })
            .capture()?;
        let key = resolved_object_key(&location)?;
        let (fetcher, cont) = self.get_fetcher(&url).await?;
        fetcher
            .fetch_chunk(&url, &key, range, checksum, attribution)
            .await
            .map_err(|err| self.explain_requester_pays(err, cont))
    }

    /// Validate that a virtual chunk location can be written: a container must
    /// match it, and if that container's backend addresses objects through
    /// `object_store::path::Path`, the resolved key must not contain empty
    /// (`//`), `.` or `..` segments (which that backend cannot represent). The
    /// native S3 backend accepts such keys, so it is never rejected here.
    pub fn validate_virtual_chunk_location(
        &self,
        location: &VirtualChunkLocation,
    ) -> Result<(), VirtualReferenceError> {
        let cont = self
            .matching_container(location)
            .ok_or_else(|| {
                VirtualReferenceErrorKind::NoContainerForUrl(location.url().to_string())
            })
            .capture()?;
        if backend_uses_object_store_path(&cont.store) {
            let resolved = self.expand_location(location.url())?;
            let key = resolved_object_key(&resolved)?;
            if object_store_path_rejects(&key) {
                return Err(VirtualReferenceError::capture(
                    VirtualReferenceErrorKind::UnsupportedObjectKeyForBackend(key),
                ));
            }
        }
        Ok(())
    }

    async fn mk_fetcher_for(
        &self,
        cont: &VirtualChunkContainer,
        chunk_location: &Url,
    ) -> Result<Arc<dyn ChunkFetcher>, VirtualReferenceError> {
        if let Some(fetcher) = self.container_fetchers.get(&cont.url_prefix) {
            // runtime-supplied transport and credentials, but the container
            // must still be authorized like any other
            if !self.credentials.contains_key(&cont.url_prefix) {
                return Err(
                    VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer {
                        url_prefix: cont.url_prefix.clone(),
                        name: cont.name.clone(),
                    },
                )
                .capture();
            }
            return Ok(Arc::clone(fetcher));
        }
        if let Some(cred) = self.credentials.get(&cont.url_prefix) {
            cont.validate_requester_pays(cred.as_ref())
                .map_err(VirtualReferenceErrorKind::RequesterPays)
                .capture()?;
        }
        if self.agreed_to_pay(cont) {
            tracing::info!(
                "Requester pays: you pay for every request to {} and all the data downloaded from it",
                cont.url_prefix
            );
        }
        #[expect(clippy::unimplemented)]
        match &cont.store {
            #[cfg(feature = "s3")]
            ObjectStoreConfig::S3(opts) | ObjectStoreConfig::S3Compatible(opts) => {
                let (creds, requester_pays) = match self.credentials.get(&cont.url_prefix) {
                    Some(Some(Credentials::S3(creds))) => (creds, false),
                    Some(Some(Credentials::S3RequesterPays(creds))) => (creds, true),
                    Some(Some(_)) => {
                        Err(VirtualReferenceErrorKind::InvalidCredentials(
                            "S3".to_string(),
                        ))
                        .capture()?
                    }
                    Some(None) => {
                        if opts.anonymous {
                            (&S3Credentials::Anonymous, false)
                        } else {
                            (&S3Credentials::FromEnv, false)
                        }
                    }
                    None => {
                        Err(VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer {
                            url_prefix: cont.url_prefix().to_string(),
                            name: cont.name().map(str::to_string),
                        })
                        .capture()?
                    }
                };
                // The container's flag alone never pays: the reader must agree too
                let opts = opts.clone().with_requester_pays(requester_pays);
                Ok(Arc::new(S3Fetcher::new(&opts, creds, self.settings.clone()).await))
            }
            #[cfg(feature = "s3")]
            ObjectStoreConfig::Tigris(opts) => {
                let (creds, requester_pays) = match self.credentials.get(&cont.url_prefix) {
                    Some(Some(Credentials::S3(creds))) => (creds, false),
                    Some(Some(Credentials::S3RequesterPays(creds))) => (creds, true),
                    Some(Some(_)) => {
                        Err(VirtualReferenceErrorKind::InvalidCredentials(
                            "tigris".to_string(),
                        ))
                        .capture()?
                    }
                    Some(None) => {
                        if opts.anonymous {
                            (&S3Credentials::Anonymous, false)
                        } else {
                            (&S3Credentials::FromEnv, false)
                        }
                    }
                    None => {
                        Err(VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer {
                            url_prefix: cont.url_prefix().to_string(),
                            name: cont.name().map(str::to_string),
                        })
                        .capture()?
                    }
                };
                let mut opts = opts.clone().with_requester_pays(requester_pays);
                if opts.endpoint_url.is_none() {
                    opts = opts.with_endpoint_url("https://t3.storage.dev");
                }
                Ok(Arc::new(S3Fetcher::new(&opts, creds, self.settings.clone()).await))
            }
            #[cfg(all(not(feature = "s3"), feature = "object-store-s3"))]
            ObjectStoreConfig::S3(opts)
            | ObjectStoreConfig::S3Compatible(opts)
            | ObjectStoreConfig::Tigris(opts) => {
                let (creds, requester_pays) = match self.credentials.get(&cont.url_prefix) {
                    Some(Some(Credentials::S3(creds))) => (Some(creds.clone()), false),
                    Some(Some(Credentials::S3RequesterPays(creds))) => {
                        (Some(creds.clone()), true)
                    }
                    Some(Some(_)) => {
                        Err(VirtualReferenceErrorKind::InvalidCredentials(
                            "S3".to_string(),
                        ))
                        .capture()?
                    }
                    Some(None) => {
                        if opts.anonymous {
                            (Some(S3Credentials::Anonymous), false)
                        } else {
                            (Some(S3Credentials::FromEnv), false)
                        }
                    }
                    None => {
                        Err(VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer {
                            url_prefix: cont.url_prefix().to_string(),
                            name: cont.name().map(str::to_string),
                        })
                        .capture()?
                    }
                };

                let bucket_name = if let Some(host) = chunk_location.host_str() {
                    urlencoding::decode(host).capture()?.into_owned()
                } else {
                    Err(VirtualReferenceErrorKind::CannotParseBucketName(
                        "No bucket name found".to_string(),
                    ))
                    .capture()?
                };

                Ok(Arc::new(
                    ObjectStoreFetcher::new_s3(
                        bucket_name,
                        None,
                        creds,
                        // The container's flag alone never pays: the reader must agree too
                        Some(opts.clone().with_requester_pays(requester_pays)),
                        self.settings.clone(),
                    )
                    .await?,
                ))
            }
            #[cfg(not(any(feature = "s3", feature = "object-store-s3")))]
            ObjectStoreConfig::S3(_)
            | ObjectStoreConfig::S3Compatible(_)
            | ObjectStoreConfig::Tigris(_) => {
                Err(VirtualReferenceErrorKind::OtherError(Box::new(
                    std::io::Error::new(
                        std::io::ErrorKind::Unsupported,
                        "S3/Tigris virtual chunk fetching requires the `s3` or `object-store-s3` feature",
                    ),
                )))
                .capture()
            }
            #[cfg(feature = "object-store-fs")]
            ObjectStoreConfig::LocalFileSystem { .. } => {
                match self.credentials.get(&cont.url_prefix) {
                    Some(None) | Some(Some(Credentials::LocalFileSystemAccess)) => Ok(Arc::new(ObjectStoreFetcher::new_local(self.settings.clone()))),
                    Some(Some(_)) => {
                        Err(VirtualReferenceErrorKind::InvalidCredentials(
                            "file".to_string(),
                        ))
                        .capture()?
                    }
                    None => {
                        Err(VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer {
                            url_prefix: cont.url_prefix().to_string(),
                            name: cont.name().map(str::to_string),
                        })
                        .capture()?
                    }
                }
            }
            #[cfg(feature = "object-store-gcs")]
            ObjectStoreConfig::Gcs(opts) => {
                let (creds, billing_project) = match self.credentials.get(&cont.url_prefix)
                {
                    Some(Some(Credentials::Gcs(creds))) => (creds, None),
                    Some(Some(Credentials::GcsRequesterPays {
                        credentials,
                        billing_project,
                    })) => (credentials, Some(billing_project.clone())),
                    Some(Some(_)) => {
                        Err(VirtualReferenceErrorKind::InvalidCredentials(
                            "GCS".to_string(),
                        ))
                        .capture()?
                    }
                    // FIXME: support from env
                    Some(None) => (&GcsCredentials::Anonymous, None),
                    None => {
                        Err(VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer {
                            url_prefix: cont.url_prefix().to_string(),
                            name: cont.name().map(str::to_string),
                        })
                        .capture()?
                    }
                };

                let bucket_name = if let Some(host) = chunk_location.host_str() {
                    urlencoding::decode(host).capture()?.into_owned()
                } else {
                    Err(VirtualReferenceErrorKind::CannotParseBucketName(
                        "No bucket name found".to_string(),
                    ))
                    .capture()?
                };
                Ok(Arc::new(
                    ObjectStoreFetcher::new_gcs(
                        bucket_name,
                        None,
                        Some(creds.clone()),
                        opts.clone(),
                        billing_project,
                        self.settings.clone(),
                    )
                    .await?,
                ))
            }
            #[cfg(not(feature = "object-store-http"))]
            ObjectStoreConfig::Http(_) => Err(VirtualReferenceError::capture(
                VirtualReferenceErrorKind::OtherError(
                    "HTTP virtual chunks require a custom HTTP fetcher in this build".into(),
                ),
            )),
            #[cfg(feature = "object-store-http")]
            ObjectStoreConfig::Http(http_config) => {
                match self.credentials.get(&cont.url_prefix) {
                    // FIXME: support http auth
                    Some(None) | Some(Some(Credentials::HttpAccess)) => {}
                    Some(Some(_)) => {
                        Err(VirtualReferenceErrorKind::InvalidCredentials(
                            "HTTP".to_string(),
                        ))
                        .capture()?;
                    }
                    None => {
                        Err(VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer {
                            url_prefix: cont.url_prefix().to_string(),
                            name: cont.name().map(str::to_string),
                        })
                        .capture()?;
                    }
                };
                let root_url = scheme_host_port(chunk_location).ok_or_else(|| {
                    VirtualReferenceError::capture(
                        VirtualReferenceErrorKind::CannotParseBucketName(
                            "No hostname found for HTTP store".to_string(),
                        ),
                    )
                })?;
                Ok(Arc::new(
                    ObjectStoreFetcher::new_http(
                        &root_url,
                        &http_config.opts,
                        &http_config.headers,
                        self.settings.clone(),
                    )
                    .await?,
                ))
            }
            #[cfg(feature = "object-store-azure")]
            ObjectStoreConfig::Azure(config) => {
                let account = config
                    .get("account")
                    .ok_or(VirtualReferenceErrorKind::AzureConfigurationMustIncludeAccount)
                    .capture()?;

                let creds = match self.credentials.get(&cont.url_prefix) {
                    Some(Some(Credentials::Azure(creds))) => creds,
                    Some(Some(_)) => {
                        Err(VirtualReferenceErrorKind::InvalidCredentials(
                            "Azure".to_string(),
                        ))
                        .capture()?
                    }
                    // FIXME: support anonymous
                    Some(None) | None => {
                        Err(VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer {
                            url_prefix: cont.url_prefix().to_string(),
                            name: cont.name().map(str::to_string),
                        })
                        .capture()?
                    }
                };

                let container = if let Some(host) = chunk_location.host_str() {
                    urlencoding::decode(host).capture()?.into_owned()
                } else {
                    Err(VirtualReferenceErrorKind::CannotParseBucketName(
                        "No bucket name found".to_string(),
                    ))
                    .capture()?
                };
                Ok(Arc::new(
                    ObjectStoreFetcher::new_azure(
                        account.clone(),
                        container,
                        None,
                        Some(creds.clone()),
                        config.clone(),
                        self.settings.clone(),
                    )
                    .await?,
                ))
            }
            ObjectStoreConfig::InMemory => {
                unimplemented!("support for virtual chunks in Memory")
            }
        }
    }
}

/// Whether GCS refused a request for lacking the project a requester-pays bucket bills
#[cfg(feature = "object-store-gcs")]
fn is_user_project_missing(err: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(err), |e| e.source())
        .any(|e| e.to_string().contains("UserProjectMissing"))
}

/// Extract the object key from a verbatim absolute URL string
fn raw_object_key(absolute_url: &str) -> Result<Cow<'_, str>, VirtualReferenceError> {
    let after_scheme = absolute_url
        .split_once("://")
        .map(|(_, rest)| rest)
        .ok_or_else(|| {
            VirtualReferenceErrorKind::NoPathSegments(absolute_url.to_string())
        })
        .capture()?;
    // userinfo, host and port cannot contain an unescaped '/', so the first '/'
    // after the authority reliably starts the path. A missing path means root.
    let path_and_rest = match after_scheme.find('/') {
        Some(i) => &after_scheme[i..],
        None => "/",
    };
    let path = path_and_rest.split(['?', '#']).next().unwrap_or("/");
    urlencoding::decode(path).capture()
}

/// The object key a fetcher will use for an already-resolved (absolute) location.
/// `file://` keys are WHATWG-normalized at write time.
/// Every other scheme keeps its verbatim, percent-decoded opaque key.
fn resolved_object_key(absolute_url: &str) -> Result<String, VirtualReferenceError> {
    let is_file = absolute_url
        .split_once("://")
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("file"));
    if is_file {
        let url = Url::parse(absolute_url)
            .map_err(|e| VirtualReferenceErrorKind::CannotParseUrl {
                cause: e,
                url: absolute_url.to_string(),
            })
            .capture()?;
        Ok(urlencoding::decode(url.path()).capture()?.into_owned())
    } else {
        Ok(raw_object_key(absolute_url)?.into_owned())
    }
}

/// Predicts whether `object_store::path::Path::parse` would reject this decoded
/// key. Such backends cannot represent empty (`//`), `.` or `..` segments.
/// (`object_store` also rejects ASCII control chars; those are rare and left to
/// `Path::parse` itself to report.)
/// Important for builds that don't include `object_store` crate.
fn object_store_path_rejects(decoded_key: &str) -> bool {
    let s = decoded_key.strip_prefix('/').unwrap_or(decoded_key);
    if s.is_empty() {
        return false;
    }
    let s = s.strip_suffix('/').unwrap_or(s);
    s.split('/').any(|seg| seg.is_empty() || seg == "." || seg == "..")
}

/// Whether a backend addresses objects through `object_store::path::Path`, which
/// cannot represent keys with empty (`//`), `.` or `..` segments. The native S3
/// fetcher (feature `s3`) passes keys opaquely, so it is NOT included here.
fn backend_uses_object_store_path(store: &ObjectStoreConfig) -> bool {
    match store {
        #[cfg(all(not(feature = "s3"), feature = "object-store-s3"))]
        ObjectStoreConfig::S3(_)
        | ObjectStoreConfig::S3Compatible(_)
        | ObjectStoreConfig::Tigris(_) => true,
        #[cfg(feature = "object-store-gcs")]
        ObjectStoreConfig::Gcs(_) => true,
        #[cfg(feature = "object-store-http")]
        ObjectStoreConfig::Http(_) => true,
        #[cfg(feature = "object-store-azure")]
        ObjectStoreConfig::Azure(_) => true,
        #[cfg(feature = "object-store-fs")]
        ObjectStoreConfig::LocalFileSystem(_) => true,
        _ => false,
    }
}

fn is_fetcher_bucket_constrained(store: &ObjectStoreConfig) -> bool {
    match store {
        // When using the native S3Fetcher (feature = "s3"), the client handles any
        // bucket, so it is NOT bucket-constrained. When falling back to
        // ObjectStoreFetcher via object-store-s3, each client is bound to one bucket.
        #[cfg(all(not(feature = "s3"), feature = "object-store-s3"))]
        ObjectStoreConfig::S3(_)
        | ObjectStoreConfig::S3Compatible(_)
        | ObjectStoreConfig::Tigris(_) => true,
        #[cfg(feature = "object-store-gcs")]
        ObjectStoreConfig::Gcs(_) => true,
        #[cfg(feature = "object-store-http")]
        ObjectStoreConfig::Http(_) => true,
        #[cfg(feature = "object-store-azure")]
        ObjectStoreConfig::Azure(_) => true,
        _ => false,
    }
}

/// `scheme://host[:port]` for `url`, preserving an explicit non-default port
/// Returns `None` when the URL has no host.
fn scheme_host_port(url: &Url) -> Option<String> {
    let host = url.host_str()?;
    Some(match url.port() {
        Some(port) => format!("{}://{}:{}", url.scheme(), host, port),
        None => format!("{}://{}", url.scheme(), host),
    })
}

fn fetcher_cache_key(
    cont: &VirtualChunkContainer,
    location: &Url,
) -> Result<(String, Option<String>), VirtualReferenceError> {
    if is_fetcher_bucket_constrained(&cont.store) {
        match scheme_host_port(location) {
            Some(authority) => Ok((cont.url_prefix.clone(), Some(authority))),
            None => Err(VirtualReferenceErrorKind::CannotParseBucketName(
                "No bucket name found".to_string(),
            ))
            .capture(),
        }
    } else {
        Ok((cont.url_prefix.clone(), None))
    }
}

#[cfg(feature = "s3")]
#[derive(Debug)]
pub struct S3Fetcher {
    client: Arc<Client>,
    settings: storage::Settings,
    requester_pays: bool,
}

#[cfg(feature = "s3")]
impl S3Fetcher {
    pub async fn new(
        opts: &S3Options,
        credentials: &S3Credentials,
        settings: storage::Settings,
    ) -> Self {
        let client =
            mk_client(opts, credentials.clone(), Vec::new(), Vec::new(), &settings).await;
        Self { settings, client: Arc::new(client), requester_pays: opts.requester_pays }
    }
}

#[cfg(feature = "s3")]
impl private::Sealed for S3Fetcher {}

#[cfg(feature = "s3")]
#[icechunk_storage::maybe_send_async_trait]
impl ChunkFetcher for S3Fetcher {
    fn ideal_concurrent_request_size(&self) -> NonZeroU64 {
        self.settings.concurrency().ideal_concurrent_request_size()
    }
    fn max_concurrent_requests_for_object(&self) -> NonZeroU16 {
        self.settings.concurrency().max_concurrent_requests_for_object()
    }

    async fn fetch_part(
        &self,
        chunk_location: &Url,
        key: &str,
        range: Range<ChunkOffset>,
        checksum: Option<&Checksum>,
        attribution: RequestAttribution<'_>,
    ) -> Result<Box<dyn Buf + Unpin + Send>, VirtualReferenceError> {
        let bucket_name = if let Some(host) = chunk_location.host_str() {
            urlencoding::decode(host).capture()?.into_owned()
        } else {
            Err(VirtualReferenceErrorKind::CannotParseBucketName(
                "No bucket name found".to_string(),
            ))
            .capture()?
        };

        // `key` is already percent-decoded and verbatim, so opaque `//`/`..` keys
        // are passed to S3 unchanged. Strip the leading '/' from the path form.
        let key = key.strip_prefix('/').unwrap_or(key);

        let mut b = self
            .client
            .get_object()
            .bucket(bucket_name)
            .key(key)
            .range(range_to_header(&range));

        // A requester-pays bucket refuses reads that don't carry the header (#1011).
        if self.requester_pays {
            b = b.request_payer(RequestPayer::Requester);
        }

        match checksum {
            Some(Checksum::LastModified(SecondsSinceEpoch(seconds))) => {
                b = b.if_unmodified_since(
                    icechunk_s3::aws_sdk_s3::primitives::DateTime::from_secs(
                        *seconds as i64,
                    ),
                );
            }
            Some(Checksum::ETag(etag)) => {
                b = b.if_match(strip_quotes(&etag.0));
            }
            None => {}
        };

        let res = b
            .customize()
            .config_override(icechunk_s3::attribution_override_for(
                attribution.user_agent_fragment(),
            ))
            .send()
            .await
            .map_err(|e| match e {
                // minio returns this
                SdkError::ServiceError(err) => {
                    if err.err().meta().code() == Some("PreconditionFailed") {
                        VirtualReferenceErrorKind::ObjectModified(
                            chunk_location.to_string(),
                        )
                    } else {
                        VirtualReferenceErrorKind::FetchError(Box::new(SdkError::<
                            GetObjectError,
                        >::ServiceError(
                            err
                        )))
                    }
                }
                // S3 API documents this
                SdkError::ResponseError(err) => {
                    let status = err.raw().status().as_u16();
                    // see https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html#API_PutObject_RequestSyntax
                    if status == 409 || status == 412 {
                        VirtualReferenceErrorKind::ObjectModified(
                            chunk_location.to_string(),
                        )
                    } else {
                        VirtualReferenceErrorKind::FetchError(Box::new(SdkError::<
                            GetObjectError,
                        >::ResponseError(
                            err
                        )))
                    }
                }
                other_err => VirtualReferenceErrorKind::FetchError(Box::new(other_err)),
            })
            .capture()?
            .body
            .collect()
            .await
            .map_err(|e| VirtualReferenceErrorKind::FetchError(Box::new(e)))
            .capture()?;
        Ok(Box::new(res))
    }
}

#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-fs",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
pub struct ObjectStoreFetcher {
    client: Arc<dyn ObjectStore>,
    settings: storage::Settings,
}

#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-fs",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
impl std::fmt::Debug for ObjectStoreFetcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The `Debug` output of the client contains tokens and headers
        // Don't use `..`: a new field must be shown or redacted explicitly
        let Self { client: _, settings } = self;
        f.debug_struct("ObjectStoreFetcher")
            .field("settings", settings)
            .finish_non_exhaustive()
    }
}

/// Serves an HTTP container through a deprecated [`HttpVirtualChunkFetcher`],
/// with the 2.3.1 semantics: one request per chunk, checksum passed to the
/// fetcher and verified against the same response.
#[expect(deprecated)]
#[derive(Debug)]
struct HttpCallbackChunkFetcher {
    fetcher: Arc<dyn HttpVirtualChunkFetcher>,
    config: crate::config::HttpConfig,
}

impl private::Sealed for HttpCallbackChunkFetcher {}

#[icechunk_storage::maybe_send_async_trait]
#[expect(deprecated)]
impl ChunkFetcher for HttpCallbackChunkFetcher {
    fn ideal_concurrent_request_size(&self) -> NonZeroU64 {
        NonZeroU64::MAX
    }
    fn max_concurrent_requests_for_object(&self) -> NonZeroU16 {
        NonZeroU16::MIN
    }

    async fn fetch_part(
        &self,
        chunk_location: &Url,
        _key: &str,
        range: Range<ChunkOffset>,
        checksum: Option<&Checksum>,
        attribution: RequestAttribution<'_>,
    ) -> Result<Box<dyn Buf + Unpin + Send>, VirtualReferenceError> {
        let response = self
            .fetcher
            .fetch(
                chunk_location.as_str(),
                &range,
                checksum,
                &self.config,
                &attribution.user_agent_fragment(),
            )
            .await?;
        let valid = match checksum {
            Some(Checksum::ETag(etag)) => response
                .etag
                .as_deref()
                .is_some_and(|value| strip_quotes(value) == strip_quotes(&etag.0)),
            Some(Checksum::LastModified(SecondsSinceEpoch(seconds))) => {
                response.last_modified.is_some_and(|value| value <= *seconds)
            }
            None => true,
        };
        if !valid {
            return Err(VirtualReferenceError::capture(
                VirtualReferenceErrorKind::ObjectModified(chunk_location.to_string()),
            ));
        }
        Ok(Box::new(response.data))
    }
}

/// Reads virtual chunks from a runtime-supplied [`Storage`], registered with
/// [`VirtualChunkResolver::with_container_storage`].
#[derive(Debug)]
struct StorageChunkFetcher {
    storage: Arc<dyn Storage + Send + Sync>,
    /// The container prefix's object key; chunk keys are read relative to it.
    prefix_key: String,
    settings: storage::Settings,
}

impl private::Sealed for StorageChunkFetcher {}

#[icechunk_storage::maybe_send_async_trait]
impl ChunkFetcher for StorageChunkFetcher {
    fn ideal_concurrent_request_size(&self) -> NonZeroU64 {
        self.settings.concurrency().ideal_concurrent_request_size()
    }
    fn max_concurrent_requests_for_object(&self) -> NonZeroU16 {
        self.settings.concurrency().max_concurrent_requests_for_object()
    }

    async fn fetch_part(
        &self,
        chunk_location: &Url,
        key: &str,
        range: Range<ChunkOffset>,
        checksum: Option<&Checksum>,
        attribution: RequestAttribution<'_>,
    ) -> Result<Box<dyn Buf + Unpin + Send>, VirtualReferenceError> {
        let fetch_error = |e: Box<dyn std::error::Error + Send + Sync>| {
            VirtualReferenceError::capture(VirtualReferenceErrorKind::FetchError(e))
        };
        let path = key.strip_prefix(&self.prefix_key).ok_or_else(|| {
            VirtualReferenceError::capture(VirtualReferenceErrorKind::NoContainerForUrl(
                chunk_location.to_string(),
            ))
        })?;
        let ctx = StorageContext::new(&self.settings, attribution);
        let (stream, version) = self
            .storage
            .get_object_range(&ctx, path, Some(&range))
            .await
            .map_err(|e| fetch_error(Box::new(e)))?;
        let modified = || {
            VirtualReferenceError::capture(VirtualReferenceErrorKind::ObjectModified(
                chunk_location.to_string(),
            ))
        };
        match checksum {
            Some(Checksum::ETag(expected)) => match &version.etag {
                Some(actual) if strip_quotes(&actual.0) == strip_quotes(&expected.0) => {}
                Some(_) => return Err(modified()),
                None => {
                    return Err(fetch_error(
                        "the reference has an ETag checksum, but the storage returned no ETag to verify it"
                            .into(),
                    ));
                }
            },
            Some(Checksum::LastModified(SecondsSinceEpoch(seconds))) => {
                let last_modified = self
                    .storage
                    .get_object_last_modified(&ctx, path)
                    .await
                    .map_err(|e| fetch_error(Box::new(e)))?;
                if last_modified.timestamp() > i64::from(*seconds) {
                    return Err(modified());
                }
            }
            None => {}
        }
        let mut parts: Vec<Bytes> =
            stream.try_collect().await.map_err(|e| fetch_error(Box::new(e)))?;
        let bytes = if parts.len() == 1 {
            parts.swap_remove(0)
        } else {
            Bytes::from(parts.concat())
        };
        Ok(Box::new(bytes))
    }
}

#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-fs",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
impl private::Sealed for ObjectStoreFetcher {}

#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-fs",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
impl ObjectStoreFetcher {
    #[cfg(feature = "object-store-fs")]
    fn new_local(settings: storage::Settings) -> Self {
        ObjectStoreFetcher {
            client: Arc::new(LocalFileSystem::new()),
            settings: storage::Settings {
                unsafe_use_conditional_update: Some(false),
                unsafe_use_metadata: Some(false),
                ..settings
            },
        }
    }

    #[cfg(feature = "object-store-s3")]
    pub async fn new_s3(
        bucket: String,
        prefix: Option<String>,
        credentials: Option<S3Credentials>,
        config: Option<S3Options>,
        settings: storage::Settings,
    ) -> Result<Self, VirtualReferenceError> {
        let backend = S3ObjectStoreBackend {
            bucket,
            prefix,
            credentials,
            config,
            extra_read_headers: Vec::new(),
            extra_write_headers: Vec::new(),
        };
        let key = icechunk_storage::ClientSettingsKey::from_settings(&settings)
            .for_object_store();
        let client = backend
            .mk_object_store(&key, Role::Read)
            .map_err(|e| VirtualReferenceErrorKind::OtherError(Box::new(e)))
            .capture()?;
        Ok(ObjectStoreFetcher { client, settings })
    }

    #[cfg(feature = "object-store-http")]
    pub async fn new_http(
        url: &str,
        opts: &HashMap<String, String>,
        headers: &HashMap<String, String>,
        settings: storage::Settings,
    ) -> Result<Self, VirtualReferenceError> {
        let config = opts
            .iter()
            .filter_map(|(k, v)| {
                ClientConfigKey::from_str(k).ok().map(|key| (key, v.clone()))
            })
            .collect();
        let backend = HttpObjectStoreBackend {
            url: url.to_string(),
            config: Some(config),
            headers: if headers.is_empty() { None } else { Some(headers.clone()) },
        };
        let key = icechunk_storage::ClientSettingsKey::from_settings(&settings)
            .for_object_store();
        let client = backend
            .mk_object_store(&key, Role::Read)
            .map_err(|e| VirtualReferenceErrorKind::OtherError(Box::new(e)))
            .capture()?;
        Ok(ObjectStoreFetcher { client, settings })
    }

    /// `billing_project` is the project a requester-pays bucket's reads bill.
    #[cfg(feature = "object-store-gcs")]
    pub async fn new_gcs(
        bucket: String,
        prefix: Option<String>,
        credentials: Option<GcsCredentials>,
        config: HashMap<String, String>,
        billing_project: Option<String>,
        settings: storage::Settings,
    ) -> Result<Self, VirtualReferenceError> {
        let config = config
            .into_iter()
            .filter_map(|(k, v)| {
                GoogleConfigKey::from_str(&k).ok().map(|key| (key, v.clone()))
            })
            .collect();
        let backend = GcsObjectStoreBackend {
            bucket,
            prefix,
            credentials,
            config: Some(config),
            extra_read_headers: billing_project
                .map(|project| vec![("x-goog-user-project".to_string(), project)])
                .unwrap_or_default(),
            extra_write_headers: Vec::new(),
        };
        let key = icechunk_storage::ClientSettingsKey::from_settings(&settings)
            .for_object_store();
        let client = backend
            .mk_object_store(&key, Role::Read)
            .map_err(|e| VirtualReferenceErrorKind::OtherError(Box::new(e)))
            .capture()?;

        Ok(ObjectStoreFetcher { client, settings })
    }

    #[cfg(feature = "object-store-azure")]
    pub async fn new_azure(
        account: String,
        container: String,
        prefix: Option<String>,
        credentials: Option<AzureCredentials>,
        config: HashMap<String, String>,
        settings: storage::Settings,
    ) -> Result<Self, VirtualReferenceError> {
        let config = config
            .into_iter()
            .filter_map(|(k, v)| {
                AzureConfigKey::from_str(&k).ok().map(|key| (key, v.clone()))
            })
            .collect();
        let backend = AzureObjectStoreBackend {
            account,
            container,
            prefix,
            credentials,
            config: Some(config),
        };

        let key = icechunk_storage::ClientSettingsKey::from_settings(&settings)
            .for_object_store();
        let client = backend
            .mk_object_store(&key, Role::Read)
            .map_err(|e| VirtualReferenceErrorKind::OtherError(Box::new(e)))
            .capture()?;

        Ok(ObjectStoreFetcher { client, settings })
    }
}

#[cfg(any(
    feature = "object-store-s3",
    feature = "object-store-fs",
    feature = "object-store-gcs",
    feature = "object-store-azure",
    feature = "object-store-http"
))]
#[icechunk_storage::maybe_send_async_trait]
impl ChunkFetcher for ObjectStoreFetcher {
    fn ideal_concurrent_request_size(&self) -> NonZeroU64 {
        self.settings.concurrency().ideal_concurrent_request_size()
    }
    fn max_concurrent_requests_for_object(&self) -> NonZeroU16 {
        self.settings.concurrency().max_concurrent_requests_for_object()
    }

    async fn fetch_part(
        &self,
        chunk_location: &Url,
        key: &str,
        range: Range<ChunkOffset>,
        checksum: Option<&Checksum>,
        attribution: RequestAttribution<'_>,
    ) -> Result<Box<dyn Buf + Unpin + Send>, VirtualReferenceError> {
        let usize_range = range.start..range.end;
        let mut options = GetOptions {
            range: Some(usize_range.into()),
            extensions: icechunk_arrow_object_store::attribution::extensions_for(
                attribution.user_agent_fragment(),
            ),
            ..Default::default()
        };

        match checksum {
            Some(Checksum::LastModified(SecondsSinceEpoch(seconds))) => {
                // We can unwrap here because u32 values can always construct a DateTime
                #[expect(clippy::expect_used)]
                let d = chrono::DateTime::from_timestamp(*seconds as i64, 0)
                    .expect("Bad last modified field in virtual chunk reference");
                options.if_unmodified_since = Some(d);
            }
            Some(Checksum::ETag(etag)) => {
                options.if_match = Some(strip_quotes(&etag.0).to_string());
            }
            None => {}
        }

        // `object_store::path::Path` cannot represent empty (`//`), `.` or `..`
        // segments. Detect those up front and return a clear error rather than
        // the cryptic `EmptySegment` that `Path::parse` would produce.
        if object_store_path_rejects(key) {
            return Err(VirtualReferenceError::capture(
                VirtualReferenceErrorKind::UnsupportedObjectKeyForBackend(
                    key.to_string(),
                ),
            ));
        }
        let path = Path::parse(key)
            .map_err(|e| VirtualReferenceErrorKind::OtherError(Box::new(e)))
            .capture()?;

        match self.client.get_opts(&path, options).await {
            Ok(res) => {
                let res = res
                    .bytes()
                    .await
                    .map_err(|e| VirtualReferenceErrorKind::FetchError(Box::new(e)))
                    .capture()?;
                Ok(Box::new(res))
            }
            Err(icechunk_arrow_object_store::object_store::Error::Precondition {
                ..
            }) => {
                Err(VirtualReferenceErrorKind::ObjectModified(chunk_location.to_string()))
                    .capture()
            }
            Err(err) => Err(VirtualReferenceError::capture(
                VirtualReferenceErrorKind::FetchError(Box::new(err)),
            )),
        }
    }
}

#[cfg(test)]
mod tests {

    use super::{
        backend_uses_object_store_path, fetcher_cache_key, object_store_path_rejects,
        raw_object_key, resolved_object_key, scheme_host_port,
    };
    use crate::{
        ObjectStoreConfig,
        config::S3Options,
        format::manifest::{
            VirtualChunkLocation, VirtualReferenceError, VirtualReferenceErrorKind,
        },
        storage::{RequestAttribution, UNATTRIBUTED_LABELS},
        virtual_chunks::{VirtualChunkContainer, VirtualChunkResolver},
    };

    #[cfg(all(feature = "object-store-gcs", feature = "object-store-azure"))]
    #[test]
    fn test_store_config_debug_hides_values() {
        use crate::config::HttpConfig;
        use std::collections::HashMap;

        let values =
            |key: &str| HashMap::from([(key.to_string(), "hunter2".to_string())]);
        for (store, expected) in [
            (ObjectStoreConfig::Gcs(values("key")), r#"Gcs({"key": ****})"#),
            (ObjectStoreConfig::Azure(values("key")), r#"Azure({"key": ****})"#),
            (
                ObjectStoreConfig::Http(HttpConfig {
                    opts: values("proxy_url"),
                    headers: values("authorization"),
                }),
                r#"Http(HttpConfig { opts: {"proxy_url": ****}, headers: {"authorization": ****} })"#,
            ),
        ] {
            assert_eq!(format!("{store:?}"), expected);
        }
    }

    // The object key reaching a fetcher must be the verbatim, percent-decoded
    // path: `//`, `.` and `..` are literal bytes of an opaque key.
    #[test]
    fn test_raw_object_key_is_verbatim() -> Result<(), VirtualReferenceError> {
        assert_eq!(raw_object_key("s3://bucket/a//b/../c")?.as_ref(), "/a//b/../c");
        // An *unescaped* `?`/`#` is a URL query/fragment delimiter, so it ends
        // the key (matching `Url::path()`). This is what versioned-object URLs
        // like `…/key?versionId=7` rely on: the key is `key`, not `key?versionId=7`.
        assert_eq!(raw_object_key("gcs://b/x//y?versionId=7#frag")?.as_ref(), "/x//y");
        // A key that genuinely contains `?`/`#` must be percent-encoded in the
        // URL (as any URL requires); it then round-trips back to the literal key.
        assert_eq!(
            raw_object_key("s3://b/weird%3Fkey%23v2/chunk")?.as_ref(),
            "/weird?key#v2/chunk"
        );
        // userinfo and port do not confuse where the path starts.
        assert_eq!(
            raw_object_key("s3://user:pass@host:9000/k//e/y")?.as_ref(),
            "/k//e/y"
        );
        // percent-escapes are decoded exactly once.
        assert_eq!(raw_object_key("s3://b/a%20b")?.as_ref(), "/a b");
        // a missing path is the root.
        assert_eq!(raw_object_key("s3://bucket")?.as_ref(), "/");
        Ok(())
    }

    // Only `file://` keys are WHATWG-normalized (confinement); all other schemes
    // keep their verbatim opaque key.
    #[test]
    fn test_resolved_object_key_normalizes_only_file() -> Result<(), VirtualReferenceError>
    {
        assert_eq!(resolved_object_key("file:///dir/a/../b")?, "/dir/b");
        assert_eq!(resolved_object_key("s3://bucket/a/../b")?, "/a/../b");
        assert_eq!(resolved_object_key("s3://bucket/a//b")?, "/a//b");
        Ok(())
    }

    // The authority used to root an HTTP client / key a fetcher must carry the
    // port: a virtual chunk at `http://host:8080/...` must be fetched from 8080.
    #[test]
    fn test_scheme_host_port_preserves_port() {
        use url::Url;

        let url = Url::parse("http://localhost:8080/path/to/chunk").unwrap();
        assert_eq!(scheme_host_port(&url).as_deref(), Some("http://localhost:8080"));

        // No port given.
        let url = Url::parse("http://localhost/path").unwrap();
        assert_eq!(scheme_host_port(&url).as_deref(), Some("http://localhost"));

        // The scheme's default port is normalized away by the url crate, so it
        // is never re-added (object_store assumes the scheme default anyway).
        let url = Url::parse("http://localhost:80/path").unwrap();
        assert_eq!(scheme_host_port(&url).as_deref(), Some("http://localhost"));
        let url = Url::parse("https://example.com:443/path").unwrap();
        assert_eq!(scheme_host_port(&url).as_deref(), Some("https://example.com"));

        // A non-default explicit port is preserved.
        let url = Url::parse("https://example.com:8443/path").unwrap();
        assert_eq!(scheme_host_port(&url).as_deref(), Some("https://example.com:8443"));

        // Bucket-style URLs have no port to preserve.
        let url = Url::parse("s3://bucket/key").unwrap();
        assert_eq!(scheme_host_port(&url).as_deref(), Some("s3://bucket"));
    }

    // Two HTTP containers on the same host but different ports must not share a
    // fetcher, so their cache keys must differ by the port.
    #[cfg(feature = "object-store-http")]
    #[test]
    fn test_fetcher_cache_key_distinguishes_port() {
        use crate::config::HttpConfig;
        use url::Url;

        let cont_a = VirtualChunkContainer::new(
            "http://localhost:8080/".to_string(),
            ObjectStoreConfig::Http(HttpConfig::default()),
        )
        .unwrap();
        let cont_b = VirtualChunkContainer::new(
            "http://localhost:9090/".to_string(),
            ObjectStoreConfig::Http(HttpConfig::default()),
        )
        .unwrap();

        let url_a = Url::parse("http://localhost:8080/data/chunk").unwrap();
        let url_b = Url::parse("http://localhost:9090/data/chunk").unwrap();

        let key_a = fetcher_cache_key(&cont_a, &url_a).unwrap();
        let key_b = fetcher_cache_key(&cont_b, &url_b).unwrap();

        assert_ne!(key_a, key_b);
        assert_eq!(key_a.1.as_deref(), Some("http://localhost:8080"));
        assert_eq!(key_b.1.as_deref(), Some("http://localhost:9090"));
    }

    // Predicate mirroring `object_store::path::Path::parse` rejection rules.
    #[test]
    fn test_object_store_path_rejects() {
        assert!(object_store_path_rejects("/a//b")); // empty segment
        assert!(object_store_path_rejects("a/../b")); // ..
        assert!(object_store_path_rejects("/a/./b")); // .
        assert!(object_store_path_rejects("/.."));
        assert!(!object_store_path_rejects("/a/b/c")); // clean
        assert!(!object_store_path_rejects("/")); // root
        assert!(!object_store_path_rejects("")); // empty
        assert!(!object_store_path_rejects("/trailing/")); // one trailing slash is ok
        assert!(!object_store_path_rejects("/a..b/c")); // dots within a segment are fine
    }

    #[cfg(feature = "object-store-fs")]
    #[test]
    fn test_localfs_backend_uses_object_store_path() {
        assert!(backend_uses_object_store_path(&ObjectStoreConfig::LocalFileSystem(
            std::path::PathBuf::new()
        )));
    }

    #[cfg(feature = "s3")]
    #[test]
    fn test_native_s3_backend_is_opaque() {
        // The native S3 fetcher addresses keys opaquely, so it is NOT routed
        // through object_store::path::Path and accepts `//`/`..` keys.
        assert!(!backend_uses_object_store_path(&ObjectStoreConfig::S3(
            S3Options::default()
        )));
    }

    // The reason `from_url` lower-cases the scheme: container matching is a
    // case-sensitive prefix check, so an uppercase-scheme ref must canonicalize
    // to match a container registered with a (lower-case) prefix.
    #[test]
    fn test_uppercase_scheme_ref_matches_lowercase_container() {
        let container = VirtualChunkContainer::new(
            "s3://testbucket/".to_string(),
            ObjectStoreConfig::S3(S3Options::default()),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            [container].into_iter(),
            Default::default(),
            Default::default(),
        );

        let upper = VirtualChunkLocation::from_url("S3://testbucket/some//key").unwrap();
        // `from_url` lower-cased only the scheme; the key (incl. `//`) is intact.
        assert_eq!(upper.url(), "s3://testbucket/some//key");
        assert!(
            resolver.matching_container(&upper).is_some(),
            "an uppercase-scheme ref must match its lower-case-prefixed container"
        );
    }

    #[test]
    fn cannot_create_container_without_prefix() {
        assert!(
            VirtualChunkContainer::new(
                "s3://".to_string(),
                ObjectStoreConfig::S3Compatible(S3Options::default())
            )
            .is_err()
        );
        assert!(
            VirtualChunkContainer::new(
                "file://".to_string(),
                ObjectStoreConfig::S3Compatible(S3Options::default())
            )
            .is_err()
        );
        assert!(
            VirtualChunkContainer::new(
                "file:///".to_string(),
                ObjectStoreConfig::S3Compatible(S3Options::default())
            )
            .is_err()
        );
        assert!(
            VirtualChunkContainer::new(
                "gcs://".to_string(),
                ObjectStoreConfig::S3Compatible(S3Options::default())
            )
            .is_err()
        );
        assert!(
            VirtualChunkContainer::new(
                "http://".to_string(),
                ObjectStoreConfig::S3Compatible(S3Options::default())
            )
            .is_err()
        );
        assert!(
            VirtualChunkContainer::new(
                "https://".to_string(),
                ObjectStoreConfig::S3Compatible(S3Options::default())
            )
            .is_err()
        );
        assert!(
            VirtualChunkContainer::new(
                "custom://".to_string(),
                ObjectStoreConfig::S3Compatible(S3Options::default())
            )
            .is_err()
        );
    }

    #[cfg(feature = "object-store-fs")]
    #[tokio::test]
    async fn test_cannot_resolve_for_nonexistent_container() {
        let container = VirtualChunkContainer::new(
            "file:///foo/".to_string(),
            ObjectStoreConfig::LocalFileSystem("/example".into()),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            [container].into_iter(),
            Default::default(),
            Default::default(),
        );

        let path = "file:///example/foo.nc";
        let res = resolver
            .fetch_chunk(
                path,
                &(0..100),
                None,
                RequestAttribution::without_node(&UNATTRIBUTED_LABELS),
            )
            .await;
        assert!(matches!(
            res,
            Err(VirtualReferenceError {
                kind: VirtualReferenceErrorKind::NoContainerForUrl(error_path),
                ..
            }) if error_path.as_str() == path
        ));
    }

    #[cfg(feature = "object-store-fs")]
    #[tokio::test]
    async fn test_cannot_resolve_for_unauthorized_container() {
        let container = VirtualChunkContainer::new(
            "file:///example/".to_string(),
            ObjectStoreConfig::LocalFileSystem("/example".into()),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            [container].into_iter(),
            Default::default(),
            Default::default(),
        );

        let path = "file:///example/foo.nc";
        let res = resolver
            .fetch_chunk(
                path,
                &(0..100),
                None,
                RequestAttribution::without_node(&UNATTRIBUTED_LABELS),
            )
            .await;
        assert!(matches!(
            res,
            Err(VirtualReferenceError {
                kind: VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer { url_prefix, .. },
                ..
            }) if url_prefix == "file:///example/"
        ));
    }

    /// Manifests wrap stored locations with `VirtualChunkLocation::from_trusted`,
    /// so a crafted manifest can carry a `file://` location with `..` segments.
    /// Confinement to the container must then hold at fetch time.
    #[cfg(all(feature = "object-store-fs", not(windows)))]
    #[tokio::test]
    async fn test_file_traversal_outside_container_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("allowed")).unwrap();
        std::fs::write(root.join("allowed").join("ok.bin"), b"good").unwrap();
        std::fs::write(root.join("secret.bin"), b"secret").unwrap();

        let root = root.to_str().unwrap();
        let prefix = format!("file://{root}/allowed/");
        let container = VirtualChunkContainer::new_named(
            "c".to_string(),
            prefix.clone(),
            ObjectStoreConfig::LocalFileSystem(format!("{root}/allowed").into()),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            [container].into_iter(),
            std::collections::HashMap::from([(prefix.clone(), None)]),
            Default::default(),
        );
        let attribution = || RequestAttribution::without_node(&UNATTRIBUTED_LABELS);

        // sanity check: the container is authorized and readable
        let ok = resolver
            .fetch_chunk(&format!("{prefix}ok.bin"), &(0..4), None, attribution())
            .await
            .unwrap();
        assert_eq!(ok.as_ref(), b"good");

        for location in [
            format!("{prefix}../secret.bin"),
            format!("{prefix}%2e%2e/secret.bin"),
            format!("{prefix}sub/../../secret.bin"),
            "vcc://c/../secret.bin".to_string(),
        ] {
            let res = resolver.fetch_chunk(&location, &(0..6), None, attribution()).await;
            assert!(
                matches!(
                    res,
                    Err(VirtualReferenceError {
                        kind: VirtualReferenceErrorKind::NoContainerForUrl(_),
                        ..
                    })
                ),
                "{location} must not resolve, got {res:?}"
            );
        }
    }

    #[cfg(feature = "object-store-fs")]
    #[tokio::test]
    async fn test_resolver_filters_out_invalid_containers() {
        // this may be a container manipulated on-disk to have a bad url-prefix
        // it should get filtered out when creating the resolver
        let container = VirtualChunkContainer {
            name: None,
            url_prefix: "file:///".to_string(),
            store: ObjectStoreConfig::LocalFileSystem("/example".into()),
        };
        let resolver = VirtualChunkResolver::new(
            [container].into_iter(),
            Default::default(),
            Default::default(),
        );

        let path = "file:///example/foo.nc";
        let res = resolver
            .fetch_chunk(
                path,
                &(0..100),
                None,
                RequestAttribution::without_node(&UNATTRIBUTED_LABELS),
            )
            .await;
        assert!(matches!(
            res,
            Err(VirtualReferenceError {
                kind: VirtualReferenceErrorKind::NoContainerForUrl(error_path),
                ..
            }) if error_path.as_str() == path
        ));
    }

    fn s3_store_config() -> ObjectStoreConfig {
        ObjectStoreConfig::S3(S3Options::default().with_region("us-east-1"))
    }

    #[cfg(all(feature = "object-store-fs", feature = "object-store-http"))]
    #[test]
    fn test_no_auth_sentinels_validate_per_backend() {
        use crate::config::{Credentials, HttpConfig};

        let fs = VirtualChunkContainer::new(
            "file:///example/".to_string(),
            ObjectStoreConfig::LocalFileSystem("/example".into()),
        )
        .unwrap();
        let http = VirtualChunkContainer::new(
            "http://example.com/".to_string(),
            ObjectStoreConfig::Http(HttpConfig::default()),
        )
        .unwrap();
        let s3 =
            VirtualChunkContainer::new("s3://bucket/".to_string(), s3_store_config())
                .unwrap();

        // None still validates (deprecated path, still supported in phase 1)
        assert!(fs.validate_credentials(None).is_ok());
        assert!(http.validate_credentials(None).is_ok());

        // The matching explicit sentinel validates
        assert!(
            fs.validate_credentials(Some(&Credentials::LocalFileSystemAccess)).is_ok()
        );
        assert!(http.validate_credentials(Some(&Credentials::HttpAccess)).is_ok());

        // A sentinel for the wrong backend is rejected
        assert!(fs.validate_credentials(Some(&Credentials::HttpAccess)).is_err());
        assert!(
            http.validate_credentials(Some(&Credentials::LocalFileSystemAccess)).is_err()
        );
        assert!(
            s3.validate_credentials(Some(&Credentials::LocalFileSystemAccess)).is_err()
        );
        assert!(s3.validate_credentials(Some(&Credentials::HttpAccess)).is_err());
    }

    #[test]
    fn test_new_named_container() {
        let cont = VirtualChunkContainer::new_named(
            "my-data".to_string(),
            "s3://bucket/prefix/".to_string(),
            s3_store_config(),
        )
        .unwrap();
        assert_eq!(cont.name(), Some("my-data"));
        assert_eq!(cont.url_prefix(), "s3://bucket/prefix/");
    }

    #[test]
    fn test_new_named_container_invalid_name() {
        // Empty name
        assert!(
            VirtualChunkContainer::new_named(
                "".to_string(),
                "s3://bucket/prefix/".to_string(),
                s3_store_config(),
            )
            .is_err()
        );

        // Name with slash
        assert!(
            VirtualChunkContainer::new_named(
                "a/b".to_string(),
                "s3://bucket/prefix/".to_string(),
                s3_store_config(),
            )
            .is_err()
        );
    }

    #[test]
    fn test_expand_location() {
        let cont = VirtualChunkContainer::new_named(
            "my-data".to_string(),
            "s3://bucket/prefix/".to_string(),
            s3_store_config(),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            [cont].into_iter(),
            Default::default(),
            Default::default(),
        );

        // vcc:// expands to absolute
        let expanded =
            resolver.expand_location("vcc://my-data/path/to/chunk.nc").unwrap();
        assert_eq!(expanded, "s3://bucket/prefix/path/to/chunk.nc");

        // Absolute URL passes through as-is
        let expanded = resolver.expand_location("s3://bucket/prefix/chunk.nc").unwrap();
        assert_eq!(expanded, "s3://bucket/prefix/chunk.nc");
    }

    #[test]
    fn test_expand_location_unknown_name() {
        let cont = VirtualChunkContainer::new_named(
            "my-data".to_string(),
            "s3://bucket/prefix/".to_string(),
            s3_store_config(),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            [cont].into_iter(),
            Default::default(),
            Default::default(),
        );

        let result = resolver.expand_location("vcc://unknown/chunk.nc");
        assert!(matches!(
            result,
            Err(VirtualReferenceError {
                kind: VirtualReferenceErrorKind::NoContainerForName(name),
                ..
            }) if name == "unknown"
        ));

        // No slash after the name
        let result = resolver.expand_location("vcc://chunk.nc");
        assert!(matches!(
            result,
            Err(VirtualReferenceError {
                kind: VirtualReferenceErrorKind::NoContainerForName(name),
                ..
            }) if name == "chunk.nc"
        ));
    }

    #[cfg(feature = "object-store-fs")]
    #[tokio::test]
    async fn test_resolver_passes_settings_to_fetcher() {
        use std::collections::HashMap;
        use std::num::{NonZeroU16, NonZeroU64};
        use url::Url;

        let custom_settings = crate::storage::Settings {
            concurrency: Some(crate::storage::ConcurrencySettings {
                max_concurrent_requests_for_object: Some(NonZeroU16::new(42).unwrap()),
                ideal_concurrent_request_size: Some(NonZeroU64::new(8192).unwrap()),
            }),
            ..Default::default()
        };

        let container = VirtualChunkContainer::new(
            "file:///example/".to_string(),
            ObjectStoreConfig::LocalFileSystem("/example".into()),
        )
        .unwrap();

        let mut credentials: HashMap<String, Option<crate::config::Credentials>> =
            HashMap::new();
        credentials.insert("file:///example/".to_string(), None);

        let resolver = VirtualChunkResolver::new(
            [container].into_iter(),
            credentials,
            custom_settings,
        );

        let url = Url::parse("file:///example/foo.nc").unwrap();
        let (fetcher, _) = resolver.get_fetcher(&url).await.unwrap();

        // These should reflect the custom settings, not defaults or hardcoded values
        assert_eq!(fetcher.max_concurrent_requests_for_object().get(), 42);
        assert_eq!(fetcher.ideal_concurrent_request_size().get(), 8192);
    }

    #[test]
    fn test_resolver_preserves_names() {
        let cont = VirtualChunkContainer::new_named(
            "my-data".to_string(),
            "s3://bucket/prefix/".to_string(),
            s3_store_config(),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            [cont].into_iter(),
            Default::default(),
            Default::default(),
        );

        let loc = VirtualChunkLocation::from_vcc_path("my-data", "chunk.nc").unwrap();
        let found = resolver.matching_container(&loc);
        assert!(found.is_some());
        assert_eq!(found.unwrap().name(), Some("my-data"));
    }
}

/// The HTTP fetcher tests from 2.3.1, unchanged: the deprecated shim must keep passing them.
#[cfg(test)]
#[expect(deprecated)]
mod http_callback_tests {
    use super::*;
    use crate::config::HttpConfig;
    use crate::storage::ETag;
    use crate::storage::UNATTRIBUTED_LABELS;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn without_node() -> RequestAttribution<'static> {
        RequestAttribution::without_node(&UNATTRIBUTED_LABELS)
    }

    #[derive(Debug)]
    struct Fetcher {
        calls: Arc<AtomicUsize>,
        bytes: Bytes,
        etag: Option<String>,
        modified: Option<u32>,
    }
    #[icechunk_storage::maybe_send_async_trait]
    impl HttpVirtualChunkFetcher for Fetcher {
        async fn fetch(
            &self,
            url: &str,
            range: &Range<ChunkOffset>,
            _checksum: Option<&Checksum>,
            _config: &HttpConfig,
            user_agent: &str,
        ) -> Result<HttpVirtualChunkResponse, VirtualReferenceError> {
            assert_eq!(url, "https://example.com/tiles/a.tif");
            assert_eq!(range, &(4..8));
            assert_eq!(user_agent, without_node().user_agent_fragment());
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(HttpVirtualChunkResponse {
                data: self.bytes.clone(),
                etag: self.etag.clone(),
                last_modified: self.modified,
            })
        }
    }
    fn resolver(
        authorized: bool,
        bytes: &'static [u8],
        etag: Option<&str>,
        modified: Option<u32>,
    ) -> (VirtualChunkResolver, Arc<AtomicUsize>) {
        let prefix = "https://example.com/tiles/";
        let container = VirtualChunkContainer::new_named(
            "tiles".into(),
            prefix.into(),
            ObjectStoreConfig::Http(HttpConfig::default()),
        )
        .unwrap();
        let credentials = if authorized {
            HashMap::from([(prefix.into(), Some(Credentials::HttpAccess))])
        } else {
            HashMap::new()
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let fetcher = Fetcher {
            calls: Arc::clone(&calls),
            bytes: Bytes::from_static(bytes),
            etag: etag.map(str::to_owned),
            modified,
        };
        (
            VirtualChunkResolver::new(
                std::iter::once(container),
                credentials,
                storage::Settings::default(),
            )
            .with_http_fetcher(Arc::new(fetcher)),
            calls,
        )
    }
    #[tokio::test]
    async fn resolves_named_http_references() {
        let (r, calls) = resolver(true, b"abcd", Some("\"v1\""), Some(100));
        let bytes = r
            .fetch_chunk(
                "vcc://tiles/a.tif",
                &(4..8),
                Some(&Checksum::ETag(ETag("v1".into()))),
                without_node(),
            )
            .await
            .unwrap();
        assert_eq!(bytes.as_ref(), b"abcd");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn rejects_unauthorized_and_outside_prefix_without_fetching() {
        let (r, calls) = resolver(false, b"abcd", None, None);
        assert!(
            r.fetch_chunk(
                "https://example.com/tiles/a.tif",
                &(4..8),
                None,
                without_node()
            )
            .await
            .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let (r, calls) = resolver(true, b"abcd", None, None);
        for url in [
            "https://example.com/tiles-other/a.tif",
            "https://example.com/tiles/../a.tif",
        ] {
            assert!(r.fetch_chunk(url, &(4..8), None, without_node()).await.is_err());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn validates_lengths_and_checksums() {
        let url = "https://example.com/tiles/a.tif";
        let etag = Checksum::ETag(ETag("v1".into()));
        for value in [None, Some("v2")] {
            let (r, _) = resolver(true, b"abcd", value, None);
            assert!(
                r.fetch_chunk(url, &(4..8), Some(&etag), without_node()).await.is_err()
            );
        }
        let (r, _) = resolver(true, b"abc", None, None);
        assert!(r.fetch_chunk(url, &(4..8), None, without_node()).await.is_err());
        let modified = Checksum::LastModified(SecondsSinceEpoch(100));
        for value in [None, Some(101)] {
            let (r, _) = resolver(true, b"abcd", None, value);
            assert!(
                r.fetch_chunk(url, &(4..8), Some(&modified), without_node())
                    .await
                    .is_err()
            );
        }
        let (r, _) = resolver(true, b"abcd", None, Some(99));
        assert!(
            r.fetch_chunk(url, &(4..8), Some(&modified), without_node()).await.is_ok()
        );
    }
    #[test]
    fn http_config_deserializes_without_native_networking() {
        let config: ObjectStoreConfig = serde_json::from_str(r#"{"http":{}}"#).unwrap();
        assert!(matches!(config, ObjectStoreConfig::Http(_)));
    }
}

#[cfg(test)]
mod container_storage_tests {
    use super::*;
    use crate::storage::{
        UNATTRIBUTED_LABELS, VersionedUpdateResult, new_in_memory_storage,
    };

    async fn setup(
        authorized: bool,
    ) -> (VirtualChunkResolver, Arc<dyn Storage + Send + Sync>, String) {
        let storage = new_in_memory_storage().await.unwrap();
        let settings = storage::Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let VersionedUpdateResult::Updated { new_version } = storage
            .put_object(
                &ctx,
                "dir/f.nc",
                Bytes::from((0u8..100).collect::<Vec<_>>()),
                None,
                vec![],
                None,
            )
            .await
            .unwrap()
        else {
            panic!("put failed")
        };
        // an S3 container: the registered storage replaces the S3 backend
        // entirely, so no S3 client or credentials are involved
        let container = VirtualChunkContainer::new(
            "s3://bucket/data/".into(),
            ObjectStoreConfig::S3(S3Options::default()),
        )
        .unwrap();
        // any credential value authorizes; the registered storage brings its own
        let credentials = if authorized {
            HashMap::from([("s3://bucket/data/".to_string(), None)])
        } else {
            HashMap::new()
        };
        let resolver = VirtualChunkResolver::new(
            std::iter::once(container),
            credentials,
            storage::Settings::default(),
        );
        (resolver, storage, new_version.etag.unwrap().0)
    }

    async fn fetch(
        r: &VirtualChunkResolver,
        checksum: Option<Checksum>,
    ) -> Result<Bytes, VirtualReferenceError> {
        r.fetch_chunk(
            "s3://bucket/data/dir/f.nc",
            &(10..14),
            checksum.as_ref(),
            RequestAttribution::without_node(&UNATTRIBUTED_LABELS),
        )
        .await
    }

    #[tokio::test]
    async fn reads_relative_to_prefix_and_checks_etag() {
        let (r, storage, etag) = setup(true).await;
        // a prefix without trailing slash is accepted
        let r = r.with_container_storage("s3://bucket/data", storage).unwrap();
        assert_eq!(fetch(&r, None).await.unwrap().as_ref(), &[10, 11, 12, 13]);
        let ok = Checksum::ETag(storage::ETag(etag));
        assert_eq!(fetch(&r, Some(ok)).await.unwrap().as_ref(), &[10, 11, 12, 13]);
        let stale = Checksum::ETag(storage::ETag("other".into()));
        let err = fetch(&r, Some(stale)).await.unwrap_err();
        assert!(
            matches!(err.kind, VirtualReferenceErrorKind::ObjectModified(_)),
            "{err}"
        );
        let old = Checksum::LastModified(SecondsSinceEpoch(1));
        let err = fetch(&r, Some(old)).await.unwrap_err();
        assert!(
            matches!(err.kind, VirtualReferenceErrorKind::ObjectModified(_)),
            "{err}"
        );
        let future = Checksum::LastModified(SecondsSinceEpoch(u32::MAX));
        assert!(fetch(&r, Some(future)).await.is_ok());
    }

    #[tokio::test]
    async fn registering_a_storage_does_not_authorize() {
        let (r, storage, _) = setup(false).await;
        let r = r.with_container_storage("s3://bucket/data/", storage).unwrap();
        let err = fetch(&r, None).await.unwrap_err();
        assert!(
            matches!(
                err.kind,
                VirtualReferenceErrorKind::UnauthorizedVirtualChunkContainer { .. }
            ),
            "{err}"
        );
    }

    #[tokio::test]
    async fn rejects_unknown_prefix() {
        let (r, storage, _) = setup(true).await;
        assert!(r.with_container_storage("s3://bucket/other/", storage).is_err());
    }
}
