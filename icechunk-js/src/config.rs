#[cfg(not(browser))]
use std::collections::HashMap;
use std::num::{NonZeroU16, NonZeroU64};

#[cfg(not(browser))]
use napi_derive::napi;

use icechunk::config::{
    CachingConfig, CompressionAlgorithm, CompressionConfig, Ic3Config, ManifestConfig,
    RepositoryConfig,
};
use icechunk::storage::{
    ConcurrencySettings, RetriesSettings, Settings, TimeoutSettings,
};

#[cfg(not(browser))]
use icechunk::virtual_chunks::VirtualChunkContainer;

#[cfg(not(browser))]
use crate::storage::JsObjectStoreConfig;

/// Compression algorithm
#[cfg_attr(not(browser), napi(js_name = "CompressionAlgorithm"))]
#[cfg_attr(browser, wasm_bindgen::prelude::wasm_bindgen(js_name = CompressionAlgorithm))]
#[derive(Clone, Copy, Debug)]
pub enum JsCompressionAlgorithm {
    Zstd = 0,
}

// napi passes enums inside objects as their number; do the same in the browser
#[cfg(browser)]
impl serde::Serialize for JsCompressionAlgorithm {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(*self as u32)
    }
}

#[cfg(browser)]
impl<'de> serde::Deserialize<'de> for JsCompressionAlgorithm {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Self, D::Error> {
        match u32::deserialize(deserializer)? {
            0 => Ok(JsCompressionAlgorithm::Zstd),
            other => Err(serde::de::Error::custom(format!(
                "unknown CompressionAlgorithm {other}"
            ))),
        }
    }
}

impl From<JsCompressionAlgorithm> for CompressionAlgorithm {
    fn from(value: JsCompressionAlgorithm) -> Self {
        match value {
            JsCompressionAlgorithm::Zstd => CompressionAlgorithm::Zstd,
        }
    }
}

/// Compression configuration
#[cfg_attr(not(browser), napi(object, js_name = "CompressionConfig"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[derive(Clone, Debug)]
pub struct JsCompressionConfig {
    pub algorithm: Option<JsCompressionAlgorithm>,
    pub level: Option<u32>,
}

impl From<JsCompressionConfig> for CompressionConfig {
    fn from(value: JsCompressionConfig) -> Self {
        CompressionConfig {
            algorithm: value.algorithm.map(|a| a.into()),
            level: value.level.map(|l| l as u8),
        }
    }
}

/// Caching configuration
#[cfg_attr(not(browser), napi(object, js_name = "CachingConfig"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[derive(Clone, Debug)]
pub struct JsCachingConfig {
    pub num_snapshot_nodes: Option<i64>,
    pub num_chunk_refs: Option<i64>,
    pub num_transaction_changes: Option<i64>,
    pub num_bytes_attributes: Option<i64>,
    pub num_bytes_chunks: Option<i64>,
    /// Spec version 3 only: bytes of stored (compressed) metadata pages to cache.
    pub num_bytes_metadata_pages: Option<i64>,
    /// Spec version 3 only: bytes of decoded metadata pages and snapshots to cache.
    pub num_bytes_decoded_metadata_pages: Option<i64>,
}

impl From<JsCachingConfig> for CachingConfig {
    fn from(value: JsCachingConfig) -> Self {
        CachingConfig {
            num_snapshot_nodes: value.num_snapshot_nodes.map(|v| v as u64),
            num_chunk_refs: value.num_chunk_refs.map(|v| v as u64),
            num_transaction_changes: value.num_transaction_changes.map(|v| v as u64),
            num_bytes_attributes: value.num_bytes_attributes.map(|v| v as u64),
            num_bytes_chunks: value.num_bytes_chunks.map(|v| v as u64),
            num_bytes_metadata_pages: value.num_bytes_metadata_pages.map(|v| v as u64),
            num_bytes_decoded_metadata_pages: value
                .num_bytes_decoded_metadata_pages
                .map(|v| v as u64),
        }
    }
}

/// Storage concurrency settings
#[cfg_attr(not(browser), napi(object, js_name = "StorageConcurrencySettings"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[derive(Clone, Debug)]
pub struct JsStorageConcurrencySettings {
    pub max_concurrent_requests_for_object: Option<u32>,
    pub ideal_concurrent_request_size: Option<i64>,
}

impl From<JsStorageConcurrencySettings> for ConcurrencySettings {
    fn from(value: JsStorageConcurrencySettings) -> Self {
        ConcurrencySettings {
            max_concurrent_requests_for_object: value
                .max_concurrent_requests_for_object
                .and_then(|v| NonZeroU16::new(v as u16)),
            ideal_concurrent_request_size: value
                .ideal_concurrent_request_size
                .and_then(|v| NonZeroU64::new(v as u64)),
        }
    }
}

/// Storage retries settings
#[cfg_attr(not(browser), napi(object, js_name = "StorageRetriesSettings"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[derive(Clone, Debug)]
pub struct JsStorageRetriesSettings {
    pub max_tries: Option<u32>,
    pub initial_backoff_ms: Option<u32>,
    pub max_backoff_ms: Option<u32>,
}

impl From<JsStorageRetriesSettings> for RetriesSettings {
    fn from(value: JsStorageRetriesSettings) -> Self {
        RetriesSettings {
            max_tries: value.max_tries.and_then(|v| NonZeroU16::new(v as u16)),
            initial_backoff_ms: value.initial_backoff_ms,
            max_backoff_ms: value.max_backoff_ms,
        }
    }
}

/// Storage timeout settings
#[cfg_attr(not(browser), napi(object, js_name = "StorageTimeoutSettings"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[derive(Clone, Debug)]
pub struct JsStorageTimeoutSettings {
    pub connect_timeout_ms: Option<u32>,
    pub read_timeout_ms: Option<u32>,
    pub operation_timeout_ms: Option<u32>,
    pub operation_attempt_timeout_ms: Option<u32>,
}

impl From<JsStorageTimeoutSettings> for TimeoutSettings {
    fn from(value: JsStorageTimeoutSettings) -> Self {
        TimeoutSettings {
            connect_timeout_ms: value.connect_timeout_ms,
            read_timeout_ms: value.read_timeout_ms,
            operation_timeout_ms: value.operation_timeout_ms,
            operation_attempt_timeout_ms: value.operation_attempt_timeout_ms,
        }
    }
}

/// Storage settings
#[cfg_attr(not(browser), napi(object, js_name = "StorageSettings"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[derive(Clone, Debug)]
pub struct JsStorageSettings {
    pub concurrency: Option<JsStorageConcurrencySettings>,
    pub retries: Option<JsStorageRetriesSettings>,
    pub timeouts: Option<JsStorageTimeoutSettings>,
    pub unsafe_use_conditional_update: Option<bool>,
    pub unsafe_use_conditional_create: Option<bool>,
    pub unsafe_use_metadata: Option<bool>,
    pub storage_class: Option<String>,
    pub metadata_storage_class: Option<String>,
    pub chunks_storage_class: Option<String>,
    pub minimum_size_for_multipart_upload: Option<i64>,
}

impl From<JsStorageSettings> for Settings {
    fn from(value: JsStorageSettings) -> Self {
        Settings {
            concurrency: value.concurrency.map(|c| c.into()),
            retries: value.retries.map(|r| r.into()),
            timeouts: value.timeouts.map(|t| t.into()),
            unsafe_use_conditional_update: value.unsafe_use_conditional_update,
            unsafe_use_conditional_create: value.unsafe_use_conditional_create,
            unsafe_use_metadata: value.unsafe_use_metadata,
            storage_class: value.storage_class,
            metadata_storage_class: value.metadata_storage_class,
            chunks_storage_class: value.chunks_storage_class,
            minimum_size_for_multipart_upload: value
                .minimum_size_for_multipart_upload
                .map(|v| v as u64),
        }
    }
}

/// Virtual chunk container configuration
#[cfg(not(browser))]
#[napi(object, js_name = "VirtualChunkContainer")]
#[derive(Clone, Debug)]
pub struct JsVirtualChunkContainer {
    pub name: Option<String>,
    pub url_prefix: String,
    pub store: JsObjectStoreConfig,
}

/// Repository configuration
///
/// The `manifest` field accepts a JSON object matching the serde serialization
/// of `ManifestConfig`. Example:
/// ```js
/// {
///   manifest: {
///     preload: {
///       max_total_refs: 1000,
///       preload_if: { true: null },
///       max_arrays_to_scan: 10
///     },
///     splitting: {
///       split_sizes: [
///         [{ path_matches: { regex: ".*" } }, [{ condition: "any", num_chunks: 100 }]]
///       ]
///     }
///   }
/// }
/// ```
#[cfg(not(browser))]
#[cfg_attr(not(browser), napi(object, js_name = "RepositoryConfig"))]
#[cfg_attr(
    browser,
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[derive(Clone, Debug)]
pub struct JsRepositoryConfig {
    pub inline_chunk_threshold_bytes: Option<u32>,
    pub get_partial_values_concurrency: Option<u32>,
    pub compression: Option<JsCompressionConfig>,
    pub max_concurrent_requests: Option<u32>,
    pub max_concurrent_decodes: Option<u32>,
    pub caching: Option<JsCachingConfig>,
    pub storage: Option<JsStorageSettings>,
    /// Manifest configuration, passed as a JSON-compatible object.
    /// The object is deserialized using serde, matching the Rust ManifestConfig structure.
    pub manifest: Option<serde_json::Value>,
    /// Spec version 3 settings, passed as a JSON-compatible object.
    /// The object is deserialized using serde, matching the Rust Ic3Config structure
    /// (snake_case keys), e.g. `{ root_budget_bytes: 4096 }`.
    pub ic3: Option<serde_json::Value>,
    /// Virtual chunk containers configuration
    pub virtual_chunk_containers: Option<HashMap<String, JsVirtualChunkContainer>>,
}

/// Repository configuration (WASM build — no virtual chunk support)
#[cfg(browser)]
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[derive(Clone, Debug)]
pub struct JsRepositoryConfig {
    pub inline_chunk_threshold_bytes: Option<u32>,
    pub get_partial_values_concurrency: Option<u32>,
    pub compression: Option<JsCompressionConfig>,
    pub max_concurrent_requests: Option<u32>,
    pub max_concurrent_decodes: Option<u32>,
    pub caching: Option<JsCachingConfig>,
    pub storage: Option<JsStorageSettings>,
    /// Manifest configuration, passed as a JSON-compatible object.
    /// The object is deserialized using serde, matching the Rust ManifestConfig structure.
    pub manifest: Option<serde_json::Value>,
    /// Spec version 3 settings, passed as a JSON-compatible object.
    /// The object is deserialized using serde, matching the Rust Ic3Config structure
    /// (snake_case keys), e.g. `{ root_budget_bytes: 4096 }`.
    pub ic3: Option<serde_json::Value>,
}

impl From<RepositoryConfig> for JsRepositoryConfig {
    fn from(value: RepositoryConfig) -> Self {
        Self {
            inline_chunk_threshold_bytes: value
                .inline_chunk_threshold_bytes
                .map(|v| v as u32),
            get_partial_values_concurrency: value
                .get_partial_values_concurrency
                .map(|v| v as u32),
            compression: value.compression.map(|c| JsCompressionConfig {
                algorithm: c
                    .algorithm
                    .map(|CompressionAlgorithm::Zstd| JsCompressionAlgorithm::Zstd),
                level: c.level.map(|l| l as u32),
            }),
            max_concurrent_requests: value.max_concurrent_requests.map(|v| v as u32),
            max_concurrent_decodes: value.max_concurrent_decodes.map(|v| v as u32),
            caching: value.caching.map(|c| JsCachingConfig {
                num_snapshot_nodes: c.num_snapshot_nodes.map(|v| v as i64),
                num_chunk_refs: c.num_chunk_refs.map(|v| v as i64),
                num_transaction_changes: c.num_transaction_changes.map(|v| v as i64),
                num_bytes_attributes: c.num_bytes_attributes.map(|v| v as i64),
                num_bytes_chunks: c.num_bytes_chunks.map(|v| v as i64),
                num_bytes_metadata_pages: c.num_bytes_metadata_pages.map(|v| v as i64),
                num_bytes_decoded_metadata_pages: c
                    .num_bytes_decoded_metadata_pages
                    .map(|v| v as i64),
            }),
            storage: value.storage.map(|s| JsStorageSettings {
                concurrency: s.concurrency.map(|c| JsStorageConcurrencySettings {
                    max_concurrent_requests_for_object: c
                        .max_concurrent_requests_for_object
                        .map(|v| v.get() as u32),
                    ideal_concurrent_request_size: c
                        .ideal_concurrent_request_size
                        .map(|v| v.get() as i64),
                }),
                retries: s.retries.map(|r| JsStorageRetriesSettings {
                    max_tries: r.max_tries.map(|v| v.get() as u32),
                    initial_backoff_ms: r.initial_backoff_ms,
                    max_backoff_ms: r.max_backoff_ms,
                }),
                timeouts: s.timeouts.map(|t| JsStorageTimeoutSettings {
                    connect_timeout_ms: t.connect_timeout_ms,
                    read_timeout_ms: t.read_timeout_ms,
                    operation_timeout_ms: t.operation_timeout_ms,
                    operation_attempt_timeout_ms: t.operation_attempt_timeout_ms,
                }),
                unsafe_use_conditional_update: s.unsafe_use_conditional_update,
                unsafe_use_conditional_create: s.unsafe_use_conditional_create,
                unsafe_use_metadata: s.unsafe_use_metadata,
                storage_class: s.storage_class,
                metadata_storage_class: s.metadata_storage_class,
                chunks_storage_class: s.chunks_storage_class,
                minimum_size_for_multipart_upload: s
                    .minimum_size_for_multipart_upload
                    .map(|v| v as i64),
            }),
            manifest: value.manifest.and_then(|m| serde_json::to_value(m).ok()),
            ic3: value.ic3.and_then(|c| serde_json::to_value(c).ok()),
            #[cfg(not(browser))]
            virtual_chunk_containers: None, // Cannot easily round-trip VirtualChunkContainer
        }
    }
}

impl TryFrom<JsRepositoryConfig> for RepositoryConfig {
    type Error = String;

    fn try_from(value: JsRepositoryConfig) -> Result<Self, Self::Error> {
        let manifest: Option<ManifestConfig> = value
            .manifest
            .map(|v| serde_json::from_value(v).map_err(|e| e.to_string()))
            .transpose()?;

        let ic3: Option<Ic3Config> = value
            .ic3
            .map(|v| serde_json::from_value(v).map_err(|e| e.to_string()))
            .transpose()?;

        #[cfg(not(browser))]
        let virtual_chunk_containers = value
            .virtual_chunk_containers
            .map(|containers| {
                containers
                    .into_iter()
                    .map(|(k, v)| {
                        let container =
                            VirtualChunkContainer::new(v.url_prefix, v.store.into())?;
                        Ok((k, container))
                    })
                    .collect::<Result<HashMap<_, _>, String>>()
            })
            .transpose()?;
        #[cfg(browser)]
        let virtual_chunk_containers = None;

        Ok(RepositoryConfig {
            inline_chunk_threshold_bytes: value
                .inline_chunk_threshold_bytes
                .map(|v| v as u16),
            get_partial_values_concurrency: value
                .get_partial_values_concurrency
                .map(|v| v as u16),
            compression: value.compression.map(|c| c.into()),
            max_concurrent_requests: value.max_concurrent_requests.map(|v| v as u16),
            max_concurrent_decodes: value.max_concurrent_decodes.map(|v| v as u16),
            caching: value.caching.map(|c| c.into()),
            storage: value.storage.map(|s| s.into()),
            virtual_chunk_containers,
            manifest,
            previous_file: None,
            repo_update_retries: None,
            num_updates_per_repo_info_file: None,
            ic3,
        })
    }
}
