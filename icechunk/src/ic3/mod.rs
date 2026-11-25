//! Icechunk 3 (spec version 3): page I/O and cache, tree packing, tree reads,
//! copy-on-write tree updates, node reads, commits, index compaction and merges.

pub mod commit;
pub mod compact;
pub mod cow;
pub mod diff;
pub mod index;
#[cfg_attr(not(test), expect(dead_code, reason = "merges use it in a later change"))]
pub(crate) mod leaf_run;
pub mod logical;
pub mod merge;
pub mod moves;
pub mod pack;
pub mod pages;
pub mod query;
pub mod read;
pub mod repo_d;
#[cfg(test)]
mod request_count_tests;
pub mod snapshot;
pub mod tree;

use std::fmt::Display;

use crate::{
    format::{IcechunkFormatErrorKind, v3::V3Error},
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
};

pub(crate) fn v3_error(e: V3Error) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::FormatError(
        IcechunkFormatErrorKind::V3(e),
    ))
}

pub(crate) fn malformed(m: impl Display) -> RepositoryError {
    v3_error(V3Error::Malformed(m.to_string()))
}

pub(crate) fn invalid(m: impl Display) -> RepositoryError {
    v3_error(V3Error::Invalid(m.to_string()))
}

pub(crate) trait V3ResultExt<T> {
    fn or_repo(self) -> RepositoryResult<T>;
}

impl<T> V3ResultExt<T> for Result<T, V3Error> {
    fn or_repo(self) -> RepositoryResult<T> {
        self.map_err(v3_error)
    }
}

#[cfg(test)]
pub(crate) mod test_utils {
    use std::sync::Arc;

    use super::pack::{ClosePolicy, TreePolicy};
    use crate::{
        Storage,
        asset_manager::AssetManager,
        config::Ic3Config,
        format::format_constants::SpecVersionBin,
        new_in_memory_storage,
        storage::{Settings, metering::MeteringStorage},
    };

    /// An asset manager over metered in-memory storage, with page caches.
    pub(crate) async fn metered_manager() -> (Arc<MeteringStorage>, AssetManager) {
        let backend = new_in_memory_storage().await.expect("in-memory storage");
        let metered = Arc::new(MeteringStorage::new(backend));
        let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(&metered) as _;
        let am = AssetManager::new_no_cache(
            storage,
            Settings::default(),
            SpecVersionBin::V3,
            3,
            16,
        )
        .with_ic3_config(Ic3Config {
            page_cache_compressed_bytes: Some(64 << 20),
            page_cache_decoded_bytes: Some(64 << 20),
            ..Ic3Config::default()
        });
        (metered, am)
    }

    pub(crate) fn tiny_policy(leaf: u64, internal: u64, root_budget: u64) -> TreePolicy {
        let close = |stored_target| ClosePolicy {
            stored_target,
            decoded_cap: 16 << 20,
            zstd_level: 3,
        };
        TreePolicy { leaf: close(leaf), internal: close(internal), root_budget }
    }
}
