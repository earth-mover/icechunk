//! The Icechunk 3 repo info and the snapshot and ops trees it roots.

use crate::format::v3::repo_info::RepoInfoData;

pub(crate) mod edit;
pub(crate) mod flush;
pub(crate) mod ops;
pub(crate) mod snapshots;
pub(crate) mod squash;
pub(crate) mod store;
pub use store::StoredVersion;
#[cfg(test)]
mod tests;

/// Version `n` of an Icechunk 3 repository's state.
#[derive(Debug, Clone, PartialEq)]
pub struct RepoInfoV3 {
    pub n: u64,
    pub data: RepoInfoData,
}
