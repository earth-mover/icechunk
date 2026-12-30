//! The entry point for Icechunk operations.
//!
//! A [`Repository`] is a handle to a versioned data store. It holds shared resources
//! (storage, configuration) and provides methods to create [`Session`]s and
//! manage branches, tags, and snapshot history.
//!
//! Key types:
//! - [`Repository`] - Handle to a versioned data store
//! - [`VersionInfo`] - Specifies which version to access (snapshot ID, branch, tag, or timestamp)

use async_stream::try_stream;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    future::ready,
    num::NonZeroU16,
    ops::{Bound, RangeBounds as _},
    pin::pin,
    sync::Arc,
};

use crate::{compat::MaybeSend, rt::JoinError};
use chrono::{DateTime, Utc};
use futures::{
    Stream, StreamExt as _, TryFutureExt as _, TryStreamExt as _,
    future::try_join_all,
    stream::{self, FuturesOrdered, FuturesUnordered},
};
use itertools::{Either, Itertools as _};
use regex::bytes::Regex;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{join, sync::AcquireError, try_join};
use tracing::{Instrument as _, debug, error, instrument, trace, warn};

use crate::{
    Storage,
    asset_manager::{AssetManager, Modification, array_label, check_modifiable},
    config::{
        Credentials, DEFAULT_MAX_CONCURRENT_REQUESTS, Freshness,
        ManifestPreloadCondition, RepositoryConfig, UndecodableConfig,
    },
    diff::{Diff, DiffBuilder},
    display::AncestryGraph,
    error::ICError,
    feature_flags::{
        COMMIT_FLAG, CREATE_BRANCH_FLAG, CREATE_TAG_FLAG, CommitFlag, DELETE_BRANCH_FLAG,
        DELETE_TAG_FLAG, FeatureFlag, MERGE_FLAG, MOVE_NODE_FLAG, RESET_BRANCH_FLAG,
        SET_DEFAULT_COMMIT_METADATA_FLAG, UPDATE_CONFIG_FLAG,
        UPDATE_REPOSITORY_METADATA_FLAG, feature_flags_of, find_feature_flag_id,
        raise_if_commit_flags_disabled, raise_if_feature_flag_disabled,
    },
    format::{
        IcechunkFormatError, IcechunkFormatErrorKind, ManifestId, NodeId, Path,
        SnapshotId,
        format_constants::SpecVersionBin,
        repo_info::{MergeBase, RepoInfo, RepoStatus, UpdateType},
        snapshot::{
            ManifestFileInfo, NodeData, NodeType, Snapshot, SnapshotInfo,
            SnapshotProperties,
        },
        v3::ids::{CATALOG_CREATED, RECENT, catalog_root_path},
    },
    ic3::{
        self,
        catalog::{
            StoredVersion, ops,
            snapshots::{self, SnapshotTable},
            store::{self, ReplacedRepo, replaced_repo},
        },
        compact::CompactionScope,
        diff::LazyDiff,
        index::ensure_indexes_supported,
        merge::{
            MergeRequest, MergeResult,
            batch::{BatchAction, BatchConflictPolicy, BatchOutcome, MergeBatchOptions},
            group::{self, ApplyRequest, BATCH_TASKS, Group, Member, Plans},
            merge_snapshots,
            resolver::{
                MergeConflictResolver, SolverContext, Strict, UnresolvedConflict,
                moves_description,
            },
        },
        snapshot::SnapshotV3,
    },
    refs::{self, Ref, RefError, RefErrorKind, RefResult},
    session::{
        CommitMethod, Session, SessionError, SessionErrorKind, SessionResult,
        do_commit_v3,
    },
    storage::{self, Attribution, AttributionLabels, StorageContext, StorageErrorKind},
    virtual_chunks::{UndecodableVirtualChunkContainer, VirtualChunkResolver},
};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};

mod builder;
#[cfg(test)]
mod modification_check_tests;
mod v3;
pub use builder::{Create, CreateMode, Mode, Open, OpenOrCreate, RepositoryBuilder};

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum VersionInfo {
    SnapshotId(SnapshotId),
    TagRef(String),
    BranchTipRef(String),
    AsOf { branch: String, at: DateTime<Utc> },
    Relative { base: RefVersionInfo, offset: usize }, // e.g., 2 commits back
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnresolvedVersionInfo {
    // AsOf { branch: String, at: DateTime<Utc> },
    Relative { base: RefVersionInfo, offset: usize },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefVersionInfo {
    SnapshotId(SnapshotId),
    TagRef(String),
    BranchTipRef(String),
    AsOf { branch: String, at: DateTime<Utc> },
}

impl TryFrom<&VersionInfo> for RefVersionInfo {
    type Error = UnresolvedVersionInfo;

    fn try_from(value: &VersionInfo) -> Result<Self, Self::Error> {
        match value {
            VersionInfo::SnapshotId(id) => Ok(RefVersionInfo::SnapshotId(id.clone())),
            VersionInfo::TagRef(name) => Ok(RefVersionInfo::TagRef(name.clone())),
            VersionInfo::BranchTipRef(name) => {
                Ok(RefVersionInfo::BranchTipRef(name.clone()))
            }
            // VersionInfo::AsOf { branch, at } => Err(UnresolvedVersionInfo::AsOf{branch: branch.clone(), at: *at}),
            VersionInfo::AsOf { branch, at } => {
                Ok(RefVersionInfo::AsOf { branch: branch.clone(), at: *at })
            }
            VersionInfo::Relative { base, offset } => {
                // offset zero means same as pure ref version info
                if *offset == 0 {
                    Ok(base.clone())
                } else {
                    Err(UnresolvedVersionInfo::Relative {
                        base: base.clone(),
                        offset: *offset,
                    })
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeOutcome {
    /// The id of the merge commit.
    Merged(SnapshotId),
    /// The source is already behind the target: no commit.
    NothingToMerge,
}

#[derive(Clone)]
pub struct MergeOptions {
    /// Default: `Merge <source> into <branch>`.
    pub message: Option<String>,
    pub properties: Option<SnapshotProperties>,
    /// `None`: every conflict fails the merge.
    pub resolver: Option<Arc<dyn MergeConflictResolver>>,
    /// Attempts when the target branch, or a source given as a branch, moves during
    /// the merge.
    pub tries: NonZeroU16,
}

impl std::fmt::Debug for MergeOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeOptions")
            .field("message", &self.message)
            .field("properties", &self.properties)
            .field("resolver", &self.resolver.as_ref().map(|_| "custom"))
            .field("tries", &self.tries)
            .finish()
    }
}

impl Default for MergeOptions {
    fn default() -> Self {
        Self {
            message: None,
            properties: None,
            resolver: None,
            // 10
            tries: NonZeroU16::MIN.saturating_add(9),
        }
    }
}

/// Result of detecting a repository's spec version.
///
/// For V2+ repos the repo info that was fetched during detection, and its
/// storage version, are kept so callers can seed their repo info cache and
/// revalidate it with a conditional request instead of a full download.
#[derive(Debug)]
pub enum DetectedSpecVersion {
    V1,
    V2Plus {
        version: SpecVersionBin,
        repo_info: Arc<RepoInfo>,
        version_info: storage::VersionInfo,
    },
    /// The latest repo info, which seeds the opened repository's cache.
    V3(StoredVersion),
}

impl DetectedSpecVersion {
    pub fn spec_version(&self) -> SpecVersionBin {
        match self {
            Self::V1 => SpecVersionBin::V1,
            Self::V2Plus { version, .. } => *version,
            Self::V3(_) => SpecVersionBin::V3,
        }
    }
}

/// Why [`RepositoryErrorKind::CatalogUnavailable`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum CatalogUnavailable {
    /// Roots kept appearing or changing during every search.
    #[error("its newest versions kept changing while they were read; try again later")]
    KeptChanging,
    /// The root of the version in `recent`, which exists, read as absent each time.
    #[error(
        "version {n}, which the repository's `{}` file holds, stayed missing for {waited_secs} s: a network filesystem's client cache may be hiding it; try again later. If that version was removed by hand, delete the repository's `{}` file",
        RECENT,
        RECENT
    )]
    KnownVersionMissing { n: u64, waited_secs: u64 },
}

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RepositoryErrorKind {
    #[error(transparent)]
    StorageError(#[from] StorageErrorKind),
    #[error(transparent)]
    FormatError(#[from] IcechunkFormatErrorKind),
    #[error(transparent)]
    Ref(#[from] RefErrorKind),
    #[error("snapshot not found: `{id}`")]
    SnapshotNotFound { id: SnapshotId },
    #[error(
        "the machine's clock has drifted from the object store's, please fix it: local clock: `{local}`, object store clock: `{storage}`"
    )]
    ClockDrift { local: DateTime<Utc>, storage: DateTime<Utc> },
    #[error("branch {branch} does not have a snapshots before or at {at}")]
    InvalidAsOfSpec { branch: String, at: DateTime<Utc> },
    #[error("No ancestor at offset {offset} for snapshot id: {snapshot_id}")]
    InvalidRelativeOffset { snapshot_id: String, offset: usize },
    #[error("invalid snapshot id: `{0}`")]
    InvalidSnapshotId(String),
    #[error("tag error: `{0}`")]
    Tag(String),
    #[error("repositories can only be created in clean prefixes")]
    ParentDirectoryNotClean,
    #[error(
        "creating a repository at an empty prefix (the object store bucket root) is not supported since Icechunk v2.1.0; use a non-empty prefix. Existing empty-prefix repositories can still be opened and updated."
    )]
    EmptyPrefixCreation,
    #[error("the repository doesn't exist")]
    RepositoryDoesntExist,
    #[error("error in repository serialization")]
    SerializationError(#[from] Box<rmp_serde::encode::Error>),
    #[error("error in repository deserialization")]
    DeserializationError(#[from] Box<rmp_serde::decode::Error>),
    #[error(
        "error finding conflicting path for node `{0}`, this probably indicades a bug in `rebase`"
    )]
    ConflictingPathNotFound(NodeId),
    #[error("error in config deserialization")]
    ConfigDeserializationError(#[from] serde_yaml_ng::Error),
    #[error("config was updated by other session")]
    ConfigWasUpdated,
    #[error("branch update conflict: `({expected_parent:?}) != ({actual_parent:?})`")]
    Conflict { expected_parent: Option<SnapshotId>, actual_parent: Option<SnapshotId> },
    #[error("repo info object was updated after this session started")]
    RepoInfoUpdated,
    #[error("I/O error")]
    IOError(#[from] std::io::Error),
    #[error("a concurrent task failed")]
    ConcurrencyError(#[from] JoinError),
    #[error("the http request semaphore cannot be acquired")]
    AcquireError(#[from] AcquireError),
    #[error("main branch cannot be deleted")]
    CannotDeleteMain,
    #[error("the storage used by this Icechunk repository is read-only: {0}")]
    ReadonlyStorage(String),
    #[error("the repository status is read-only: {0}")]
    ReadonlyRepository(String),
    #[error(
        "the first commit in the repository cannot be an amend, create a new commit instead"
    )]
    NoAmendForInitialCommit,
    #[error(
        "the repository changed during this update in each of its {0} attempt(s): too many concurrent changes"
    )]
    RepoUpdateAttemptsLimit(u64),
    /// A catalog update whose root may have landed: a create-only write of it failed
    /// in a way that may still take effect, or it couldn't be confirmed.
    #[error("the update may have been applied; check the history before retrying")]
    UpdateOutcomeUnknown {
        #[source]
        cause: Option<Box<RepositoryErrorKind>>,
    },
    /// A catalog update that didn't land and won't.
    #[error("the update was not applied: {reason}")]
    UpdateNotApplied { reason: String },
    /// Root `n` was confirmed not to carry the token of the root below it, or, for the
    /// first root, the token in `catalog/created`.
    #[error(
        "version {n} isn't built on {}: the history forks there. Repair: remove the stray root at {} and any roots above it by hand, then delete the repository's `{}` file, which Icechunk writes again. Create from one process",
        if *first { CATALOG_CREATED.to_string() } else { format!("version {}", n.saturating_sub(1)) },
        catalog_root_path(*n),
        RECENT
    )]
    CatalogCorrupted { n: u64, first: bool },
    /// `catalog/created` holds a reservation, and its first root doesn't exist.
    #[error("the repository's creation didn't finish; run create again")]
    CreationUnfinished,
    /// The search for the current version gave up for now. Transient: retrying later
    /// is safe.
    #[error("can't find the repository's current version right now: {0}")]
    CatalogUnavailable(CatalogUnavailable),
    #[error(
        "repository version error, this operation requires a repository that is at least version {minimum_spec_version}, please upgrade your on-disk format before executing this operation"
    )]
    BadRepoVersion { minimum_spec_version: SpecVersionBin },
    #[error(
        "this storage holds only repositories of spec version {} or later, and this repository is spec version {}. Upgrade it first with a storage that can open it, such as the local filesystem storage (`local_filesystem_storage` in Python), with `no_other_writers`",
        *minimum as u8,
        *found as u8
    )]
    SpecVersionBelowStorageMinimum { found: SpecVersionBin, minimum: SpecVersionBin },
    #[error(
        "an upgrade of this repository to Icechunk 3 stopped half way: its `repo` object was replaced and the Icechunk 3 repo info was not written. No data is lost, but no Icechunk version can open the repository until the upgrade finishes. Run the upgrade again, giving it the storage instead of a repository (`upgrade_icechunk_repository(storage)` in Python, `finish_upgrade` in Rust, `icechunk repo upgrade` on the command line)"
    )]
    UpgradeUnfinished,
    #[error("concurrency error, lock could not be acquired")]
    PoisonLock,
    #[error("unexpected error: {0}")]
    Other(String),
    #[error("{0} is not supported in ic3")]
    Unsupported(String),
    #[error(
        "{operation} needs a spec version 3 repository, this one is spec version {version}"
    )]
    RequiresSpecVersion3 { operation: String, version: u8 },
    #[error(transparent)]
    InvalidInput(ic3::InvalidInput),
    #[error(
        "index {name:?} (kind {kind:?}, version {kind_version}) is not supported by this client: {reason}"
    )]
    UnsupportedIndex { name: String, kind: Box<str>, kind_version: u8, reason: Box<str> },
    #[error(
        "merging snapshot {source_snapshot} into snapshot {target_snapshot} left {} conflict(s) unresolved: {}",
        conflicts.len(),
        conflicts_summary(conflicts)
    )]
    MergeFailed {
        source_snapshot: SnapshotId,
        target_snapshot: SnapshotId,
        conflicts: Vec<UnresolvedConflict>,
    },
    #[error(
        "the merge has no single base (a criss-cross merge), candidates: {candidates:?}; reset one branch to before its merge commit and merge again"
    )]
    MergeBaseAmbiguous { candidates: Vec<SnapshotId> },
    #[error(
        "can't merge snapshot {source_snapshot} into snapshot {target_snapshot}: their only common ancestor is the initial snapshot, and both come from Icechunk 2 history that expiration may have cut, so what each side changed can't be told from what they shared. The repository is unchanged. To combine them, write the data of one into a session on the other"
    )]
    MergeHistoryMissing { target_snapshot: SnapshotId, source_snapshot: SnapshotId },
    #[error("index {index} conflicts in the merge: {reason}")]
    MergeIndexConflict { index: String, reason: String },
    #[error("invalid merge resolution for {path}: {reason}")]
    InvalidMergeResolution { path: Path, reason: String },
    #[error("the merge conflict resolver failed: {0}")]
    MergeResolverError(String),
    #[error(
        "the target or source branch moved during each of the {attempts} merge attempt(s): too many concurrent commits"
    )]
    MergeAttemptsExhausted { attempts: NonZeroU16 },
    #[error(
        "the batch merge stopped at snapshot {source_snapshot}, which left {} conflict(s) unresolved: {}",
        conflicts.len(),
        conflicts_summary(conflicts)
    )]
    MergeBatchAborted {
        source_snapshot: SnapshotId,
        /// The tip of the target branch the attempt started from.
        target_snapshot: SnapshotId,
        conflicts: Vec<UnresolvedConflict>,
    },
    #[error(
        "snapshot {source_snapshot} was not written on the batch base {base}: its parent is {}",
        parent.as_ref().map_or_else(|| "none".to_string(), ToString::to_string)
    )]
    MergeBatchWrongBase {
        source_snapshot: SnapshotId,
        base: SnapshotId,
        parent: Option<SnapshotId>,
    },
    #[error("the batch base {base} is not on branch {branch}")]
    MergeBatchBaseNotInBranch { base: SnapshotId, branch: String },
    #[error("snapshot {source_snapshot} is in the batch more than once")]
    MergeBatchDuplicateSource { source_snapshot: SnapshotId },
    #[error("the batch merge failed at snapshot {source_snapshot}: {kind}")]
    MergeBatchSourceFailed { source_snapshot: SnapshotId, kind: Box<RepositoryErrorKind> },
    /// The merge retries on its own; reaches the caller only from `do_commit_v3`.
    #[error(
        "the source branch {branch} moved during the merge, from {expected} to {actual}"
    )]
    MergeSourceMoved { branch: String, expected: SnapshotId, actual: SnapshotId },
}

pub type RepositoryError = ICError<RepositoryErrorKind>;

/// A missing snapshot object as `SnapshotNotFound`.
fn snapshot_not_found(err: RepositoryError, id: &SnapshotId) -> RepositoryError {
    match err.kind {
        RepositoryErrorKind::StorageError(StorageErrorKind::ObjectNotFound) => {
            RepositoryError {
                kind: RepositoryErrorKind::SnapshotNotFound { id: id.clone() },
                context: err.context,
            }
        }
        _ => err,
    }
}

/// Whether [`batch_source_failed`] names `source` in an error of this kind.
/// Transient errors aren't named: storage errors other than a missing object, and the
/// concurrency and I/O kinds (except a panicked task), which say nothing about the
/// source. Nor are kinds about the repository rather than the source's content.
fn names_the_source(kind: &RepositoryErrorKind, source: &SnapshotId) -> bool {
    use RepositoryErrorKind as K;
    // no catch-all: a new kind must be classified here
    match kind {
        K::StorageError(StorageErrorKind::ObjectNotFound) => true,
        K::StorageError(_) => false,
        K::ConcurrencyError(join) => join.is_panic(),
        K::SnapshotNotFound { id } => id != source,
        K::FormatError(_)
        | K::SerializationError(_)
        | K::DeserializationError(_)
        | K::ConflictingPathNotFound(_)
        | K::Other(_)
        | K::Unsupported(_)
        | K::RequiresSpecVersion3 { .. }
        | K::InvalidInput(_)
        | K::UnsupportedIndex { .. }
        | K::MergeFailed { .. }
        | K::MergeIndexConflict { .. }
        | K::InvalidMergeResolution { .. }
        | K::MergeResolverError(_) => true,
        K::AcquireError(_)
        | K::IOError(_)
        | K::PoisonLock
        | K::ClockDrift { .. }
        | K::Ref(_)
        | K::InvalidAsOfSpec { .. }
        | K::InvalidRelativeOffset { .. }
        | K::InvalidSnapshotId(_)
        | K::Tag(_)
        | K::ParentDirectoryNotClean
        | K::EmptyPrefixCreation
        | K::RepositoryDoesntExist
        | K::ConfigDeserializationError(_)
        | K::ConfigWasUpdated
        | K::Conflict { .. }
        | K::RepoInfoUpdated
        | K::CannotDeleteMain
        | K::ReadonlyStorage(_)
        | K::ReadonlyRepository(_)
        | K::NoAmendForInitialCommit
        | K::RepoUpdateAttemptsLimit(_)
        | K::UpdateOutcomeUnknown { .. }
        | K::UpdateNotApplied { .. }
        | K::CatalogCorrupted { .. }
        | K::BadRepoVersion { .. }
        | K::SpecVersionBelowStorageMinimum { .. }
        | K::UpgradeUnfinished
        | K::CreationUnfinished
        | K::CatalogUnavailable(_)
        | K::MergeAttemptsExhausted { .. }
        | K::MergeBaseAmbiguous { .. }
        | K::MergeHistoryMissing { .. }
        | K::MergeSourceMoved { .. }
        | K::MergeBatchAborted { .. }
        | K::MergeBatchWrongBase { .. }
        | K::MergeBatchBaseNotInBranch { .. }
        | K::MergeBatchDuplicateSource { .. }
        | K::MergeBatchSourceFailed { .. } => false,
    }
}

/// Names `source` in an error of one batch source, unless [`names_the_source`] says
/// otherwise.
fn batch_source_failed(err: RepositoryError, source: &SnapshotId) -> RepositoryError {
    if !names_the_source(&err.kind, source) {
        return err;
    }
    RepositoryError {
        kind: RepositoryErrorKind::MergeBatchSourceFailed {
            source_snapshot: source.clone(),
            kind: Box::new(err.kind),
        },
        context: err.context,
    }
}

/// The first conflicts of a failed merge, by path and cause, and where move conflicts
/// moved their node.
pub(crate) fn conflicts_summary(conflicts: &[UnresolvedConflict]) -> String {
    const SHOWN: usize = 10;
    let mut parts: Vec<String> = conflicts
        .iter()
        .take(SHOWN)
        .map(|conflict| {
            let (path, cause) = (&conflict.path, conflict.cause);
            match moves_description(
                conflict.target_moved_to.as_ref(),
                conflict.source_moved_to.as_ref(),
            ) {
                Some(moves) => format!("{path} ({cause:?}: {moves})"),
                None => format!("{path} ({cause:?})"),
            }
        })
        .collect();
    if conflicts.len() > SHOWN {
        parts.push(format!("... and {} more", conflicts.len() - SHOWN));
    }
    parts.join(", ")
}

/// The error for an operation that doesn't exist yet for spec version 3.
pub(crate) fn ic3_unsupported_error(operation: &str) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::Unsupported(operation.to_string()))
}

pub(crate) fn unsupported_in_ic3<T>(operation: &str) -> RepositoryResult<T> {
    Err(ic3_unsupported_error(operation))
}

pub(crate) fn requires_spec_version_3<T>(
    operation: &str,
    version: SpecVersionBin,
) -> RepositoryResult<T> {
    Err(RepositoryError::capture(RepositoryErrorKind::RequiresSpecVersion3 {
        operation: operation.to_string(),
        version: version as u8,
    }))
}

/// A session-level error of a repository operation; kinds without a repository
/// counterpart become `Other`.
pub(crate) fn session_to_repository_error(err: SessionError) -> RepositoryError {
    let ICError { kind, context } = err;
    let kind = match kind {
        SessionErrorKind::RepositoryError(kind) => kind,
        SessionErrorKind::StorageError(kind) => RepositoryErrorKind::StorageError(kind),
        SessionErrorKind::FormatError(kind) => RepositoryErrorKind::FormatError(kind),
        SessionErrorKind::RefError(kind) => RepositoryErrorKind::Ref(kind),
        SessionErrorKind::Unsupported(operation) => {
            RepositoryErrorKind::Unsupported(operation)
        }
        SessionErrorKind::RequiresSpecVersion3 { operation, version } => {
            RepositoryErrorKind::RequiresSpecVersion3 { operation, version }
        }
        SessionErrorKind::InvalidInput(input) => RepositoryErrorKind::InvalidInput(input),
        SessionErrorKind::UnsupportedIndex { name, kind, kind_version, reason } => {
            RepositoryErrorKind::UnsupportedIndex { name, kind, kind_version, reason }
        }
        other => RepositoryErrorKind::Other(other.to_string()),
    };
    ICError { kind, context }
}

/// Whether reading `repo` as Icechunk 2 failed because its header says spec version
/// 3: the object the switch of an upgrade writes.
fn found_replaced_repo_object(err: &RepositoryError) -> bool {
    matches!(
        err.kind,
        RepositoryErrorKind::FormatError(
            IcechunkFormatErrorKind::UnsupportedOperationForVersion { version }
        ) if version == SpecVersionBin::V3 as u8
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BatchStrategy {
    OneAtATime,
    Grouped,
}

/// What every source merge of one attempt shares.
struct BatchStep<'a> {
    /// The branch merged into.
    into: &'a str,
    base: &'a Arc<SnapshotV3>,
    base_session: &'a Session,
    tip: &'a SnapshotId,
    resolver: &'a dyn MergeConflictResolver,
    policy: &'a dyn BatchConflictPolicy,
    message: &'a str,
    properties: &'a SnapshotProperties,
}

pub type RepositoryResult<T> = Result<T, RepositoryError>;

/// Handle to a versioned Icechunk data store.
///
/// Provides methods to create [`Session`]s and manage branches, tags, and history.
///
/// [`Session`]: crate::session::Session
#[derive(Debug, Serialize, Deserialize)]
pub struct Repository {
    spec_version: SpecVersionBin,
    config: RepositoryConfig,
    /// What the stored configuration holds that `config` couldn't decode.
    undecodable_config: UndecodableConfig,
    storage_settings: storage::Settings,
    config_version: storage::VersionInfo,
    storage: Arc<dyn Storage + Send + Sync>,
    asset_manager: Arc<AssetManager>,
    virtual_resolver: Arc<VirtualChunkResolver>,
    authorized_virtual_containers: HashMap<String, Option<Credentials>>,
    default_commit_metadata: SnapshotProperties,
}

impl Repository {
    #[expect(clippy::too_many_arguments)]
    fn new(
        spec_version: SpecVersionBin,
        config: RepositoryConfig,
        undecodable_config: UndecodableConfig,
        config_version: storage::VersionInfo,
        storage: Arc<dyn Storage + Send + Sync>,
        storage_settings: storage::Settings,
        asset_manager: Arc<AssetManager>,
        authorized_virtual_containers: HashMap<String, Option<Credentials>>,
    ) -> RepositoryResult<Self> {
        let containers = config.virtual_chunk_containers().cloned();
        validate_credentials(&config, &authorized_virtual_containers)?;
        let virtual_resolver = Arc::new(
            VirtualChunkResolver::new(
                containers,
                authorized_virtual_containers.clone(),
                storage_settings.clone(),
            )
            .with_undecodable_containers(
                undecodable_config.virtual_chunk_containers().cloned(),
            )
            .with_attribution(asset_manager.attribution_labels().clone()),
        );
        Ok(Self {
            spec_version,
            config,
            undecodable_config,
            config_version,
            storage,
            storage_settings,
            virtual_resolver,
            asset_manager,
            authorized_virtual_containers,
            default_commit_metadata: SnapshotProperties::default(),
        })
    }

    pub fn attribution(&self) -> &Attribution {
        self.asset_manager.attribution()
    }

    /// Context for a request about no particular node: the repository's
    /// settings and the asset manager's labels.
    pub fn storage_context(&self) -> StorageContext<'_> {
        StorageContext::without_node(
            &self.storage_settings,
            self.asset_manager.attribution_labels(),
        )
    }

    /// Set the HTTP transport for sessions opened after this call. The callback
    /// is runtime-only and is not persisted or serialized with the repository.
    #[deprecated(
        note = "register a `Storage` for the container instead, with `Repository::set_virtual_chunk_storage`"
    )]
    #[expect(deprecated)]
    pub fn set_http_virtual_chunk_fetcher(
        &mut self,
        fetcher: Arc<dyn crate::virtual_chunks::HttpVirtualChunkFetcher>,
    ) {
        self.virtual_resolver =
            Arc::new(self.virtual_resolver.with_http_fetcher(fetcher));
    }

    /// Read the virtual chunks of the container with `url_prefix` from `storage`
    /// in sessions opened after this call, instead of the container's configured
    /// backend. A chunk at `{url_prefix}{path}` is read as `path` from `storage`.
    /// The container must still be authorized when opening the repository.
    /// Runtime-only: not persisted or serialized with the repository.
    pub fn set_virtual_chunk_storage(
        &mut self,
        url_prefix: &str,
        storage: Arc<dyn Storage + Send + Sync>,
    ) -> Result<(), crate::format::manifest::VirtualReferenceError> {
        self.virtual_resolver =
            Arc::new(self.virtual_resolver.with_container_storage(url_prefix, storage)?);
        Ok(())
    }

    #[instrument(skip_all)]
    pub async fn exists(
        storage: Arc<dyn Storage + Send + Sync>,
        settings: Option<storage::Settings>,
    ) -> RepositoryResult<bool> {
        match Self::fetch_spec_version_labelled(
            storage,
            settings,
            Attribution::default(),
            Freshness::Recent,
        )
        .await
        {
            Ok(found) => Ok(found.is_some()),
            // `create` resumes it
            Err(RepositoryError {
                kind: RepositoryErrorKind::CreationUnfinished,
                ..
            }) => Ok(false),
            Err(err) => Err(err),
        }
    }

    #[instrument(skip_all)]
    pub async fn fetch_spec_version(
        storage: Arc<dyn Storage + Send + Sync>,
        settings: Option<storage::Settings>,
    ) -> RepositoryResult<Option<DetectedSpecVersion>> {
        Self::fetch_spec_version_labelled(
            storage,
            settings,
            Attribution::default(),
            Freshness::Current,
        )
        .await
    }

    /// [`Repository::fetch_spec_version`] with its requests attributed to `attribution`,
    /// reading an Icechunk 3 repo info per `freshness`.
    async fn fetch_spec_version_labelled(
        storage: Arc<dyn Storage + Send + Sync>,
        settings: Option<storage::Settings>,
        attribution: Attribution,
        freshness: Freshness,
    ) -> RepositoryResult<Option<DetectedSpecVersion>> {
        let settings = match settings {
            Some(s) => s,
            None => storage.default_settings().await.inject()?,
        };

        // `recent` and `catalog/created` mean spec version 3. They are looked for
        // first, with one round trip; an older repository costs that round trip. A
        // failed read (credentials without list permission answer 403 for a missing
        // object) is reported only if no older repository is found either.
        let v3_am = AssetManager::new_no_cache(
            Arc::clone(&storage),
            settings.clone(),
            SpecVersionBin::V3,
            1, // we are only reading, compression doesn't matter
            DEFAULT_MAX_CONCURRENT_REQUESTS,
        )
        .with_attribution(attribution.clone())
        .with_freshness(freshness);
        // an unfinished creation is reported only if no older repository is found: a
        // half-done upgrade also leaves `catalog/created` without a root
        let mut unfinished = None;
        let v3_error = match v3_am.fetch_stored_repo_info_v3().await {
            Ok(latest) => return Ok(Some(DetectedSpecVersion::V3(latest))),
            Err(RepositoryError {
                kind: RepositoryErrorKind::RepositoryDoesntExist,
                ..
            }) => None,
            Err(
                err @ RepositoryError {
                    kind: RepositoryErrorKind::CreationUnfinished,
                    ..
                },
            ) => {
                unfinished = Some(err);
                None
            }
            Err(err) => Some(err),
        };

        let storage_c = Arc::clone(&storage);
        let settings_c = settings.clone();
        let labels_c = AttributionLabels::from(&attribution);
        let is_v1 = async move {
            match refs::fetch_branch_tip_v1(
                storage_c.as_ref(),
                &StorageContext::without_node(&settings_c, &labels_c),
                Ref::DEFAULT_BRANCH,
            )
            .await
            {
                Ok(_) => Ok(true),
                Err(RefError { kind: RefErrorKind::RefNotFound(_), .. }) => Ok(false),
                Err(err) => Err(err),
            }
        }
        .in_current_span();

        let after_v1 = async move {
            let temp_asset_manager = Arc::new(
                AssetManager::new_no_cache(
                    Arc::clone(&storage),
                    settings,
                    SpecVersionBin::V2,
                    1, // we are only reading, compression doesn't matter
                    DEFAULT_MAX_CONCURRENT_REQUESTS,
                )
                .with_attribution(attribution),
            );

            let res = temp_asset_manager.fetch_repo_info().await;
            res.and_then(|(ri, version_info)| {
                let version = ri.spec_version().inject()?;
                Ok((version, ri, version_info))
            })
        }
        .in_current_span();

        // Use join! (not try_join!) so that an error from the V1 check doesn't
        // fail the detection of a V2+ repo. Without list permissions, S3 and GCS
        // answer a missing V1 ref with 403 instead of 404.
        let (is_v1, after_v1) = join!(is_v1, after_v1);
        let older = Self::detected_older(is_v1, after_v1);

        // No Icechunk 3 repository, and `repo` is the object the switch of an upgrade
        // writes. The switch creates the first root after it, so it is looked for
        // once more.
        if v3_error.is_none() && older.as_ref().is_err_and(found_replaced_repo_object) {
            let ctx = v3_am.storage_context();
            let cap = v3_am.ic3_decoded_cap();
            return match replaced_repo(v3_am.storage().as_ref(), &ctx, cap).await? {
                ReplacedRepo::HalfSwitched => {
                    Err(RepositoryErrorKind::UpgradeUnfinished).capture()
                }
                ReplacedRepo::Switched => {
                    let latest = v3_am.fetch_stored_repo_info_v3().await?;
                    Ok(Some(DetectedSpecVersion::V3(latest)))
                }
            };
        }

        match (older, v3_error, unfinished) {
            (Ok(Some(older)), _, _) => Ok(Some(older)),
            (_, Some(err), _) => Err(err),
            (Ok(None), None, Some(unfinished)) => Err(unfinished),
            (older, None, _) => older,
        }
    }

    fn detected_older(
        is_v1: RefResult<bool>,
        after_v1: RepositoryResult<(SpecVersionBin, Arc<RepoInfo>, storage::VersionInfo)>,
    ) -> RepositoryResult<Option<DetectedSpecVersion>> {
        match after_v1 {
            // if we have both configuration, this is an unfinished migration
            // but still a V2+ repo
            Ok((version, repo_info, version_info)) => {
                Ok(Some(DetectedSpecVersion::V2Plus { version, repo_info, version_info }))
            }
            Err(RepositoryError {
                kind: RepositoryErrorKind::RepositoryDoesntExist,
                ..
            }) => {
                if is_v1.inject()? {
                    Ok(Some(DetectedSpecVersion::V1))
                } else {
                    Ok(None)
                }
            }
            Err(err) => Err(err),
        }
    }

    /// Reopen the repository changing its config and or virtual chunk credentials
    #[instrument(skip_all)]
    pub async fn reopen(
        &self,
        config: Option<RepositoryConfig>,
        authorize_virtual_chunk_access: Option<HashMap<String, Option<Credentials>>>,
    ) -> RepositoryResult<Self> {
        // Merge three layers of config (In order of preference):
        //   - User-provided config (passed to reopen())
        //   - Persisted repo config (saved alongside the data, if any)
        //   - Backend storage defaults (e.g. S3 retry/concurrency settings)
        let storage_defaults = self.storage.default_settings().await.inject()?;
        // merge user config on top of persisted config and library defaults
        // no storage merging happening yet
        let repo_config = self.config().clone();
        let config =
            config.map(|c| repo_config.merge(c)).unwrap_or_else(|| repo_config.clone());
        let undecodable_config =
            self.undecodable_config.clone().after_merge(&repo_config, &config);
        // construct the merged storage settings
        let storage_settings = match config.storage.clone() {
            Some(s) => storage_defaults.merge(s),
            None => storage_defaults,
        };
        // combine merged config settings + merged storage settings
        let config =
            RepositoryConfig { storage: Some(storage_settings.clone()), ..config };

        Self::new(
            self.spec_version,
            config,
            undecodable_config,
            self.config_version.clone(),
            Arc::clone(&self.storage),
            storage_settings,
            Arc::clone(&self.asset_manager),
            authorize_virtual_chunk_access
                .unwrap_or_else(|| self.authorized_virtual_containers.clone()),
        )
    }

    #[instrument(skip(bytes))]
    pub fn from_bytes(bytes: &[u8]) -> RepositoryResult<Self> {
        rmp_serde::from_slice(bytes).map_err(Box::new).capture()
    }

    #[instrument(skip(self))]
    pub fn as_bytes(&self) -> RepositoryResult<Vec<u8>> {
        rmp_serde::to_vec(self).map_err(Box::new).capture()
    }

    #[instrument(skip_all)]
    pub async fn fetch_config(
        storage: Arc<dyn Storage + Send + Sync>,
    ) -> RepositoryResult<Option<(RepositoryConfig, storage::VersionInfo)>> {
        let settings = storage.default_settings().await.inject()?;
        let detected = Self::fetch_spec_version_labelled(
            Arc::clone(&storage),
            None,
            Attribution::default(),
            Freshness::Current,
        )
        .await?;

        let decoded = |config: Option<Vec<u8>>| {
            config.map(|config| {
                (
                    RepositoryConfig::from_stored(&config).0,
                    storage::VersionInfo::for_creation(),
                )
            })
        };
        match detected {
            Some(DetectedSpecVersion::V2Plus { repo_info, .. }) => {
                Ok(decoded(repo_info.config_bytes_raw().inject()?))
            }
            Some(DetectedSpecVersion::V3(latest)) => {
                Ok(decoded(latest.data.config.clone()))
            }
            Some(DetectedSpecVersion::V1) => {
                let am = AssetManager::new_no_cache(
                    Arc::clone(&storage),
                    settings,
                    SpecVersionBin::V1,
                    1, // we are only reading, compression doesn't matter
                    DEFAULT_MAX_CONCURRENT_REQUESTS,
                );
                am.fetch_config().await
            }
            None => {
                Err(RepositoryError::capture(RepositoryErrorKind::RepositoryDoesntExist))
            }
        }
    }

    #[instrument(skip_all)]
    pub async fn save_config(&self) -> RepositoryResult<storage::VersionInfo> {
        if self.spec_version >= SpecVersionBin::V3 {
            return self.save_config_v3().await;
        }
        // For V2+ repos, write config into the repo info object atomically
        if self.spec_version >= SpecVersionBin::V2 {
            let config = self.config().clone();
            let undecodable_config = self.undecodable_config.clone();
            let num_updates = self.config.num_updates_per_repo_info_file();
            let spec_version = self.spec_version();
            let do_update = move |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
                raise_if_feature_flag_disabled(
                    repo_info.as_ref(),
                    UPDATE_CONFIG_FLAG,
                    "config update",
                )
                .inject()?;
                let current = repo_info.config_bytes_raw().inject()?;
                let stored =
                    config.to_stored(&undecodable_config, current.as_deref()).inject()?;
                Ok(Arc::new(
                    repo_info
                        .set_config(spec_version, &stored, backup_path, num_updates)
                        .inject()?,
                ))
            };
            let version = self
                .asset_manager
                .update_repo_info(self.config.repo_update_retries(), do_update)
                .await?;

            Ok(version)
        } else {
            // V1 repos: write config.yaml only (no repo info)
            Repository::store_config(
                Arc::clone(self.storage()),
                self.config(),
                &self.config_version,
                self.asset_manager.attribution().clone(),
            )
            .await
        }
    }

    #[instrument(skip_all)]
    pub fn set_default_commit_metadata(&mut self, metadata: SnapshotProperties) {
        self.default_commit_metadata = metadata;
    }

    #[instrument(skip_all)]
    pub fn default_commit_metadata(&self) -> &SnapshotProperties {
        &self.default_commit_metadata
    }

    #[instrument(skip_all)]
    pub async fn get_metadata(&self) -> RepositoryResult<SnapshotProperties> {
        if self.spec_version >= SpecVersionBin::V3 {
            return self.get_metadata_v3().await;
        }
        // this feature is only available in IC2
        self.asset_manager().fail_unless_spec_at_least(SpecVersionBin::V2)?;
        let (repo, _) = self.asset_manager().fetch_repo_info().await?;
        repo.metadata().inject()
    }

    #[instrument(skip(self, metadata))]
    pub async fn update_metadata(
        &self,
        metadata: &SnapshotProperties,
    ) -> RepositoryResult<SnapshotProperties> {
        self.raise_if_cant_write("Cannot set metadata").await?;
        if self.spec_version >= SpecVersionBin::V3 {
            return self.update_metadata_v3(metadata).await;
        }
        let mut final_metadata = Default::default();
        let num_updates = self.config().num_updates_per_repo_info_file();
        let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            raise_if_feature_flag_disabled(
                repo_info.as_ref(),
                UPDATE_REPOSITORY_METADATA_FLAG,
                "repository metadata update",
            )
            .inject()?;
            final_metadata = repo_info.metadata().inject()?;
            final_metadata.extend(metadata.clone());
            Ok(Arc::new(
                repo_info
                    .set_metadata(
                        self.spec_version(),
                        &final_metadata,
                        backup_path,
                        num_updates,
                    )
                    .inject()?,
            ))
        };

        let _ = self
            .asset_manager
            .update_repo_info(self.config.repo_update_retries(), do_update)
            .await?;
        Ok(final_metadata)
    }

    #[instrument(skip(self, metadata))]
    pub async fn set_metadata(
        &self,
        metadata: &SnapshotProperties,
    ) -> RepositoryResult<()> {
        self.raise_if_cant_write("Cannot set metadata").await?;
        if self.spec_version >= SpecVersionBin::V3 {
            return self.set_metadata_v3(metadata).await;
        }

        let num_updates = self.config().num_updates_per_repo_info_file();
        let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            raise_if_feature_flag_disabled(
                repo_info.as_ref(),
                UPDATE_REPOSITORY_METADATA_FLAG,
                "repository metadata update",
            )
            .inject()?;
            Ok(Arc::new(
                repo_info
                    .set_metadata(self.spec_version(), metadata, backup_path, num_updates)
                    .inject()?,
            ))
        };

        let _ = self
            .asset_manager
            .update_repo_info(self.config.repo_update_retries(), do_update)
            .await?;
        Ok(())
    }

    #[instrument(skip_all)]
    pub async fn get_status(&self) -> RepositoryResult<RepoStatus> {
        if self.spec_version >= SpecVersionBin::V3 {
            return self.get_status_v3().await;
        }
        self.asset_manager().fail_unless_spec_at_least(SpecVersionBin::V2)?;
        let (repo, _) = self.asset_manager().fetch_repo_info().await?;
        repo.status().inject()
    }

    #[expect(unsafe_code)]
    #[instrument(skip(self))]
    pub async fn set_status(&self, status: &RepoStatus) -> RepositoryResult<()> {
        self.asset_manager().fail_unless_spec_at_least(SpecVersionBin::V2)?;
        self.raise_if_cant_write("Cannot set status").await?;
        if self.spec_version >= SpecVersionBin::V3 {
            return self.set_status_v3(status).await;
        }

        let num_updates = self.config().num_updates_per_repo_info_file();
        let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            Ok(Arc::new(
                repo_info
                    .set_status(
                        self.spec_version(),
                        status,
                        Some((backup_path, num_updates)),
                    )
                    .inject()?,
            ))
        };

        // SAFETY: `do_update` changes only the status.
        unsafe {
            let _ = self
                .asset_manager
                .update_repo_info_unchecked(self.config.repo_update_retries(), do_update)
                .await?;
        }
        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn feature_flags(
        &self,
    ) -> RepositoryResult<impl Iterator<Item = FeatureFlag>> {
        if self.spec_version >= SpecVersionBin::V3 {
            return Ok(Either::Left(self.feature_flags_v3().await?.into_iter()));
        }
        let (repo_info, _) = self.get_repo_info().await?;
        let enabled_flags: HashSet<u16> =
            if let Some(iter) = repo_info.enabled_feature_flags().inject()? {
                iter.collect()
            } else {
                HashSet::new()
            };
        let disabled_flags: HashSet<u16> =
            if let Some(iter) = repo_info.disabled_feature_flags().inject()? {
                iter.collect()
            } else {
                HashSet::new()
            };
        let res = feature_flags_of(self.spec_version).map(move |(name, id, default)| {
            let setting = enabled_flags
                .get(&id)
                .map(|_| true)
                .or_else(|| disabled_flags.get(&id).map(|_| false));
            FeatureFlag::new(id, name, default, setting)
        });

        Ok(Either::Right(res))
    }

    #[instrument(skip(self))]
    pub async fn enabled_feature_flags(
        &self,
    ) -> RepositoryResult<impl Iterator<Item = FeatureFlag>> {
        Ok(self.feature_flags().await?.filter(|ff| ff.enabled()))
    }

    #[instrument(skip(self))]
    pub async fn disabled_feature_flags(
        &self,
    ) -> RepositoryResult<impl Iterator<Item = FeatureFlag>> {
        Ok(self.feature_flags().await?.filter(|ff| !ff.enabled()))
    }

    #[instrument(skip(self))]
    /// `set_to` = Some(true) will enable it
    /// `set_to` = Some(false) will disable it
    /// `set_to` = None will set it to default state by deleting from repo info object
    ///
    /// Icechunk before 2.4.0 ignores every flag except `move_node`, `create_tag`
    /// and `delete_tag`, so disabling another flag doesn't stop writers using an
    /// older Icechunk. To stop every writer, set the status `ReadOnly` with
    /// [`Repository::set_status`] instead.
    pub async fn set_feature_flag(
        &self,
        feature_flag: &str,
        set_to: Option<bool>,
    ) -> RepositoryResult<()> {
        if self.spec_version >= SpecVersionBin::V3 {
            return self.set_feature_flag_v3(feature_flag, set_to).await;
        }
        // this feature is only available in IC2
        self.asset_manager().fail_unless_spec_at_least(SpecVersionBin::V2)?;

        let num_updates = self.config.num_updates_per_repo_info_file();
        let flag_id = find_feature_flag_id(feature_flag, self.spec_version).inject()?;

        let do_update = move |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            Ok(Arc::new(
                repo_info
                    .update_feature_flag(
                        self.spec_version(),
                        flag_id,
                        set_to,
                        backup_path,
                        num_updates,
                    )
                    .inject()?,
            ))
        };
        let _ = self
            .asset_manager
            .update_repo_info(self.config.repo_update_retries(), do_update)
            .await?;
        Ok(())
    }

    #[instrument(skip(storage, config, attribution))]
    pub(crate) async fn store_config(
        storage: Arc<dyn Storage + Send + Sync>,
        config: &RepositoryConfig,
        previous_version: &storage::VersionInfo,
        attribution: Attribution,
    ) -> RepositoryResult<storage::VersionInfo> {
        raise_if_cant_write(storage.as_ref(), "Cannot save configuration").await?;
        let settings = storage.default_settings().await.inject()?;
        let am = AssetManager::new_no_cache(
            storage,
            settings,
            SpecVersionBin::V2,
            1, // we are only reading, compression doesn't matter
            DEFAULT_MAX_CONCURRENT_REQUESTS,
        )
        .with_attribution(attribution);
        let backup_path = if previous_version.is_create() {
            None
        } else {
            Some(am.backup_path_for_config())
        };
        match am
            .try_update_config(config, previous_version, backup_path.as_deref())
            .await?
        {
            Some(new_version) => Ok(new_version),
            None => Err(RepositoryError::capture(RepositoryErrorKind::ConfigWasUpdated)),
        }
    }

    pub fn config(&self) -> &RepositoryConfig {
        &self.config
    }

    /// The virtual chunk containers of the stored configuration whose store
    /// settings this library can't decode. Their chunks can't be read, and
    /// saving the configuration keeps them.
    pub fn undecodable_virtual_chunk_containers(
        &self,
    ) -> impl Iterator<Item = &UndecodableVirtualChunkContainer> {
        self.undecodable_config.virtual_chunk_containers()
    }

    pub fn storage_settings(&self) -> &storage::Settings {
        &self.storage_settings
    }

    pub fn storage(&self) -> &Arc<dyn Storage + Send + Sync> {
        &self.storage
    }

    pub fn asset_manager(&self) -> &Arc<AssetManager> {
        &self.asset_manager
    }

    pub fn spec_version(&self) -> SpecVersionBin {
        self.spec_version
    }

    pub fn authorized_virtual_container_prefixes(&self) -> HashSet<String> {
        self.authorized_virtual_containers.keys().cloned().collect()
    }

    /// Returns the sequence of parents of the current session, in order of latest first.
    /// Output stream includes `snapshot_id` argument
    #[instrument(skip(self))]
    async fn snapshot_info_ancestry_v1(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<impl Stream<Item = RepositoryResult<SnapshotInfo>> + use<>>
    {
        let res =
            self.snapshot_ancestry_v1(snapshot_id).await?.and_then(|snap| async move {
                let info = SnapshotInfo::from_snapshot_file(snap.as_ref()).inject()?;
                Ok(info)
            });
        Ok(res)
    }

    /// Returns the sequence of parents of the current session, in order of latest first.
    /// Output stream includes `snapshot_id` argument
    #[instrument(skip(self))]
    async fn snapshot_ancestry_v1(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<impl Stream<Item = RepositoryResult<Arc<Snapshot>>> + use<>>
    {
        let am = Arc::clone(&self.asset_manager);
        #[expect(deprecated)]
        am.snapshot_ancestry_v1(snapshot_id).await
    }

    #[instrument(skip(self))]
    pub async fn ancestry(
        &self,
        version: &VersionInfo,
    ) -> RepositoryResult<
        impl Stream<Item = RepositoryResult<SnapshotInfo>> + MaybeSend + use<>,
    > {
        self.ancestry_using(version, None).await
    }

    /// Build a materialized ancestry graph for visualization.
    ///
    /// When `version` is `Some`, returns a linear graph for that single ref.
    /// When `version` is `None`, walks all branches and returns a tree view.
    ///
    /// This method only fetches data (ancestries, branches, tags) — all display
    /// logic (sorting, column assignment, rendering) lives in [`AncestryGraph`].
    #[instrument(skip(self))]
    pub async fn ancestry_graph(
        &self,
        version: Option<&VersionInfo>,
        plain: bool,
    ) -> RepositoryResult<AncestryGraph> {
        let all_branches: Vec<String> = self.list_branches().await?.into_iter().collect();

        let tags = self.list_tags().await?;
        let tag_entries: Vec<(SnapshotId, String)> = stream::iter(tags.iter())
            .then(|tag| async {
                Ok::<_, RepositoryError>((self.lookup_tag(tag).await?, tag.clone()))
            })
            .try_collect()
            .await?;
        let mut tag_map: HashMap<SnapshotId, Vec<String>> = HashMap::new();
        for (snap_id, tag) in tag_entries {
            tag_map.entry(snap_id).or_default().push(tag);
        }

        // Early return for tag/snapshot_id — walk as an anonymous single branch.
        if let Some(v) = version.filter(|v| !matches!(v, VersionInfo::BranchTipRef(_))) {
            let snapshots: Vec<SnapshotInfo> =
                self.ancestry(v).await?.try_collect().await?;
            return Ok(AncestryGraph::new(
                vec![("".to_string(), snapshots)],
                &tag_map,
                all_branches,
                plain,
            ));
        }

        // Walk either the requested branch or all branches.
        let branches_to_walk: &[String] = match version {
            Some(VersionInfo::BranchTipRef(name)) => std::slice::from_ref(name),
            _ => &all_branches,
        };

        let branch_ancestries: Vec<(String, Vec<SnapshotInfo>)> =
            stream::iter(branches_to_walk)
                .then(|branch| async {
                    let v = VersionInfo::BranchTipRef(branch.clone());
                    let snapshots: Vec<SnapshotInfo> =
                        self.ancestry(&v).await?.try_collect().await?;
                    Ok::<_, RepositoryError>((branch.clone(), snapshots))
                })
                .try_collect()
                .await?;

        Ok(AncestryGraph::new(branch_ancestries, &tag_map, all_branches, plain))
    }

    async fn ancestry_using(
        &self,
        version: &VersionInfo,
        repo_info: Option<Arc<RepoInfo>>,
    ) -> RepositoryResult<
        impl Stream<Item = RepositoryResult<SnapshotInfo>> + MaybeSend + use<>,
    > {
        match self.spec_version {
            SpecVersionBin::V1 => {
                Ok(self.ancestry_v1(version).await?.left_stream().left_stream())
            }
            SpecVersionBin::V2 => {
                let ri = match repo_info {
                    Some(ri) => ri,
                    None => self.get_repo_info().await?.0,
                };
                let snapshot_id = self.resolve_version_v2(&ri, version).await?;
                let iter = AncestryIteratorV2::new(ri, &snapshot_id)?;
                Ok(stream::iter(iter).right_stream().left_stream())
            }
            SpecVersionBin::V3 => Ok(self.ancestry_v3(version).await?.right_stream()),
        }
    }

    /// Returns the sequence of parents of the snapshot pointed by the given version
    #[instrument(skip(self))]
    async fn ancestry_v1(
        &self,
        version: &VersionInfo,
    ) -> RepositoryResult<
        impl Stream<Item = RepositoryResult<SnapshotInfo>> + MaybeSend + use<>,
    > {
        let snapshot_id = self.resolve_version(version).await?;
        self.snapshot_info_ancestry_v1(&snapshot_id).await
    }

    #[instrument(skip(self))]
    async fn ancestry_ref_v1(
        &self,
        version: &RefVersionInfo,
    ) -> RepositoryResult<
        impl Stream<Item = RepositoryResult<SnapshotInfo>> + MaybeSend + use<>,
    > {
        let snapshot_id = self.resolve_ref_version_v1(version).await?;
        self.snapshot_info_ancestry_v1(&snapshot_id).await
    }

    /// The ops log, newest first, and the version of the repo info it was read from.
    #[instrument(skip(self))]
    pub async fn ops_log(
        &self,
    ) -> RepositoryResult<(
        impl Stream<Item = RepositoryResult<(DateTime<Utc>, UpdateType, Option<String>)>>
        + MaybeSend
        + use<>,
        storage::VersionInfo,
    )> {
        if self.spec_version >= SpecVersionBin::V3 {
            let info = self.repo_info_v3().await?;
            let version = store::version_info(info.n);
            let stream = ops::ops_log(Arc::clone(&self.asset_manager), info);
            return Ok((stream.right_stream(), version));
        }
        let (repo_info, version_root) = self.get_repo_info().await?;
        let mut repo_info = Some(repo_info);
        // When we change to a new repo file, it will have the first backup_file = None, because
        // all files have this. We need to use the previous element in the sequence to know the
        // actual path where the file was found
        let mut this_file_path = None;
        let asset_manager = Arc::clone(self.asset_manager());
        let stream = try_stream! {
            while let Some(this) = repo_info {
                // stream out the batch of updates in this repo file
                for maybe_data in this.latest_updates().inject()? {
                    let (a, b, c) = maybe_data.inject()?;
                    yield (b, a, c.or(this_file_path.as_deref()).map(|c| c.to_string()));
                }

                // if there are more repo files we need to stream those updates too
                if let Some(previous) = this.repo_before_updates().inject()? {
                    this_file_path = Some(previous.to_string());
                    match asset_manager.fetch_repo_info_backup(previous).await {
                        Ok((new_one, _)) =>  {
                            repo_info = Some(new_one);
                        }
                        Err(RepositoryError{kind:RepositoryErrorKind::RepositoryDoesntExist, ..}) => {
                            repo_info = None;
                        }
                        Err(err) => {
                            repo_info = None;
                            Err(err)?;
                        }
                    }
                } else {
                    repo_info = None;
                }
            }

        };

        Ok((stream.left_stream(), version_root))
    }

    /// The lowest common ancestor of two snapshots over parents and merge sources.
    #[instrument(skip(self))]
    pub async fn merge_base(
        &self,
        target: &SnapshotId,
        source: &SnapshotId,
    ) -> RepositoryResult<MergeBase> {
        if self.spec_version >= SpecVersionBin::V3 {
            let info = self.repo_info_v3().await?;
            let mut table =
                SnapshotTable::new(Arc::clone(&self.asset_manager), &info.data);
            return snapshots::merge_base(&mut table, target, source).await;
        }
        // refuses spec version 1
        let (ri, _) = self.get_repo_info().await?;
        ri.merge_base(target, source).inject()
    }

    /// Create a new branch in the repository at the given snapshot id
    #[instrument(skip(self))]
    pub async fn create_branch(
        &self,
        branch_name: &str,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<()> {
        self.raise_if_cant_write("Cannot create branch").await?;
        match self.spec_version() {
            SpecVersionBin::V1 => self.create_branch_v1(branch_name, snapshot_id).await,
            SpecVersionBin::V2 => self.create_branch_v2(branch_name, snapshot_id).await,
            SpecVersionBin::V3 => self.create_branch_v3(branch_name, snapshot_id).await,
        }
    }

    #[instrument(skip(self))]
    async fn create_branch_v2(
        &self,
        branch_name: &str,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<()> {
        let num_updates = self.config.num_updates_per_repo_info_file();
        let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            raise_if_feature_flag_disabled(
                repo_info.as_ref(),
                CREATE_BRANCH_FLAG,
                "branch creation",
            )
            .inject()?;
            raise_if_invalid_snapshot_id_v2(repo_info.as_ref(), snapshot_id)?;
            Ok(Arc::new(
                repo_info
                    .add_branch(
                        self.spec_version(),
                        branch_name,
                        snapshot_id,
                        backup_path,
                        num_updates,
                    )
                    .inject()?,
            ))
        };

        let _ = self
            .asset_manager
            .update_repo_info(self.config.repo_update_retries(), do_update)
            .await?;
        Ok(())
    }

    #[instrument(skip(self))]
    async fn create_branch_v1(
        &self,
        branch_name: &str,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<()> {
        raise_if_invalid_snapshot_id_v1(&self.asset_manager, snapshot_id).await?;
        refs::update_branch(
            self.storage.as_ref(),
            &self.storage_context(),
            branch_name,
            snapshot_id.clone(),
            None,
        )
        .await
        .map_err(|e| match e {
            RefError {
                kind: RefErrorKind::Conflict { expected_parent, actual_parent },
                context,
            } => ICError {
                kind: RepositoryErrorKind::Conflict { expected_parent, actual_parent },
                context,
            },
            err => err.inject(),
        })?;
        Ok(())
    }

    /// List all branches in the repository.
    #[instrument(skip(self))]
    async fn list_branches_v1(&self) -> RepositoryResult<BTreeSet<String>> {
        let branches =
            refs::list_branches(self.storage.as_ref(), &self.storage_context())
                .await
                .inject()?;
        Ok(branches)
    }

    #[instrument(skip(self))]
    async fn list_branches_v2(&self) -> RepositoryResult<BTreeSet<String>> {
        let (ri, _) = self.get_repo_info().await?;
        let it = ri.branch_names().inject()?;
        Ok(it.map(|s| s.to_string()).collect())
    }

    #[instrument(skip(self))]
    pub async fn list_branches(&self) -> RepositoryResult<BTreeSet<String>> {
        match self.spec_version {
            SpecVersionBin::V1 => self.list_branches_v1().await,
            SpecVersionBin::V2 => self.list_branches_v2().await,
            SpecVersionBin::V3 => self.list_branches_v3().await,
        }
    }

    /// Get the snapshot id of the tip of a branch
    #[instrument(skip(self))]
    async fn lookup_branch_v1(&self, branch: &str) -> RepositoryResult<SnapshotId> {
        let branch_version = refs::fetch_branch_tip_v1(
            self.storage.as_ref(),
            &self.storage_context(),
            branch,
        )
        .await
        .inject()?;
        Ok(branch_version.snapshot)
    }

    #[instrument(skip(self, repo_info))]
    async fn lookup_branch_v2(
        &self,
        branch: &str,
        repo_info: Option<&RepoInfo>,
    ) -> RepositoryResult<SnapshotId> {
        let fetched; // used to hold the temp ref
        let ri = match repo_info {
            Some(ri) => ri,
            None => {
                fetched = self.get_repo_info().await?.0;
                &fetched
            }
        };

        match ri.resolve_branch(branch) {
            Ok(snap) => Ok(snap),
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::BranchNotFound { .. },
                context,
            }) => Err(ICError {
                kind: RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(
                    branch.to_string(),
                )),
                context,
            }),
            Err(err) => Err(err.inject()),
        }
    }

    #[instrument(skip(self))]
    pub async fn lookup_branch(&self, branch: &str) -> RepositoryResult<SnapshotId> {
        match self.spec_version {
            SpecVersionBin::V1 => self.lookup_branch_v1(branch).await,
            SpecVersionBin::V2 => self.lookup_branch_v2(branch, None).await,
            SpecVersionBin::V3 => self.lookup_branch_v3(branch).await,
        }
    }

    #[instrument(skip(self))]
    async fn lookup_snapshot_v1(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<SnapshotInfo> {
        self.asset_manager.fetch_snapshot_info(snapshot_id).await
    }

    #[instrument(skip(self))]
    async fn lookup_snapshot_v2(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<SnapshotInfo> {
        let (ri, _) = self.get_repo_info().await?;
        ri.find_snapshot(snapshot_id).inject()
    }

    #[instrument(skip(self))]
    pub async fn lookup_snapshot(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<SnapshotInfo> {
        match self.spec_version {
            SpecVersionBin::V1 => self.lookup_snapshot_v1(snapshot_id).await,
            SpecVersionBin::V2 => self.lookup_snapshot_v2(snapshot_id).await,
            SpecVersionBin::V3 => self.lookup_snapshot_v3(snapshot_id).await,
        }
    }

    #[instrument(skip(self))]
    pub async fn lookup_manifest_files(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<impl Iterator<Item = ManifestFileInfo>> {
        if self.spec_version >= SpecVersionBin::V3 {
            return unsupported_in_ic3("looking up manifest files");
        }
        let snap = self.asset_manager.fetch_snapshot(snapshot_id).await?;
        let files: Vec<_> = snap.manifest_files().try_collect().inject()?;
        Ok(files.into_iter())
    }

    #[instrument(skip(self))]
    pub async fn reset_branch(
        &self,
        branch: &str,
        to_snapshot_id: &SnapshotId,
        from_snapshot_id: Option<&SnapshotId>,
    ) -> RepositoryResult<()> {
        self.raise_if_cant_write("Cannot reset branch").await?;
        match self.spec_version {
            SpecVersionBin::V1 => {
                self.reset_branch_v1(branch, to_snapshot_id, from_snapshot_id).await
            }
            SpecVersionBin::V2 => {
                self.reset_branch_v2(branch, to_snapshot_id, from_snapshot_id).await
            }
            SpecVersionBin::V3 => {
                self.reset_branch_v3(branch, to_snapshot_id, from_snapshot_id).await
            }
        }
    }

    #[instrument(skip(self))]
    async fn reset_branch_v1(
        &self,
        branch: &str,
        to_snapshot_id: &SnapshotId,
        from_snapshot_id: Option<&SnapshotId>,
    ) -> RepositoryResult<()> {
        raise_if_invalid_snapshot_id_v1(&self.asset_manager, to_snapshot_id).await?;
        let branch_tip = match from_snapshot_id {
            Some(snap) => snap,
            None => &self.lookup_branch(branch).await?,
        };
        refs::update_branch(
            self.storage.as_ref(),
            &self.storage_context(),
            branch,
            to_snapshot_id.clone(),
            Some(branch_tip),
        )
        .await
        .inject()?;
        Ok(())
    }

    #[instrument(skip(self))]
    async fn reset_branch_v2(
        &self,
        branch: &str,
        to_snapshot_id: &SnapshotId,
        from_snapshot_id: Option<&SnapshotId>,
    ) -> RepositoryResult<()> {
        let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            raise_if_feature_flag_disabled(
                repo_info.as_ref(),
                RESET_BRANCH_FLAG,
                "branch reset",
            )
            .inject()?;
            if let Some(from_snapshot_id) = from_snapshot_id {
                let actual_parent = repo_info.resolve_branch(branch).inject()?;
                if &actual_parent != from_snapshot_id {
                    return Err(RepositoryError::capture(
                        RepositoryErrorKind::Conflict {
                            expected_parent: Some(from_snapshot_id.clone()),
                            actual_parent: Some(actual_parent),
                        },
                    ));
                }
            }
            let num_updates = self.config.num_updates_per_repo_info_file();

            let new_repo = repo_info
                .update_branch(
                    self.spec_version(),
                    branch,
                    to_snapshot_id,
                    backup_path,
                    num_updates,
                )
                .map_err(|err| match err {
                    IcechunkFormatError {
                        kind: IcechunkFormatErrorKind::BranchNotFound { .. },
                        context,
                    } => ICError {
                        kind: RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(
                            branch.to_string(),
                        )),
                        context,
                    },
                    err => err.inject(),
                });
            Ok(Arc::new(new_repo?))
        };

        let _ = self
            .asset_manager
            .update_repo_info(self.config.repo_update_retries(), do_update)
            .await?;
        Ok(())
    }

    /// Delete a branch from the repository.
    /// This will remove the branch reference and the branch history. It will not remove the
    /// chunks or snapshots associated with the branch.
    #[instrument(skip(self))]
    pub async fn delete_branch(&self, branch: &str) -> RepositoryResult<()> {
        self.raise_if_cant_write("Cannot delete branch").await?;
        if branch == Ref::DEFAULT_BRANCH {
            Err(RepositoryError::capture(RepositoryErrorKind::CannotDeleteMain))
        } else {
            match self.spec_version {
                SpecVersionBin::V1 => self.delete_branch_v1(branch).await,
                SpecVersionBin::V2 => self.delete_branch_v2(branch).await,
                SpecVersionBin::V3 => self.delete_branch_v3(branch).await,
            }
        }
    }

    #[instrument(skip(self))]
    async fn delete_branch_v1(&self, branch: &str) -> RepositoryResult<()> {
        refs::delete_branch(self.storage.as_ref(), &self.storage_context(), branch)
            .await
            .inject()?;
        Ok(())
    }

    #[instrument(skip(self))]
    async fn delete_branch_v2(&self, branch: &str) -> RepositoryResult<()> {
        let num_updates = self.config.num_updates_per_repo_info_file();
        let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            raise_if_feature_flag_disabled(
                repo_info.as_ref(),
                DELETE_BRANCH_FLAG,
                "branch delete",
            )
            .inject()?;
            let new_repo = repo_info
                .delete_branch(self.spec_version(), branch, backup_path, num_updates)
                .map_err(|err| match err {
                    IcechunkFormatError {
                        kind: IcechunkFormatErrorKind::BranchNotFound { .. },
                        context,
                    } => ICError {
                        kind: RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(
                            branch.to_string(),
                        )),
                        context,
                    },
                    err => err.inject(),
                });
            Ok(Arc::new(new_repo?))
        };

        let _ = self
            .asset_manager
            .update_repo_info(self.config.repo_update_retries(), do_update)
            .await?;
        Ok(())
    }

    /// Delete a tag from the repository.
    /// This will remove the tag reference. It will not remove the
    /// chunks or snapshots associated with the tag.
    #[instrument(skip(self))]
    pub async fn delete_tag(&self, tag: &str) -> RepositoryResult<()> {
        self.raise_if_cant_write("Cannot delete tag").await?;
        match self.spec_version {
            SpecVersionBin::V1 => self.delete_tag_v1(tag).await,
            SpecVersionBin::V2 => self.delete_tag_v2(tag).await,
            SpecVersionBin::V3 => self.delete_tag_v3(tag).await,
        }
    }

    #[instrument(skip(self))]
    async fn delete_tag_v1(&self, tag: &str) -> RepositoryResult<()> {
        refs::delete_tag(self.storage.as_ref(), &self.storage_context(), tag)
            .await
            .inject()
    }

    #[instrument(skip(self))]
    async fn delete_tag_v2(&self, tag: &str) -> RepositoryResult<()> {
        let num_updates = self.config.num_updates_per_repo_info_file();
        let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            raise_if_feature_flag_disabled(
                repo_info.as_ref(),
                DELETE_TAG_FLAG,
                "tag delete",
            )
            .inject()?;
            let new_repo = repo_info
                .delete_tag(self.spec_version(), tag, backup_path, num_updates)
                .map_err(|err| match err {
                    IcechunkFormatError {
                        kind: IcechunkFormatErrorKind::TagNotFound { .. },
                        context,
                    } => ICError {
                        kind: RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(
                            tag.to_string(),
                        )),
                        context,
                    },
                    err => err.inject(),
                });
            Ok(Arc::new(new_repo?))
        };

        let _ = self
            .asset_manager
            .update_repo_info(self.config.repo_update_retries(), do_update)
            .await?;
        Ok(())
    }

    /// Create a new tag in the repository at the given snapshot id
    #[instrument(skip(self))]
    pub async fn create_tag(
        &self,
        tag_name: &str,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<()> {
        self.raise_if_cant_write("Cannot create tag").await?;

        match self.spec_version {
            SpecVersionBin::V1 => self.create_tag_v1(tag_name, snapshot_id).await,
            SpecVersionBin::V2 => self.create_tag_v2(tag_name, snapshot_id).await,
            SpecVersionBin::V3 => self.create_tag_v3(tag_name, snapshot_id).await,
        }
    }

    #[instrument(skip(self))]
    async fn create_tag_v1(
        &self,
        tag_name: &str,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<()> {
        raise_if_invalid_snapshot_id_v1(&self.asset_manager, snapshot_id).await?;
        refs::create_tag(
            self.storage.as_ref(),
            &self.storage_context(),
            tag_name,
            snapshot_id.clone(),
        )
        .await
        .inject()?;
        Ok(())
    }

    #[instrument(skip(self))]
    async fn create_tag_v2(
        &self,
        tag_name: &str,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<()> {
        let num_updates = self.config.num_updates_per_repo_info_file();
        let do_update = |repo_info: Arc<RepoInfo>, backup_path: &str, _| {
            raise_if_feature_flag_disabled(
                repo_info.as_ref(),
                CREATE_TAG_FLAG,
                "tag creation",
            )
            .inject()?;
            raise_if_invalid_snapshot_id_v2(repo_info.as_ref(), snapshot_id)?;
            let new_repo = repo_info
                .add_tag(
                    self.spec_version(),
                    tag_name,
                    snapshot_id,
                    backup_path,
                    num_updates,
                )
                .map_err(|err| match err {
                    IcechunkFormatError {
                        kind: IcechunkFormatErrorKind::TagAlreadyExists { .. },
                        context,
                    } => ICError {
                        kind: RepositoryErrorKind::Ref(RefErrorKind::TagAlreadyExists(
                            tag_name.to_string(),
                        )),
                        context,
                    },
                    err => err.inject(),
                });
            Ok(Arc::new(new_repo?))
        };

        let _ = self
            .asset_manager
            .update_repo_info(self.config.repo_update_retries(), do_update)
            .await?;
        Ok(())
    }

    /// List all tags in the repository.
    #[instrument(skip(self))]
    async fn list_tags_v1(&self) -> RepositoryResult<BTreeSet<String>> {
        let tags = refs::list_tags(self.storage.as_ref(), &self.storage_context())
            .await
            .inject()?;
        Ok(tags)
    }

    #[instrument(skip(self))]
    async fn list_tags_v2(&self) -> RepositoryResult<BTreeSet<String>> {
        let (ri, _) = self.get_repo_info().await?;
        let tags = ri.tag_names().inject()?;
        Ok(tags.map(|s| s.to_string()).collect())
    }

    #[instrument(skip(self))]
    pub async fn list_tags(&self) -> RepositoryResult<BTreeSet<String>> {
        match self.spec_version {
            SpecVersionBin::V1 => self.list_tags_v1().await,
            SpecVersionBin::V2 => self.list_tags_v2().await,
            SpecVersionBin::V3 => self.list_tags_v3().await,
        }
    }

    #[instrument(skip(self))]
    async fn lookup_tag_v1(&self, tag: &str) -> RepositoryResult<SnapshotId> {
        let ref_data =
            refs::fetch_tag(self.storage.as_ref(), &self.storage_context(), tag)
                .await
                .inject()?;
        Ok(ref_data.snapshot)
    }

    #[instrument(skip(self, repo_info))]
    async fn lookup_tag_v2(
        &self,
        tag: &str,
        repo_info: Option<&RepoInfo>,
    ) -> RepositoryResult<SnapshotId> {
        let fetched; // used to hold the temp ref
        let ri = match repo_info {
            Some(ri) => ri,
            None => {
                fetched = self.get_repo_info().await?.0;
                &fetched
            }
        };
        match ri.resolve_tag(tag) {
            Ok(snap) => Ok(snap),
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::TagNotFound { .. },
                context,
            }) => Err(ICError {
                kind: RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(
                    tag.to_string(),
                )),
                context,
            }),
            Err(err) => Err(err.inject()),
        }
    }

    #[instrument(skip(self))]
    pub async fn lookup_tag(&self, tag: &str) -> RepositoryResult<SnapshotId> {
        match self.spec_version {
            SpecVersionBin::V1 => self.lookup_tag_v1(tag).await,
            SpecVersionBin::V2 => self.lookup_tag_v2(tag, None).await,
            SpecVersionBin::V3 => self.lookup_tag_v3(tag).await,
        }
    }

    #[instrument(skip(self))]
    async fn resolve_ref_version_v1(
        &self,
        version: &RefVersionInfo,
    ) -> RepositoryResult<SnapshotId> {
        match version {
            RefVersionInfo::SnapshotId(sid) => {
                raise_if_invalid_snapshot_id_v1(self.asset_manager().as_ref(), sid)
                    .await?;
                Ok(sid.clone())
            }
            RefVersionInfo::TagRef(tag) => self.lookup_tag_v1(tag).await,
            RefVersionInfo::BranchTipRef(branch) => self.lookup_branch_v1(branch).await,
            RefVersionInfo::AsOf { branch, at } => {
                let tip = self.lookup_branch_v1(branch).await?;
                let snap = self
                    .snapshot_info_ancestry_v1(&tip)
                    .await?
                    .try_skip_while(|parent| ready(Ok(parent.flushed_at > *at)))
                    .take(1)
                    .try_collect::<Vec<_>>()
                    .await?;

                match snap.into_iter().next() {
                    Some(snap) => Ok(snap.id),
                    None => Err(RepositoryError::capture(
                        RepositoryErrorKind::InvalidAsOfSpec {
                            branch: branch.clone(),
                            at: *at,
                        },
                    )),
                }
            }
        }
    }

    #[instrument(skip(self, repo_info))]
    async fn resolve_ref_version_v2(
        &self,
        repo_info: &RepoInfo,
        version: &RefVersionInfo,
    ) -> RepositoryResult<SnapshotId> {
        match version {
            RefVersionInfo::SnapshotId(sid) => {
                raise_if_invalid_snapshot_id_v2(repo_info, sid)?;
                Ok(sid.clone())
            }
            RefVersionInfo::TagRef(tag) => self.lookup_tag_v2(tag, Some(repo_info)).await,
            RefVersionInfo::BranchTipRef(branch) => {
                self.lookup_branch_v2(branch, Some(repo_info)).await
            }
            RefVersionInfo::AsOf { branch, at } => {
                let snap_id = repo_info.resolve_branch(branch.as_str()).inject()?;
                let ancestry = repo_info.ancestry(&snap_id).inject()?;
                let snap: Vec<_> = ancestry
                    .skip_while(|parent| {
                        if let Ok(parent) = parent {
                            parent.flushed_at > *at
                        } else {
                            false
                        }
                    })
                    .take(1)
                    .try_collect()
                    .inject()?;

                match snap.into_iter().next() {
                    Some(snap) => Ok(snap.id),
                    None => Err(RepositoryError::capture(
                        RepositoryErrorKind::InvalidAsOfSpec {
                            branch: branch.clone(),
                            at: *at,
                        },
                    )),
                }
            }
        }
    }

    #[instrument(skip(self))]
    pub async fn resolve_version(
        &self,
        version: &VersionInfo,
    ) -> RepositoryResult<SnapshotId> {
        if self.spec_version >= SpecVersionBin::V3 {
            let info = self.repo_info_v3().await?;
            return self.resolve_version_v3(&info, version).await;
        }
        self.resolve_version_using(version, None).await
    }

    /// The version `name` refers to: a branch of that name, else a tag, else the
    /// snapshot id it spells. Branches and tags are looked up in one repo info.
    #[instrument(skip(self))]
    pub async fn version_named(&self, name: &str) -> RepositoryResult<VersionInfo> {
        let (is_branch, is_tag) = match self.spec_version {
            SpecVersionBin::V1 => (
                ref_found(self.lookup_branch_v1(name).await)?,
                ref_found(self.lookup_tag_v1(name).await)?,
            ),
            SpecVersionBin::V2 => {
                let (ri, _) = self.get_repo_info().await?;
                (
                    ref_found(self.lookup_branch_v2(name, Some(&ri)).await)?,
                    ref_found(self.lookup_tag_v2(name, Some(&ri)).await)?,
                )
            }
            SpecVersionBin::V3 => return self.version_named_v3(name).await,
        };
        version_named_from(name, is_branch, is_tag)
    }

    async fn resolve_version_using(
        &self,
        version: &VersionInfo,
        repo_info: Option<&RepoInfo>,
    ) -> RepositoryResult<SnapshotId> {
        match self.spec_version {
            SpecVersionBin::V1 => self.resolve_version_v1(version).await,
            SpecVersionBin::V2 => {
                let fetched;
                let ri = match repo_info {
                    Some(ri) => ri,
                    None => {
                        fetched = self.get_repo_info().await?.0;
                        &fetched
                    }
                };
                self.resolve_version_v2(ri, version).await
            }
            SpecVersionBin::V3 => {
                let info = self.repo_info_v3().await?;
                self.resolve_version_v3(&info, version).await
            }
        }
    }

    async fn get_repo_info(
        &self,
    ) -> RepositoryResult<(Arc<RepoInfo>, storage::VersionInfo)> {
        self.asset_manager.fetch_repo_info().await
    }

    #[instrument(skip(self))]
    async fn resolve_version_v1(
        &self,
        version: &VersionInfo,
    ) -> RepositoryResult<SnapshotId> {
        match version.try_into() {
            Ok(ref_version_info) => self.resolve_ref_version_v1(&ref_version_info).await,
            Err(UnresolvedVersionInfo::Relative { base, offset }) => {
                let head_snapshot_id = self.resolve_ref_version_v1(&base).await?;
                let ancestry = self.snapshot_info_ancestry_v1(&head_snapshot_id).await?; //.left_stream().left_stream();
                let snap = pin!(ancestry.skip(offset)).next().await;

                match snap {
                    Some(relative_snapshot) => Ok(relative_snapshot?.id),
                    None => Err(RepositoryError::capture(
                        RepositoryErrorKind::InvalidRelativeOffset {
                            snapshot_id: head_snapshot_id.to_string(),
                            offset,
                        },
                    )),
                }
            }
        }
    }

    #[instrument(skip(self, repo_info))]
    async fn resolve_version_v2(
        &self,
        repo_info: &RepoInfo,
        version: &VersionInfo,
    ) -> RepositoryResult<SnapshotId> {
        match version.try_into() {
            Ok(ref_version_info) => {
                self.resolve_ref_version_v2(repo_info, &ref_version_info).await
            }
            Err(UnresolvedVersionInfo::Relative { base, offset }) => {
                let head_snapshot_id =
                    self.resolve_ref_version_v2(repo_info, &base).await?;

                let mut ancestry = repo_info
                    .ancestry(&head_snapshot_id)
                    .inject()?
                    .filter_map(|snap| snap.ok());

                match ancestry.nth(offset) {
                    Some(relative_snapshot) => Ok(relative_snapshot.id),
                    None => Err(RepositoryError::capture(
                        RepositoryErrorKind::InvalidRelativeOffset {
                            snapshot_id: head_snapshot_id.to_string(),
                            offset,
                        },
                    )),
                }
            }
        }
    }

    #[instrument(skip(self))]
    /// Compute the diff between `from` and `to` snapshots: the changes in `to` that are
    /// not in `from`.
    ///
    /// Spec version 3: any two snapshots; the net change, with one move per moved root.
    /// Earlier spec versions: `from` must be in the ancestry of `to`, else
    /// `SessionErrorKind::BadSnapshotChainForDiff`.
    pub async fn diff(
        &self,
        from: &VersionInfo,
        to: &VersionInfo,
    ) -> SessionResult<Diff> {
        let repo_info = match self.spec_version {
            SpecVersionBin::V1 => None,
            SpecVersionBin::V2 => Some(self.get_repo_info().await.inject()?.0),
            SpecVersionBin::V3 => return self.diff_v3(from, to).await,
        };

        let from =
            self.resolve_version_using(from, repo_info.as_deref()).await.inject()?;
        let to = self.resolve_version_using(to, repo_info.as_deref()).await.inject()?;
        let all_snaps = self
            .ancestry_using(&VersionInfo::SnapshotId(to), repo_info.clone())
            .await
            .inject()?
            .try_take_while(|snap_info| ready(Ok(snap_info.id != from)))
            .try_collect::<Vec<_>>()
            .await
            .inject()?;

        if all_snaps.last().and_then(|info| info.parent_id.as_ref()) != Some(&from) {
            return Err(SessionError::capture(SessionErrorKind::BadSnapshotChainForDiff));
        }

        let am = &self.asset_manager;

        // we don't include the changes in from.
        // Each snapshot contributes the transaction logs of the ancestors
        // expiration pruned from under it (oldest first) followed by its own
        // log.
        // For each snap need to keep track of whether they are pruned, because
        // the tx log may be missing if an older GC implementation deleted it.
        // `true` marks a pruned-ancestor log
        let to_fetch = all_snaps.iter().flat_map(|snap_info| {
            let pruned =
                snap_info.pruned_ancestor_tx_logs.iter().map(|id| (id.clone(), true));
            // v1 repos don't have transaction logs for initial snapshots
            let own = (!(self.spec_version == SpecVersionBin::V1
                && snap_info.is_initial()))
            .then(|| (snap_info.id.clone(), false));
            pruned.chain(own)
        });

        let fut: FuturesOrdered<_> = to_fetch
            .map(|(id, is_pruned)| {
                async move {
                    match am.fetch_transaction_log(&id).await {
                        Ok(log) => Ok(Some(log)),
                        Err(RepositoryError {
                            kind:
                                RepositoryErrorKind::StorageError(
                                    StorageErrorKind::ObjectNotFound,
                                ),
                            ..
                        }) if is_pruned => {
                            tracing::warn!(
                                snapshot_id = %id,
                                "A Transaction log of an expiration-pruned ancestor is \
                                 missing, likely deleted by an Icechunk older than 2.1.0 \
                                 running garbage collection. This diff will be incomplete. \
                                 Upgrade all clients that run garbage_collect to Icechunk \
                                 2.1.0 or later. Already-deleted logs cannot be recovered."
                            );
                            Ok(None)
                        }
                        Err(e) => Err(e),
                    }
                }
                .in_current_span()
            })
            .collect();

        let builder = fut
            .try_fold(DiffBuilder::default(), |mut res, maybe_log| {
                ready(match maybe_log {
                    Some(log) => match res.add_changes(log.as_ref()) {
                        Ok(_) => Ok(res),
                        Err(e) => Err(RepositoryError::capture(e.kind)),
                    },
                    None => Ok(res),
                })
            })
            .await
            .inject()?;

        if let Some(to_snap) = all_snaps.first().as_ref().map(|snap| snap.id.clone()) {
            let from_session = self
                .readonly_session_using(
                    &VersionInfo::SnapshotId(from),
                    repo_info.as_deref(),
                )
                .await
                .inject()?;
            let to_session = self
                .readonly_session_using(
                    &VersionInfo::SnapshotId(to_snap),
                    repo_info.as_deref(),
                )
                .await
                .inject()?;
            builder.to_diff(&from_session, &to_session).await
        } else {
            Err(SessionError::capture(SessionErrorKind::BadSnapshotChainForDiff))
        }
    }

    async fn diff_v3(&self, from: &VersionInfo, to: &VersionInfo) -> SessionResult<Diff> {
        self.diff_lazy(from, to).await?.into_diff().await.inject()
    }

    /// The diff from `from` to `to` (spec version 3 only, any two snapshots) without
    /// chunk coordinates: reads where the node trees differ and no chunk refs.
    /// [`LazyDiff::updated_chunks_of`] reads one array's coordinates.
    #[instrument(skip(self))]
    pub async fn diff_lazy(
        &self,
        from: &VersionInfo,
        to: &VersionInfo,
    ) -> SessionResult<LazyDiff> {
        if self.spec_version < SpecVersionBin::V3 {
            return requires_spec_version_3("diff_lazy", self.spec_version).inject();
        }
        let info = self.repo_info_v3().await.inject()?;
        let (from, to) = futures::try_join!(
            self.resolve_version_v3(&info, from),
            self.resolve_version_v3(&info, to)
        )
        .inject()?;
        let am = &self.asset_manager;
        let (old, new) =
            futures::try_join!(am.fetch_snapshot_v3(&from), am.fetch_snapshot_v3(&to))
                .inject()?;
        LazyDiff::new(Arc::clone(am), old, new).await.inject()
    }

    #[instrument(skip(self))]
    pub async fn readonly_session(
        &self,
        version: &VersionInfo,
    ) -> RepositoryResult<Session> {
        if self.spec_version >= SpecVersionBin::V3 {
            let info = self.repo_info_v3().await?;
            let snapshot_id = self.resolve_version_v3(&info, version).await?;
            let session = self.snapshot_session(&snapshot_id);
            self.preload_manifests(snapshot_id);
            return Ok(session);
        }
        self.readonly_session_using(version, None).await
    }

    async fn readonly_session_using(
        &self,
        version: &VersionInfo,
        repo_info: Option<&RepoInfo>,
    ) -> RepositoryResult<Session> {
        let snapshot_id = self.resolve_version_using(version, repo_info).await?;
        let session = self.snapshot_session(&snapshot_id);
        self.preload_manifests(snapshot_id);

        Ok(session)
    }

    /// Refuses unless the repository can be modified (see
    /// [`check_modifiable`]). Returns the repo info it checked,
    /// `None` for spec version 1.
    async fn fail_unless_modifiable(
        &self,
        error_msg: &str,
    ) -> RepositoryResult<Option<Arc<RepoInfo>>> {
        if self.spec_version() < SpecVersionBin::V2 {
            return Ok(None);
        }
        let (repo_info, _) = self.asset_manager().fetch_repo_info().await?;
        check_modifiable(&*repo_info, Modification::Any, Some(error_msg))?;
        Ok(Some(repo_info))
    }

    #[instrument(skip(self))]
    pub async fn writable_session(&self, branch: &str) -> RepositoryResult<Session> {
        self.raise_if_cant_write("Cannot create writable session").await?;
        if self.spec_version >= SpecVersionBin::V3 {
            return self.writable_session_v3(branch).await;
        }

        let checked =
            self.fail_unless_modifiable("Cannot create writable session").await?;

        let snapshot_id = match checked {
            None => self.lookup_branch(branch).await?,
            Some(ri) => {
                raise_if_feature_flag_disabled(
                    ri.as_ref(),
                    COMMIT_FLAG,
                    "create writable session",
                )
                .inject()?;
                self.lookup_branch_v2(branch, Some(&ri)).await?
            }
        };

        let session = Session::create_writable_session(
            self.config.clone(),
            self.storage_settings.clone(),
            Arc::clone(&self.storage),
            Arc::clone(&self.asset_manager),
            Arc::clone(&self.virtual_resolver),
            Some(branch.to_string()),
            snapshot_id.clone(),
            self.default_commit_metadata.clone(),
        );

        self.preload_manifests(snapshot_id);

        Ok(session)
    }

    /// A writable session on `snapshot_id` that no branch follows. Its changes are
    /// written with [`Session::write_detached`]. Spec version 3 only.
    #[instrument(skip(self))]
    pub async fn detached_session(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<Session> {
        if self.spec_version < SpecVersionBin::V3 {
            return requires_spec_version_3("detached sessions", self.spec_version);
        }
        self.raise_if_cant_write("Cannot create detached session").await?;
        let info =
            self.fail_unless_modifiable_v3("Cannot create detached session").await?;
        raise_if_feature_flag_disabled(
            &info.data,
            COMMIT_FLAG,
            "create detached session",
        )
        .inject()?;
        self.asset_manager
            .fetch_snapshot_v3(snapshot_id)
            .await
            .map_err(|e| snapshot_not_found(e, snapshot_id))?;
        Ok(Session::create_writable_session(
            self.config.clone(),
            self.storage_settings.clone(),
            Arc::clone(&self.storage),
            Arc::clone(&self.asset_manager),
            Arc::clone(&self.virtual_resolver),
            None,
            snapshot_id.clone(),
            self.default_commit_metadata.clone(),
        )
        .into_detached())
    }

    /// Folds the index deltas of the branch tip that `scope` selects into the index
    /// trees and records the result as a maintenance snapshot on the branch (N§8.5).
    /// `indexes` names the indexes to compact, all of them when `None`; a name the
    /// tip doesn't have is an error. `Ok(None)` when `scope` selects no delta of
    /// those indexes. A branch that moved during the compaction fails with
    /// `Conflict`.
    #[instrument(skip(self))]
    pub async fn compact_indexes(
        &self,
        branch: &str,
        scope: CompactionScope,
        indexes: Option<&[&str]>,
    ) -> RepositoryResult<Option<SnapshotId>> {
        if self.spec_version < SpecVersionBin::V3 {
            return requires_spec_version_3("compact_indexes", self.spec_version);
        }
        self.raise_if_cant_write("Cannot compact indexes").await?;
        let info = self.fail_unless_modifiable_v3("Cannot compact indexes").await?;
        raise_if_feature_flag_disabled(&info.data, COMMIT_FLAG, "compact indexes")
            .inject()?;
        let tip_id = Self::branch_tip_v3(&info, branch)?;
        let tip = self.asset_manager.fetch_snapshot_v3(&tip_id).await?;
        let Some(data) = ic3::compact::compact(
            &self.asset_manager,
            &self.config,
            &tip,
            scope,
            indexes,
        )
        .await
        .map_err(session_to_repository_error)?
        else {
            return Ok(None);
        };
        let snapshot = self.asset_manager.write_snapshot_v3(&data).await?;
        do_commit_v3(
            Arc::clone(&self.asset_manager),
            branch,
            &tip_id,
            &snapshot,
            None,
            CommitMethod::NewCommit,
            &[CommitFlag { id: COMMIT_FLAG, noun: None }],
            self.config.repo_update_retries(),
            None,
        )
        .await?;
        Ok(Some(snapshot.id().clone()))
    }

    /// Adds one commit to `into` with every change of `source` that `into` doesn't
    /// have (design doc 021). A target that moves during the merge, or a source
    /// given as a branch that moves, starts it over, at most `options.tries` times.
    ///
    /// Checks the `commit` and `merge` feature flags (and
    /// `set_default_commit_metadata` when default commit metadata is set), not the
    /// content flags (`create_new_nodes`, `delete_nodes`, `update_chunks`,
    /// `update_array_metadata`, `update_group_metadata`): the merge brings in the
    /// changes of commits that passed them (design doc 013, "Flag interactions").
    #[instrument(skip(self, options))]
    pub async fn merge(
        &self,
        source: &VersionInfo,
        into: &str,
        options: MergeOptions,
    ) -> RepositoryResult<MergeOutcome> {
        if self.spec_version < SpecVersionBin::V3 {
            return requires_spec_version_3("merge", self.spec_version);
        }
        self.raise_if_cant_write("Cannot merge").await?;
        let mut info = self.fail_unless_modifiable_v3("Cannot merge").await?;
        let required_flags = self.merge_commit_flags();
        raise_if_commit_flags_disabled(&info.data, "merge", &required_flags).inject()?;
        let mut source_id = self.resolve_version_v3(&info, source).await?;
        let message = options.message.unwrap_or_else(|| {
            let name = match source {
                VersionInfo::BranchTipRef(name) | VersionInfo::TagRef(name) => {
                    name.clone()
                }
                _ => source_id.to_string(),
            };
            format!("Merge {name} into {into}")
        });
        // as `Session::commit` does: the given properties override the defaults
        let mut properties = self.default_commit_metadata.clone();
        properties.extend(options.properties.unwrap_or_default());
        let resolver: &dyn MergeConflictResolver =
            options.resolver.as_deref().unwrap_or(&Strict);
        // a source given as a branch must still be its tip when the merge commits (a
        // merge in the opposite direction landing meanwhile would criss-cross)
        let source_branch = match source {
            VersionInfo::BranchTipRef(name) => Some(name.as_str()),
            _ => None,
        };
        let mut source_snap = self.asset_manager.fetch_snapshot_v3(&source_id).await?;
        let mut source_session = self.snapshot_session(&source_id);

        for attempt in 0..options.tries.get() {
            if attempt > 0 {
                info = self.repo_info_v3().await?;
                if let Some(name) = source_branch {
                    let tip = Self::branch_tip_v3(&info, name)?;
                    if tip != source_id {
                        source_snap = self.asset_manager.fetch_snapshot_v3(&tip).await?;
                        source_session = self.snapshot_session(&tip);
                        source_id = tip;
                    }
                }
            }
            let tip = Self::branch_tip_v3(&info, into)?;
            let mut table =
                SnapshotTable::new(Arc::clone(&self.asset_manager), &info.data);
            let base = match snapshots::merge_base(&mut table, &tip, &source_id).await? {
                MergeBase::AlreadyMerged => return Ok(MergeOutcome::NothingToMerge),
                MergeBase::Ambiguous(candidates) => {
                    return Err(RepositoryError::capture(
                        RepositoryErrorKind::MergeBaseAmbiguous { candidates },
                    ));
                }
                MergeBase::Unique(base) => base,
            };
            if base.is_initial()
                && snapshots::history_missing_on_both_sides(&mut table, &tip, &source_id)
                    .await?
            {
                return Err(RepositoryError::capture(
                    RepositoryErrorKind::MergeHistoryMissing {
                        target_snapshot: tip,
                        source_snapshot: source_id,
                    },
                ));
            }
            let (base_snap, target_snap) = try_join!(
                self.asset_manager.fetch_snapshot_v3(&base),
                self.asset_manager.fetch_snapshot_v3(&tip)
            )?;
            let (base_session, target_session) =
                (self.snapshot_session(&base), self.snapshot_session(&tip));
            let ctx = SolverContext {
                base: &base_session,
                target: &target_session,
                source: &source_session,
            };
            let merged = merge_snapshots(MergeRequest {
                am: &self.asset_manager,
                config: &self.config,
                base: &base_snap,
                target: &target_snap,
                source: &source_snap,
                parent: &tip,
                resolver,
                ctx: &ctx,
                message: &message,
                properties: properties.clone(),
            })
            .await?;
            let snapshot = match merged {
                MergeResult::Snapshot(snapshot) => snapshot,
                MergeResult::Unresolved(conflicts) => {
                    return Err(RepositoryError::capture(
                        RepositoryErrorKind::MergeFailed {
                            source_snapshot: source_id,
                            target_snapshot: tip,
                            conflicts,
                        },
                    ));
                }
            };
            match do_commit_v3(
                Arc::clone(&self.asset_manager),
                into,
                &tip,
                &snapshot,
                Some(source_id.clone()),
                CommitMethod::NewCommit,
                &required_flags,
                self.config.repo_update_retries(),
                source_branch,
            )
            .await
            {
                Ok(_) => return Ok(MergeOutcome::Merged(snapshot.id().clone())),
                Err(ICError { kind: RepositoryErrorKind::Conflict { .. }, .. }) => {
                    debug!(into, %tip, attempt, "The target branch moved, merging again");
                }
                Err(ICError {
                    kind: RepositoryErrorKind::MergeSourceMoved { .. },
                    ..
                }) => {
                    debug!(into, %source_id, attempt, "The source branch moved, merging again");
                }
                Err(err) => return Err(err),
            }
        }
        Err(RepositoryError::capture(RepositoryErrorKind::MergeAttemptsExhausted {
            attempts: options.tries,
        }))
    }

    /// The flags a merge commit requires.
    fn merge_commit_flags(&self) -> Vec<CommitFlag> {
        let mut flags = vec![
            CommitFlag { id: COMMIT_FLAG, noun: None },
            CommitFlag { id: MERGE_FLAG, noun: None },
        ];
        if !self.default_commit_metadata.is_empty() {
            flags.push(CommitFlag {
                id: SET_DEFAULT_COMMIT_METADATA_FLAG,
                noun: Some("default commit metadata"),
            });
        }
        flags
    }

    /// Merges detached snapshots written on `base` (see [`Session::write_detached`])
    /// into `into` as one commit, in order. A source that keeps conflicts after the
    /// resolver goes to `policy`. Every source's `parent_id` must be `base`, and
    /// `base` must be on `into`. Spec version 3 only.
    ///
    /// Sources whose changed paths don't overlap (none equals, is above or is below
    /// another's) are merged together, in one pass. A source that changes index
    /// definitions, has conflicts, or needs a chunk-by-chunk comparison (of an array
    /// whose refs both sides changed) is merged on its own. The result is that of
    /// merging the sources one at a time, in order, except that a resolver asked about
    /// a source sees a target that may already hold later sources of the batch whose
    /// changed paths don't overlap its own, and that the generation grows by one per
    /// group of sources merged together and one per source merged on its own. Of two
    /// sources with the same commit stamp, the second fails with
    /// `MergeBatchSourceFailed`.
    ///
    /// The merge references the chunk-refs leaf pages of the sources' new arrays
    /// instead of copying them: the sources' pages must exist and remain. The merge
    /// doesn't read every one of them, so a source page missing from storage is not
    /// always detected by the merge.
    ///
    /// When `into` moves during the batch, the batch is redone from the new tip:
    /// the resolver and `policy` run again for the same sources, so both should be
    /// deterministic and free of side effects.
    ///
    /// A missing `base` or source fails with `SnapshotNotFound`. A `base` that is the
    /// initial snapshot fails with `MergeHistoryMissing` when the tip of `into` and a
    /// source both come from Icechunk 2 history that expiration may have cut, as in
    /// [`Repository::merge`]. An index this client
    /// doesn't understand fails the batch with `UnsupportedIndex` when `base` or the
    /// tip of `into` has it, before any source is merged. Other per-source
    /// errors are wrapped in `MergeBatchSourceFailed`, except transient ones (storage
    /// errors other than a missing object, and the concurrency and I/O kinds), which
    /// are returned unchanged as they occur so callers can retry; such an error may
    /// precede an earlier source's failure or abort. A panic while merging a source
    /// fails the batch with `MergeBatchSourceFailed` or reaches the caller; when it
    /// happens while sources are merged together, it is logged and those sources are
    /// merged again one at a time.
    // FIXME(ic3): per-source base (the tip a task started from) for smaller late merges
    #[instrument(skip(self, sources, policy, options))]
    pub async fn merge_batch(
        &self,
        into: &str,
        base: &SnapshotId,
        sources: &[SnapshotId],
        policy: &dyn BatchConflictPolicy,
        options: MergeBatchOptions,
    ) -> RepositoryResult<BatchOutcome> {
        self.merge_batch_with(
            into,
            base,
            sources,
            policy,
            options,
            BatchStrategy::Grouped,
        )
        .await
    }

    /// [`Repository::merge_batch`] merging the sources one at a time; for tests.
    #[doc(hidden)]
    #[instrument(skip(self, sources, policy, options))]
    pub async fn merge_batch_one_at_a_time(
        &self,
        into: &str,
        base: &SnapshotId,
        sources: &[SnapshotId],
        policy: &dyn BatchConflictPolicy,
        options: MergeBatchOptions,
    ) -> RepositoryResult<BatchOutcome> {
        self.merge_batch_with(
            into,
            base,
            sources,
            policy,
            options,
            BatchStrategy::OneAtATime,
        )
        .await
    }

    async fn merge_batch_with(
        &self,
        into: &str,
        base: &SnapshotId,
        sources: &[SnapshotId],
        policy: &dyn BatchConflictPolicy,
        options: MergeBatchOptions,
        strategy: BatchStrategy,
    ) -> RepositoryResult<BatchOutcome> {
        if self.spec_version < SpecVersionBin::V3 {
            return requires_spec_version_3("merge_batch", self.spec_version);
        }
        self.raise_if_cant_write("Cannot merge").await?;
        let mut info = self.fail_unless_modifiable_v3("Cannot merge").await?;
        let required_flags = self.merge_commit_flags();
        raise_if_commit_flags_disabled(&info.data, "merge", &required_flags).inject()?;
        if sources.is_empty() {
            return Ok(BatchOutcome { tip: None, merged: vec![], skipped: vec![] });
        }
        let mut seen = HashSet::new();
        if let Some(dup) = sources.iter().find(|id| !seen.insert(*id)) {
            return Err(RepositoryError::capture(
                RepositoryErrorKind::MergeBatchDuplicateSource {
                    source_snapshot: dup.clone(),
                },
            ));
        }
        let (base_snap, source_snaps) = try_join!(
            async {
                self.asset_manager
                    .fetch_snapshot_v3(base)
                    .await
                    .map_err(|e| snapshot_not_found(e, base))
            },
            try_join_all(sources.iter().map(|id| async move {
                self.asset_manager
                    .fetch_snapshot_v3(id)
                    .await
                    .map_err(|e| batch_source_failed(snapshot_not_found(e, id), id))
            }))
        )?;
        // here, not in the per-source merges, which would name a source
        ensure_indexes_supported(&base_snap).map_err(session_to_repository_error)?;
        // a source on another base would turn the changes between the two into deletes
        if let Some(wrong) =
            source_snaps.iter().find(|s| s.data.parent_id.as_ref() != Some(base))
        {
            return Err(RepositoryError::capture(
                RepositoryErrorKind::MergeBatchWrongBase {
                    source_snapshot: wrong.id().clone(),
                    base: base.clone(),
                    parent: wrong.data.parent_id.clone(),
                },
            ));
        }
        let message = options
            .message
            .unwrap_or_else(|| format!("Merge {} snapshots into {into}", sources.len()));
        // as `Session::commit` does: the given properties override the defaults
        let mut properties = self.default_commit_metadata.clone();
        properties.extend(options.properties.unwrap_or_default());
        let resolver: &dyn MergeConflictResolver =
            options.resolver.as_deref().unwrap_or(&Strict);
        let base_session = self.snapshot_session(base);

        for attempt in 0..options.tries.get() {
            if attempt > 0 {
                info = self.repo_info_v3().await?;
            }
            let tip = Self::branch_tip_v3(&info, into)?;
            let mut table =
                SnapshotTable::new(Arc::clone(&self.asset_manager), &info.data);
            if !snapshots::is_ancestor(&mut table, base, &tip).await? {
                return Err(RepositoryError::capture(
                    RepositoryErrorKind::MergeBatchBaseNotInBranch {
                        base: base.clone(),
                        branch: into.to_string(),
                    },
                ));
            }
            if base.is_initial() {
                // the test of `history_missing_on_both_sides`, source side first: a
                // source's history is itself and the initial snapshot, the tip's may be
                // long and is walked at most once
                let mut tip_reaches = None;
                for source in sources {
                    // a source the repo info doesn't list was not converted
                    if table.get(source).await?.is_none()
                        || !snapshots::reaches_missing_history(&mut table, source).await?
                    {
                        continue;
                    }
                    let reaches = match tip_reaches {
                        Some(reaches) => reaches,
                        None => *tip_reaches.insert(
                            snapshots::reaches_missing_history(&mut table, &tip).await?,
                        ),
                    };
                    if reaches {
                        return Err(RepositoryError::capture(
                            RepositoryErrorKind::MergeHistoryMissing {
                                target_snapshot: tip,
                                source_snapshot: source.clone(),
                            },
                        ));
                    }
                }
            }
            let mut target = self.asset_manager.fetch_snapshot_v3(&tip).await?;
            ensure_indexes_supported(&target).map_err(session_to_repository_error)?;
            let mut merged = Vec::new();
            let mut skipped = Vec::new();
            let step = BatchStep {
                into,
                base: &base_snap,
                base_session: &base_session,
                tip: &tip,
                resolver,
                policy,
                message: &message,
                properties: &properties,
            };
            match strategy {
                BatchStrategy::OneAtATime => {
                    self.merge_batch_sources(
                        &step,
                        &mut target,
                        &source_snaps,
                        &mut merged,
                        &mut skipped,
                    )
                    .await?;
                }
                BatchStrategy::Grouped => {
                    self.merge_batch_grouped(
                        &step,
                        &mut target,
                        &source_snaps,
                        &mut merged,
                        &mut skipped,
                    )
                    .await?;
                }
            }
            if merged.is_empty() {
                return Ok(BatchOutcome { tip: None, merged, skipped });
            }
            match do_commit_v3(
                Arc::clone(&self.asset_manager),
                into,
                &tip,
                &target,
                None,
                CommitMethod::NewCommit,
                &required_flags,
                self.config.repo_update_retries(),
                None,
            )
            .await
            {
                Ok(_) => {
                    return Ok(BatchOutcome {
                        tip: Some(target.id().clone()),
                        merged,
                        skipped,
                    });
                }
                Err(ICError { kind: RepositoryErrorKind::Conflict { .. }, .. }) => {
                    debug!(into, %tip, attempt, "The target branch moved, merging the batch again");
                }
                Err(err) => return Err(err),
            }
        }
        Err(RepositoryError::capture(RepositoryErrorKind::MergeAttemptsExhausted {
            attempts: options.tries,
        }))
    }

    /// Merges `sources` into `target` a group at a time; `merged` ends in batch order.
    async fn merge_batch_grouped(
        &self,
        step: &BatchStep<'_>,
        target: &mut Arc<SnapshotV3>,
        sources: &[Arc<SnapshotV3>],
        merged: &mut Vec<SnapshotId>,
        skipped: &mut Vec<(SnapshotId, Vec<UnresolvedConflict>)>,
    ) -> RepositoryResult<()> {
        let mut members = stream::iter(sources.iter().cloned().enumerate())
            .map(|(index, source)| {
                let id = source.id().clone();
                let task = group::member(
                    Arc::clone(&self.asset_manager),
                    Arc::clone(step.base),
                    index,
                    source,
                );
                group::spawned(task).map_err(move |e| batch_source_failed(e, &id))
            })
            .buffered(BATCH_TASKS);
        let mut group = Group::default();
        loop {
            let member = match members.try_next().await {
                Ok(Some(member)) => member,
                Ok(None) => break,
                Err(err) => {
                    // the sources before the failing one fail or abort first
                    let members = group.take();
                    self.merge_batch_group(step, target, members, merged, skipped)
                        .await?;
                    return Err(err);
                }
            };
            if group::closes(&group, &member) {
                let members = group.take();
                self.merge_batch_group(step, target, members, merged, skipped).await?;
            }
            group.push(member);
        }
        let members = group.take();
        self.merge_batch_group(step, target, members, merged, skipped).await?;
        let position: HashMap<&SnapshotId, usize> =
            sources.iter().enumerate().map(|(i, s)| (s.id(), i)).collect();
        merged.sort_by_key(|id| position.get(id).copied());
        Ok(())
    }

    /// Merges a group's plain members into `target` in one pass when there are two or
    /// more, then the others one at a time, in batch order. An error that names a
    /// source, from the classification or the pass, may come from another member than
    /// the one it surfaced in: the whole group is then merged one at a time, for the
    /// one-at-a-time result.
    async fn merge_batch_group(
        &self,
        step: &BatchStep<'_>,
        target: &mut Arc<SnapshotV3>,
        members: Vec<Member>,
        merged: &mut Vec<SnapshotId>,
        skipped: &mut Vec<(SnapshotId, Vec<UnresolvedConflict>)>,
    ) -> RepositoryResult<()> {
        // in batch order
        let sources: Vec<Arc<SnapshotV3>> =
            members.iter().map(|m| Arc::clone(&m.source)).collect();
        if members.len() < 2 {
            return self
                .merge_batch_sources(step, target, &sources, merged, skipped)
                .await;
        }
        let names_a_source = |err: &RepositoryError| {
            sources.iter().any(|s| names_the_source(&err.kind, s.id()))
        };
        let start = Arc::clone(target);
        let min_stored = group::reuse_threshold(&self.config);
        let classified: RepositoryResult<Vec<(Member, Option<Plans>)>> =
            stream::iter(members)
                .map(|m| {
                    group::spawned(group::plain_plans(
                        Arc::clone(&self.asset_manager),
                        Arc::clone(step.base),
                        Arc::clone(&start),
                        m,
                        min_stored,
                    ))
                })
                .buffered(BATCH_TASKS)
                .try_collect()
                .await;
        let classified = match classified {
            Ok(classified) => classified,
            Err(err) if names_a_source(&err) => {
                warn!(
                    into = step.into,
                    sources = sources.len(),
                    %err,
                    "Classifying a group of the batch failed, merging the group's sources \
                     one at a time"
                );
                return self
                    .merge_batch_sources(step, target, &sources, merged, skipped)
                    .await;
            }
            Err(err) => return Err(err),
        };
        if classified.iter().filter(|(_, plans)| plans.is_some()).count() < 2 {
            return self
                .merge_batch_sources(step, target, &sources, merged, skipped)
                .await;
        }
        let (mut plain, mut rest) = (Vec::new(), Vec::new());
        for (m, plans) in classified {
            match plans {
                Some(plans) => plain.push((m, plans)),
                None => rest.push(m),
            }
        }
        let req = ApplyRequest {
            am: &self.asset_manager,
            config: &self.config,
            base: step.base,
            target: &start,
            parent: step.tip,
            message: step.message,
            properties: step.properties.clone(),
        };
        let applied = match group::apply(req, plain).await {
            Ok(applied) => applied,
            Err(err) if names_a_source(&err) => {
                warn!(
                    into = step.into,
                    sources = sources.len(),
                    %err,
                    "Merging a group of the batch in one pass failed, merging the group's \
                     sources one at a time"
                );
                return self
                    .merge_batch_sources(step, target, &sources, merged, skipped)
                    .await;
            }
            Err(err) => return Err(err),
        };
        if let Some(snapshot) = applied.snapshot {
            *target = snapshot;
        }
        merged.extend(applied.applied);
        rest.extend(applied.left);
        rest.sort_by_key(|m| m.index);
        let rest: Vec<Arc<SnapshotV3>> = rest.into_iter().map(|m| m.source).collect();
        self.merge_batch_sources(step, target, &rest, merged, skipped).await
    }

    /// Merges `sources` into `target` one at a time, in order.
    async fn merge_batch_sources(
        &self,
        step: &BatchStep<'_>,
        target: &mut Arc<SnapshotV3>,
        sources: &[Arc<SnapshotV3>],
        merged: &mut Vec<SnapshotId>,
        skipped: &mut Vec<(SnapshotId, Vec<UnresolvedConflict>)>,
    ) -> RepositoryResult<()> {
        for source in sources {
            self.merge_batch_source(step, target, source, merged, skipped).await?;
        }
        Ok(())
    }

    /// Merges one source into `target`.
    async fn merge_batch_source(
        &self,
        step: &BatchStep<'_>,
        target: &mut Arc<SnapshotV3>,
        source_snap: &Arc<SnapshotV3>,
        merged: &mut Vec<SnapshotId>,
        skipped: &mut Vec<(SnapshotId, Vec<UnresolvedConflict>)>,
    ) -> RepositoryResult<()> {
        let source = source_snap.id();
        let source_session = self.snapshot_session(source);
        let target_session = self.snapshot_session(target.id());
        let ctx = SolverContext {
            base: step.base_session,
            target: &target_session,
            source: &source_session,
        };
        let result = merge_snapshots(MergeRequest {
            am: &self.asset_manager,
            config: &self.config,
            base: step.base,
            target,
            source: source_snap,
            parent: step.tip,
            resolver: step.resolver,
            ctx: &ctx,
            message: step.message,
            properties: step.properties.clone(),
        })
        .await
        .map_err(|e| batch_source_failed(e, source))?;
        match result {
            MergeResult::Snapshot(snapshot) => {
                *target = snapshot;
                merged.push(source.clone());
            }
            MergeResult::Unresolved(conflicts) => {
                match step.policy.on_unresolved(source, &conflicts) {
                    BatchAction::Skip => {
                        skipped.push((source.clone(), conflicts));
                    }
                    BatchAction::Abort => {
                        return Err(RepositoryError::capture(
                            RepositoryErrorKind::MergeBatchAborted {
                                source_snapshot: source.clone(),
                                target_snapshot: step.tip.clone(),
                                conflicts,
                            },
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// A read-only session on `snapshot_id`, without checking that it exists.
    fn snapshot_session(&self, snapshot_id: &SnapshotId) -> Session {
        Session::create_readonly_session(
            self.config.clone(),
            self.storage_settings.clone(),
            Arc::clone(&self.storage),
            Arc::clone(&self.asset_manager),
            Arc::clone(&self.virtual_resolver),
            snapshot_id.clone(),
        )
    }

    #[instrument(skip(self))]
    pub async fn rearrange_session(&self, branch: &str) -> RepositoryResult<Session> {
        self.raise_if_cant_write("Cannot create rearrange session").await?;
        if self.spec_version >= SpecVersionBin::V3 {
            return self.rearrange_session_v3(branch).await;
        }

        // Icechunk 1 can't represent moves
        self.asset_manager().fail_unless_spec_at_least(SpecVersionBin::V2)?;

        self.fail_unless_modifiable("Cannot create rearrange session").await?;

        let (ri, _) = self.asset_manager().fetch_repo_info().await?;

        raise_if_feature_flag_disabled(
            ri.as_ref(),
            COMMIT_FLAG,
            "create rearrange session",
        )
        .inject()?;
        raise_if_feature_flag_disabled(
            ri.as_ref(),
            MOVE_NODE_FLAG,
            "create rearrange session",
        )
        .inject()?;

        let snapshot_id = self.lookup_branch_v2(branch, Some(&ri)).await?;

        let session = Session::create_rearrange_session(
            self.config.clone(),
            self.storage_settings.clone(),
            Arc::clone(&self.storage),
            Arc::clone(&self.asset_manager),
            Arc::clone(&self.virtual_resolver),
            branch.to_string(),
            snapshot_id.clone(),
            self.default_commit_metadata.clone(),
        );

        self.preload_manifests(snapshot_id);

        Ok(session)
    }

    #[instrument(skip(self))]
    fn preload_manifests(&self, snapshot_id: SnapshotId) {
        if self.spec_version >= SpecVersionBin::V3 {
            // FIXME(ic3): preload pages instead
            debug!("No manifest preload in ic3");
            return;
        }
        debug!("Preloading manifests");
        let asset_manager = Arc::clone(self.asset_manager());
        let preload_config = self.config().manifest().preload().clone();
        let max_arrays_to_scan = preload_config.max_arrays_to_scan() as usize;
        if preload_config.max_total_refs() == 0
            || matches!(preload_config.preload_if(), ManifestPreloadCondition::False)
        {
            return;
        }
        let preload_if = preload_config.preload_if().compile();
        crate::rt::spawn(async move {
            let mut loaded_manifests: HashSet<ManifestId> = HashSet::new();
            let mut loaded_refs: u32 = 0;
            let futures = FuturesUnordered::new();
            // TODO: unnest this code
            if let Ok(snap) = asset_manager.fetch_snapshot(&snapshot_id).await {
                let snap_c = Arc::clone(&snap);
                for node in snap
                    .iter_arc(&Path::root())
                    .filter_ok(|node| node.node_type() == NodeType::Array)
                    .take(max_arrays_to_scan)
                {
                    match node {
                        Err(err) => {
                            error!(error=%err, "Error retrieving snapshot nodes");
                        }
                        Ok(node) => match node.node_data {
                            NodeData::Group => {}
                            NodeData::Array { manifests, .. } => {
                                for manifest in manifests {
                                    if !loaded_manifests.contains(&manifest.object_id) {
                                        let manifest_id = manifest.object_id;
                                        if let Some(manifest_info) = snap_c
                                            .manifest_info(&manifest_id)
                                            .ok()
                                            .flatten()
                                            && loaded_refs + manifest_info.num_chunk_refs
                                                <= preload_config.max_total_refs()
                                            && preload_if
                                                .matches(&node.path, &manifest_info)
                                        {
                                            let size_bytes = manifest_info.size_bytes;
                                            let asset_manager =
                                                Arc::clone(&asset_manager);
                                            let manifest_id_c = manifest_id.clone();
                                            let path = node.path.clone();
                                            futures.push(async move {
                                                trace!(
                                                    "Preloading manifest {} for array {}",
                                                    &manifest_id_c, path
                                                );
                                                if let Err(err) = asset_manager
                                                    .fetch_manifest(
                                                        array_label(&path),
                                                        &manifest_id_c,
                                                        size_bytes,
                                                    )
                                                    .await
                                                {
                                                    error!(
                                                        "Failure pre-loading manifest {}: {}",
                                                        &manifest_id_c, err
                                                    );
                                                }
                                            });
                                            loaded_manifests.insert(manifest_id);
                                            loaded_refs += manifest_info.num_chunk_refs;
                                        }
                                    }
                                }
                            }
                        },
                    }
                }
                futures.collect::<()>().await;
            };
            ().in_current_span()
        });
    }

    async fn raise_if_cant_write(&self, msg: impl Into<String>) -> RepositoryResult<()> {
        raise_if_cant_write(self.storage().as_ref(), msg).await
    }
}

async fn raise_if_cant_write(
    storage: &dyn Storage,
    msg: impl Into<String>,
) -> RepositoryResult<()> {
    if storage.can_write().await.inject()? {
        Ok(())
    } else {
        Err(RepositoryError::capture(RepositoryErrorKind::ReadonlyStorage(msg.into())))
    }
}

struct AncestryIteratorV2 {
    // SAFETY: field order matters. Struct fields are dropped in declaration
    // order (top to bottom), and `it` borrows from the `RepoInfo` owned by
    // `_repo_info`, so `it` must be declared (and therefore dropped) first.
    it: Box<dyn Iterator<Item = RepositoryResult<SnapshotInfo>> + Send>,
    // keeps the RepoInfo alive while `it` borrows from it
    _repo_info: Arc<RepoInfo>,
}

impl Iterator for AncestryIteratorV2 {
    type Item = RepositoryResult<SnapshotInfo>;

    fn next(&mut self) -> Option<Self::Item> {
        self.it.next()
    }
}

impl AncestryIteratorV2 {
    #[expect(unsafe_code)]
    fn new(repo_info: Arc<RepoInfo>, snapshot_id: &SnapshotId) -> RepositoryResult<Self> {
        // SAFETY: we create a reference from the Arc's raw pointer to build an iterator
        // that borrows from repo_info. The Arc is moved into _repo_info, keeping the
        // data alive for the lifetime of the iterator. `it` is declared before
        // `_repo_info` in the struct, so it is dropped first (fields drop in
        // declaration order); do not reorder the fields.
        let it = unsafe {
            let repo_info_ref = &*Arc::as_ptr(&repo_info);
            Box::new(repo_info_ref.ancestry(snapshot_id).inject()?.map(|e| e.inject()))
        };
        Ok(Self { it, _repo_info: repo_info })
    }
}

impl ManifestPreloadCondition {
    pub fn matches(&self, path: &Path, info: &ManifestFileInfo) -> bool {
        self.compile().matches(path, info)
    }

    pub fn compile(&self) -> PreloadMatcher {
        match self {
            ManifestPreloadCondition::Or(vec) => {
                PreloadMatcher::Or(vec.iter().map(Self::compile).collect())
            }
            ManifestPreloadCondition::And(vec) => {
                PreloadMatcher::And(vec.iter().map(Self::compile).collect())
            }
            ManifestPreloadCondition::PathMatches { regex } => {
                PreloadMatcher::PathMatches(Regex::new(regex).ok())
            }
            ManifestPreloadCondition::NameMatches { regex } => {
                PreloadMatcher::NameMatches(Regex::new(regex).ok())
            }
            ManifestPreloadCondition::NumRefs { from, to } => {
                PreloadMatcher::NumRefs(*from, *to)
            }
            ManifestPreloadCondition::True => PreloadMatcher::Constant(true),
            ManifestPreloadCondition::False => PreloadMatcher::Constant(false),
        }
    }
}

/// Preload checks every manifest of up to `max_arrays_to_scan` arrays. A regex compile
/// for each check blocks the runtime for about a second on a repo with split manifests.
#[derive(Debug)]
pub enum PreloadMatcher {
    Or(Vec<PreloadMatcher>),
    And(Vec<PreloadMatcher>),
    PathMatches(Option<Regex>),
    NameMatches(Option<Regex>),
    NumRefs(Bound<u32>, Bound<u32>),
    Constant(bool),
}

impl PreloadMatcher {
    pub fn matches(&self, path: &Path, info: &ManifestFileInfo) -> bool {
        match self {
            PreloadMatcher::Or(vec) => vec.iter().any(|m| m.matches(path, info)),
            PreloadMatcher::And(vec) => vec.iter().all(|m| m.matches(path, info)),
            PreloadMatcher::PathMatches(regex) => regex
                .as_ref()
                .is_some_and(|regex| regex.is_match(path.to_string().as_bytes())),
            PreloadMatcher::NameMatches(regex) => regex
                .as_ref()
                .zip(path.name())
                .is_some_and(|(regex, name)| regex.is_match(name.as_bytes())),
            PreloadMatcher::NumRefs(from, to) => {
                (*from, *to).contains(&info.num_chunk_refs)
            }
            PreloadMatcher::Constant(value) => *value,
        }
    }
}

fn validate_credentials(
    config: &RepositoryConfig,
    creds: &HashMap<String, Option<Credentials>>,
) -> RepositoryResult<()> {
    for (url_prefix, cred) in creds {
        if let Some(cont) = config.get_virtual_chunk_container(url_prefix) {
            // Phase 1 deprecation (icechunk#2194): a `None` credential is overloaded and
            // silently permissive. Warn and point at the explicit sentinel; `None` will be
            // rejected in a future release.
            if cred.is_none() {
                warn_deprecated_none_credential(url_prefix);
            }
            if let Err(error) = cont.validate_credentials(cred.as_ref()) {
                return Err(RepositoryError::capture(RepositoryErrorKind::StorageError(
                    StorageErrorKind::Other(error),
                )));
            }
        }
    }
    Ok(())
}

/// Emit a phase-1 deprecation warning for a `None` virtual-chunk credential, naming the
/// explicit replacement for the container's backend (inferred from the url prefix scheme).
fn warn_deprecated_none_credential(url_prefix: &str) {
    let scheme = url_prefix.split_once("://").map(|(s, _)| s).unwrap_or(url_prefix);
    let suggestion = match scheme {
        "s3" | "tigris" => {
            "Passing `None` here silently authorizes Icechunk to read credentials from \
             the environment (or use anonymous access), which can expose private \
             credentials. Pass an explicit `Credentials::S3(S3Credentials::FromEnv)` \
             or `S3Credentials::Anonymous` instead."
        }
        "gcs" | "gs" => {
            "Pass an explicit `Credentials::Gcs(GcsCredentials::Anonymous)` instead."
        }
        "file" => {
            "Pass the explicit `Credentials::LocalFileSystemAccess` sentinel instead."
        }
        "http" | "https" => {
            "Pass the explicit `Credentials::HttpAccess` sentinel instead."
        }
        // Azure already rejects `None`; any other scheme has no permissive `None` path.
        _ => return,
    };
    warn!(
        url_prefix,
        "DEPRECATED: passing `None` to authorize virtual chunk access for container \
         `{url_prefix}` is deprecated and will be rejected in a future release. {suggestion}"
    );
}

async fn raise_if_invalid_snapshot_id_v1(
    asset_manager: &AssetManager,
    snapshot_id: &SnapshotId,
) -> RepositoryResult<()> {
    asset_manager.fetch_snapshot(snapshot_id).await.inject()?;
    Ok(())
}

fn raise_if_invalid_snapshot_id_v2(
    repo_info: &RepoInfo,
    snapshot_id: &SnapshotId,
) -> RepositoryResult<()> {
    repo_info.find_snapshot(snapshot_id).inject()?;
    Ok(())
}

fn ref_found(res: RepositoryResult<SnapshotId>) -> RepositoryResult<bool> {
    match res {
        Ok(_) => Ok(true),
        Err(ICError {
            kind: RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(_)),
            ..
        }) => Ok(false),
        Err(err) => Err(err),
    }
}

fn version_named_from(
    name: &str,
    is_branch: bool,
    is_tag: bool,
) -> RepositoryResult<VersionInfo> {
    if is_branch {
        Ok(VersionInfo::BranchTipRef(name.to_string()))
    } else if is_tag {
        Ok(VersionInfo::TagRef(name.to_string()))
    } else {
        SnapshotId::try_from(name).map(VersionInfo::SnapshotId).map_err(|_| {
            RepositoryError::capture(RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(
                name.to_string(),
            )))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap, error::Error, iter::zip, num::NonZeroU16, path::PathBuf,
        sync::Arc,
    };

    use bytes::Bytes;
    use icechunk_macros::tokio_test;
    use itertools::enumerate;
    use rstest::rstest;
    use rstest_reuse::{self, *};
    use storage::logging::LoggingStorage;
    use tempfile::TempDir;

    use crate::{
        Repository, Storage,
        config::{
            CachingConfig, ManifestConfig, ManifestPreloadConfig, ManifestSplitCondition,
            ManifestSplitDim, ManifestSplitDimCondition, ManifestSplittingConfig,
            ManifestVirtualChunkLocationCompressionConfig, RepositoryConfig,
        },
        conflicts::basic_solver::BasicConflictSolver,
        format::{
            ByteRange, ChunkIndices, MANIFESTS_FILE_PATH, Move,
            manifest::{
                ChunkPayload, ManifestSplits, VirtualChunkLocation, VirtualChunkRef,
            },
            snapshot::{ArrayShape, DimensionName},
        },
        ic3::test_utils::{put_recent, recent_bytes},
        migrations::migrate_1_to_2,
        ops::manifests::rewrite_manifests,
        session::{CommitMethod, SessionError, get_chunk},
        storage::{
            intercepting::{Intercept, InterceptingStorage},
            new_in_memory_storage,
        },
        test_utils::{
            group_zarr_json, ic2_spec_version_cases, spec_version_cases, v2_and_v3,
        },
    };

    use super::*;

    fn ravel_multi_index(index: &[u32], shape: &[u32]) -> u32 {
        index
            .iter()
            .zip(shape.iter())
            .rev()
            .fold((0, 1), |(acc, stride), (index, size)| {
                (acc + *index * stride, stride * *size)
            })
            .0
    }

    #[test]
    fn merge_history_missing_says_what_to_do_and_blames_no_source() {
        let (target, source) = (SnapshotId::random(), SnapshotId::random());
        let kind = RepositoryErrorKind::MergeHistoryMissing {
            target_snapshot: target.clone(),
            source_snapshot: source.clone(),
        };
        let text = kind.to_string();
        assert!(text.contains(&target.to_string()), "{text}");
        assert!(text.contains(&source.to_string()), "{text}");
        assert!(text.contains("unchanged"), "{text}");
        assert!(text.contains("write"), "{text}");
        assert!(!names_the_source(&kind, &source));
    }

    async fn assert_manifest_count(
        asset_manager: &Arc<AssetManager>,
        total_manifests: usize,
    ) {
        let actual = asset_manager.list_manifests().await.unwrap().count().await;
        assert_eq!(
            total_manifests, actual,
            "Mismatch in manifest count: expected {total_manifests}, but got {actual}",
        );
    }

    #[tokio_test]
    #[apply(spec_version_cases)]
    async fn test_repository_persistent_config(
        spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;

        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;

        // default config is not stored in repo info
        let expected_default = RepositoryConfig {
            storage: Some(storage.default_settings().await?),
            ..Default::default()
        };
        assert_eq!(repo.config(), &expected_default);
        assert!(Repository::fetch_config(Arc::clone(&storage)).await?.is_none());

        // reopening with default config still works
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(repo.config(), &expected_default);

        // reload the repo changing config via client override
        let repo = Repository::open(Arc::clone(&storage))
            .config(RepositoryConfig {
                inline_chunk_threshold_bytes: Some(42),
                ..Default::default()
            })
            .execute()
            .await?;

        assert_eq!(repo.config().inline_chunk_threshold_bytes(), 42);

        // save the config — persists into repo info
        let version = repo.save_config().await?;
        assert_ne!(version, storage::VersionInfo::for_creation());

        // fetch_config reads from repo info
        assert_eq!(
            Repository::fetch_config(Arc::clone(&storage))
                .await?
                .unwrap()
                .0
                .inline_chunk_threshold_bytes(),
            42
        );

        // verify loading again gets the value from persistent config in repo info
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(repo.config().inline_chunk_threshold_bytes(), 42);

        // creating a repo we can override certain config atts:
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let config = RepositoryConfig {
            inline_chunk_threshold_bytes: Some(20),
            caching: Some(CachingConfig {
                num_chunk_refs: Some(21),
                ..CachingConfig::default()
            }),
            ..RepositoryConfig::default()
        };
        let repo = Repository::create(Arc::clone(&storage))
            .config(config)
            .spec_version(spec_version)
            .execute()
            .await?;
        assert_eq!(repo.config().inline_chunk_threshold_bytes(), 20);
        assert_eq!(repo.config().caching().num_chunk_refs(), 21);

        // reopen merges configs too
        let config = RepositoryConfig {
            caching: Some(CachingConfig {
                num_chunk_refs: Some(100),
                ..CachingConfig::default()
            }),
            ..RepositoryConfig::default()
        };
        let repo = repo.reopen(Some(config.clone()), None).await?;
        assert_eq!(repo.config().inline_chunk_threshold_bytes(), 20);
        assert_eq!(repo.config().caching().num_chunk_refs(), 100);

        // and we can save the merge — persists into repo info
        let version = repo.save_config().await?;
        assert_ne!(version, storage::VersionInfo::for_creation());
        assert_eq!(&Repository::fetch_config(storage).await?.unwrap().0, repo.config());

        Ok(())
    }

    #[tokio_test]
    #[apply(spec_version_cases)]
    async fn test_manage_refs(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;

        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;

        let initial_branches = repo.list_branches().await?;
        assert_eq!(initial_branches, BTreeSet::from(["main".into()]));

        let initial_tags = repo.list_tags().await?;
        assert_eq!(initial_tags, BTreeSet::new());

        // cannot create invalid tag
        assert!(repo.create_tag("foo", &SnapshotId::random()).await.is_err());
        assert_eq!(repo.list_tags().await?, BTreeSet::new());

        // cannot create invalid branch
        assert!(repo.create_branch("bar", &SnapshotId::random()).await.is_err());
        assert_eq!(repo.list_branches().await?, BTreeSet::from(["main".into()]));

        // Create some branches
        let initial_snapshot = repo.lookup_branch("main").await?;
        repo.create_branch("branch1", &initial_snapshot).await?;
        repo.create_branch("branch2", &initial_snapshot).await?;

        let branches = repo.list_branches().await?;
        assert_eq!(
            branches,
            BTreeSet::from([
                "main".to_string(),
                "branch1".to_string(),
                "branch2".to_string()
            ])
        );

        // Main branch cannot be deleted
        assert!(matches!(
            repo.delete_branch("main").await,
            Err(RepositoryError { kind: RepositoryErrorKind::CannotDeleteMain, .. })
        ));

        // Delete a branch
        repo.delete_branch("branch1").await?;

        let branches = repo.list_branches().await?;
        assert_eq!(branches, BTreeSet::from(["main".to_string(), "branch2".to_string()]));

        // Create some tags
        repo.create_tag("tag1", &initial_snapshot).await?;

        let tags = repo.list_tags().await?;
        assert_eq!(tags, BTreeSet::from(["tag1".to_string()]));

        // get the snapshot id of the tag
        let tag_snapshot = repo.lookup_tag("tag1").await?;
        assert_eq!(tag_snapshot, initial_snapshot);

        Ok(())
    }

    /// `reset_branch` used to report `from_snapshot_id` as both the expected and
    /// the actual parent, so a real conflict printed as `(Some(X)) != (Some(X))`.
    #[tokio::test]
    async fn test_reset_branch_conflict_reports_actual_parent()
    -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;

        let tip = repo.lookup_branch("main").await?;
        let stale = SnapshotId::random();
        let err = repo.reset_branch("main", &tip, Some(&stale)).await.unwrap_err();

        assert!(
            matches!(
                &err.kind,
                RepositoryErrorKind::Conflict {
                    expected_parent: Some(expected),
                    actual_parent: Some(actual),
                } if expected == &stale && actual == &tip
            ),
            "expected a conflict naming the real branch tip, got: {err}"
        );
        Ok(())
    }

    #[test]
    fn test_manifest_preload_default_condition() {
        let condition =
            RepositoryConfig::default().manifest().preload().preload_if().clone();
        // no name match
        assert!(!condition.matches(
            &"/array".try_into().unwrap(),
            &ManifestFileInfo {
                id: ManifestId::random(),
                size_bytes: 1,
                num_chunk_refs: 1
            }
        ));
        // partial match only
        assert!(!condition.matches(
            &"/nottime".try_into().unwrap(),
            &ManifestFileInfo {
                id: ManifestId::random(),
                size_bytes: 1,
                num_chunk_refs: 1
            }
        ));
        // too large to match
        assert!(!condition.matches(
            &"/time".try_into().unwrap(),
            &ManifestFileInfo {
                id: ManifestId::random(),
                size_bytes: 1,
                num_chunk_refs: 1_000_000
            }
        ));
    }

    async fn reopen_repo_with_new_splitting_config(
        repo: &Repository,
        split_sizes: Option<Vec<(ManifestSplitCondition, Vec<ManifestSplitDim>)>>,
    ) -> Repository {
        let split_config = ManifestSplittingConfig { split_sizes };
        let man_config = ManifestConfig {
            preload: Some(ManifestPreloadConfig {
                max_total_refs: None,
                preload_if: None,
                max_arrays_to_scan: None,
            }),
            splitting: Some(split_config.clone()),
            virtual_chunk_location_compression: None,
            max_concurrent_manifest_fetches_during_commit: None,
        };
        let config = RepositoryConfig {
            manifest: Some(man_config),
            ..RepositoryConfig::default()
        };
        repo.reopen(Some(config), None).await.unwrap()
    }

    async fn create_repo_with_split_manifest_config(
        path: &Path,
        shape: &ArrayShape,
        dimension_names: &Option<Vec<DimensionName>>,
        split_config: &ManifestSplittingConfig,
        storage: Option<Arc<dyn Storage + Send + Sync>>,
        spec_version: SpecVersionBin,
    ) -> Result<Repository, Box<dyn Error>> {
        let backend: Arc<dyn Storage + Send + Sync> =
            storage.unwrap_or(new_in_memory_storage().await?);
        let storage = Arc::clone(&backend);

        let man_config = ManifestConfig {
            preload: Some(ManifestPreloadConfig {
                max_total_refs: None,
                preload_if: None,
                max_arrays_to_scan: None,
            }),
            splitting: Some(split_config.clone()),
            virtual_chunk_location_compression: None,
            max_concurrent_manifest_fetches_during_commit: None,
        };
        let config = RepositoryConfig {
            manifest: Some(man_config),
            ..RepositoryConfig::default()
        };
        let repository = Repository::create(storage)
            .config(config)
            .spec_version(spec_version)
            .execute()
            .await?;

        let mut session = repository.writable_session("main").await?;

        let def = Bytes::from_static(br#"{"this":"array"}"#);
        session.add_group(Path::root(), def.clone()).await?;
        session
            .add_array(path.clone(), shape.clone(), dimension_names.clone(), def.clone())
            .await?;
        session.commit("initialized").max_concurrent_nodes(8).execute().await?;

        Ok(repository)
    }

    #[tokio_test]
    #[apply(ic2_spec_version_cases)]
    async fn test_resize_rewrites_manifests(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .config(RepositoryConfig {
                inline_chunk_threshold_bytes: Some(0),
                ..Default::default()
            })
            .spec_version(spec_version)
            .execute()
            .await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group_zarr_json()).await?;

        let array_path: Path = "/array".to_string().try_into().unwrap();
        let shape = ArrayShape::new(vec![(4, 4)]).unwrap();
        let dimension_names = Some(vec!["t".into()]);
        let array_def = Bytes::from_static(br#"{"this":"other array"}"#);

        session
            .add_array(
                array_path.clone(),
                shape.clone(),
                dimension_names.clone(),
                array_def.clone(),
            )
            .await?;

        let bytes = Bytes::copy_from_slice(&42i8.to_be_bytes());
        for idx in 0..4 {
            let payload = session
                .get_chunk_writer(&array_path, &ChunkIndices(vec![idx]))?(
                bytes.clone()
            )
            .await?;
            session
                .set_chunk_ref(array_path.clone(), ChunkIndices(vec![idx]), Some(payload))
                .await?;
        }
        session.commit("first commit").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repo.asset_manager(), 1).await;

        // Important we are not issuing any chunk deletes here (which is what Zarr does)
        // Note we are still rewriting the manifest even without chunk changes
        // GH604
        let mut session = repo.writable_session("main").await?;
        let shape2 = ArrayShape::new(vec![(2, 2)]).unwrap();
        session
            .update_array(
                &array_path,
                shape2.clone(),
                dimension_names.clone(),
                array_def.clone(),
            )
            .await?;
        session.commit("second commit").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repo.asset_manager(), 2).await;

        // Now we expand the size, but don't write chunks.
        // No new manifests need to be written
        let mut session = repo.writable_session("main").await?;
        let shape3 = ArrayShape::new(vec![(6, 6)]).unwrap();
        session
            .update_array(
                &array_path,
                shape3.clone(),
                dimension_names.clone(),
                array_def.clone(),
            )
            .await?;
        session.commit("second commit").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repo.asset_manager(), 2).await;

        Ok(())
    }

    #[tokio_test]
    #[apply(spec_version_cases)]
    async fn test_splits_change_in_session(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let shape = ArrayShape::new(vec![(13, 13), (2, 2), (1, 1)]).unwrap();
        let dimension_names = Some(vec!["t".into(), "y".into(), "x".into()]);
        let new_dimension_names = Some(vec!["time".into(), "y".into(), "x".into()]);
        let array_path: Path = "/temperature".try_into().unwrap();
        let array_def = Bytes::from_static(br#"{"this":"other array"}"#);

        // two possible split sizes t: 3, time: 4;
        // then we rename `t` to `time` 😈
        let split_sizes = vec![
            (
                ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::DimensionName(
                        "^t$".to_string(),
                    ),
                    num_chunks: 3,
                }],
            ),
            (
                ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::DimensionName(
                        "time".to_string(),
                    ),
                    num_chunks: 4,
                }],
            ),
        ];
        let split_config = ManifestSplittingConfig { split_sizes: Some(split_sizes) };

        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let logging = Arc::new(LoggingStorage::new(Arc::clone(&backend)));
        let storage = Arc::clone(&logging);
        let storage: Arc<dyn Storage + Send + Sync> = storage;
        let repository = create_repo_with_split_manifest_config(
            &array_path,
            &shape,
            &dimension_names,
            &split_config,
            Some(Arc::clone(&storage)),
            spec_version,
        )
        .await?;

        let verify_data = async |session: &Session, offset: u32| {
            for idx in 0..12 {
                let actual = get_chunk(
                    session
                        .get_chunk_reader(
                            &array_path,
                            &ChunkIndices(vec![idx, 0, 0]),
                            &ByteRange::ALL,
                        )
                        .await
                        .unwrap(),
                )
                .await
                .unwrap()
                .unwrap();
                let expected =
                    Bytes::copy_from_slice(format!("{0}", idx + offset).as_bytes());
                assert_eq!(actual, expected);
            }
        };

        let mut session = repository.writable_session("main").await?;
        for i in 0..12 {
            session
                .set_chunk_ref(
                    array_path.clone(),
                    ChunkIndices(vec![i, 0, 0]),
                    Some(ChunkPayload::Inline(format!("{i}").into())),
                )
                .await?;
        }
        verify_data(&session, 0).await;

        // this should update the splits
        session
            .update_array(
                &array_path,
                shape.clone(),
                new_dimension_names.clone(),
                array_def.clone(),
            )
            .await?;
        verify_data(&session, 0).await;

        // update data
        for i in 0..12 {
            session
                .set_chunk_ref(
                    array_path.clone(),
                    ChunkIndices(vec![i, 0, 0]),
                    Some(ChunkPayload::Inline(format!("{0}", i + 10).into())),
                )
                .await?;
        }
        verify_data(&session, 10).await;

        Ok(())
    }

    #[tokio_test]
    #[apply(ic2_spec_version_cases)]
    async fn tests_manifest_rewriting_simple(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let split_size = 3u32;
        let dim_size = 10u32;

        let shape = ArrayShape::new(vec![(dim_size as u64, dim_size)]).unwrap();
        let dimension_names = Some(vec!["t".into()]);
        let temp_path: Path = "/temperature".try_into().unwrap();
        let split_config = ManifestSplittingConfig::with_size(split_size);

        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repository = create_repo_with_split_manifest_config(
            &temp_path,
            &shape,
            &dimension_names,
            &split_config,
            Some(Arc::clone(&storage)),
            spec_version,
        )
        .await?;

        let mut total_manifests = 0;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        let mut session = repository.writable_session("main").await?;
        for i in 0..dim_size {
            session
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(vec![i]),
                    Some(ChunkPayload::Inline(format!("{i}").into())),
                )
                .await?;
        }
        session.commit("first split").max_concurrent_nodes(8).execute().await?;
        total_manifests += 4;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        let commit_method = match spec_version {
            SpecVersionBin::V1 => CommitMethod::NewCommit,
            SpecVersionBin::V2 | SpecVersionBin::V3 => CommitMethod::Amend,
        };

        // make sure data is correct
        let validate_data = async || {
            let new_repo = reopen_repo_with_new_splitting_config(&repository, None).await;
            let session = new_repo
                .readonly_session(&VersionInfo::BranchTipRef("main".to_string()))
                .await
                .unwrap();
            for i in 0..dim_size {
                let val = get_chunk(
                    session
                        .get_chunk_reader(
                            &temp_path,
                            &ChunkIndices(vec![i]),
                            &ByteRange::ALL,
                        )
                        .await
                        .unwrap(),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(val, Bytes::copy_from_slice(format!("{i}").as_bytes()));
            }
        };

        validate_data().await;

        // consolidate manifests together
        let split_sizes = vec![(
            ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
            vec![ManifestSplitDim {
                condition: ManifestSplitDimCondition::Any,
                num_chunks: 12,
            }],
        )];

        let new_repo =
            reopen_repo_with_new_splitting_config(&repository, Some(split_sizes)).await;

        let snap = rewrite_manifests(
            &new_repo,
            "main",
            "rewrite_manifests with split-size=12",
            Some(8),
            None,
            commit_method,
        )
        .await?;
        total_manifests += 1;
        assert_manifest_count(new_repo.asset_manager(), total_manifests).await;
        validate_data().await;
        assert!(
            repository
                .lookup_snapshot(&snap)
                .await?
                .metadata
                .get("__icechunk")
                .and_then(|v| v.get("splitting_config"))
                .is_some()
        );

        // split manifests to smaller sizes
        let split_sizes = vec![(
            ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
            vec![ManifestSplitDim {
                condition: ManifestSplitDimCondition::Any,
                num_chunks: 4,
            }],
        )];

        let new_repo =
            reopen_repo_with_new_splitting_config(&repository, Some(split_sizes)).await;

        let snap = rewrite_manifests(
            &new_repo,
            "main",
            "rewrite_manifests with split-size=4",
            Some(8),
            None,
            commit_method,
        )
        .await?;
        total_manifests += 3;
        assert_manifest_count(new_repo.asset_manager(), total_manifests).await;
        validate_data().await;
        assert!(
            repository
                .lookup_snapshot(&snap)
                .await?
                .metadata
                .get("__icechunk")
                .and_then(|v| v.get("splitting_config"))
                .is_some()
        );

        Ok(())
    }

    #[tokio_test]
    #[apply(ic2_spec_version_cases)]
    async fn tests_manifest_splitting_simple(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let dim_size = 25u32;
        let split_size = 3u32;

        let shape =
            ArrayShape::new(vec![(dim_size.into(), dim_size), (2, 2), (1, 1)]).unwrap();
        let dimension_names = Some(vec!["t".into()]);
        let temp_path: Path = "/temperature".try_into().unwrap();
        let split_config = ManifestSplittingConfig::with_size(split_size);

        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let logging = Arc::new(LoggingStorage::new(Arc::clone(&backend)));
        let storage = Arc::clone(&logging);
        let storage: Arc<dyn Storage + Send + Sync> = storage;
        let repository = create_repo_with_split_manifest_config(
            &temp_path,
            &shape,
            &dimension_names,
            &split_config,
            Some(Arc::clone(&storage)),
            spec_version,
        )
        .await?;

        let mut total_manifests = 0;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        logging.clear();
        let ops = logging.fetch_operations();
        assert!(ops.is_empty());
        let mut session = repository.writable_session("main").await?;

        // only add refs that will be packed in the first split.
        for i in 0..2 {
            session
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(vec![i, 0, 0]),
                    Some(ChunkPayload::Inline(format!("{i}").into())),
                )
                .await?;
        }
        session.commit("first split").max_concurrent_nodes(8).execute().await?;
        total_manifests += 1;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        // now only last split
        let last_chunk = dim_size - 1;
        let mut session = repository.writable_session("main").await?;
        session
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(vec![last_chunk, 0, 0]),
                Some(ChunkPayload::Inline(format!("{last_chunk}").into())),
            )
            .await?;
        session.commit("last split").max_concurrent_nodes(8).execute().await?;
        total_manifests += 1;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        // check that reads are optimized; we should only fetch the last split for this query
        let logging2 = Arc::new(LoggingStorage::new(Arc::clone(&backend)));
        let storage2 = Arc::clone(&logging2);
        let storage2: Arc<dyn Storage + Send + Sync> = storage2;
        let config = RepositoryConfig {
            manifest: Some(ManifestConfig::empty()),
            storage: Some(storage::Settings {
                concurrency: Some(storage::ConcurrencySettings {
                    max_concurrent_requests_for_object: NonZeroU16::new(1),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..RepositoryConfig::default()
        };
        let read_repo = Repository::open(storage2).config(config).execute().await?;
        let session = read_repo
            .readonly_session(&VersionInfo::BranchTipRef("main".to_string()))
            .await?;
        get_chunk(
            session
                .get_chunk_reader(
                    &temp_path,
                    &ChunkIndices(vec![last_chunk, 0, 0]),
                    &ByteRange::ALL,
                )
                .await
                .unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        let ops = logging2.fetch_operations();
        assert_eq!(ops.iter().filter(|(_, key)| key.starts_with("manifests")).count(), 1);

        // fetching a chunk that wasn't written shouldn't fetch any more manifests
        logging2.clear();
        get_chunk(
            session
                .get_chunk_reader(
                    &temp_path,
                    &ChunkIndices(vec![split_size + 1, 0, 0]),
                    &ByteRange::ALL,
                )
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let ops = logging2.fetch_operations();
        assert_eq!(
            ops.iter().filter(|(op, _)| op == "fetch_manifest_splitting").count(),
            0
        );

        // write one ref per split
        let mut session = repository.writable_session("main").await?;
        for i in (0..dim_size).step_by(split_size as usize) {
            total_manifests += 1;
            session
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(vec![i, 0, 0]),
                    Some(ChunkPayload::Inline(format!("{i}").into())),
                )
                .await?;
        }
        session.commit("wrote all splits").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        let mut session = repository.writable_session("main").await?;
        for i in 0..dim_size {
            session
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(vec![i, 0, 0]),
                    Some(ChunkPayload::Inline(format!("{i}").into())),
                )
                .await?;
        }
        // We are counting total manifests in the `assert_manifest_count` helper function
        // So we keep a running count of the total and update that at each step.
        total_manifests += dim_size.div_ceil(split_size) as usize;
        session.commit("full overwrite").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        // test reads
        for i in 0..dim_size {
            let val = get_chunk(
                session
                    .get_chunk_reader(
                        &temp_path,
                        &ChunkIndices(vec![i, 0, 0]),
                        &ByteRange::ALL,
                    )
                    .await
                    .unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(val, Bytes::copy_from_slice(format!("{i}").as_bytes()));
        }

        // delete all chunks
        let mut session = repository.writable_session("main").await?;
        for i in 0..dim_size {
            session
                .set_chunk_ref(temp_path.clone(), ChunkIndices(vec![i, 0, 0]), None)
                .await?;
        }
        total_manifests += 0;
        session.commit("clear existing array").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        // add a new array
        let def = Bytes::from_static(br#"{"this":"array"}"#);
        let array_path: Path = "/array2".to_string().try_into().unwrap();
        let mut session = repository.writable_session("main").await?;
        session
            .add_array(
                array_path.clone(),
                shape.clone(),
                dimension_names.clone(),
                def.clone(),
            )
            .await?;
        // set a chunk
        session
            .set_chunk_ref(
                array_path.clone(),
                ChunkIndices(vec![1, 0, 0]),
                Some(ChunkPayload::Inline(format!("{0}", 10).into())),
            )
            .await?;
        // delete that chunk, so the chunks iterator is empty
        // regression test for bug found by hypothesis
        session
            .set_chunk_ref(array_path.clone(), ChunkIndices(vec![1, 0, 0]), None)
            .await?;
        total_manifests += 0;
        session.commit("clear new array").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;

        Ok(())
    }

    #[tokio_test]
    async fn test_manifest_splitting_complex_config() -> Result<(), Box<dyn Error>> {
        let shape = ArrayShape::new(vec![(25, 25), (10, 10), (3, 3), (4, 4)]).unwrap();
        let dimension_names = Some(vec!["t".into(), "z".into(), "y".into(), "x".into()]);
        let temp_path: Path = "/temperature".try_into().unwrap();

        let split_sizes = vec![
            (
                ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::DimensionName("t".to_string()),
                    num_chunks: 12,
                }],
            ),
            (
                ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::Axis(2),
                    num_chunks: 2,
                }],
            ),
            (
                ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::Any,
                    num_chunks: 9,
                }],
            ),
        ];
        let split_config = ManifestSplittingConfig { split_sizes: Some(split_sizes) };

        let expected = ManifestSplits::from_edges(vec![
            vec![0, 12, 24, 25],
            vec![0, 9, 10],
            vec![0, 2, 3],
            vec![0, 4],
        ]);

        let actual = split_config.get_split_sizes(&temp_path, &shape, &dimension_names);
        assert_eq!(actual, expected);

        let split_sizes = vec![(
            ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
            vec![
                ManifestSplitDim {
                    condition: ManifestSplitDimCondition::DimensionName("t".to_string()),
                    num_chunks: 12,
                },
                ManifestSplitDim {
                    condition: ManifestSplitDimCondition::Axis(2),
                    num_chunks: 2,
                },
                ManifestSplitDim {
                    condition: ManifestSplitDimCondition::Any,
                    num_chunks: 9,
                },
            ],
        )];
        let split_config = ManifestSplittingConfig { split_sizes: Some(split_sizes) };
        let actual = split_config.get_split_sizes(&temp_path, &shape, &dimension_names);
        assert_eq!(actual, expected);

        Ok(())
    }

    #[tokio_test]
    #[apply(ic2_spec_version_cases)]
    async fn test_manifest_splitting_complex_writes(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let t_split_size = 12u32;
        let other_split_size = 9u32;
        let y_split_size = 2u32;

        let shape = ArrayShape::new(vec![(25, 25), (10, 10), (3, 3), (4, 4)]).unwrap();
        let dimension_names = Some(vec!["t".into(), "z".into(), "y".into(), "x".into()]);
        let temp_path: Path = "/temperature".try_into().unwrap();

        let split_sizes = vec![
            (
                ManifestSplitCondition::AnyArray,
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::DimensionName("t".to_string()),
                    num_chunks: t_split_size,
                }],
            ),
            (
                ManifestSplitCondition::PathMatches { regex: r".*".to_string() },
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::Axis(2),
                    num_chunks: y_split_size,
                }],
            ),
            (
                ManifestSplitCondition::NameMatches { regex: r".*".to_string() },
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::Any,
                    num_chunks: other_split_size,
                }],
            ),
        ];

        let expected_split_sizes = [t_split_size, 9, y_split_size, 9];

        let split_config = ManifestSplittingConfig { split_sizes: Some(split_sizes) };
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let logging = Arc::new(LoggingStorage::new(Arc::clone(&backend)));
        let logging_c = Arc::clone(&logging);
        let logging_c: Arc<dyn Storage + Send + Sync> = logging_c;
        let repository = create_repo_with_split_manifest_config(
            &temp_path,
            &shape,
            &dimension_names,
            &split_config,
            Some(logging_c),
            spec_version,
        )
        .await?;
        let repo_clone = repository.reopen(None, None).await?;

        let mut total_manifests = 0;
        assert_manifest_count(repo_clone.asset_manager(), total_manifests).await;

        logging.clear();
        let ops = logging.fetch_operations();
        assert!(ops.is_empty());

        let array_shape =
            shape.iter().map(|x| x.array_length() as u32).collect::<Vec<_>>();

        let verify_data = async |ax, session: &Session| {
            for i in 0..shape.get(ax).unwrap().array_length() {
                let mut index = vec![0u32, 0, 0, 0];
                index[ax] = i as u32;
                let ic = index.clone();
                let val = get_chunk(
                    session
                        .get_chunk_reader(
                            &temp_path,
                            &ChunkIndices(index),
                            &ByteRange::ALL,
                        )
                        .await
                        .unwrap(),
                )
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("getting chunk ref failed for {ic:?}"));
                let expected_value =
                    ravel_multi_index(ic.as_slice(), array_shape.as_slice());
                let expected =
                    Bytes::copy_from_slice(format!("{expected_value}").as_bytes());
                assert_eq!(
                    val, expected,
                    "For chunk {ic:?}, received {val:?}, expected {expected:?}"
                );
            }
        };
        let verify_all_data = async |repo: &Repository| {
            let session = repo
                .readonly_session(&VersionInfo::BranchTipRef("main".to_string()))
                .await
                .unwrap();
            for ax in 0..shape.len() {
                verify_data(ax, &session).await;
            }
        };

        //=========================================================
        // This loop iterates over axis and rewrites the boundary chunks.
        // Each loop iteration must rewrite chunk_shape/split_size manifests
        for ax in 0..shape.len() {
            let mut session = repository.writable_session("main").await?;
            let axis_size = shape.get(ax).unwrap().array_length();
            for i in 0..axis_size {
                let mut index = vec![0u32, 0, 0, 0];
                index[ax] = i as u32;
                let value = ravel_multi_index(index.as_slice(), array_shape.as_slice());
                session
                    .set_chunk_ref(
                        temp_path.clone(),
                        ChunkIndices(index),
                        Some(ChunkPayload::Inline(format!("{value}").into())),
                    )
                    .await?;
            }

            total_manifests +=
                (axis_size as u32).div_ceil(expected_split_sizes[ax]) as usize;
            session
                .commit(format!("finished axis {ax}"))
                .max_concurrent_nodes(8)
                .execute()
                .await?;
            assert_manifest_count(repository.asset_manager(), total_manifests).await;

            verify_data(ax, &session).await;
        }
        verify_all_data(&repository).await;

        //=========================================================
        // Now change splitting config
        let split_sizes = vec![(
            ManifestSplitCondition::AnyArray,
            vec![ManifestSplitDim {
                condition: ManifestSplitDimCondition::DimensionName("t".to_string()),
                num_chunks: t_split_size,
            }],
        )];

        let repository =
            reopen_repo_with_new_splitting_config(&repository, Some(split_sizes)).await;
        verify_all_data(&repository).await;
        let mut session = repository.writable_session("main").await?;
        let index = vec![13, 0, 0, 0];
        let value = ravel_multi_index(index.as_slice(), array_shape.as_slice());
        session
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(index),
                Some(ChunkPayload::Inline(format!("{value}").into())),
            )
            .await?;
        // Important: we only create one new manifest in this case for
        // the first split in the `t`-axis. Since the other splits
        // are not modified we preserve all the old manifests
        total_manifests += 1;
        session.commit("finished time again").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;
        verify_all_data(&repository).await;

        // now modify all splits to trigger a full rewrite
        let mut session = repository.writable_session("main").await?;
        for idx in [0, 12, 24] {
            let index = vec![idx, 0, 0, 0];
            let value = ravel_multi_index(index.as_slice(), array_shape.as_slice());
            session
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(index),
                    Some(ChunkPayload::Inline(format!("{value}").into())),
                )
                .await?;
        }
        total_manifests +=
            (shape.get(0).unwrap().array_length() as u32).div_ceil(t_split_size) as usize;
        session.commit("finished time again").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;
        verify_all_data(&repository).await;

        //=========================================================
        // Now get back to original repository with original config
        // Modify one `t` split.
        let mut session = repo_clone.writable_session("main").await?;
        session
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(vec![0, 0, 0, 0]),
                Some(ChunkPayload::Inline(format!("{0}", 0).into())),
            )
            .await?;
        // Important: now we rewrite one split per dimension
        total_manifests += 3;
        session.commit("finished time again").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repository.asset_manager(), total_manifests).await;
        verify_all_data(&repo_clone).await;
        verify_all_data(&repository).await;

        let mut session = repo_clone.writable_session("main").await?;
        for idx in [0, 12, 24] {
            let index = vec![idx, 0, 0, 0];
            let value = ravel_multi_index(index.as_slice(), array_shape.as_slice());
            session
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(index),
                    Some(ChunkPayload::Inline(format!("{value}").into())),
                )
                .await?;
        }
        total_manifests +=
            (shape.get(0).unwrap().array_length() as u32).div_ceil(t_split_size) as usize;
        session.commit("finished time again").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repo_clone.asset_manager(), total_manifests).await;
        verify_all_data(&repo_clone).await;

        // do that again, but with different values and test those specifically
        let mut session = repo_clone.writable_session("main").await?;
        for idx in [0, 12, 24] {
            let index = vec![idx, 0, 0, 0];
            session
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(index),
                    Some(ChunkPayload::Inline(format!("{0}", idx + 2).into())),
                )
                .await?;
        }
        total_manifests +=
            (shape.get(0).unwrap().array_length() as u32).div_ceil(t_split_size) as usize;
        session.commit("finished time again").max_concurrent_nodes(8).execute().await?;
        assert_manifest_count(repo_clone.asset_manager(), total_manifests).await;
        for idx in [0, 12, 24] {
            let actual = get_chunk(
                session
                    .get_chunk_reader(
                        &temp_path,
                        &ChunkIndices(vec![idx, 0, 0, 0]),
                        &ByteRange::ALL,
                    )
                    .await
                    .unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
            let expected = Bytes::copy_from_slice(format!("{0}", idx + 2).as_bytes());
            assert_eq!(actual, expected);
        }
        Ok(())
    }

    #[tokio_test]
    #[apply(spec_version_cases)]
    async fn test_manifest_splits_merge_sessions(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let shape = ArrayShape::new(vec![(25, 25), (10, 10), (3, 3), (4, 4)]).unwrap();
        let dimension_names = Some(vec!["t".into(), "z".into(), "y".into(), "x".into()]);
        let temp_path: Path = "/temperature".try_into().unwrap();

        let orig_split_sizes = vec![(
            ManifestSplitCondition::AnyArray,
            vec![ManifestSplitDim {
                condition: ManifestSplitDimCondition::DimensionName("t".to_string()),
                num_chunks: 12u32,
            }],
        )];
        let split_config =
            ManifestSplittingConfig { split_sizes: Some(orig_split_sizes.clone()) };
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repository = create_repo_with_split_manifest_config(
            &temp_path,
            &shape,
            &dimension_names,
            &split_config,
            Some(backend),
            spec_version,
        )
        .await?;

        let indices =
            [vec![0, 0, 1, 0], vec![0, 0, 0, 0], vec![0, 2, 0, 0], vec![0, 2, 0, 1]];

        let mut session1 = repository.writable_session("main").await?;
        session1
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[0].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 0).into())),
            )
            .await?;
        session1
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[1].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 1).into())),
            )
            .await?;

        for incompatible_size in [1, 11u32, 24u32, u32::MAX] {
            let incompatible_split_sizes = vec![(
                ManifestSplitCondition::AnyArray,
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::DimensionName("t".to_string()),
                    num_chunks: incompatible_size,
                }],
            )];
            let other_repo = reopen_repo_with_new_splitting_config(
                &repository,
                Some(incompatible_split_sizes),
            )
            .await;

            assert_ne!(other_repo.config(), repository.config());

            let mut session2 = other_repo.writable_session("main").await?;
            session2
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(indices[2].clone()),
                    Some(ChunkPayload::Inline(format!("{0}", 2).into())),
                )
                .await?;
            session2
                .set_chunk_ref(
                    temp_path.clone(),
                    ChunkIndices(indices[3].clone()),
                    Some(ChunkPayload::Inline(format!("{0}", 3).into())),
                )
                .await?;

            assert!(session1.merge(session2).await.is_ok());
        }

        // now with the same split sizes
        let other_repo =
            reopen_repo_with_new_splitting_config(&repository, Some(orig_split_sizes))
                .await;
        let mut session2 = other_repo.writable_session("main").await?;
        session2
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[2].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 2).into())),
            )
            .await?;
        session2
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[3].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 3).into())),
            )
            .await?;

        for (val, idx) in enumerate(indices.iter()) {
            let actual = get_chunk(
                session1
                    .get_chunk_reader(
                        &temp_path,
                        &ChunkIndices(idx.clone()),
                        &ByteRange::ALL,
                    )
                    .await
                    .unwrap(),
            )
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("getting chunk ref failed for {idx:?}"));
            let expected = Bytes::copy_from_slice(format!("{val}").as_bytes());
            assert_eq!(actual, expected);
        }

        // now merge two sessions: one with only writes, one with only deletes
        let mut session1 = repository.writable_session("main").await?;
        session1
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[0].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 3).into())),
            )
            .await?;
        session1
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[1].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 4).into())),
            )
            .await?;
        let mut session2 = repository.writable_session("main").await?;
        session2
            .set_chunk_ref(temp_path.clone(), ChunkIndices(indices[2].clone()), None)
            .await?;
        session2
            .set_chunk_ref(temp_path.clone(), ChunkIndices(indices[3].clone()), None)
            .await?;

        session1.merge(session2).await?;
        let expected = [Some(3), Some(4), None, None];
        for (expect, idx) in zip(expected.iter(), indices.iter()) {
            let actual = get_chunk(
                session1
                    .get_chunk_reader(
                        &temp_path,
                        &ChunkIndices(idx.clone()),
                        &ByteRange::ALL,
                    )
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            let expected_value =
                expect.map(|val| Bytes::copy_from_slice(format!("{val}").as_bytes()));
            assert_eq!(actual, expected_value);
        }

        Ok(())
    }

    #[tokio_test]
    #[apply(ic2_spec_version_cases)]
    async fn test_commits_with_conflicting_manifest_splits(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let shape = ArrayShape::new(vec![(25, 25), (10, 10), (3, 3), (4, 4)]).unwrap();
        let dimension_names = Some(vec!["t".into(), "z".into(), "y".into(), "x".into()]);
        let temp_path: Path = "/temperature".try_into().unwrap();

        let orig_split_sizes = vec![(
            ManifestSplitCondition::AnyArray,
            vec![ManifestSplitDim {
                condition: ManifestSplitDimCondition::DimensionName("t".to_string()),
                num_chunks: 12u32,
            }],
        )];
        let split_config =
            ManifestSplittingConfig { split_sizes: Some(orig_split_sizes.clone()) };
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repository = create_repo_with_split_manifest_config(
            &temp_path,
            &shape,
            &dimension_names,
            &split_config,
            Some(backend),
            spec_version,
        )
        .await?;

        let indices =
            [vec![0, 0, 1, 0], vec![0, 0, 0, 0], vec![0, 2, 0, 0], vec![0, 2, 0, 1]];

        let mut session1 = repository.writable_session("main").await?;
        session1
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[0].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 0).into())),
            )
            .await?;
        session1
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[1].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 1).into())),
            )
            .await?;

        let incompatible_size = 11u32;
        let incompatible_split_sizes = vec![(
            ManifestSplitCondition::AnyArray,
            vec![ManifestSplitDim {
                condition: ManifestSplitDimCondition::DimensionName("t".to_string()),
                num_chunks: incompatible_size,
            }],
        )];
        let other_repo = reopen_repo_with_new_splitting_config(
            &repository,
            Some(incompatible_split_sizes),
        )
        .await;

        assert_ne!(other_repo.config(), repository.config());

        let mut session2 = other_repo.writable_session("main").await?;
        session2
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[2].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 2).into())),
            )
            .await?;
        session2
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(indices[3].clone()),
                Some(ChunkPayload::Inline(format!("{0}", 3).into())),
            )
            .await?;

        session1.commit("first commit").max_concurrent_nodes(8).execute().await?;
        if let Err(SessionError { kind: SessionErrorKind::Conflict { .. }, .. }) =
            session2.commit("second commit").max_concurrent_nodes(8).execute().await
        {
            let solver = BasicConflictSolver::default();
            // different chunks were written so this should fast forward
            assert!(session2.rebase(&solver).await.is_ok());
            session2
                .commit("second commit after rebase")
                .max_concurrent_nodes(8)
                .execute()
                .await?;
        } else {
            panic!("this should have conflicted!");
        }

        let new_session = repository
            .readonly_session(&VersionInfo::BranchTipRef("main".into()))
            .await?;
        for (val, idx) in enumerate(indices.iter()) {
            let actual = get_chunk(
                new_session
                    .get_chunk_reader(
                        &temp_path,
                        &ChunkIndices(idx.clone()),
                        &ByteRange::ALL,
                    )
                    .await
                    .unwrap(),
            )
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("getting chunk ref failed for {idx:?}"));
            let expected = Bytes::copy_from_slice(format!("{val}").as_bytes());
            assert_eq!(actual, expected);
        }

        Ok(())
    }

    #[tokio_test]
    #[apply(ic2_spec_version_cases)]
    /// Writes four arrays to a repo, checks preloading of the manifests
    ///
    /// Three of the arrays have a preload name. But on of them (time) is larger
    /// than what we allow for preload (via config).
    ///
    /// We verify only the correct two arrays are preloaded
    async fn test_manifest_preload_known_manifests(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        //let backend: Arc<dyn Storage + Send + Sync> =
        //    new_local_filesystem_storage(&(std::path::Path::new("/tmp/testrepo2")))
        //        .await?;
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let storage = Arc::clone(&backend);

        let repository =
            Repository::create(storage).spec_version(spec_version).execute().await?;

        let mut session = repository.writable_session("main").await?;

        let def = Bytes::from_static(br#"{"this":"array"}"#);
        session.add_group(Path::root(), def.clone()).await?;

        let shape = ArrayShape::new(vec![(1_000, 1_000), (1, 1), (1, 1)]).unwrap();
        let dimension_names = Some(vec!["t".into()]);

        let time_path: Path = "/time".try_into().unwrap();
        let temp_path: Path = "/temperature".try_into().unwrap();
        let lat_path: Path = "/latitude".try_into().unwrap();
        let lon_path: Path = "/longitude".try_into().unwrap();
        session
            .add_array(
                time_path.clone(),
                shape.clone(),
                dimension_names.clone(),
                def.clone(),
            )
            .await?;
        session
            .add_array(
                temp_path.clone(),
                shape.clone(),
                dimension_names.clone(),
                def.clone(),
            )
            .await?;
        session
            .add_array(
                lat_path.clone(),
                shape.clone(),
                dimension_names.clone(),
                def.clone(),
            )
            .await?;
        session
            .add_array(
                lon_path.clone(),
                shape.clone(),
                dimension_names.clone(),
                def.clone(),
            )
            .await?;

        session
            .set_chunk_ref(
                time_path.clone(),
                ChunkIndices(vec![0, 0, 0]),
                Some(ChunkPayload::Inline("hello".into())),
            )
            .await?;

        session
            .set_chunk_ref(
                time_path.clone(),
                ChunkIndices(vec![1, 0, 0]),
                Some(ChunkPayload::Inline("hello".into())),
            )
            .await?;

        session
            .set_chunk_ref(
                time_path.clone(),
                ChunkIndices(vec![2, 0, 0]),
                Some(ChunkPayload::Inline("hello".into())),
            )
            .await?;

        session
            .set_chunk_ref(
                lat_path.clone(),
                ChunkIndices(vec![0, 0, 0]),
                Some(ChunkPayload::Inline("hello".into())),
            )
            .await?;
        session
            .set_chunk_ref(
                lon_path.clone(),
                ChunkIndices(vec![0, 0, 0]),
                Some(ChunkPayload::Inline("hello".into())),
            )
            .await?;
        session
            .set_chunk_ref(
                temp_path.clone(),
                ChunkIndices(vec![0, 0, 0]),
                Some(ChunkPayload::Inline("hello".into())),
            )
            .await?;

        session.commit("create arrays").max_concurrent_nodes(8).execute().await?;

        let logging = Arc::new(LoggingStorage::new(Arc::clone(&backend)));
        let logging_c = Arc::clone(&logging);
        let logging_c: Arc<dyn Storage + Send + Sync> = logging_c;
        let storage = Arc::clone(&logging_c);

        let man_config = ManifestConfig {
            preload: Some(ManifestPreloadConfig {
                max_total_refs: Some(2),
                preload_if: None,
                max_arrays_to_scan: None,
            }),
            ..ManifestConfig::default()
        };
        let config = RepositoryConfig {
            manifest: Some(man_config),
            storage: Some(storage::Settings {
                concurrency: Some(storage::ConcurrencySettings {
                    max_concurrent_requests_for_object: NonZeroU16::new(1),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..RepositoryConfig::default()
        };
        let repository = Repository::open(storage).config(config).execute().await?;

        let ops =
            Vec::from_iter(logging.fetch_operations().into_iter().filter(|(_, key)| {
                // opening looks for spec version 3 first
                key != "repo"
                    && key != "recent"
                    && key != "catalog/created"
                    && key != "config.yaml"
                    && !key.contains("ref.json")
            }));
        assert!(ops.is_empty());

        let session = repository
            .readonly_session(&VersionInfo::BranchTipRef("main".to_string()))
            .await?;

        // give some time for manifests to load
        let mut retries = 0;
        while retries < 50
            && !logging
                .fetch_operations()
                .iter()
                .any(|(_, key)| key.starts_with("manifests"))
        {
            tokio::time::sleep(std::time::Duration::from_secs_f32(0.1)).await;
            retries += 1;
        }
        let ops =
            Vec::from_iter(logging.fetch_operations().into_iter().filter(|(_, key)| {
                key.starts_with("manifests") || key.starts_with("snapshots")
            }));

        let lat_manifest_id = match session.get_node(&lat_path).await?.node_data {
            NodeData::Array { manifests, .. } => manifests[0].object_id.to_string(),
            NodeData::Group => panic!(),
        };
        let lon_manifest_id = match session.get_node(&lon_path).await?.node_data {
            NodeData::Array { manifests, .. } => manifests[0].object_id.to_string(),
            NodeData::Group => panic!(),
        };
        assert!(ops[0].1.starts_with("snapshots"));
        // nodes sorted lexicographically
        assert_eq!(
            ops[1],
            (
                "get_object_range".to_string(),
                format!("{MANIFESTS_FILE_PATH}/{lat_manifest_id}")
            )
        );
        assert_eq!(
            ops[2],
            (
                "get_object_range".to_string(),
                format!("{MANIFESTS_FILE_PATH}/{lon_manifest_id}")
            )
        );

        Ok(())
    }

    #[cfg(feature = "object-store-fs")]
    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn creation_in_non_empty_directory_fails(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        use crate::new_local_filesystem_storage;

        let repo_dir = TempDir::new()?;

        let storage: Arc<dyn Storage + Send + Sync> =
            new_local_filesystem_storage(repo_dir.path())
                .await
                .expect("Creating local storage failed");

        Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;
        assert!(
            Repository::create(Arc::clone(&storage))
                .spec_version(spec_version)
                .execute()
                .await
                .is_err()
        );

        let inner_path: PathBuf =
            [repo_dir.path().to_string_lossy().into_owned().as_str(), "snapshots"]
                .iter()
                .collect();
        let storage: Arc<dyn Storage + Send + Sync> =
            new_local_filesystem_storage(&inner_path)
                .await
                .expect("Creating local storage failed");

        assert!(
            Repository::create(Arc::clone(&storage))
                .spec_version(spec_version)
                .execute()
                .await
                .is_err()
        );

        Ok(())
    }

    #[tokio::test]
    async fn create_repo_with_spec_version_2() -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        let repo = Repository::open(storage).execute().await?;
        assert_eq!(repo.spec_version(), SpecVersionBin::V2);
        Ok(())
    }

    #[tokio::test]
    async fn open_v2_repo_then_readonly_session_conditionally_revalidates_repo_info()
    -> Result<(), Box<dyn Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let created = Repository::create(Arc::clone(&backend))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        drop(created);

        let logging = Arc::new(LoggingStorage::new(Arc::clone(&backend)));
        let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(&logging) as _;
        let repo = Repository::open(storage).execute().await?;
        let _session =
            repo.readonly_session(&VersionInfo::BranchTipRef("main".to_string())).await?;

        let repo_reads: Vec<bool> = logging
            .conditional_get_log()
            .into_iter()
            .filter(|(path, _)| path == "repo")
            .map(|(_, conditional)| conditional)
            .collect();
        assert!(
            repo_reads.contains(&true),
            "readonly_session after open must revalidate repo info with a conditional request, saw conditional flags {repo_reads:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn create_repo_with_spec_version_1() -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V1)
            .execute()
            .await?;
        let repo = Repository::open(storage).execute().await?;
        assert_eq!(repo.spec_version(), SpecVersionBin::V1);
        Ok(())
    }

    #[cfg(feature = "object-store-fs")]
    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn open_doesnt_create_dir(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        use crate::new_local_filesystem_storage;

        let repo_dir = TempDir::new()?;
        let missing = repo_dir.path().join("should_not_exist");
        let present = repo_dir.path().join("present");

        let storage: Arc<dyn Storage + Send + Sync> =
            new_local_filesystem_storage(&missing)
                .await
                .expect("Creating local storage failed");

        let open_err = Repository::open(Arc::clone(&storage)).execute().await;
        assert!(matches!(
            open_err,
            Err(RepositoryError { kind: RepositoryErrorKind::RepositoryDoesntExist, .. })
        ));
        assert!(!missing.exists());

        let storage: Arc<dyn Storage + Send + Sync> =
            new_local_filesystem_storage(&present)
                .await
                .expect("Creating local storage failed");
        Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;
        assert!(present.exists());

        Ok(())
    }

    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn set_metadata(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;
        assert_eq!(repo.get_metadata().await?, Default::default());

        let meta =
            [("foo".to_string(), "bar".into()), ("number".to_string(), 42.into())].into();
        repo.set_metadata(&meta).await?;
        assert_eq!(repo.get_metadata().await?, meta);
        Ok(())
    }

    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn update_metadata(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;

        let meta =
            [("foo".to_string(), "bar".into()), ("number".to_string(), 42.into())].into();
        let res = repo.update_metadata(&meta).await?;
        assert_eq!(res, meta);
        assert_eq!(repo.get_metadata().await?, meta);

        let res =
            repo.update_metadata(&[("number".to_string(), 43.into())].into()).await?;
        let expected =
            [("foo".to_string(), "bar".into()), ("number".to_string(), 43.into())].into();
        assert_eq!(res, expected);
        assert_eq!(repo.get_metadata().await?, expected,);

        let res = repo
            .update_metadata(&[("foo".to_string(), None::<String>.into())].into())
            .await?;
        let expected = [
            ("foo".to_string(), None::<String>.into()),
            ("number".to_string(), 43.into()),
        ]
        .into();
        assert_eq!(res, expected);
        assert_eq!(repo.get_metadata().await?, expected,);
        Ok(())
    }

    #[tokio::test]
    async fn test_ops_log_chain_with_changing_num_updates_per_file()
    -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;

        let config = RepositoryConfig {
            num_updates_per_repo_info_file: Some(1),
            ..Default::default()
        };

        let repo = Repository::create(Arc::clone(&storage))
            .config(config.clone())
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;

        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;
        assert_eq!(ops.len(), 1);
        assert!(matches!(ops[0].1, UpdateType::RepoInitializedUpdate));

        let snap_id = repo.lookup_branch("main").await?;
        repo.create_branch("test-branch", &snap_id).await?;
        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;
        assert_eq!(ops.len(), 2);

        repo.create_tag("test-tag", &snap_id).await?;
        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;
        assert_eq!(ops.len(), 3);

        assert!(matches!(ops[0].1, UpdateType::TagCreatedUpdate { .. }));
        assert!(matches!(ops.last().unwrap().1, UpdateType::RepoInitializedUpdate));

        // Reopen with a larger num_updates_per_file
        let config2 = RepositoryConfig {
            num_updates_per_repo_info_file: Some(10),
            ..Default::default()
        };
        let repo =
            Repository::open(Arc::clone(&storage)).config(config2).execute().await?;

        repo.create_tag("test-tag-1", &snap_id).await?;
        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;
        assert_eq!(ops.len(), 4);
        assert!(matches!(ops.last().unwrap().1, UpdateType::RepoInitializedUpdate));

        // Reopen with a smaller num_updates_per_file
        let config2 = RepositoryConfig {
            num_updates_per_repo_info_file: Some(1),
            ..Default::default()
        };
        let repo =
            Repository::open(Arc::clone(&storage)).config(config2).execute().await?;

        repo.create_tag("test-tag-2", &snap_id).await?;
        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;
        assert_eq!(ops.len(), 5);
        assert!(matches!(ops.last().unwrap().1, UpdateType::RepoInitializedUpdate));

        repo.create_tag("test-tag-3", &snap_id).await?;
        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;
        assert_eq!(ops.len(), 6);
        assert!(matches!(ops.last().unwrap().1, UpdateType::RepoInitializedUpdate));

        Ok(())
    }

    #[tokio_test]
    async fn test_virtual_chunk_location_compression_after_migration()
    -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;

        // Create a V1 repo with low compression threshold (would compress if IC2)
        let config = RepositoryConfig {
            manifest: Some(ManifestConfig {
                virtual_chunk_location_compression: Some(
                    ManifestVirtualChunkLocationCompressionConfig {
                        min_num_chunks: Some(1),
                        ..Default::default()
                    },
                ),
                ..ManifestConfig::empty()
            }),
            inline_chunk_threshold_bytes: Some(0),
            ..Default::default()
        };
        let repo = Repository::create(Arc::clone(&storage))
            .config(config.clone())
            .spec_version(SpecVersionBin::V1)
            .execute()
            .await?;

        // Write virtual chunks
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"")).await?;

        let array_path: Path = "/array".to_string().try_into().unwrap();
        let shape = ArrayShape::new(vec![(10, 10)]).unwrap();
        session
            .add_array(
                array_path.clone(),
                shape,
                Some(vec!["x".into()]),
                Bytes::from_static(b"{}"),
            )
            .await?;

        for idx in 0..5u32 {
            let location =
                VirtualChunkLocation::from_url(&format!("s3://bucket/file_{idx}.dat"))
                    .unwrap();
            session
                .set_chunk_ref(
                    array_path.clone(),
                    ChunkIndices(vec![idx]),
                    Some(ChunkPayload::Virtual(VirtualChunkRef {
                        location,
                        offset: idx as u64 * 1000,
                        length: 1000,
                        checksum: None,
                    })),
                )
                .await?;
        }
        session.commit("add virtual chunks").max_concurrent_nodes(8).execute().await?;

        // Verify manifests are NOT compressed (V1 never compresses)
        let snap_id =
            repo.resolve_version(&VersionInfo::BranchTipRef("main".to_string())).await?;
        let snapshot = repo.asset_manager().fetch_snapshot(&snap_id).await?;
        for mf in snapshot.manifest_files() {
            let mf = mf?;
            let manifest =
                repo.asset_manager().fetch_manifest_without_node(&mf.id).await?;
            assert!(
                !manifest.uses_location_compression(),
                "V1 manifests should not use location compression"
            );
            assert_eq!(
                manifest.num_compressed_refs(),
                0,
                "V1 manifests should have no compressed refs"
            );
        }

        // Migrate to IC2
        migrate_1_to_2(repo, false, true, None).await.unwrap();
        let repo =
            Repository::open(Arc::clone(&storage)).config(config).execute().await?;
        assert_eq!(repo.spec_version(), SpecVersionBin::V2);

        // Rewrite manifests (now with IC2 compression enabled)
        rewrite_manifests(
            &repo,
            "main",
            "rewrite manifests",
            Some(8),
            None,
            CommitMethod::NewCommit,
        )
        .await
        .unwrap();

        // Verify manifests ARE now compressed
        let snap_id =
            repo.resolve_version(&VersionInfo::BranchTipRef("main".to_string())).await?;
        let snapshot = repo.asset_manager().fetch_snapshot(&snap_id).await?;
        for mf in snapshot.manifest_files() {
            let mf = mf?;
            let manifest =
                repo.asset_manager().fetch_manifest_without_node(&mf.id).await?;
            assert!(
                manifest.uses_location_compression(),
                "IC2 manifests should use location compression after rewrite"
            );
            assert!(
                manifest.num_compressed_refs() > 0,
                "IC2 manifests should have compressed refs after rewrite"
            );
        }

        Ok(())
    }

    // Regression test for https://github.com/earth-mover/icechunk/issues/1744
    // rewrite_manifests after a rearrange_session commit should succeed with NewCommit
    #[tokio_test]
    async fn test_rewrite_manifests_after_rearrange() -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        // FIXME(ic3): pinned to spec version 2: rewrite_manifests after a move commit;
        // ic3 has no rewrite_manifests, and the test asserts IC2's amend restriction
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;

        // Create initial structure
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"")).await?;
        session
            .add_group("/source".try_into().unwrap(), Bytes::copy_from_slice(b""))
            .await?;
        session.commit("init").max_concurrent_nodes(8).execute().await?;

        // Rearrange session: move a node
        let mut session = repo.rearrange_session("main").await?;
        session
            .move_node("/source".try_into().unwrap(), "/dest".try_into().unwrap())
            .await?;
        session.commit("moved source to dest").max_concurrent_nodes(8).execute().await?;

        // Open a fresh repo from the same storage (as the issue reproducer does)
        let repo2 = Repository::open(Arc::clone(&storage)).execute().await?;

        // Amend should fail because the previous commit was a rearrange
        let result = rewrite_manifests(
            &repo2,
            "main",
            "rewriting manifests",
            Some(8),
            None,
            CommitMethod::Amend,
        )
        .await;
        assert!(result.is_err());

        // NewCommit (the new default) should succeed
        let result = rewrite_manifests(
            &repo2,
            "main",
            "rewriting manifests",
            Some(8),
            None,
            CommitMethod::NewCommit,
        )
        .await;
        assert!(result.is_ok());

        Ok(())
    }

    #[cfg(feature = "object-store-fs")]
    #[tokio_test]
    #[apply(v2_and_v3)]
    async fn test_concurrent_distributer_writers_with_base_state(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        use crate::new_local_filesystem_storage;

        let repo_dir = TempDir::new()?;
        let storage: Arc<dyn Storage + Send + Sync> =
            new_local_filesystem_storage(repo_dir.path()).await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;

        // Create initial structure
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"{}")).await?;
        let array_path: Path = "/array".to_string().try_into().unwrap();
        let shape = ArrayShape::new(vec![(10, 10)]).unwrap();
        session
            .add_array(
                array_path.clone(),
                shape.clone(),
                Some(vec!["x".into()]),
                Bytes::from_static(b"{}"),
            )
            .await?;
        session.commit("init").execute().await?;

        async fn do_distributed_writes(
            repo: &Repository,
            session: &mut Session,
            array_path: &Path,
        ) -> Result<(), Box<dyn Error>> {
            // create a _clean_ writable session from that snapshot
            let clean = session.fork().await?;

            // distribute these clean sessions to two writers
            // NOTE: this is explicitly modeling a python pickle/unpickle workflow;
            // we could just send out a SnapshotId and call `create_writable_session`
            // on the distributed worker instead
            let clean_bytes = clean.as_bytes()?;
            let mut s1 = Session::from_bytes(&clean_bytes)?;
            let mut s2 = Session::from_bytes(&clean_bytes)?;

            // now both writers make independent changes
            s1.set_chunk_ref(
                array_path.clone(),
                ChunkIndices(vec![0]),
                Some(ChunkPayload::Inline("0".to_string().into())),
            )
            .await?;
            s2.set_chunk_ref(
                array_path.clone(),
                ChunkIndices(vec![1]),
                Some(ChunkPayload::Inline("1".to_string().into())),
            )
            .await?;

            // forked sessions cannot be committed.
            assert!(s1.commit("foo").execute().await.is_err());
            assert!(s2.commit("foo").execute().await.is_err());

            // merge the distributed writers' sessions
            s1.merge(s2).await?;

            assert!(s1.commit("foo").execute().await.is_err());

            // merging a base session into a fork session is not allowed
            let base_clone = session.clone();
            assert!(matches!(
                s1.merge(base_clone).await.unwrap_err().kind,
                SessionErrorKind::MergeNotAllowed
            ));

            // a fork session cannot be flushed, its snapshot is not part of the repo
            assert!(matches!(
                s1.clone()
                    .commit("fork-flush")
                    .anonymous()
                    .execute()
                    .await
                    .unwrap_err()
                    .kind,
                SessionErrorKind::CannotFlushForkSession
            ));

            // merge that in to the base
            session.merge(s1).await?;

            // once merged, the base session flushes the fork's writes to an
            // anonymous snapshot that is part of the repo
            let flushed =
                session.clone().commit("fork-flush").anonymous().execute().await?;
            assert!(repo.lookup_snapshot(&flushed).await.is_ok());

            for i in 0..2 {
                let reader = session
                    .get_chunk_reader(array_path, &ChunkIndices(vec![i]), &ByteRange::ALL)
                    .await?;
                assert_eq!(get_chunk(reader).await?, Some(format!("{i}").into()));
            }

            // base session can be committed
            session.commit("foo").execute().await?;

            for i in 0..2 {
                let reader = session
                    .get_chunk_reader(array_path, &ChunkIndices(vec![i]), &ByteRange::ALL)
                    .await?;
                assert_eq!(get_chunk(reader).await?, Some(format!("{i}").into()));
            }

            Ok(())
        }

        // zarr-python's mode="w" will delete and array, then re-create it
        let mut session = repo.writable_session("main").await?;
        session.delete_array(array_path.clone()).await?;
        session
            .add_array(
                array_path.clone(),
                shape.clone(),
                Some(vec!["x".into()]),
                Bytes::from_static(b"{}"),
            )
            .await?;
        do_distributed_writes(&repo, &mut session, &array_path).await?;

        // delete all chunks then do distributed writes
        let mut session = repo.writable_session("main").await?;
        for i in 0..10 {
            session
                .set_chunk_ref(array_path.clone(), ChunkIndices(vec![i]), None)
                .await?;
        }
        do_distributed_writes(&repo, &mut session, &array_path).await?;

        Ok(())
    }

    /// The nodes of snapshot `snap`, path to node id.
    async fn node_tree(
        repo: &Repository,
        snap: &SnapshotId,
    ) -> Result<BTreeMap<String, NodeId>, Box<dyn Error>> {
        let session =
            repo.readonly_session(&VersionInfo::SnapshotId(snap.clone())).await?;
        let tree = session
            .list_nodes(&Path::root())
            .await?
            .map(|node| node.map(|node| (node.path.to_string(), node.id)))
            .collect::<Result<_, _>>()?;
        Ok(tree)
    }

    /// The groups of `tip` are those of `parent` at the paths `tree` lists, as
    /// `(path in tip, path in parent)`, and `repo.diff(parent, tip)` is `others` with
    /// the `moves`, as `(path in parent, path in tip)`.
    async fn assert_groups_moved(
        repo: &Repository,
        parent: &SnapshotId,
        tip: &SnapshotId,
        tree: &[(&str, &str)],
        moves: &[(&str, &str)],
        others: Diff,
    ) -> Result<(), Box<dyn Error>> {
        let before = node_tree(repo, parent).await?;
        let want: BTreeMap<String, NodeId> = tree
            .iter()
            .map(|(now, then)| (now.to_string(), before[*then].clone()))
            .collect();
        assert_eq!(node_tree(repo, tip).await?, want);
        let moved_nodes = moves
            .iter()
            .map(|(from, to)| {
                Ok(Move {
                    from: Path::new(from)?,
                    to: Path::new(to)?,
                    node_id: before[*from].clone(),
                    node_type: NodeType::Group,
                })
            })
            .collect::<Result<_, Box<dyn Error>>>()?;
        let diff = repo
            .diff(
                &VersionInfo::SnapshotId(parent.clone()),
                &VersionInfo::SnapshotId(tip.clone()),
            )
            .await?;
        assert_eq!(diff, Diff { moved_nodes, ..others });
        Ok(())
    }

    #[tokio_test]
    #[rstest]
    #[case::v2(SpecVersionBin::V2)]
    #[case::v3(SpecVersionBin::V3)]
    async fn rearrange_session_amend_on_top_of_amend(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        // FIXME(ic3): the asserts on the moves in transaction logs are spec version 2
        // only: ic3 doesn't write transaction logs
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;
        let v2 = spec_version == SpecVersionBin::V2;

        // Create initial structure
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"{}")).await?;
        session
            .add_group("/source".try_into().unwrap(), Bytes::copy_from_slice(b"{}"))
            .await?;
        let initial_snap_id = session.commit("init").execute().await?;
        if v2 {
            // Check if transaction log has no moves
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&initial_snap_id).await?;
            assert!(tx_log.moves().count() == 0);
        }

        // Check if group still shows up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(initial_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/source".try_into().unwrap()).await.is_ok());

        // Rearrange session: move a node
        let mut session = repo.rearrange_session("main").await?;
        session
            .move_node("/source".try_into().unwrap(), "/dest".try_into().unwrap())
            .await?;
        let first_rearr_snap_id = session
            .commit("moved source to dest")
            .max_concurrent_nodes(1)
            .execute()
            .await?;

        // Check if moved group still shows up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(first_rearr_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/dest".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/source".try_into().unwrap()).await.is_err());
        if v2 {
            // Check if transaction log has just one move
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&first_rearr_snap_id).await?;
            assert!(tx_log.moves().count() == 1);
        } else {
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &first_rearr_snap_id,
                &[("/", "/"), ("/dest", "/source")],
                &[("/source", "/dest")],
                Diff::default(),
            )
            .await?;
        }

        // Rearrange session: move node again, amend this time
        let mut session = repo.rearrange_session("main").await?;
        session
            .move_node("/dest".try_into().unwrap(), "/another_dest".try_into().unwrap())
            .await?;
        let first_amend_snap_id =
            session.commit("moved dest to another_dest").amend().execute().await?;

        // Check if moved group still shows up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(first_amend_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/another_dest".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/dest".try_into().unwrap()).await.is_err());
        if v2 {
            // Transaction log should have just one move,
            // because the one from previous tx_log overlaps with this one
            // and so they are collapsed
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&first_amend_snap_id).await?;
            assert!(tx_log.moves().count() == 1);
        } else {
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &first_amend_snap_id,
                &[("/", "/"), ("/another_dest", "/source")],
                &[("/source", "/another_dest")],
                Diff::default(),
            )
            .await?;
        }

        // Another rearrange session: move node again, amend again
        let mut session = repo.rearrange_session("main").await?;
        session
            .move_node("/another_dest".try_into().unwrap(), "/src".try_into().unwrap())
            .await?;
        let second_amend_snap_id =
            session.commit("moved another_dest to src").amend().execute().await?;

        // Check if moved group still shows up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(second_amend_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/src".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/dest".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/another_dest".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/source".try_into().unwrap()).await.is_err());
        if v2 {
            // Transaction log should have just one move,
            // because the one from previous tx_log overlaps with this one
            // and so they are collapsed
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&second_amend_snap_id).await?;
            assert!(tx_log.moves().count() == 1);
        } else {
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &second_amend_snap_id,
                &[("/", "/"), ("/src", "/source")],
                &[("/source", "/src")],
                Diff::default(),
            )
            .await?;
        }

        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;

        assert_eq!(ops.len(), 5);
        // Check snapshot ID lineage for amends
        assert!(matches!(
            &ops[1].1,
            UpdateType::CommitAmendedUpdate {
                previous_snap_id,
                new_snap_id,
                ..
            } if *previous_snap_id == first_rearr_snap_id && *new_snap_id == first_amend_snap_id
        ));
        assert!(matches!(
            &ops[0].1,
            UpdateType::CommitAmendedUpdate {
                previous_snap_id,
                new_snap_id,
                ..
            } if *previous_snap_id == first_amend_snap_id && *new_snap_id == second_amend_snap_id
        ));

        let diff = repo
            .diff(
                &VersionInfo::SnapshotId(initial_snap_id.clone()),
                &VersionInfo::SnapshotId(second_amend_snap_id.clone()),
            )
            .await?;

        // Final diff should have just one move,
        // since they were all collapsed
        assert_eq!(diff.moved_nodes.len(), 1);

        Ok(())
    }

    /// What happens when we move a node around, but it ends up in the same place?
    #[tokio_test]
    #[rstest]
    #[case::v2(SpecVersionBin::V2)]
    #[case::v3(SpecVersionBin::V3)]
    async fn rearrange_session_amend_identity_moves(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        // FIXME(ic3): the asserts on the moves in transaction logs are spec version 2
        // only: ic3 doesn't write transaction logs
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;
        let v2 = spec_version == SpecVersionBin::V2;

        // Create initial structure
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"{}")).await?;
        session
            .add_group("/foo".try_into().unwrap(), Bytes::copy_from_slice(b"{}"))
            .await?;
        session
            .add_group("/foo/bar".try_into().unwrap(), Bytes::copy_from_slice(b"{}"))
            .await?;
        let initial_snap_id = session.commit("init").execute().await?;
        if v2 {
            // Check if transaction log has no moves
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&initial_snap_id).await?;
            assert!(tx_log.moves().count() == 0);
        }

        // Check initial group creation worked
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(initial_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/foo".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/foo/bar".try_into().unwrap()).await.is_ok());

        // Rearrange session: move a node
        let mut session = repo.rearrange_session("main").await?;
        session.move_node("/foo".try_into().unwrap(), "/f".try_into().unwrap()).await?;
        let first_rearr_snap_id =
            session.commit("foo to f").max_concurrent_nodes(8).execute().await?;

        // Check if moved (and nested) groups still show up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(first_rearr_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/f".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/f/bar".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/foo".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/foo/bar".try_into().unwrap()).await.is_err());

        if v2 {
            // Check if transaction log has two moves,
            // one for parent /foo -> /f
            // another for child /foo/bar -> /f/bar
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&first_rearr_snap_id).await?;
            assert!(tx_log.moves().count() == 2);
        } else {
            // the diff lists the moved root only
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &first_rearr_snap_id,
                &[("/", "/"), ("/f", "/foo"), ("/f/bar", "/foo/bar")],
                &[("/foo", "/f")],
                Diff::default(),
            )
            .await?;
        }

        // Rearrange session: move a node
        let mut session = repo.rearrange_session("main").await?;
        session.move_node("/f".try_into().unwrap(), "/foo".try_into().unwrap()).await?;
        let amend_snap_id =
            session.commit("f to foo").max_concurrent_nodes(8).amend().execute().await?;

        // Check if moved (and nested) groups still show up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(amend_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/foo".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/foo/bar".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/f".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/f/bar".try_into().unwrap()).await.is_err());

        if v2 {
            // Check if transaction log has no moves, since everything was moved
            // back to their initial location.
            let tx_log = repo.asset_manager.fetch_transaction_log(&amend_snap_id).await?;
            assert!(tx_log.moves().count() == 0);
        } else {
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &amend_snap_id,
                &[("/", "/"), ("/foo", "/foo"), ("/foo/bar", "/foo/bar")],
                &[],
                Diff::default(),
            )
            .await?;
        }

        let diff = repo
            .diff(
                &VersionInfo::SnapshotId(initial_snap_id.clone()),
                &VersionInfo::SnapshotId(amend_snap_id.clone()),
            )
            .await?;

        assert_eq!(diff.moved_nodes.len(), 0);

        Ok(())
    }

    #[tokio_test]
    #[rstest]
    #[case::v2(SpecVersionBin::V2)]
    #[case::v3(SpecVersionBin::V3)]
    async fn rearrange_session_amend_reuse_path(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        // FIXME(ic3): the asserts on the moves in transaction logs are spec version 2
        // only: ic3 doesn't write transaction logs
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;
        let v2 = spec_version == SpecVersionBin::V2;

        // Create initial structure
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"{}")).await?;
        session
            .add_group("/foo".try_into().unwrap(), Bytes::copy_from_slice(b"{}"))
            .await?;
        session
            .add_group("/foo/bar".try_into().unwrap(), Bytes::copy_from_slice(b"{}"))
            .await?;
        let initial_snap_id = session.commit("init").execute().await?;
        if v2 {
            // Check if transaction log has no moves
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&initial_snap_id).await?;
            assert!(tx_log.moves().count() == 0);
        }

        // Check initial group creation worked
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(initial_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/foo".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/foo/bar".try_into().unwrap()).await.is_ok());

        // Rearrange session: move a node
        let mut session = repo.rearrange_session("main").await?;
        session.move_node("/foo".try_into().unwrap(), "/f".try_into().unwrap()).await?;
        let first_rearr_snap_id =
            session.commit("foo to f").max_concurrent_nodes(8).execute().await?;

        // Check if moved (and nested) groups still show up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(first_rearr_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/f".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/f/bar".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/foo/bar".try_into().unwrap()).await.is_err());
        if v2 {
            // Check if transaction log has two moves,
            // one for parent /foo -> /f
            // another for child /foo/bar -> /f/bar
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&first_rearr_snap_id).await?;
            assert!(tx_log.moves().count() == 2);
        } else {
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &first_rearr_snap_id,
                &[("/", "/"), ("/f", "/foo"), ("/f/bar", "/foo/bar")],
                &[("/foo", "/f")],
                Diff::default(),
            )
            .await?;
        }

        // Rearrange session: move node again, amend this time.
        // Reuse previous /foo path
        let mut session = repo.rearrange_session("main").await?;
        session
            .move_node("/f/bar".try_into().unwrap(), "/foo".try_into().unwrap())
            .await?;
        let first_amend_snap_id =
            session.commit("f/bar to foo").amend().execute().await?;

        // Check if moved (and nested) groups still show up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(first_amend_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/foo".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/f".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/f/bar".try_into().unwrap()).await.is_err());
        if v2 {
            // Check if transaction log has two moves,
            // one for parent /foo -> /f
            // another for child /foo/bar -> /foo
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&first_amend_snap_id).await?;
            assert!(tx_log.moves().count() == 2);
        } else {
            // in ic3 a group is its path: /foo is the same group on both sides, so
            // /f is new and /foo/bar deleted rather than moved
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &first_amend_snap_id,
                &[("/", "/"), ("/f", "/foo"), ("/foo", "/foo/bar")],
                &[],
                Diff {
                    new_groups: [Path::new("/f")?].into(),
                    deleted_groups: [Path::new("/foo/bar")?].into(),
                    ..Diff::default()
                },
            )
            .await?;
        }

        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;

        assert_eq!(ops.len(), 4);
        // Check snapshot ID lineage for amends
        assert!(matches!(
            &ops[0].1,
            UpdateType::CommitAmendedUpdate {
                previous_snap_id,
                new_snap_id,
                ..
            } if *previous_snap_id == first_rearr_snap_id && *new_snap_id == first_amend_snap_id
        ));

        if v2 {
            let diff = repo
                .diff(
                    &VersionInfo::SnapshotId(initial_snap_id.clone()),
                    &VersionInfo::SnapshotId(first_amend_snap_id.clone()),
                )
                .await?;

            assert_eq!(diff.moved_nodes.len(), 2);
        }

        Ok(())
    }

    #[tokio_test]
    #[rstest]
    #[case::v2(SpecVersionBin::V2)]
    #[case::v3(SpecVersionBin::V3)]
    async fn rearrange_session_amend_children(
        #[case] spec_version: SpecVersionBin,
    ) -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        // FIXME(ic3): the asserts on the moves in transaction logs are spec version 2
        // only: ic3 doesn't write transaction logs
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .execute()
            .await?;
        let v2 = spec_version == SpecVersionBin::V2;

        // Create initial structure.
        // We can't move node into a parent that doesn't exist yet,
        // so we create /b and /c here too.
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"{}")).await?;
        session
            .add_group("/a".try_into().unwrap(), Bytes::copy_from_slice(b"{}"))
            .await?;
        session
            .add_group("/b".try_into().unwrap(), Bytes::copy_from_slice(b"{}"))
            .await?;
        session
            .add_group("/c".try_into().unwrap(), Bytes::copy_from_slice(b"{}"))
            .await?;
        let initial_snap_id = session.commit("init").execute().await?;
        if v2 {
            // Check if transaction log has no moves
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&initial_snap_id).await?;
            assert!(tx_log.moves().count() == 0);
        }

        // Check initial group creation worked
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(initial_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/a".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/b".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/c".try_into().unwrap()).await.is_ok());

        debug!("first rearrange session");
        // Rearrange session: move `/a` node into `/b/a`
        let mut session = repo.rearrange_session("main").await?;
        session.move_node("/a".try_into().unwrap(), "/b/a".try_into().unwrap()).await?;
        let first_rearr_snap_id =
            session.commit("a to b/a").max_concurrent_nodes(8).execute().await?;

        // Check if moved (and nested) groups still show up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(first_rearr_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/b/a".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/b".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/a".try_into().unwrap()).await.is_err());
        if v2 {
            // Check if transaction log has just one move
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&first_rearr_snap_id).await?;
            assert!(tx_log.moves().count() == 1);
        } else {
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &first_rearr_snap_id,
                &[("/", "/"), ("/b", "/b"), ("/b/a", "/a"), ("/c", "/c")],
                &[("/a", "/b/a")],
                Diff::default(),
            )
            .await?;
        }

        debug!("second rearrange session");
        // Rearrange session: move another node, amend this time
        let mut session = repo.rearrange_session("main").await?;
        session.move_node("/b".try_into().unwrap(), "/d".try_into().unwrap()).await?;
        let second_amend_snap_id = session.commit("b to d").amend().execute().await?;

        // Check if moved (and nested) groups still show up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(second_amend_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/d".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/d/a".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/a".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/b".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/b/a".try_into().unwrap()).await.is_err());
        if v2 {
            // Check if transaction log has two moves
            // one for parent /b -> /d
            // another for child /a -> /d/a
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&second_amend_snap_id).await?;
            assert!(tx_log.moves().count() == 2);
        } else {
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &second_amend_snap_id,
                &[("/", "/"), ("/c", "/c"), ("/d", "/b"), ("/d/a", "/a")],
                &[("/a", "/d/a"), ("/b", "/d")],
                Diff::default(),
            )
            .await?;
        }

        debug!("third rearrange session");
        // Rearrange session: move child from one top-level node to another
        let mut session = repo.rearrange_session("main").await?;
        session.move_node("/d/a".try_into().unwrap(), "/c/e".try_into().unwrap()).await?;
        let third_amend_snap_id = session.commit("d/a to c/e").amend().execute().await?;

        // Check if moved (and nested) groups still show up properly after commit
        let session = repo
            .readonly_session(&VersionInfo::SnapshotId(third_amend_snap_id.clone()))
            .await?;
        assert!(session.get_group(&"/c/e".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/d".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/c".try_into().unwrap()).await.is_ok());
        assert!(session.get_group(&"/d/a".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/a".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/b".try_into().unwrap()).await.is_err());
        assert!(session.get_group(&"/b/a".try_into().unwrap()).await.is_err());
        // Check if transaction log has just two moves
        // one for /b -> /d
        // another for /a -> /c/e
        //   /a -> /d/a -> /c/e is a collapsed move
        if v2 {
            let tx_log =
                repo.asset_manager.fetch_transaction_log(&third_amend_snap_id).await?;
            assert!(tx_log.moves().count() == 2);
        } else {
            assert_groups_moved(
                &repo,
                &initial_snap_id,
                &third_amend_snap_id,
                &[("/", "/"), ("/c", "/c"), ("/c/e", "/a"), ("/d", "/b")],
                &[("/a", "/c/e"), ("/b", "/d")],
                Diff::default(),
            )
            .await?;
        }

        let (stream, _) = repo.ops_log().await?;
        let ops: Vec<_> = stream.try_collect().await?;
        assert_eq!(ops.len(), 5);

        if v2 {
            // ic3 diffs are net changes: from the empty initial snapshot every node
            // is new, so the net moves are checked from `initial_snap_id` above
            let diff = repo
                .diff(
                    &VersionInfo::SnapshotId(Snapshot::INITIAL_SNAPSHOT_ID),
                    &VersionInfo::SnapshotId(third_amend_snap_id.clone()),
                )
                .await?;

            assert_eq!(diff.moved_nodes.len(), 2);
        }

        Ok(())
    }

    #[tokio_test]
    async fn test_ic3_merge_batch_source_error_classification() {
        let source = SnapshotId::random();

        let join = {
            let handle = tokio::spawn(std::future::pending::<()>());
            handle.abort();
            handle.await.expect_err("an aborted task fails")
        };
        let panicked = {
            let handle = tokio::spawn(async { panic!("decode failed") });
            handle.await.expect_err("a panicked task fails")
        };
        let acquire = {
            let semaphore = tokio::sync::Semaphore::new(0);
            semaphore.close();
            semaphore.acquire().await.expect_err("a closed semaphore fails")
        };
        let passed_through = [
            RepositoryErrorKind::StorageError(StorageErrorKind::Throttled {
                code: "SlowDown".to_string(),
                message: "slow down".to_string(),
            }),
            RepositoryErrorKind::ConcurrencyError(join),
            RepositoryErrorKind::AcquireError(acquire),
            RepositoryErrorKind::IOError(std::io::Error::other("io")),
            RepositoryErrorKind::PoisonLock,
            RepositoryErrorKind::SnapshotNotFound { id: source.clone() },
        ];
        for kind in passed_through {
            let expected = kind.to_string();
            let err = batch_source_failed(RepositoryError::capture(kind), &source);
            assert!(
                !matches!(err.kind, RepositoryErrorKind::MergeBatchSourceFailed { .. }),
                "{expected} should pass through, got {}",
                err.kind
            );
            assert_eq!(err.kind.to_string(), expected);
        }

        let wrapped = [
            RepositoryErrorKind::FormatError(
                IcechunkFormatErrorKind::InvalidMagicNumbers,
            ),
            RepositoryErrorKind::StorageError(StorageErrorKind::ObjectNotFound),
            RepositoryErrorKind::MergeResolverError("resolver".to_string()),
            RepositoryErrorKind::ConcurrencyError(panicked),
            RepositoryErrorKind::SnapshotNotFound { id: SnapshotId::random() },
        ];
        for kind in wrapped {
            let expected = kind.to_string();
            let err = batch_source_failed(RepositoryError::capture(kind), &source);
            match err.kind {
                RepositoryErrorKind::MergeBatchSourceFailed { source_snapshot, kind } => {
                    assert_eq!(source_snapshot, source);
                    assert_eq!(kind.to_string(), expected);
                }
                other => panic!("{expected} should be wrapped, got {other}"),
            }
        }
    }

    /// Without list permission, S3 and GCS answer a read of the missing V1 ref with
    /// 403 instead of 404. Any error from the V1 check must not fail the open of a
    /// V2 repo whose `repo` object reads fine.
    #[tokio_test]
    async fn test_open_ignores_v1_check_error() -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;

        let settings = storage.default_settings().await?;
        let labels = AttributionLabels::from(&Attribution::default());
        storage
            .put_object(
                &StorageContext::without_node(&settings, &labels),
                "refs/branch.main/ref.json",
                Bytes::from_static(b"unreadable"),
                None,
                Vec::new(),
                storage::WriteHint::default(),
            )
            .await?;

        let repo = Repository::open(storage).execute().await?;
        assert_eq!(repo.spec_version(), SpecVersionBin::V2);
        Ok(())
    }

    /// `AncestryIteratorV2::it` borrows from the `RepoInfo` behind
    /// `_repo_info`, so the iterator must be dropped while that `RepoInfo` is
    /// still alive. When the struct holds the last strong `Arc`, a wrong field
    /// order frees the `RepoInfo` first and the iterator is dropped holding
    /// dangling borrows.
    #[test]
    fn test_ancestry_iterator_v2_drops_iterator_before_repo_info() {
        use std::sync::{
            Weak,
            atomic::{AtomicBool, Ordering},
        };

        /// Stands in for the borrowing iterator: on drop, it records whether the
        /// `RepoInfo` it would borrow from is still alive.
        struct DropProbe {
            repo_info: Weak<RepoInfo>,
            repo_info_alive_at_drop: Arc<AtomicBool>,
        }
        impl Iterator for DropProbe {
            type Item = RepositoryResult<SnapshotInfo>;
            fn next(&mut self) -> Option<Self::Item> {
                None
            }
        }
        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.repo_info_alive_at_drop
                    .store(self.repo_info.upgrade().is_some(), Ordering::SeqCst);
            }
        }

        let snapshot = SnapshotInfo {
            id: SnapshotId::random(),
            parent_id: None,
            flushed_at: Utc::now(),
            message: "initial".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };
        let snapshot_id = snapshot.id.clone();
        let repo_info = Arc::new(RepoInfo::initial(
            SpecVersionBin::V2,
            snapshot,
            100,
            None::<&()>,
            None,
        ));

        // The real constructor works and yields the initial snapshot.
        let ancestry: Vec<_> =
            AncestryIteratorV2::new(Arc::clone(&repo_info), &snapshot_id)
                .unwrap()
                .map(|s| s.unwrap().id)
                .collect();
        assert_eq!(ancestry, vec![snapshot_id.clone()]);

        // Swap in the probe so the drop order is observable, and make the
        // iterator hold the only strong reference to the RepoInfo.
        let alive = Arc::new(AtomicBool::new(false));
        let mut iter =
            AncestryIteratorV2::new(Arc::clone(&repo_info), &snapshot_id).unwrap();
        iter.it = Box::new(DropProbe {
            repo_info: Arc::downgrade(&repo_info),
            repo_info_alive_at_drop: Arc::clone(&alive),
        });
        drop(repo_info);

        drop(iter);
        assert!(
            alive.load(Ordering::SeqCst),
            "AncestryIteratorV2 freed its RepoInfo before dropping the iterator that borrows from it"
        );
    }

    /// Creates an Icechunk 3 repository whose `recent` misses its newest version,
    /// which created the tag `later`. The tip of `main`.
    async fn stale_recent_repo(
        storage: &Arc<dyn Storage + Send + Sync>,
    ) -> Result<SnapshotId, Box<dyn Error>> {
        let repo = Repository::create(Arc::clone(storage))
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), Bytes::copy_from_slice(b"{}")).await?;
        let tip = session.commit("theirs").execute().await?;
        let stale = recent_bytes(storage.as_ref()).await?;
        repo.create_tag("later", &tip).await?;
        put_recent(storage.as_ref(), stale).await?;
        Ok(tip)
    }

    #[tokio_test]
    async fn recent_mode_writes_are_safe() -> Result<(), Box<dyn Error>> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let theirs = stale_recent_repo(&storage).await?;
        let repo = Repository::open(Arc::clone(&storage))
            .freshness(Freshness::Recent)
            .execute()
            .await?;
        assert!(!repo.list_tags().await?.contains("later"));
        let mut session = repo.writable_session("main").await?;
        session.add_group("/mine".try_into()?, Bytes::copy_from_slice(b"{}")).await?;
        let mine = session.commit("mine").execute().await?;

        let current = Repository::open(storage).execute().await?;
        assert!(current.list_tags().await?.contains("later"));
        let history: Vec<SnapshotId> = current
            .ancestry(&VersionInfo::BranchTipRef("main".to_string()))
            .await?
            .map_ok(|snap| snap.id)
            .try_collect()
            .await?;
        assert_eq!(history[..2], [mine, theirs]);
        Ok(())
    }

    #[cfg(feature = "object-store-fs")]
    #[tokio_test]
    async fn freshness_survives_serialization() -> Result<(), Box<dyn Error>> {
        // in-memory storage doesn't keep its objects across serialization
        let dir = TempDir::new()?;
        let storage = crate::new_local_filesystem_storage(dir.path()).await?;
        stale_recent_repo(&storage).await?;
        // without conditional updates `recent` can lag, so both read the current
        // version from this storage
        for freshness in [Freshness::Recent, Freshness::Current] {
            let repo = Repository::open(Arc::clone(&storage))
                .freshness(freshness)
                .execute()
                .await?;
            let repo = Repository::from_bytes(&repo.as_bytes()?)?;
            assert_eq!(repo.asset_manager().freshness(), freshness);
            assert!(repo.list_tags().await?.contains("later"), "{freshness:?}");
        }
        Ok(())
    }

    /// The messages of the events logged on the thread it is the default of.
    #[derive(Debug, Clone, Default)]
    struct Messages(Arc<std::sync::Mutex<Vec<String>>>);

    impl Messages {
        fn containing(&self, text: &str) -> usize {
            self.0.lock().unwrap().iter().filter(|m| m.contains(text)).count()
        }
    }

    impl tracing::Subscriber for Messages {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Message<'a>(&'a mut String);
            impl tracing::field::Visit for Message<'_> {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        *self.0 = format!("{value:?}");
                    }
                }
            }
            let mut message = String::new();
            event.record(&mut Message(&mut message));
            self.0.lock().unwrap().push(message);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// Answers the capability calls, forwards everything else.
    #[derive(Debug)]
    struct Capabilities {
        minimum: SpecVersionBin,
        conditional_updates: bool,
    }

    #[async_trait::async_trait]
    impl Intercept for Capabilities {
        async fn minimum_spec_version(
            &self,
            _: &(dyn Storage + Send + Sync),
        ) -> storage::StorageResult<SpecVersionBin> {
            Ok(self.minimum)
        }

        async fn supports_conditional_updates(
            &self,
            _: &(dyn Storage + Send + Sync),
        ) -> storage::StorageResult<bool> {
            Ok(self.conditional_updates)
        }
    }

    fn capability_storage_over(
        backend: Arc<dyn Storage + Send + Sync>,
        minimum: SpecVersionBin,
        conditional_updates: bool,
    ) -> Arc<dyn Storage + Send + Sync> {
        InterceptingStorage::new(
            backend,
            Arc::new(Capabilities { minimum, conditional_updates }),
        )
    }

    async fn capability_storage(
        minimum: SpecVersionBin,
        conditional_updates: bool,
    ) -> Result<Arc<dyn Storage + Send + Sync>, Box<dyn Error>> {
        Ok(capability_storage_over(
            new_in_memory_storage().await?,
            minimum,
            conditional_updates,
        ))
    }

    #[tokio_test]
    async fn storage_refuses_spec_versions_below_its_minimum()
    -> Result<(), Box<dyn Error>> {
        let storage = capability_storage(SpecVersionBin::V3, false).await?;
        for version in [SpecVersionBin::V1, SpecVersionBin::V2] {
            let err = Repository::create(Arc::clone(&storage))
                .spec_version(version)
                .execute()
                .await
                .expect_err("below the minimum");
            assert!(
                matches!(
                    err.kind,
                    RepositoryErrorKind::SpecVersionBelowStorageMinimum {
                        found,
                        minimum: SpecVersionBin::V3,
                    } if found == version
                ),
                "{err}"
            );
            assert!(
                err.kind.to_string().starts_with(&format!(
                    "this storage holds only repositories of spec version 3 or later, and this repository is spec version {}. Upgrade it first",
                    version as u8
                )),
                "{err}"
            );
        }
        Repository::create(storage).spec_version(SpecVersionBin::V3).execute().await?;
        Ok(())
    }

    #[tokio_test]
    async fn open_refuses_existing_repositories_below_the_minimum()
    -> Result<(), Box<dyn Error>> {
        for version in [SpecVersionBin::V1, SpecVersionBin::V2] {
            let backend = new_in_memory_storage().await?;
            Repository::create(Arc::clone(&backend))
                .spec_version(version)
                .execute()
                .await?;
            let storage = capability_storage_over(backend, SpecVersionBin::V3, false);
            let err = Repository::open(Arc::clone(&storage))
                .execute()
                .await
                .expect_err("below the minimum");
            assert!(
                matches!(
                    err.kind,
                    RepositoryErrorKind::SpecVersionBelowStorageMinimum {
                        found,
                        minimum: SpecVersionBin::V3,
                    } if found == version
                ),
                "{err}"
            );
            let err = Repository::open_or_create(storage)
                .execute()
                .await
                .expect_err("below the minimum");
            assert!(
                matches!(
                    err.kind,
                    RepositoryErrorKind::SpecVersionBelowStorageMinimum { .. }
                ),
                "{err}"
            );
        }
        Ok(())
    }

    #[tokio_test]
    async fn no_conditional_updates_warns_once_per_open_or_create_below_spec_version_3()
    -> Result<(), Box<dyn Error>> {
        const LOST: &str = "repository can be lost";
        for version in [SpecVersionBin::V1, SpecVersionBin::V2] {
            let messages = Messages::default();
            let _guard = tracing::subscriber::set_default(messages.clone());
            let warning = format!(
                "concurrent commits to this spec version {} repository can be lost",
                version as u8
            );
            let storage = capability_storage(SpecVersionBin::V1, false).await?;
            Repository::create(Arc::clone(&storage))
                .spec_version(version)
                .execute()
                .await?;
            assert_eq!(messages.containing(&warning), 1, "create {version:?}");
            Repository::open(Arc::clone(&storage)).execute().await?;
            assert_eq!(messages.containing(&warning), 2, "open {version:?}");
            Repository::open_or_create(storage).execute().await?;
            assert_eq!(messages.containing(&warning), 3, "open_or_create {version:?}");
            assert_eq!(messages.containing(LOST), 3, "{version:?}");
        }

        let messages = Messages::default();
        let _guard = tracing::subscriber::set_default(messages.clone());
        let storage = capability_storage(SpecVersionBin::V1, false).await?;
        Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        Repository::open(storage).execute().await?;
        assert_eq!(messages.containing(LOST), 0, "spec version 3");

        // Only the capability decides, not the setting.
        let unconditional = RepositoryConfig {
            storage: Some(storage::Settings {
                unsafe_use_conditional_update: Some(false),
                ..storage::Settings::default()
            }),
            ..RepositoryConfig::default()
        };
        let storage = capability_storage(SpecVersionBin::V1, true).await?;
        Repository::create(Arc::clone(&storage))
            .config(unconditional.clone())
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        Repository::open(storage).config(unconditional).execute().await?;
        assert_eq!(messages.containing(LOST), 0, "with conditional updates");
        Ok(())
    }
}
