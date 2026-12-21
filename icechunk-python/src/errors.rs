use icechunk::{
    StorageError,
    format::{
        IcechunkFormatError, IcechunkFormatErrorKind,
        manifest::{VirtualReferenceError, VirtualReferenceErrorKind},
        v3::V3Error,
    },
    ic3::{
        InvalidInput,
        merge::resolver::{UnresolvedConflict, moves_description},
    },
    migrations::{MigrationError, MigrationErrorKind},
    ops::{gc::GCError, manifests::ManifestOpsError},
    refs::RefErrorKind,
    repository::{RepositoryError, RepositoryErrorKind},
    session::{SessionError, SessionErrorKind},
    storage::StorageErrorKind,
    store::{KeyNotFoundError, StoreError, StoreErrorKind},
};
use miette::{Diagnostic, GraphicalReportHandler};
use pyo3::{
    PyErr,
    conversion::IntoPyObjectExt as _,
    exceptions::{PyException, PyKeyError, PyValueError},
    prelude::*,
    sync::PyOnceLock,
    types::{PyDict, PyTuple},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{conflicts::PyConflict, impl_exception_pickle_state, merge::split_cause};

/// A simple wrapper around the `StoreError` to make it easier to convert to a `PyErr`
///
/// When you use the ? operator, the error is coerced. But if you return the value it is not.
/// So for now we just use the extra operation to get the coercion instead of manually mapping
/// the errors where this is returned from a python class
#[expect(clippy::enum_variant_names)]
#[derive(Debug, Error, Diagnostic)]
#[expect(dead_code)]
pub(crate) enum PyIcechunkStoreError {
    #[error(transparent)]
    StorageError(StorageError),
    #[error(transparent)]
    StoreError(StoreError),
    #[error(transparent)]
    RepositoryError(#[from] RepositoryError),
    #[error(transparent)]
    MigrationError(#[from] MigrationError),
    #[error("session error: {0}")]
    SessionError(SessionError),
    #[error(transparent)]
    IcechunkFormatError(#[from] IcechunkFormatError),
    #[error(transparent)]
    GCError(#[from] GCError),
    #[error(transparent)]
    ManifestOpsError(#[from] ManifestOpsError),
    #[error(transparent)]
    VirtualReferenceError(#[from] VirtualReferenceError),
    #[error("{0}")]
    PyKeyError(String),
    #[error("{0}")]
    PyValueError(String),
    #[error(transparent)]
    PyError(#[from] PyErr),
    #[error("{0}")]
    PickleError(String),
    #[error("{0}")]
    UnkownError(String),
}

impl From<StoreError> for PyIcechunkStoreError {
    fn from(error: StoreError) -> Self {
        PyIcechunkStoreError::StoreError(error)
    }
}

impl From<SessionError> for PyIcechunkStoreError {
    fn from(error: SessionError) -> Self {
        PyIcechunkStoreError::SessionError(error)
    }
}

/// Stable machine-readable identifiers stamped on every raised exception as
/// its `kind` attribute. Mirrored by `icechunk.ErrorKind`; a test asserts both
/// sides stay in sync. Adding a code is non-breaking, renaming one is not.
pub(crate) mod codes {
    macro_rules! error_kinds {
        ($($name:ident => $s:literal),* $(,)?) => {
            $(pub(crate) const $name: &str = $s;)*
            pub(crate) const ALL: &[&str] = &[$($s),*];
        };
    }

    error_kinds! {
        // conflicts
        COMMIT_CONFLICT => "commit-conflict",
        BRANCH_UPDATE_CONFLICT => "branch-update-conflict",
        REBASE_FAILED => "rebase-failed",
        REBASE_NOT_AVAILABLE => "rebase-not-available",
        CONFIG_UPDATED => "config-updated",
        REPO_INFO_UPDATED => "repo-info-updated",
        UPDATE_ATTEMPTS_EXHAUSTED => "update-attempts-exhausted",
        GC_DELETES_FAILING => "gc-deletes-failing",
        // branch merges
        MERGE_CONFLICTS_UNRESOLVED => "merge-conflicts-unresolved",
        MERGE_BASE_AMBIGUOUS => "merge-base-ambiguous",
        MERGE_HISTORY_MISSING => "merge-history-missing",
        MERGE_INDEX_CONFLICT => "merge-index-conflict",
        INVALID_MERGE_RESOLUTION => "invalid-merge-resolution",
        MERGE_RESOLVER_FAILED => "merge-resolver-failed",
        MERGE_ATTEMPTS_EXHAUSTED => "merge-attempts-exhausted",
        MERGE_BATCH_ABORTED => "merge-batch-aborted",
        MERGE_BATCH_WRONG_BASE => "merge-batch-wrong-base",
        MERGE_BATCH_BASE_NOT_IN_BRANCH => "merge-batch-base-not-in-branch",
        MERGE_BATCH_DUPLICATE_SOURCE => "merge-batch-duplicate-source",
        INVALID_SQUASH_ONTO => "invalid-squash-onto",
        // not found
        NODE_NOT_FOUND => "node-not-found",
        ANCESTOR_NODE_NOT_FOUND => "ancestor-node-not-found",
        CHUNK_NOT_FOUND => "chunk-not-found",
        KEY_NOT_FOUND => "key-not-found",
        SNAPSHOT_NOT_FOUND => "snapshot-not-found",
        NO_SNAPSHOT_AT_TIME => "no-snapshot-at-time",
        REF_NOT_FOUND => "ref-not-found",
        BRANCH_NOT_FOUND => "branch-not-found",
        TAG_NOT_FOUND => "tag-not-found",
        REPOSITORY_NOT_FOUND => "repository-not-found",
        MANIFEST_INFO_NOT_FOUND => "manifest-info-not-found",
        // already exists
        NODE_ALREADY_EXISTS => "node-already-exists",
        BRANCH_ALREADY_EXISTS => "branch-already-exists",
        TAG_ALREADY_EXISTS => "tag-already-exists",
        TAG_PREVIOUSLY_DELETED => "tag-previously-deleted",
        MOVE_WONT_OVERWRITE => "move-wont-overwrite",
        // read only
        READ_ONLY_SESSION => "read-only-session",
        READ_ONLY_STORE => "read-only-store",
        READ_ONLY_STORAGE => "read-only-storage",
        READ_ONLY_REPOSITORY => "read-only-repository",
        // invalid input
        INVALID_KEY => "invalid-key",
        INVALID_CHUNK_INDEX => "invalid-chunk-index",
        ZERO_LENGTH_CHUNK => "zero-length-chunk",
        INVALID_MANIFEST_SPLIT_INDEX => "invalid-manifest-split-index",
        INVALID_REF_TYPE => "invalid-ref-type",
        INVALID_REF_NAME => "invalid-ref-name",
        INVALID_SNAPSHOT_ID => "invalid-snapshot-id",
        INVALID_PATH => "invalid-path",
        BAD_KEY_PREFIX => "bad-key-prefix",
        BAD_METADATA => "bad-metadata",
        BAD_PREFIX => "bad-prefix",
        NOT_AN_ARRAY => "not-an-array",
        NOT_A_GROUP => "not-a-group",
        INVALID_BYTE_RANGE => "invalid-byte-range",
        INVALID_COMMIT_CONFIGURATION => "invalid-commit-configuration",
        INVALID_ARRAY_METADATA => "invalid-array-metadata",
        INVALID_QUERY => "invalid-query",
        INVALID_INDEX_OPERATION => "invalid-index-operation",
        STRICT_INDEX_VIOLATION => "strict-index-violation",
        INVALID_FEATURE_FLAG => "invalid-feature-flag",
        INVALID_VIRTUAL_REF => "invalid-virtual-ref",
        INVALID_CREDENTIALS => "invalid-credentials",
        NO_CONTAINER_FOR_VIRTUAL_CHUNK => "no-container-for-virtual-chunk",
        UNAUTHORIZED_VIRTUAL_CHUNK_CONTAINER => "unauthorized-virtual-chunk-container",
        EMPTY_PREFIX_CREATION => "empty-prefix-creation",
        PARENT_DIRECTORY_NOT_CLEAN => "parent-directory-not-clean",
        BAD_SNAPSHOT_CHAIN_FOR_DIFF => "bad-snapshot-chain-for-diff",
        // session/repository state
        COMMIT_NOT_ALLOWED => "commit-not-allowed",
        MERGE_NOT_ALLOWED => "merge-not-allowed",
        CANNOT_FORK_READ_ONLY_SESSION => "cannot-fork-read-only-session",
        NOT_A_DETACHED_SESSION => "not-a-detached-session",
        REARRANGE_SESSION_ONLY => "rearrange-session-only",
        NON_REARRANGE_SESSION => "non-rearrange-session",
        MOVE_INTO_SELF_OR_DESCENDANT => "move-into-self-or-descendant",
        MOVE_DESTINATION_PARENT_MISSING => "move-destination-parent-missing",
        MOVE_DESTINATION_PARENT_NOT_GROUP => "move-destination-parent-not-group",
        NO_CHANGES_TO_COMMIT => "no-changes-to-commit",
        NO_AMEND_FOR_INITIAL_COMMIT => "no-amend-for-initial-commit",
        NOT_ON_BRANCH => "not-on-branch",
        NO_SNAPSHOT => "no-snapshot",
        CANNOT_DELETE_MAIN => "cannot-delete-main",
        UNCOMMITTED_CHANGES => "uncommitted-changes",
        MERGE_FAILED => "merge-failed",
        NOT_ALLOWED => "not-allowed",
        UNIMPLEMENTED => "unimplemented",
        REBASE_TX_LOG_PRUNED => "rebase-tx-log-pruned",
        FEATURE_FLAG_DISABLED => "feature-flag-disabled",
        TAG_ERROR => "tag-error",
        INVALID_REPOSITORY_MIGRATION => "invalid-repository-migration",
        UPGRADE_UNFINISHED => "upgrade-unfinished",
        CREATION_UNFINISHED => "creation-unfinished",
        UPGRADE_ALREADY_UPGRADED => "upgrade-already-upgraded",
        UPGRADE_INVALID_NODE_METADATA => "upgrade-invalid-node-metadata",
        UPGRADE_STALE_CONVERSION => "upgrade-stale-conversion",
        UPGRADE_MISSING_OBJECT => "upgrade-missing-object",
        UPGRADE_DAMAGED_SNAPSHOT => "upgrade-damaged-snapshot",
        UPGRADE_CHECK_MISMATCH => "upgrade-check-mismatch",
        UPGRADE_ALREADY_SWITCHED => "upgrade-already-switched",
        UPGRADE_CONDITIONAL_WRITES_DISABLED => "upgrade-conditional-writes-disabled",
        UPGRADE_OTHER_WRITER => "upgrade-other-writer",
        UPGRADE_WRITE_AFTER_SWITCH => "upgrade-write-after-switch",
        UPGRADE_METADATA_UPDATES_DISABLED => "upgrade-metadata-updates-disabled",
        UPGRADE_INVALID_METADATA => "upgrade-invalid-metadata",
        UPGRADE_MISSING_OPS_LOG => "upgrade-missing-ops-log",
        UPGRADE_DISCARD_FAILED => "upgrade-discard-failed",
        NOT_UPGRADED => "not-upgraded",
        CLEANUP_DELETES_FAILING => "cleanup-deletes-failing",
        // storage / environment
        OBJECT_NOT_FOUND => "object-not-found",
        ACCESS_DENIED => "access-denied",
        OBJECT_STORE => "object-store",
        IO => "io",
        STORAGE_CONFIG => "storage-config",
        CANNOT_PARSE_URL => "cannot-parse-url",
        BAD_REDIRECT => "bad-redirect",
        SEMAPHORE_ACQUIRE => "semaphore-acquire",
        THROTTLED => "throttled",
        DIRECTORY_FSYNC_UNSUPPORTED => "directory-fsync-unsupported",
        UPDATE_OUTCOME_UNKNOWN => "update-outcome-unknown",
        UPDATE_NOT_APPLIED => "update-not-applied",
        CATALOG_UNAVAILABLE => "catalog-unavailable",
        STORAGE_OTHER => "storage-other",
        VIRTUAL_CHUNK_FETCH => "virtual-chunk-fetch",
        VIRTUAL_CHUNK_MODIFIED => "virtual-chunk-modified",
        INVALID_OBJECT_SIZE => "invalid-object-size",
        // format
        SERIALIZATION => "serialization",
        DESERIALIZATION => "deserialization",
        CONFIG_DESERIALIZATION => "config-deserialization",
        INVALID_FILE_FORMAT => "invalid-file-format",
        UNSUPPORTED_SPEC_VERSION => "unsupported-spec-version",
        SPEC_VERSION_BELOW_STORAGE_MINIMUM => "spec-version-below-storage-minimum",
        UNSUPPORTED_OPERATION_FOR_VERSION => "unsupported-operation-for-version",
        UNSUPPORTED_INDEX => "unsupported-index",
        SNAPSHOT_TIMESTAMP => "snapshot-timestamp",
        DUPLICATE_SNAPSHOT_ID => "duplicate-snapshot-id",
        CATALOG_CORRUPTED => "catalog-corrupted",
        // internal
        CONCURRENCY => "concurrency",
        FLUSH => "flush",
        PARTIAL_VALUES_PANIC => "partial-values-panic",
        CONFLICTING_PATH_NOT_FOUND => "conflicting-path-not-found",
        INCONSISTENT_MANIFESTS => "inconsistent-manifests",
        POISON_LOCK => "poison-lock",
        PICKLE => "pickle",
        UNKNOWN => "unknown",
    }
}

enum Classified {
    Conflict {
        expected_parent: Option<String>,
        actual_parent: Option<String>,
        code: &'static str,
    },
    RebaseFailed {
        snapshot: String,
        conflicts: Vec<PyConflict>,
    },
    RebaseConflicts {
        snapshot: String,
        conflicts: Vec<UnresolvedConflict>,
    },
    MergeFailed {
        source_snapshot: String,
        target_snapshot: String,
        conflicts: Vec<UnresolvedConflict>,
        code: &'static str,
    },
    /// `class` names a class in `icechunk._exceptions`; `None` is the
    /// Rust-defined `IcechunkError` root.
    Class {
        class: Option<&'static str>,
        code: &'static str,
    },
}

fn class(class: &'static str, code: &'static str) -> Classified {
    Classified::Class { class: Some(class), code }
}

fn general(code: &'static str) -> Classified {
    Classified::Class { class: None, code }
}

// The `Kind` enums in the core crates are mostly #[non_exhaustive], which
// forces the `_ => unknown` arms below from this crate.
fn classify_session(kind: &SessionErrorKind) -> Classified {
    use SessionErrorKind as K;
    match kind {
        K::RepositoryError(k) => classify_repository(k),
        K::StorageError(k) => classify_storage(k),
        K::FormatError(k) => classify_format(k),
        K::VirtualReferenceError(k) => classify_virtual_ref(k),
        K::RefError(k) => classify_ref(k),
        K::ReadOnlySession => class("ReadOnlyError", codes::READ_ONLY_SESSION),
        K::CommitNotAllowed => class("SessionStateError", codes::COMMIT_NOT_ALLOWED),
        K::MergeNotAllowed => class("SessionStateError", codes::MERGE_NOT_ALLOWED),
        K::CannotForkReadOnlySession => {
            class("SessionStateError", codes::CANNOT_FORK_READ_ONLY_SESSION)
        }
        K::NotADetachedSession => {
            class("SessionStateError", codes::NOT_A_DETACHED_SESSION)
        }
        K::RearrangeSessionOnly => {
            class("SessionStateError", codes::REARRANGE_SESSION_ONLY)
        }
        K::NonRearrangeSession => {
            class("SessionStateError", codes::NON_REARRANGE_SESSION)
        }
        K::MoveWontOverwrite(_) => {
            class("AlreadyExistsError", codes::MOVE_WONT_OVERWRITE)
        }
        K::MoveIntoSelfOrDescendant { .. } => {
            class("SessionStateError", codes::MOVE_INTO_SELF_OR_DESCENDANT)
        }
        K::MoveDestinationParentMissing { .. } => {
            class("SessionStateError", codes::MOVE_DESTINATION_PARENT_MISSING)
        }
        K::MoveDestinationParentNotGroup { .. } => {
            class("SessionStateError", codes::MOVE_DESTINATION_PARENT_NOT_GROUP)
        }
        K::SnapshotNotFound { .. } => {
            class("SnapshotNotFoundError", codes::SNAPSHOT_NOT_FOUND)
        }
        K::AncestorNodeNotFound { .. } => {
            class("NodeNotFoundError", codes::ANCESTOR_NODE_NOT_FOUND)
        }
        K::NodeNotFound { .. } => class("NodeNotFoundError", codes::NODE_NOT_FOUND),
        K::NotAnArray { .. } => class("InvalidInputError", codes::NOT_AN_ARRAY),
        K::NotAGroup { .. } => class("InvalidInputError", codes::NOT_A_GROUP),
        K::AlreadyExists { .. } => {
            class("AlreadyExistsError", codes::NODE_ALREADY_EXISTS)
        }
        K::NoChangesToCommit => class("SessionStateError", codes::NO_CHANGES_TO_COMMIT),
        K::InvalidSnapshotTimestampOrdering { .. }
        | K::InvalidSnapshotTimestamp { .. } => {
            class("FormatError", codes::SNAPSHOT_TIMESTAMP)
        }
        K::OtherFlushError => class("InternalError", codes::FLUSH),
        K::ConcurrencyError(_) => class("InternalError", codes::CONCURRENCY),
        K::Conflict { expected_parent, actual_parent } => Classified::Conflict {
            expected_parent: expected_parent.as_ref().map(|s| s.to_string()),
            actual_parent: actual_parent.as_ref().map(|s| s.to_string()),
            code: codes::COMMIT_CONFLICT,
        },
        K::RebaseFailed { snapshot, conflicts } => Classified::RebaseFailed {
            snapshot: snapshot.to_string(),
            conflicts: conflicts.iter().map(PyConflict::from).collect(),
        },
        K::RebaseConflicts { snapshot, conflicts } => Classified::RebaseConflicts {
            snapshot: snapshot.to_string(),
            conflicts: conflicts.clone(),
        },
        K::RebaseNotAvailableInIc3 => general(codes::REBASE_NOT_AVAILABLE),
        K::InvalidInput(input) => classify_invalid_input(input),
        K::Unsupported(_) | K::RequiresSpecVersion3 { .. } => {
            class("FormatError", codes::UNSUPPORTED_OPERATION_FOR_VERSION)
        }
        K::UnsupportedIndex { .. } => class("FormatError", codes::UNSUPPORTED_INDEX),
        K::MissingPrunedAncestorTxLog { .. } => {
            class("SessionStateError", codes::REBASE_TX_LOG_PRUNED)
        }
        K::JsonSerializationError(_) | K::SerializationError(_) => {
            class("FormatError", codes::SERIALIZATION)
        }
        K::DeserializationError(_) => class("FormatError", codes::DESERIALIZATION),
        K::ConflictingPathNotFound(_) => {
            class("InternalError", codes::CONFLICTING_PATH_NOT_FOUND)
        }
        K::InvalidIndex { .. } => class("InvalidInputError", codes::INVALID_CHUNK_INDEX),
        K::ZeroLengthChunk { .. } => class("InvalidInputError", codes::ZERO_LENGTH_CHUNK),
        K::InvalidIndexForSplitManifests { .. } => {
            class("InvalidInputError", codes::INVALID_MANIFEST_SPLIT_INDEX)
        }
        K::BadSnapshotChainForDiff => {
            class("InvalidInputError", codes::BAD_SNAPSHOT_CHAIN_FOR_DIFF)
        }
        K::NoAmendForInitialCommit => {
            class("SessionStateError", codes::NO_AMEND_FOR_INITIAL_COMMIT)
        }
        K::ManifestCreationError(inner) => classify_session(inner.kind()),
        K::ManifestsInconsistencyError { .. } => {
            class("InternalError", codes::INCONSISTENT_MANIFESTS)
        }
        K::SessionMerge(_) => class("SessionStateError", codes::MERGE_FAILED),
        K::InvalidByteRange { .. } => {
            class("InvalidInputError", codes::INVALID_BYTE_RANGE)
        }
        K::InvalidCommitConfiguration { .. } => {
            class("InvalidInputError", codes::INVALID_COMMIT_CONFIGURATION)
        }
        _ => general(codes::UNKNOWN),
    }
}

fn classify_repository(kind: &RepositoryErrorKind) -> Classified {
    use RepositoryErrorKind as K;
    match kind {
        K::StorageError(k) => classify_storage(k),
        K::FormatError(k) => classify_format(k),
        K::Ref(k) => classify_ref(k),
        K::SnapshotNotFound { .. } => {
            class("SnapshotNotFoundError", codes::SNAPSHOT_NOT_FOUND)
        }
        K::ClockDrift { .. } => class("FormatError", codes::SNAPSHOT_TIMESTAMP),
        K::InvalidAsOfSpec { .. } => {
            class("SnapshotNotFoundError", codes::NO_SNAPSHOT_AT_TIME)
        }
        K::InvalidSnapshotId(_) => class("InvalidInputError", codes::INVALID_SNAPSHOT_ID),
        K::Tag(_) => class("SessionStateError", codes::TAG_ERROR),
        K::ParentDirectoryNotClean => {
            class("InvalidInputError", codes::PARENT_DIRECTORY_NOT_CLEAN)
        }
        K::EmptyPrefixCreation => {
            class("InvalidInputError", codes::EMPTY_PREFIX_CREATION)
        }
        K::RepositoryDoesntExist => {
            class("RepositoryNotFoundError", codes::REPOSITORY_NOT_FOUND)
        }
        K::SerializationError(_) => class("FormatError", codes::SERIALIZATION),
        K::DeserializationError(_) => class("FormatError", codes::DESERIALIZATION),
        K::ConflictingPathNotFound(_) => {
            class("InternalError", codes::CONFLICTING_PATH_NOT_FOUND)
        }
        K::ConfigDeserializationError(_) => {
            class("FormatError", codes::CONFIG_DESERIALIZATION)
        }
        K::ConfigWasUpdated => Classified::Conflict {
            expected_parent: None,
            actual_parent: None,
            code: codes::CONFIG_UPDATED,
        },
        K::Conflict { expected_parent, actual_parent } => Classified::Conflict {
            expected_parent: expected_parent.as_ref().map(|s| s.to_string()),
            actual_parent: actual_parent.as_ref().map(|s| s.to_string()),
            code: codes::BRANCH_UPDATE_CONFLICT,
        },
        K::RepoInfoUpdated => Classified::Conflict {
            expected_parent: None,
            actual_parent: None,
            code: codes::REPO_INFO_UPDATED,
        },
        K::IOError(_) => class("StorageError", codes::IO),
        K::ConcurrencyError(_) => class("InternalError", codes::CONCURRENCY),
        K::AcquireError(_) => class("StorageError", codes::SEMAPHORE_ACQUIRE),
        K::CannotDeleteMain => class("SessionStateError", codes::CANNOT_DELETE_MAIN),
        K::ReadonlyStorage(_) => class("ReadOnlyError", codes::READ_ONLY_STORAGE),
        K::ReadonlyRepository(_) => class("ReadOnlyError", codes::READ_ONLY_REPOSITORY),
        K::NoAmendForInitialCommit => {
            class("SessionStateError", codes::NO_AMEND_FOR_INITIAL_COMMIT)
        }
        K::RepoUpdateAttemptsLimit(_) => Classified::Conflict {
            expected_parent: None,
            actual_parent: None,
            code: codes::UPDATE_ATTEMPTS_EXHAUSTED,
        },
        K::UpdateOutcomeUnknown { .. } => {
            class("StorageError", codes::UPDATE_OUTCOME_UNKNOWN)
        }
        K::UpdateNotApplied { .. } => class("StorageError", codes::UPDATE_NOT_APPLIED),
        K::CatalogUnavailable(_) => class("StorageError", codes::CATALOG_UNAVAILABLE),
        K::CatalogCorrupted { .. } => class("FormatError", codes::CATALOG_CORRUPTED),
        K::BadRepoVersion { .. } => class("FormatError", codes::UNSUPPORTED_SPEC_VERSION),
        K::SpecVersionBelowStorageMinimum { .. } => {
            class("FormatError", codes::SPEC_VERSION_BELOW_STORAGE_MINIMUM)
        }
        K::Unsupported(_) | K::RequiresSpecVersion3 { .. } => {
            class("FormatError", codes::UNSUPPORTED_OPERATION_FOR_VERSION)
        }
        K::UnsupportedIndex { .. } => class("FormatError", codes::UNSUPPORTED_INDEX),
        K::InvalidInput(input) => classify_invalid_input(input),
        K::UpgradeUnfinished => class("SessionStateError", codes::UPGRADE_UNFINISHED),
        K::CreationUnfinished => class("SessionStateError", codes::CREATION_UNFINISHED),
        K::PoisonLock => class("InternalError", codes::POISON_LOCK),
        K::MergeFailed { source_snapshot, target_snapshot, conflicts } => {
            Classified::MergeFailed {
                source_snapshot: source_snapshot.to_string(),
                target_snapshot: target_snapshot.to_string(),
                conflicts: conflicts.clone(),
                code: codes::MERGE_CONFLICTS_UNRESOLVED,
            }
        }
        K::MergeBatchAborted { source_snapshot, target_snapshot, conflicts } => {
            Classified::MergeFailed {
                source_snapshot: source_snapshot.to_string(),
                target_snapshot: target_snapshot.to_string(),
                conflicts: conflicts.clone(),
                code: codes::MERGE_BATCH_ABORTED,
            }
        }
        K::MergeBatchWrongBase { .. } => {
            class("InvalidInputError", codes::MERGE_BATCH_WRONG_BASE)
        }
        K::MergeBatchBaseNotInBranch { .. } => {
            class("InvalidInputError", codes::MERGE_BATCH_BASE_NOT_IN_BRANCH)
        }
        K::MergeBatchDuplicateSource { .. } => {
            class("InvalidInputError", codes::MERGE_BATCH_DUPLICATE_SOURCE)
        }
        // the message names the source
        K::MergeBatchSourceFailed { kind, .. } => classify_repository(kind),
        K::MergeBaseAmbiguous { .. } => general(codes::MERGE_BASE_AMBIGUOUS),
        K::InvalidSquashOnto { .. } => {
            class("InvalidInputError", codes::INVALID_SQUASH_ONTO)
        }
        K::MergeHistoryMissing { .. } => general(codes::MERGE_HISTORY_MISSING),
        K::MergeIndexConflict { .. } => general(codes::MERGE_INDEX_CONFLICT),
        K::InvalidMergeResolution { .. } => general(codes::INVALID_MERGE_RESOLUTION),
        K::MergeResolverError(_) => general(codes::MERGE_RESOLVER_FAILED),
        K::MergeAttemptsExhausted { .. } => Classified::Conflict {
            expected_parent: None,
            actual_parent: None,
            code: codes::MERGE_ATTEMPTS_EXHAUSTED,
        },
        _ => general(codes::UNKNOWN),
    }
}

fn classify_storage(kind: &StorageErrorKind) -> Classified {
    use StorageErrorKind as K;
    // StorageErrorKind is exhaustive: a new variant here is a compile error.
    match kind {
        K::ObjectNotFound => class("StorageError", codes::OBJECT_NOT_FOUND),
        K::AccessDenied(_) => class("StorageError", codes::ACCESS_DENIED),
        K::BadPrefix(_) => class("InvalidInputError", codes::BAD_PREFIX),
        K::ObjectStore(_) => class("StorageError", codes::OBJECT_STORE),
        K::IOError(_) => class("StorageError", codes::IO),
        K::R2ConfigurationError(_) => class("StorageError", codes::STORAGE_CONFIG),
        K::CannotParseUrl { .. } => class("StorageError", codes::CANNOT_PARSE_URL),
        K::BadRedirect(_) => class("StorageError", codes::BAD_REDIRECT),
        K::Throttled { .. } => class("StorageError", codes::THROTTLED),
        K::DirectoryFsyncUnsupported => {
            class("StorageError", codes::DIRECTORY_FSYNC_UNSUPPORTED)
        }
        K::Other(_) => class("StorageError", codes::STORAGE_OTHER),
    }
}

fn classify_ref(kind: &RefErrorKind) -> Classified {
    use RefErrorKind as K;
    // RefErrorKind is exhaustive: a new variant here is a compile error.
    match kind {
        K::Storage(k) => classify_storage(k),
        K::RefNotFound(_) => class("RefNotFoundError", codes::REF_NOT_FOUND),
        K::InvalidRefType(_) => class("InvalidInputError", codes::INVALID_REF_TYPE),
        K::InvalidRefName(_) => class("InvalidInputError", codes::INVALID_REF_NAME),
        K::TagAlreadyExists(_) => class("AlreadyExistsError", codes::TAG_ALREADY_EXISTS),
        K::IOError(_) => class("StorageError", codes::IO),
        K::Serialization(_) => class("FormatError", codes::SERIALIZATION),
        K::Conflict { expected_parent, actual_parent } => Classified::Conflict {
            expected_parent: expected_parent.as_ref().map(|s| s.to_string()),
            actual_parent: actual_parent.as_ref().map(|s| s.to_string()),
            code: codes::BRANCH_UPDATE_CONFLICT,
        },
    }
}

fn classify_format(kind: &IcechunkFormatErrorKind) -> Classified {
    use IcechunkFormatErrorKind as K;
    match kind {
        K::VirtualReferenceError(k) => classify_virtual_ref(k),
        K::NodeNotFound { .. } => class("NodeNotFoundError", codes::NODE_NOT_FOUND),
        K::ChunkCoordinatesNotFound { .. } => {
            class("NodeNotFoundError", codes::CHUNK_NOT_FOUND)
        }
        K::SnapshotIdNotFound { .. } => {
            class("SnapshotNotFoundError", codes::SNAPSHOT_NOT_FOUND)
        }
        K::BranchAlreadyExists { .. } => {
            class("AlreadyExistsError", codes::BRANCH_ALREADY_EXISTS)
        }
        K::BranchNotFound { .. } => class("RefNotFoundError", codes::BRANCH_NOT_FOUND),
        K::TagAlreadyExists { .. } => {
            class("AlreadyExistsError", codes::TAG_ALREADY_EXISTS)
        }
        K::TagPreviouslyDeleted { .. } => {
            class("AlreadyExistsError", codes::TAG_PREVIOUSLY_DELETED)
        }
        K::TagNotFound { .. } => class("RefNotFoundError", codes::TAG_NOT_FOUND),
        K::DuplicateSnapshotId { .. } => {
            class("FormatError", codes::DUPLICATE_SNAPSHOT_ID)
        }
        K::ManifestInfoNotFound { .. } => {
            class("FormatError", codes::MANIFEST_INFO_NOT_FOUND)
        }
        K::InvalidMagicNumbers
        | K::InvalidIcechunkHeaderSize { .. }
        | K::InvalidNodeType { .. }
        | K::InvalidFileType { .. }
        | K::UnknownFileType { .. }
        | K::InvalidCompressionAlgorithm
        | K::InvalidFlatBuffer(_)
        | K::InvalidTimestamp
        | K::MissingLocationCompressionDictionary
        | K::MissingRequiredField(_)
        | K::MalformedRepoInfo(_) => class("FormatError", codes::INVALID_FILE_FORMAT),
        K::InvalidSpecVersion { .. }
        | K::InvalidRepoInfoSpecVersion { .. }
        | K::V3(V3Error::UnsupportedSpecVersion { .. }) => {
            class("FormatError", codes::UNSUPPORTED_SPEC_VERSION)
        }
        K::V3(V3Error::Malformed(_)) => class("FormatError", codes::INVALID_FILE_FORMAT),
        K::UnsupportedOperationForVersion { .. } => {
            class("FormatError", codes::UNSUPPORTED_OPERATION_FOR_VERSION)
        }
        K::DeserializationError(_) | K::DeserializationErrorFlexBuffers(_) => {
            class("FormatError", codes::DESERIALIZATION)
        }
        K::SerializationError(_) | K::SerializationErrorFlexBuffers(_) => {
            class("FormatError", codes::SERIALIZATION)
        }
        K::IO(_) => class("StorageError", codes::IO),
        K::Path(_) => class("InvalidInputError", codes::INVALID_PATH),
        K::InvalidUpdateTimestamp { .. } => {
            class("FormatError", codes::SNAPSHOT_TIMESTAMP)
        }
        K::InvalidFeatureFlagName { .. } | K::InvalidFeatureFlagId { .. } => {
            class("InvalidInputError", codes::INVALID_FEATURE_FLAG)
        }
        K::FeatureFlagDisabled { .. } => {
            class("SessionStateError", codes::FEATURE_FLAG_DISABLED)
        }
        K::InvalidArrayMetadata(_) => {
            class("InvalidInputError", codes::INVALID_ARRAY_METADATA)
        }
        _ => general(codes::UNKNOWN),
    }
}

fn classify_invalid_input(input: &InvalidInput) -> Classified {
    match input {
        InvalidInput::Metadata { .. } => class("InvalidInputError", codes::BAD_METADATA),
        InvalidInput::Query(_) => class("InvalidInputError", codes::INVALID_QUERY),
        InvalidInput::IndexOperation(_) => {
            class("InvalidInputError", codes::INVALID_INDEX_OPERATION)
        }
        InvalidInput::StrictIndex(_) => {
            class("InvalidInputError", codes::STRICT_INDEX_VIOLATION)
        }
    }
}

fn classify_virtual_ref(kind: &VirtualReferenceErrorKind) -> Classified {
    use VirtualReferenceErrorKind as K;
    match kind {
        K::NoContainerForUrl(_) | K::NoContainerForName(_) => {
            class("InvalidInputError", codes::NO_CONTAINER_FOR_VIRTUAL_CHUNK)
        }
        K::CannotParseUrl { .. } => {
            class("InvalidInputError", codes::INVALID_VIRTUAL_REF)
        }
        K::InvalidCredentials(_) => {
            class("InvalidInputError", codes::INVALID_CREDENTIALS)
        }
        K::UnauthorizedVirtualChunkContainer { .. } => {
            class("InvalidInputError", codes::UNAUTHORIZED_VIRTUAL_CHUNK_CONTAINER)
        }
        K::NoPathSegments(_)
        | K::UnsupportedScheme(_)
        | K::CannotParseBucketName(_)
        | K::UnsupportedObjectKeyForBackend(_)
        | K::Decoding(_) => class("InvalidInputError", codes::INVALID_VIRTUAL_REF),
        K::FetchError(_) => class("StorageError", codes::VIRTUAL_CHUNK_FETCH),
        K::ObjectModified(_) => class("StorageError", codes::VIRTUAL_CHUNK_MODIFIED),
        K::InvalidObjectSize { .. } => class("StorageError", codes::INVALID_OBJECT_SIZE),
        K::AzureConfigurationMustIncludeAccount => {
            class("StorageError", codes::STORAGE_CONFIG)
        }
        _ => general(codes::UNKNOWN),
    }
}

fn classify_store(kind: &StoreErrorKind) -> Classified {
    use StoreErrorKind as K;
    match kind {
        K::SessionError(k) => classify_session(k),
        K::RepositoryError(k) => classify_repository(k),
        K::RefError(k) => classify_ref(k),
        K::InvalidKey { .. } => class("InvalidInputError", codes::INVALID_KEY),
        K::InvalidIndex { .. } => class("InvalidInputError", codes::INVALID_CHUNK_INDEX),
        K::NotAllowed(_) => class("SessionStateError", codes::NOT_ALLOWED),
        K::NotFound(k) => classify_key_not_found(k),
        K::MergeError(_) => class("SessionStateError", codes::MERGE_FAILED),
        K::NoSnapshot => class("SessionStateError", codes::NO_SNAPSHOT),
        K::PathError(_) => class("InvalidInputError", codes::INVALID_PATH),
        K::NotOnBranch => class("SessionStateError", codes::NOT_ON_BRANCH),
        K::BadMetadata(_) => class("InvalidInputError", codes::BAD_METADATA),
        K::BadChunkGridMetadata(_) => class("InvalidInputError", codes::BAD_METADATA),
        K::DeserializationError(_) => class("FormatError", codes::DESERIALIZATION),
        K::SerializationError(_) => class("FormatError", codes::SERIALIZATION),
        K::Unimplemented(_) => class("SessionStateError", codes::UNIMPLEMENTED),
        K::BadKeyPrefix { .. } => class("InvalidInputError", codes::BAD_KEY_PREFIX),
        K::PartialValuesPanic => class("InternalError", codes::PARTIAL_VALUES_PANIC),
        K::ReadOnly => class("ReadOnlyError", codes::READ_ONLY_STORE),
        K::UncommittedChanges => class("SessionStateError", codes::UNCOMMITTED_CHANGES),
        K::InvalidVirtualChunkContainer { .. } => {
            class("InvalidInputError", codes::NO_CONTAINER_FOR_VIRTUAL_CHUNK)
        }
        _ => general(codes::UNKNOWN),
    }
}

fn classify_key_not_found(kind: &KeyNotFoundError) -> Classified {
    use KeyNotFoundError as K;
    match kind {
        K::ChunkNotFound { .. } => class("NodeNotFoundError", codes::CHUNK_NOT_FOUND),
        K::NodeNotFound { .. } => class("NodeNotFoundError", codes::NODE_NOT_FOUND),
        _ => class("NodeNotFoundError", codes::KEY_NOT_FOUND),
    }
}

fn classify_migration(kind: &MigrationErrorKind) -> Classified {
    use MigrationErrorKind as K;
    match kind {
        K::RepositoryError(k) => classify_repository(k),
        K::RefError(k) => classify_ref(k),
        K::FormatError(k) => classify_format(k),
        K::StorageError(k) => classify_storage(k),
        K::InvalidRepositoryMigration { .. } => {
            class("SessionStateError", codes::INVALID_REPOSITORY_MIGRATION)
        }
        K::AlreadyUpgraded => class("SessionStateError", codes::UPGRADE_ALREADY_UPGRADED),
        K::InvalidNodeMetadata { .. } => {
            class("FormatError", codes::UPGRADE_INVALID_NODE_METADATA)
        }
        K::StaleConversion { .. } => {
            class("SessionStateError", codes::UPGRADE_STALE_CONVERSION)
        }
        K::MissingObject { .. } => class("StorageError", codes::UPGRADE_MISSING_OBJECT),
        K::DamagedSnapshot { .. } => {
            class("StorageError", codes::UPGRADE_DAMAGED_SNAPSHOT)
        }
        K::CheckMismatch { .. } => class("InternalError", codes::UPGRADE_CHECK_MISMATCH),
        K::AlreadySwitched => class("SessionStateError", codes::UPGRADE_ALREADY_SWITCHED),
        K::ConditionalWritesDisabled => {
            class("SessionStateError", codes::UPGRADE_CONDITIONAL_WRITES_DISABLED)
        }
        K::OtherWriter => class("SessionStateError", codes::UPGRADE_OTHER_WRITER),
        K::WriteAfterSwitch { .. } => {
            class("SessionStateError", codes::UPGRADE_WRITE_AFTER_SWITCH)
        }
        K::MetadataUpdatesDisabled => {
            class("SessionStateError", codes::UPGRADE_METADATA_UPDATES_DISABLED)
        }
        K::InvalidUpgradeMetadata { .. } => {
            class("SessionStateError", codes::UPGRADE_INVALID_METADATA)
        }
        K::MissingOpsLog { .. } => {
            class("SessionStateError", codes::UPGRADE_MISSING_OPS_LOG)
        }
        K::DiscardFailed { .. } => class("StorageError", codes::UPGRADE_DISCARD_FAILED),
        K::NotUpgraded => class("SessionStateError", codes::NOT_UPGRADED),
        K::CleanupDeletesFailing { .. } => {
            class("StorageError", codes::CLEANUP_DELETES_FAILING)
        }
        K::ReadonlyRepo
        | K::UpgradeStorageReadOnly { .. }
        | K::CleanupStorageReadOnly => class("ReadOnlyError", codes::READ_ONLY_STORAGE),
        K::Unknown => class("InternalError", codes::UNKNOWN),
        _ => general(codes::UNKNOWN),
    }
}

fn classify_gc(error: &GCError) -> Classified {
    // GCError is exhaustive: a new variant here is a compile error.
    match error {
        GCError::Ref(e) => classify_ref(e.kind()),
        GCError::Repository(e) => classify_repository(e.kind()),
        GCError::FormatError(e) => classify_format(e.kind()),
        GCError::StorageError(e) => classify_storage(e.kind()),
        GCError::DeletesFailing { .. } => {
            class("StorageError", codes::GC_DELETES_FAILING)
        }
    }
}

fn classify_manifest_ops(error: &ManifestOpsError) -> Classified {
    // ManifestOpsError is exhaustive: a new variant here is a compile error.
    match error {
        ManifestOpsError::ManifestRewriteError(e) => classify_session(e.kind()),
        ManifestOpsError::AmendNotSupportedForV1 => {
            class("FormatError", codes::UNSUPPORTED_OPERATION_FOR_VERSION)
        }
    }
}

fn classify(error: &PyIcechunkStoreError) -> Classified {
    use PyIcechunkStoreError as E;
    match error {
        E::StorageError(e) => classify_storage(e.kind()),
        E::StoreError(e) => classify_store(e.kind()),
        E::RepositoryError(e) => classify_repository(e.kind()),
        E::MigrationError(e) => classify_migration(e.kind()),
        E::SessionError(e) => classify_session(e.kind()),
        E::IcechunkFormatError(e) => classify_format(e.kind()),
        E::GCError(e) => classify_gc(e),
        E::ManifestOpsError(e) => classify_manifest_ops(e),
        E::VirtualReferenceError(e) => classify_virtual_ref(e.kind()),
        E::PickleError(_) => class("InternalError", codes::PICKLE),
        E::UnkownError(_) => class("InternalError", codes::UNKNOWN),
        // handled before classification in From<PyIcechunkStoreError> for PyErr
        E::PyKeyError(_) | E::PyValueError(_) | E::PyError(_) => general(codes::UNKNOWN),
    }
}

/// `str(e)`: a one-line Display chain of causes, followed by the `ICError`
/// span-trace context blocks (tests and users rely on the spans being in the
/// message). The full miette report goes into a PEP 678 note as well.
fn chain_message(error: &(dyn std::error::Error + 'static)) -> String {
    const CTX_MARKER: &str = "\n\ncontext:\n";
    let mut parts: Vec<String> = Vec::new();
    let mut contexts: Vec<String> = Vec::new();
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(err) = current {
        let mut msg = err.to_string();
        if let Some(idx) = msg.find(CTX_MARKER) {
            let ctx = msg[idx + CTX_MARKER.len()..].trim_end().to_string();
            if !ctx.is_empty() && !contexts.contains(&ctx) {
                contexts.push(ctx);
            }
            msg.truncate(idx);
        }
        // #[from] variants often embed their source in their own message
        if parts.last().is_none_or(|prev| !prev.contains(&msg)) {
            parts.push(msg);
        }
        current = err.source();
    }
    let mut out = parts.join(": ");
    if let Some(hint) = icechunk::storage::tls::tls_hint(error) {
        out.push_str("\n\nhint: ");
        out.push_str(&hint);
    }
    for ctx in contexts {
        out.push_str(CTX_MARKER);
        out.push_str(&ctx);
    }
    out
}

fn render_report(error: &PyIcechunkStoreError) -> String {
    let mut buf = String::new();
    match GraphicalReportHandler::new().render_report(&mut buf, error) {
        Ok(()) => buf,
        Err(_) => error.to_string(),
    }
}

/// The `icechunk._exceptions` module, imported once per interpreter.
static EXC_MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();

fn exc_class<'py>(py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
    let m = EXC_MODULE
        .get_or_try_init(py, || py.import("icechunk._exceptions").map(|m| m.unbind()))?;
    m.bind(py).getattr(name)
}

fn build_pyerr(
    py: Python<'_>,
    classified: Classified,
    message: String,
    note: Option<String>,
) -> PyResult<PyErr> {
    let instance = match classified {
        Classified::Conflict { expected_parent, actual_parent, code } => py
            .get_type::<PyConflictError>()
            .call1((expected_parent, actual_parent, Some(message), Some(code)))?,
        Classified::RebaseFailed { snapshot, conflicts } => {
            py.get_type::<PyRebaseFailedError>().call1((snapshot, conflicts))?
        }
        Classified::RebaseConflicts { snapshot, conflicts } => {
            let conflicts = conflicts
                .iter()
                .map(|conflict| {
                    unresolved_merge_conflict(py, conflict).map(Bound::unbind)
                })
                .collect::<PyResult<Vec<_>>>()?;
            let message = format!(
                "Rebase failed on snapshot {snapshot}: {} conflicts found: {}",
                conflicts.len(),
                unresolved_conflicts_summary(py, &conflicts)?
            );
            py.get_type::<PyRebaseFailedError>().call1((snapshot, conflicts, message))?
        }
        Classified::MergeFailed { source_snapshot, target_snapshot, conflicts, code } => {
            let conflicts = conflicts
                .iter()
                .map(|conflict| unresolved_merge_conflict(py, conflict))
                .collect::<PyResult<Vec<_>>>()?;
            // the default message for a branch merge, the Rust one for a batch
            let message = (code != codes::MERGE_CONFLICTS_UNRESOLVED).then_some(message);
            py.get_type::<PyMergeFailedError>().call1((
                source_snapshot,
                target_snapshot,
                conflicts,
                message,
                Some(code),
            ))?
        }
        Classified::Class { class: None, code } => {
            py.get_type::<IcechunkError>().call1((message, Some(code)))?
        }
        Classified::Class { class: Some(name), code } => {
            exc_class(py, name)?.call1((message, Some(code)))?
        }
    };
    if let Some(note) = note {
        instance.call_method1("add_note", (note,))?;
    }
    Ok(PyErr::from_value(instance))
}

/// The first conflicts of a list of `icechunk.UnresolvedMergeConflict`, by path and
/// cause, and where move conflicts moved their node.
fn unresolved_conflicts_summary(
    py: Python<'_>,
    conflicts: &[Py<PyAny>],
) -> PyResult<String> {
    const SHOWN: usize = 10;
    let mut parts = conflicts
        .iter()
        .take(SHOWN)
        .map(|conflict| {
            let conflict = conflict.bind(py);
            let (path, cause) =
                (conflict.getattr("path")?.str()?, conflict.getattr("cause")?.repr()?);
            let moved_to = |side: &str| -> PyResult<Option<String>> {
                conflict.getattr(side)?.extract()
            };
            Ok(
                match moves_description(
                    moved_to("target_moved_to")?,
                    moved_to("source_moved_to")?,
                ) {
                    Some(moves) => format!("{path} ({cause}: {moves})"),
                    None => format!("{path} ({cause})"),
                },
            )
        })
        .collect::<PyResult<Vec<_>>>()?;
    if conflicts.len() > SHOWN {
        parts.push("...".to_string());
    }
    Ok(parts.join(", "))
}

/// An `icechunk.UnresolvedMergeConflict`.
pub(crate) fn unresolved_merge_conflict<'py>(
    py: Python<'py>,
    conflict: &UnresolvedConflict,
) -> PyResult<Bound<'py, PyAny>> {
    let (cause, side) = split_cause(conflict.cause);
    let chunks = conflict
        .chunks
        .iter()
        .flat_map(|chunks| chunks.first.iter())
        .map(|coords| PyTuple::new(py, &coords.0))
        .collect::<PyResult<Vec<_>>>()?;
    let kwargs = PyDict::new(py);
    kwargs.set_item("path", conflict.path.to_string())?;
    kwargs.set_item("cause", cause)?;
    kwargs.set_item("side", side)?;
    kwargs
        .set_item("chunk_count", conflict.chunks.as_ref().map(|chunks| chunks.count))?;
    kwargs.set_item("chunks", chunks)?;
    kwargs.set_item(
        "target_moved_to",
        conflict.target_moved_to.as_ref().map(|path| path.to_string()),
    )?;
    kwargs.set_item(
        "source_moved_to",
        conflict.source_moved_to.as_ref().map(|path| path.to_string()),
    )?;
    py.import("icechunk.merge")?
        .getattr("UnresolvedMergeConflict")?
        .call((), Some(&kwargs))
}

impl From<PyIcechunkStoreError> for PyErr {
    fn from(error: PyIcechunkStoreError) -> Self {
        match error {
            // Session-level conflicts keep their historical payloads and messages
            PyIcechunkStoreError::SessionError(SessionError {
                kind: SessionErrorKind::Conflict { expected_parent, actual_parent },
                ..
            }) => PyConflictError::new_err(
                expected_parent.map(|s| s.to_string()),
                actual_parent.map(|s| s.to_string()),
            ),
            PyIcechunkStoreError::SessionError(SessionError {
                kind: SessionErrorKind::RebaseFailed { snapshot, conflicts },
                ..
            }) => Python::attach(|py| {
                let conflicts = conflicts
                    .iter()
                    .map(|conflict| {
                        Py::new(py, PyConflict::from(conflict))?.into_py_any(py)
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                PyResult::Ok(PyRebaseFailedError::new_err(
                    snapshot.to_string(),
                    conflicts,
                ))
            })
            .unwrap_or_else(|e| e),
            PyIcechunkStoreError::PyKeyError(e) => PyKeyError::new_err(e),
            PyIcechunkStoreError::PyValueError(e) => PyValueError::new_err(e),
            PyIcechunkStoreError::PyError(err) => err,
            error => {
                let classified = classify(&error);
                // skip the expensive report on the missing-chunk/node hot path
                let note = if matches!(
                    classified,
                    Classified::Class { class: Some("NodeNotFoundError"), .. }
                ) {
                    None
                } else {
                    Some(render_report(&error))
                };
                // the SessionError variant is not #[error(transparent)], so it
                // has no source(); chain from the inner error to keep causes
                let message = match &error {
                    PyIcechunkStoreError::SessionError(e) => {
                        format!("session error: {}", chain_message(e))
                    }
                    error => chain_message(error),
                };
                Python::attach(|py| {
                    build_pyerr(py, classified, message, note).unwrap_or_else(|e| e)
                })
            }
        }
    }
}

pub(crate) type PyIcechunkStoreResult<T> = Result<T, PyIcechunkStoreError>;

/// All `kind` codes the classifier can emit; `icechunk.ErrorKind` must match.
#[pyfunction]
pub(crate) fn _all_error_kinds() -> Vec<&'static str> {
    codes::ALL.to_vec()
}

#[pyclass(extends=PyException, subclass, module = "icechunk")]
#[derive(Serialize, Deserialize)]
pub(crate) struct IcechunkError {
    #[pyo3(get)]
    message: String,
    #[pyo3(get)]
    kind: String,
}

#[pymethods]
impl IcechunkError {
    #[new]
    #[pyo3(signature = (message, kind = None))]
    pub(crate) fn new(message: String, kind: Option<String>) -> Self {
        Self { message, kind: kind.unwrap_or_else(|| codes::UNKNOWN.to_string()) }
    }

    // Uses the runtime class so Python-defined subclasses report as themselves
    fn __repr__(slf: &Bound<'_, Self>) -> PyResult<String> {
        let name = slf.get_type().name()?;
        let this = slf.borrow();
        Ok(format!(
            "icechunk.{}(message=\"{}\", kind=\"{}\")",
            name, this.message, this.kind
        ))
    }

    fn __str__(&self) -> String {
        self.message.clone()
    }

    // Control pickling to work with tblib. Uses the runtime class so
    // Python-defined subclasses round-trip as themselves.
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        let py = slf.py();
        let cls = slf.get_type().into_py_any(py)?;
        let this = slf.borrow();
        let args = (this.message.clone(), this.kind.clone()).into_py_any(py)?;
        Ok((cls, args))
    }
}

impl_exception_pickle_state!(IcechunkError);

#[pyclass(extends=IcechunkError, subclass, name = "ConflictError", module = "icechunk")]
#[derive(Serialize, Deserialize)]
pub(crate) struct PyConflictError {
    #[pyo3(get)]
    expected_parent: Option<String>,
    #[pyo3(get)]
    actual_parent: Option<String>,
}

impl PyConflictError {
    fn new_err(expected_parent: Option<String>, actual_parent: Option<String>) -> PyErr {
        PyErr::new::<PyConflictError, (Option<String>, Option<String>)>((
            expected_parent,
            actual_parent,
        ))
    }
}

#[pymethods]
impl PyConflictError {
    #[new]
    #[pyo3(signature = (expected_parent = None, actual_parent = None, message = None, kind = None))]
    pub(crate) fn new(
        expected_parent: Option<String>,
        actual_parent: Option<String>,
        message: Option<String>,
        kind: Option<String>,
    ) -> PyClassInitializer<Self> {
        let message = message.unwrap_or_else(|| {
            format!(
                "Failed to commit, expected parent: {expected_parent:?}, actual parent: {actual_parent:?}"
            )
        });
        let kind = kind.unwrap_or_else(|| codes::COMMIT_CONFLICT.to_string());
        PyClassInitializer::from(IcechunkError { message, kind })
            .add_subclass(Self { expected_parent, actual_parent })
    }

    fn __repr__(&self) -> String {
        format!(
            "icechunk.ConflictError(expected_parent={}, actual_parent={})",
            self.expected_parent.as_deref().unwrap_or("None"),
            self.actual_parent.as_deref().unwrap_or("None")
        )
    }

    // Control pickling to work with tblib
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        let py = slf.py();
        let cls = slf.get_type().into_py_any(py)?;
        let this = slf.borrow();
        let parent = this.as_super();
        let args = (
            this.expected_parent.clone(),
            this.actual_parent.clone(),
            Some(parent.message.clone()),
            Some(parent.kind.clone()),
        )
            .into_py_any(py)?;
        Ok((cls, args))
    }
}

impl_exception_pickle_state!(PyConflictError);

// FIXME(ic3): API break: in IC3, RebaseFailedError.conflicts holds UnresolvedMergeConflict, not Conflict
#[pyclass(extends=PyConflictError, name = "RebaseFailedError", module = "icechunk")]
pub(crate) struct PyRebaseFailedError {
    #[pyo3(get)]
    snapshot: String,
    /// `icechunk.Conflict` instances in Icechunk 2, `icechunk.UnresolvedMergeConflict`
    /// in Icechunk 3.
    #[pyo3(get)]
    conflicts: Vec<Py<PyAny>>,
}

impl PyRebaseFailedError {
    fn new_err(snapshot: String, conflicts: Vec<Py<PyAny>>) -> PyErr {
        PyErr::new::<PyRebaseFailedError, (String, Vec<Py<PyAny>>)>((snapshot, conflicts))
    }

    fn conflicts_list(&self, py: Python<'_>) -> Vec<Py<PyAny>> {
        self.conflicts.iter().map(|conflict| conflict.clone_ref(py)).collect()
    }
}

#[pymethods]
impl PyRebaseFailedError {
    #[new]
    #[pyo3(signature = (snapshot, conflicts, message = None))]
    pub(crate) fn new(
        snapshot: String,
        conflicts: Vec<Py<PyAny>>,
        message: Option<String>,
    ) -> PyClassInitializer<Self> {
        let message = message.unwrap_or_else(|| {
            format!(
                "Rebase failed on snapshot {}: {} conflicts found",
                snapshot,
                conflicts.len()
            )
        });
        PyConflictError::new(
            None,
            None,
            Some(message),
            Some(codes::REBASE_FAILED.to_string()),
        )
        .add_subclass(Self { snapshot, conflicts })
    }

    fn __repr__(slf: &Bound<'_, Self>) -> PyResult<String> {
        let this = slf.borrow();
        let conflicts =
            this.conflicts_list(slf.py()).into_bound_py_any(slf.py())?.repr()?;
        Ok(format!(
            "icechunk.RebaseFailedError(snapshot=\"{}\", conflicts={})",
            this.snapshot, conflicts
        ))
    }

    // Control pickling to work with tblib
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        let py = slf.py();
        let cls = slf.get_type().into_py_any(py)?;
        let this = slf.borrow();
        let message = this.as_super().as_super().message.clone();
        let args =
            (this.snapshot.clone(), this.conflicts_list(py), message).into_py_any(py)?;
        Ok((cls, args))
    }
}

/// A branch merge left conflicts unresolved; the target branch was not changed.
#[pyclass(extends=IcechunkError, name = "MergeFailedError", module = "icechunk")]
pub(crate) struct PyMergeFailedError {
    #[pyo3(get)]
    source_snapshot: String,
    #[pyo3(get)]
    target_snapshot: String,
    /// `icechunk.UnresolvedMergeConflict` instances.
    #[pyo3(get)]
    conflicts: Vec<Py<PyAny>>,
}

impl PyMergeFailedError {
    fn conflicts_list(&self, py: Python<'_>) -> Vec<Py<PyAny>> {
        self.conflicts.iter().map(|conflict| conflict.clone_ref(py)).collect()
    }
}

#[pymethods]
impl PyMergeFailedError {
    #[new]
    #[pyo3(signature = (source_snapshot, target_snapshot, conflicts, message = None, kind = None))]
    pub(crate) fn new(
        py: Python<'_>,
        source_snapshot: String,
        target_snapshot: String,
        conflicts: Vec<Py<PyAny>>,
        message: Option<String>,
        kind: Option<String>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let message = match message {
            Some(message) => message,
            None => format!(
                "Merging snapshot {source_snapshot} into snapshot {target_snapshot} left {} conflict(s) unresolved: {}",
                conflicts.len(),
                unresolved_conflicts_summary(py, &conflicts)?
            ),
        };
        let kind = kind.unwrap_or_else(|| codes::MERGE_CONFLICTS_UNRESOLVED.to_string());
        Ok(PyClassInitializer::from(IcechunkError { message, kind }).add_subclass(Self {
            source_snapshot,
            target_snapshot,
            conflicts,
        }))
    }

    fn __repr__(slf: &Bound<'_, Self>) -> PyResult<String> {
        let this = slf.borrow();
        let conflicts =
            this.conflicts_list(slf.py()).into_bound_py_any(slf.py())?.repr()?;
        Ok(format!(
            "icechunk.MergeFailedError(source_snapshot=\"{}\", target_snapshot=\"{}\", conflicts={})",
            this.source_snapshot, this.target_snapshot, conflicts
        ))
    }

    // Control pickling to work with tblib
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        let py = slf.py();
        let cls = slf.get_type().into_py_any(py)?;
        let this = slf.borrow();
        let parent = this.as_super();
        let args = (
            this.source_snapshot.clone(),
            this.target_snapshot.clone(),
            this.conflicts_list(py),
            parent.message.clone(),
            parent.kind.clone(),
        )
            .into_py_any(py)?;
        Ok((cls, args))
    }
}
