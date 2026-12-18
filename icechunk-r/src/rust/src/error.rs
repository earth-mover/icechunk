//! Errors crossing into R.
//!
//! Every exported function runs inside [`guard`]. A Rust error or panic never unwinds or
//! longjmps out of Rust: it becomes an ordinary R list with class `icechunk_rust_error`
//! carrying the condition classes, the message and the error code, and the R helper `.ic()`
//! re-signals it as a classed R condition (`R/conditions.R`).
//!
//! The classes and codes mirror icechunk-python (`icechunk-python/src/errors.rs` and
//! `icechunk/_exceptions.py`): each Python exception class is an R condition class under
//! `icechunk_error` (see [`Class`]), and the `kind` code of a condition is the same string as
//! Python's `IcechunkError.kind` (see [`CODES`]). Python's mapping of every error variant to a
//! class and a code is kept as data in the `*_TABLE` constants below, keyed by variant name.
//! Variants that wrap another error kind, and conflicts (which carry snapshot ids), are
//! matched explicitly.

use std::{any::Any, error::Error as StdError};

use extendr_api::prelude::*;
use icechunk::{
    StorageError,
    format::{IcechunkFormatErrorKind, manifest::VirtualReferenceErrorKind},
    refs::RefErrorKind,
    repository::{RepositoryError, RepositoryErrorKind},
    session::{SessionError, SessionErrorKind},
    storage::StorageErrorKind,
    store::{KeyNotFoundError, StoreError, StoreErrorKind},
};

/// The condition classes, after icechunk-python's exception tree, plus two of this binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// `IcechunkError`
    Root,
    /// `ConflictError`
    Conflict,
    /// `RebaseFailedError`
    RebaseFailed,
    /// `NotFoundError`
    NotFound,
    /// `NodeNotFoundError`
    NodeNotFound,
    /// `SnapshotNotFoundError`
    SnapshotNotFound,
    /// `RefNotFoundError`
    RefNotFound,
    /// `RepositoryNotFoundError`
    RepositoryNotFound,
    /// `AlreadyExistsError`
    AlreadyExists,
    /// `ReadOnlyError`
    ReadOnly,
    /// `InvalidInputError`
    InvalidInput,
    /// `SessionStateError`
    SessionState,
    /// `StorageError`
    Storage,
    /// `FormatError`
    Format,
    /// `InternalError`
    Internal,
    /// R only: an object used after `close()` or restored from a saved session.
    ClosedHandle,
    /// R only: a call cancelled with Ctrl-C.
    Interrupted,
}

impl Class {
    pub const ALL: [Class; 17] = [
        Class::Root,
        Class::Conflict,
        Class::RebaseFailed,
        Class::NotFound,
        Class::NodeNotFound,
        Class::SnapshotNotFound,
        Class::RefNotFound,
        Class::RepositoryNotFound,
        Class::AlreadyExists,
        Class::ReadOnly,
        Class::InvalidInput,
        Class::SessionState,
        Class::Storage,
        Class::Format,
        Class::Internal,
        Class::ClosedHandle,
        Class::Interrupted,
    ];

    /// R condition classes, most specific first. `icechunk_error` is always last.
    pub fn classes(self) -> &'static [&'static str] {
        const NOT_FOUND: &str = "icechunk_not_found_error";
        const ROOT: &str = "icechunk_error";
        match self {
            Class::Root => &[ROOT],
            Class::Conflict => &["icechunk_conflict_error", ROOT],
            Class::RebaseFailed => {
                &["icechunk_rebase_failed_error", "icechunk_conflict_error", ROOT]
            }
            Class::NotFound => &[NOT_FOUND, ROOT],
            Class::NodeNotFound => &["icechunk_node_not_found_error", NOT_FOUND, ROOT],
            Class::SnapshotNotFound => {
                &["icechunk_snapshot_not_found_error", NOT_FOUND, ROOT]
            }
            Class::RefNotFound => &["icechunk_ref_not_found_error", NOT_FOUND, ROOT],
            Class::RepositoryNotFound => {
                &["icechunk_repository_not_found_error", NOT_FOUND, ROOT]
            }
            Class::AlreadyExists => &["icechunk_already_exists_error", ROOT],
            Class::ReadOnly => &["icechunk_read_only_error", ROOT],
            Class::InvalidInput => &["icechunk_invalid_input_error", ROOT],
            Class::SessionState => &["icechunk_session_state_error", ROOT],
            Class::Storage => &["icechunk_storage_error", ROOT],
            Class::Format => &["icechunk_format_error", ROOT],
            Class::Internal => &["icechunk_internal_error", ROOT],
            Class::ClosedHandle => &["icechunk_closed_handle_error", ROOT],
            Class::Interrupted => &["icechunk_interrupted_error", ROOT],
        }
    }

    /// The class of an icechunk-python exception class name used in the tables.
    fn from_python(name: &str) -> Class {
        Class::ALL
            .into_iter()
            .find(|c| c.python_name() == Some(name))
            .unwrap_or(Class::Root)
    }

    fn python_name(self) -> Option<&'static str> {
        let name = match self {
            Class::Root => "IcechunkError",
            Class::Conflict => "ConflictError",
            Class::RebaseFailed => "RebaseFailedError",
            Class::NotFound => "NotFoundError",
            Class::NodeNotFound => "NodeNotFoundError",
            Class::SnapshotNotFound => "SnapshotNotFoundError",
            Class::RefNotFound => "RefNotFoundError",
            Class::RepositoryNotFound => "RepositoryNotFoundError",
            Class::AlreadyExists => "AlreadyExistsError",
            Class::ReadOnly => "ReadOnlyError",
            Class::InvalidInput => "InvalidInputError",
            Class::SessionState => "SessionStateError",
            Class::Storage => "StorageError",
            Class::Format => "FormatError",
            Class::Internal => "InternalError",
            Class::ClosedHandle | Class::Interrupted => return None,
        };
        Some(name)
    }
}

/// Error codes, as icechunk-python's `ErrorKind`, plus the R-only `closed-handle`,
/// `interrupted`, `write-cancelled` and `invalid-argument` (an argument of this binding's
/// own that it rejects before calling icechunk).
pub const CODES: &[&str] = &[
    // conflicts
    "commit-conflict",
    "branch-update-conflict",
    "rebase-failed",
    "config-updated",
    "repo-info-updated",
    "update-attempts-exhausted",
    "gc-deletes-failing",
    // not found
    "node-not-found",
    "ancestor-node-not-found",
    "chunk-not-found",
    "key-not-found",
    "snapshot-not-found",
    "no-snapshot-at-time",
    "ref-not-found",
    "branch-not-found",
    "tag-not-found",
    "repository-not-found",
    "manifest-info-not-found",
    // already exists
    "node-already-exists",
    "branch-already-exists",
    "tag-already-exists",
    "tag-previously-deleted",
    "move-wont-overwrite",
    // read only
    "read-only-session",
    "read-only-store",
    "read-only-storage",
    "read-only-repository",
    // invalid input
    "invalid-key",
    "invalid-chunk-index",
    "zero-length-chunk",
    "invalid-manifest-split-index",
    "invalid-ref-type",
    "invalid-ref-name",
    "invalid-snapshot-id",
    "invalid-path",
    "bad-key-prefix",
    "bad-metadata",
    "bad-prefix",
    "not-an-array",
    "not-a-group",
    "invalid-byte-range",
    "invalid-commit-configuration",
    "invalid-array-metadata",
    "invalid-feature-flag",
    "invalid-virtual-ref",
    "invalid-credentials",
    "no-container-for-virtual-chunk",
    "unauthorized-virtual-chunk-container",
    "empty-prefix-creation",
    "parent-directory-not-clean",
    "bad-snapshot-chain-for-diff",
    // session/repository state
    "commit-not-allowed",
    "merge-not-allowed",
    "cannot-fork-read-only-session",
    "rearrange-session-only",
    "non-rearrange-session",
    "move-into-self-or-descendant",
    "move-destination-parent-missing",
    "move-destination-parent-not-group",
    "no-changes-to-commit",
    "no-amend-for-initial-commit",
    "not-on-branch",
    "no-snapshot",
    "cannot-delete-main",
    "uncommitted-changes",
    "merge-failed",
    "not-allowed",
    "unimplemented",
    "rebase-tx-log-pruned",
    "feature-flag-disabled",
    "tag-error",
    "invalid-repository-migration",
    // storage / environment
    "object-not-found",
    "object-store",
    "io",
    "storage-config",
    "cannot-parse-url",
    "bad-redirect",
    "semaphore-acquire",
    "throttled",
    "storage-other",
    "virtual-chunk-fetch",
    "virtual-chunk-modified",
    "invalid-object-size",
    // format
    "serialization",
    "deserialization",
    "config-deserialization",
    "invalid-file-format",
    "unsupported-spec-version",
    "unsupported-operation-for-version",
    "snapshot-timestamp",
    "duplicate-snapshot-id",
    // internal
    "concurrency",
    "flush",
    "partial-values-panic",
    "conflicting-path-not-found",
    "inconsistent-manifests",
    "poison-lock",
    "pickle",
    "unknown",
    // R only
    "closed-handle",
    "interrupted",
    "write-cancelled",
    "invalid-argument",
];

/// (variant name, Python class, code) rows, as in icechunk-python's `classify_*` functions.
type Table = &'static [(&'static str, &'static str, &'static str)];

const SESSION_TABLE: Table = &[
    ("ReadOnlySession", "ReadOnlyError", "read-only-session"),
    ("CommitNotAllowed", "SessionStateError", "commit-not-allowed"),
    ("MergeNotAllowed", "SessionStateError", "merge-not-allowed"),
    ("CannotForkReadOnlySession", "SessionStateError", "cannot-fork-read-only-session"),
    ("RearrangeSessionOnly", "SessionStateError", "rearrange-session-only"),
    ("NonRearrangeSession", "SessionStateError", "non-rearrange-session"),
    ("MoveWontOverwrite", "AlreadyExistsError", "move-wont-overwrite"),
    ("MoveIntoSelfOrDescendant", "SessionStateError", "move-into-self-or-descendant"),
    (
        "MoveDestinationParentMissing",
        "SessionStateError",
        "move-destination-parent-missing",
    ),
    (
        "MoveDestinationParentNotGroup",
        "SessionStateError",
        "move-destination-parent-not-group",
    ),
    ("SnapshotNotFound", "SnapshotNotFoundError", "snapshot-not-found"),
    ("AncestorNodeNotFound", "NodeNotFoundError", "ancestor-node-not-found"),
    ("NodeNotFound", "NodeNotFoundError", "node-not-found"),
    ("NotAnArray", "InvalidInputError", "not-an-array"),
    ("NotAGroup", "InvalidInputError", "not-a-group"),
    ("AlreadyExists", "AlreadyExistsError", "node-already-exists"),
    ("NoChangesToCommit", "SessionStateError", "no-changes-to-commit"),
    ("InvalidSnapshotTimestampOrdering", "FormatError", "snapshot-timestamp"),
    ("InvalidSnapshotTimestamp", "FormatError", "snapshot-timestamp"),
    ("OtherFlushError", "InternalError", "flush"),
    ("ConcurrencyError", "InternalError", "concurrency"),
    ("MissingPrunedAncestorTxLog", "SessionStateError", "rebase-tx-log-pruned"),
    ("JsonSerializationError", "FormatError", "serialization"),
    ("SerializationError", "FormatError", "serialization"),
    ("DeserializationError", "FormatError", "deserialization"),
    ("ConflictingPathNotFound", "InternalError", "conflicting-path-not-found"),
    ("InvalidIndex", "InvalidInputError", "invalid-chunk-index"),
    ("ZeroLengthChunk", "InvalidInputError", "zero-length-chunk"),
    (
        "InvalidIndexForSplitManifests",
        "InvalidInputError",
        "invalid-manifest-split-index",
    ),
    ("BadSnapshotChainForDiff", "InvalidInputError", "bad-snapshot-chain-for-diff"),
    ("NoAmendForInitialCommit", "SessionStateError", "no-amend-for-initial-commit"),
    ("ManifestsInconsistencyError", "InternalError", "inconsistent-manifests"),
    ("SessionMerge", "SessionStateError", "merge-failed"),
    ("InvalidByteRange", "InvalidInputError", "invalid-byte-range"),
    ("InvalidCommitConfiguration", "InvalidInputError", "invalid-commit-configuration"),
];

const REPOSITORY_TABLE: Table = &[
    ("SnapshotNotFound", "SnapshotNotFoundError", "snapshot-not-found"),
    ("InvalidAsOfSpec", "SnapshotNotFoundError", "no-snapshot-at-time"),
    ("InvalidSnapshotId", "InvalidInputError", "invalid-snapshot-id"),
    ("Tag", "SessionStateError", "tag-error"),
    ("ParentDirectoryNotClean", "InvalidInputError", "parent-directory-not-clean"),
    ("EmptyPrefixCreation", "InvalidInputError", "empty-prefix-creation"),
    ("RepositoryDoesntExist", "RepositoryNotFoundError", "repository-not-found"),
    ("SerializationError", "FormatError", "serialization"),
    ("DeserializationError", "FormatError", "deserialization"),
    ("ConflictingPathNotFound", "InternalError", "conflicting-path-not-found"),
    ("ConfigDeserializationError", "FormatError", "config-deserialization"),
    ("IOError", "StorageError", "io"),
    ("ConcurrencyError", "InternalError", "concurrency"),
    ("AcquireError", "StorageError", "semaphore-acquire"),
    ("CannotDeleteMain", "SessionStateError", "cannot-delete-main"),
    ("ReadonlyStorage", "ReadOnlyError", "read-only-storage"),
    ("ReadonlyRepository", "ReadOnlyError", "read-only-repository"),
    ("NoAmendForInitialCommit", "SessionStateError", "no-amend-for-initial-commit"),
    ("BadRepoVersion", "FormatError", "unsupported-spec-version"),
    ("PoisonLock", "InternalError", "poison-lock"),
];

const STORAGE_TABLE: Table = &[
    ("ObjectNotFound", "StorageError", "object-not-found"),
    ("BadPrefix", "InvalidInputError", "bad-prefix"),
    ("ObjectStore", "StorageError", "object-store"),
    ("IOError", "StorageError", "io"),
    ("R2ConfigurationError", "StorageError", "storage-config"),
    ("CannotParseUrl", "StorageError", "cannot-parse-url"),
    ("BadRedirect", "StorageError", "bad-redirect"),
    ("Throttled", "StorageError", "throttled"),
    ("Other", "StorageError", "storage-other"),
];

const REF_TABLE: Table = &[
    ("RefNotFound", "RefNotFoundError", "ref-not-found"),
    ("InvalidRefType", "InvalidInputError", "invalid-ref-type"),
    ("InvalidRefName", "InvalidInputError", "invalid-ref-name"),
    ("TagAlreadyExists", "AlreadyExistsError", "tag-already-exists"),
    ("IOError", "StorageError", "io"),
    ("Serialization", "FormatError", "serialization"),
];

const FORMAT_TABLE: Table = &[
    ("NodeNotFound", "NodeNotFoundError", "node-not-found"),
    ("ChunkCoordinatesNotFound", "NodeNotFoundError", "chunk-not-found"),
    ("SnapshotIdNotFound", "SnapshotNotFoundError", "snapshot-not-found"),
    ("BranchAlreadyExists", "AlreadyExistsError", "branch-already-exists"),
    ("BranchNotFound", "RefNotFoundError", "branch-not-found"),
    ("TagAlreadyExists", "AlreadyExistsError", "tag-already-exists"),
    ("TagPreviouslyDeleted", "AlreadyExistsError", "tag-previously-deleted"),
    ("TagNotFound", "RefNotFoundError", "tag-not-found"),
    ("DuplicateSnapshotId", "FormatError", "duplicate-snapshot-id"),
    ("ManifestInfoNotFound", "FormatError", "manifest-info-not-found"),
    ("InvalidMagicNumbers", "FormatError", "invalid-file-format"),
    ("InvalidIcechunkHeaderSize", "FormatError", "invalid-file-format"),
    ("InvalidNodeType", "FormatError", "invalid-file-format"),
    ("InvalidFileType", "FormatError", "invalid-file-format"),
    ("UnknownFileType", "FormatError", "invalid-file-format"),
    ("InvalidCompressionAlgorithm", "FormatError", "invalid-file-format"),
    ("InvalidFlatBuffer", "FormatError", "invalid-file-format"),
    ("InvalidTimestamp", "FormatError", "invalid-file-format"),
    ("MissingLocationCompressionDictionary", "FormatError", "invalid-file-format"),
    ("MissingRequiredField", "FormatError", "invalid-file-format"),
    ("InvalidSpecVersion", "FormatError", "unsupported-spec-version"),
    (
        "UnsupportedOperationForVersion",
        "FormatError",
        "unsupported-operation-for-version",
    ),
    ("DeserializationError", "FormatError", "deserialization"),
    ("DeserializationErrorFlexBuffers", "FormatError", "deserialization"),
    ("SerializationError", "FormatError", "serialization"),
    ("SerializationErrorFlexBuffers", "FormatError", "serialization"),
    ("IO", "StorageError", "io"),
    ("Path", "InvalidInputError", "invalid-path"),
    ("InvalidUpdateTimestamp", "FormatError", "snapshot-timestamp"),
    ("InvalidFeatureFlagName", "InvalidInputError", "invalid-feature-flag"),
    ("InvalidFeatureFlagId", "InvalidInputError", "invalid-feature-flag"),
    ("FeatureFlagDisabled", "SessionStateError", "feature-flag-disabled"),
    ("InvalidArrayMetadata", "InvalidInputError", "invalid-array-metadata"),
];

const VIRTUAL_REF_TABLE: Table = &[
    ("NoContainerForUrl", "InvalidInputError", "no-container-for-virtual-chunk"),
    ("NoContainerForName", "InvalidInputError", "no-container-for-virtual-chunk"),
    ("CannotParseUrl", "InvalidInputError", "invalid-virtual-ref"),
    ("InvalidCredentials", "InvalidInputError", "invalid-credentials"),
    (
        "UnauthorizedVirtualChunkContainer",
        "InvalidInputError",
        "unauthorized-virtual-chunk-container",
    ),
    ("NoPathSegments", "InvalidInputError", "invalid-virtual-ref"),
    ("UnsupportedScheme", "InvalidInputError", "invalid-virtual-ref"),
    ("CannotParseBucketName", "InvalidInputError", "invalid-virtual-ref"),
    ("UnsupportedObjectKeyForBackend", "InvalidInputError", "invalid-virtual-ref"),
    ("Decoding", "InvalidInputError", "invalid-virtual-ref"),
    ("FetchError", "StorageError", "virtual-chunk-fetch"),
    ("ObjectModified", "StorageError", "virtual-chunk-modified"),
    ("InvalidObjectSize", "StorageError", "invalid-object-size"),
    ("AzureConfigurationMustIncludeAccount", "StorageError", "storage-config"),
];

const STORE_TABLE: Table = &[
    ("InvalidKey", "InvalidInputError", "invalid-key"),
    ("InvalidIndex", "InvalidInputError", "invalid-chunk-index"),
    ("NotAllowed", "SessionStateError", "not-allowed"),
    ("MergeError", "SessionStateError", "merge-failed"),
    ("NoSnapshot", "SessionStateError", "no-snapshot"),
    ("PathError", "InvalidInputError", "invalid-path"),
    ("NotOnBranch", "SessionStateError", "not-on-branch"),
    ("BadMetadata", "InvalidInputError", "bad-metadata"),
    ("BadChunkGridMetadata", "InvalidInputError", "bad-metadata"),
    ("DeserializationError", "FormatError", "deserialization"),
    ("SerializationError", "FormatError", "serialization"),
    ("Unimplemented", "SessionStateError", "unimplemented"),
    ("BadKeyPrefix", "InvalidInputError", "bad-key-prefix"),
    ("PartialValuesPanic", "InternalError", "partial-values-panic"),
    ("ReadOnly", "ReadOnlyError", "read-only-store"),
    ("UncommittedChanges", "SessionStateError", "uncommitted-changes"),
    (
        "InvalidVirtualChunkContainer",
        "InvalidInputError",
        "no-container-for-virtual-chunk",
    ),
];

const KEY_NOT_FOUND_TABLE: Table = &[
    ("ChunkNotFound", "NodeNotFoundError", "chunk-not-found"),
    ("NodeNotFound", "NodeNotFoundError", "node-not-found"),
];

/// The variant name of an error kind: its `Debug` output up to the first non-identifier
/// character (the kinds derive `Debug`).
fn variant_name(kind: &dyn std::fmt::Debug) -> String {
    format!("{kind:?}").chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect()
}

/// Look `kind` up in `table`; `fallback` for variants Python does not map either.
fn lookup(table: Table, kind: &dyn std::fmt::Debug, fallback: Classified) -> Classified {
    let name = variant_name(kind);
    table
        .iter()
        .find(|(variant, _, _)| *variant == name)
        .map_or(fallback, |&(_, class, code)| {
            Classified::of(Class::from_python(class), code)
        })
}

/// A class and a code, plus the snapshot ids of a conflict, or the snapshot and the
/// conflicts of a failed rebase (as icechunk-python's `ConflictError` and
/// `RebaseFailedError`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classified {
    pub class: Class,
    pub code: &'static str,
    pub expected_parent: Option<String>,
    pub actual_parent: Option<String>,
    pub snapshot: Option<String>,
    pub conflicts: Vec<String>,
}

impl Classified {
    fn of(class: Class, code: &'static str) -> Self {
        Classified {
            class,
            code,
            expected_parent: None,
            actual_parent: None,
            snapshot: None,
            conflicts: Vec::new(),
        }
    }

    fn unknown() -> Self {
        Classified::of(Class::Root, "unknown")
    }

    fn conflict(
        code: &'static str,
        expected: Option<&impl ToString>,
        actual: Option<&impl ToString>,
    ) -> Self {
        Classified {
            expected_parent: expected.map(ToString::to_string),
            actual_parent: actual.map(ToString::to_string),
            ..Classified::of(Class::Conflict, code)
        }
    }
}

const NO_ID: Option<&String> = None;

pub fn classify_session(kind: &SessionErrorKind) -> Classified {
    use SessionErrorKind as K;
    match kind {
        K::RepositoryError(k) => classify_repository(k),
        K::StorageError(k) => classify_storage(k),
        K::FormatError(k) => classify_format(k),
        K::VirtualReferenceError(k) => classify_virtual_ref(k),
        K::RefError(k) => classify_ref(k),
        K::ManifestCreationError(inner) => classify_session(inner.kind()),
        K::Conflict { expected_parent, actual_parent } => Classified::conflict(
            "commit-conflict",
            expected_parent.as_ref(),
            actual_parent.as_ref(),
        ),
        K::RebaseFailed { snapshot, conflicts } => Classified {
            snapshot: Some(snapshot.to_string()),
            conflicts: conflicts.iter().map(|c| format!("{c:?}")).collect(),
            ..Classified::of(Class::RebaseFailed, "rebase-failed")
        },
        _ => lookup(SESSION_TABLE, kind, Classified::unknown()),
    }
}

pub fn classify_repository(kind: &RepositoryErrorKind) -> Classified {
    use RepositoryErrorKind as K;
    match kind {
        K::StorageError(k) => classify_storage(k),
        K::FormatError(k) => classify_format(k),
        K::Ref(k) => classify_ref(k),
        K::Conflict { expected_parent, actual_parent } => Classified::conflict(
            "branch-update-conflict",
            expected_parent.as_ref(),
            actual_parent.as_ref(),
        ),
        K::ConfigWasUpdated => Classified::conflict("config-updated", NO_ID, NO_ID),
        K::RepoInfoUpdated => Classified::conflict("repo-info-updated", NO_ID, NO_ID),
        K::RepoUpdateAttemptsLimit(_) => {
            Classified::conflict("update-attempts-exhausted", NO_ID, NO_ID)
        }
        _ => lookup(REPOSITORY_TABLE, kind, Classified::unknown()),
    }
}

pub fn classify_storage(kind: &StorageErrorKind) -> Classified {
    lookup(STORAGE_TABLE, kind, Classified::of(Class::Storage, "storage-other"))
}

pub fn classify_ref(kind: &RefErrorKind) -> Classified {
    match kind {
        RefErrorKind::Storage(k) => classify_storage(k),
        RefErrorKind::Conflict { expected_parent, actual_parent } => {
            Classified::conflict(
                "branch-update-conflict",
                expected_parent.as_ref(),
                actual_parent.as_ref(),
            )
        }
        _ => lookup(REF_TABLE, kind, Classified::unknown()),
    }
}

pub fn classify_format(kind: &IcechunkFormatErrorKind) -> Classified {
    match kind {
        IcechunkFormatErrorKind::VirtualReferenceError(k) => classify_virtual_ref(k),
        _ => lookup(FORMAT_TABLE, kind, Classified::unknown()),
    }
}

pub fn classify_virtual_ref(kind: &VirtualReferenceErrorKind) -> Classified {
    lookup(VIRTUAL_REF_TABLE, kind, Classified::unknown())
}

pub fn classify_store(kind: &StoreErrorKind) -> Classified {
    use StoreErrorKind as K;
    match kind {
        K::SessionError(k) => classify_session(k),
        K::RepositoryError(k) => classify_repository(k),
        K::RefError(k) => classify_ref(k),
        K::NotFound(k) => classify_key_not_found(k),
        _ => lookup(STORE_TABLE, kind, Classified::unknown()),
    }
}

pub fn classify_key_not_found(kind: &KeyNotFoundError) -> Classified {
    lookup(
        KEY_NOT_FOUND_TABLE,
        kind,
        Classified::of(Class::NodeNotFound, "key-not-found"),
    )
}

#[derive(Debug, Clone)]
pub struct IcError {
    // boxed: a conflict or a failed rebase carries several strings
    pub classified: Box<Classified>,
    pub message: String,
}

impl IcError {
    pub fn new(class: Class, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            classified: Box::new(Classified::of(class, code)),
            message: message.into(),
        }
    }

    /// An invalid argument, with icechunk-python's code for it.
    pub fn invalid_input(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(Class::InvalidInput, code, message)
    }

    /// JSON from the R side that does not parse: a bug in the R code or a misuse of the
    /// internal functions.
    pub fn invalid_json(what: &str, err: serde_json::Error) -> Self {
        Self::new(
            Class::Internal,
            "deserialization",
            format!("invalid {what} JSON: {err}"),
        )
    }

    pub fn class(&self) -> Class {
        self.classified.class
    }

    fn from_panic(payload: &(dyn Any + Send)) -> Self {
        let msg = match payload.downcast_ref::<String>() {
            Some(s) => s.as_str(),
            None => {
                payload.downcast_ref::<&str>().copied().unwrap_or("unknown panic payload")
            }
        };
        Self::new(Class::Internal, "unknown", format!("Rust panic in icechunk: {msg}"))
    }

    pub fn into_robj(self) -> Robj {
        let c = *self.classified;
        let classes: Vec<&str> = c.class.classes().to_vec();
        let mut out = list!(
            classes = classes,
            message = self.message,
            kind = c.code,
            expected_parent = c.expected_parent,
            actual_parent = c.actual_parent,
            snapshot = c.snapshot,
            conflicts = c.conflicts
        );
        // Setting a class attribute on a freshly built list cannot fail.
        let _ = out.set_class(["icechunk_rust_error"]);
        out.into()
    }
}

/// Render an error and its `source()` chain, one cause per line.
pub fn render_chain(err: &(dyn StdError + 'static)) -> String {
    let mut msg = err.to_string().trim_end().to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        let line = cause.to_string();
        let line = line.trim_end();
        if !line.is_empty() && !msg.contains(line) {
            msg.push_str("\n  caused by: ");
            msg.push_str(line);
        }
        source = cause.source();
    }
    msg
}

// `ICError`'s Display appends a (usually empty) span trace; render the kind and its causes.
fn with_class<E: StdError + 'static>(classified: Classified, err: &E) -> IcError {
    IcError { classified: Box::new(classified), message: render_chain(err) }
}

impl From<RepositoryError> for IcError {
    fn from(err: RepositoryError) -> Self {
        with_class(classify_repository(&err.kind), &err.kind)
    }
}

impl From<SessionError> for IcError {
    fn from(err: SessionError) -> Self {
        with_class(classify_session(&err.kind), &err.kind)
    }
}

impl From<StoreError> for IcError {
    fn from(err: StoreError) -> Self {
        with_class(classify_store(&err.kind), &err.kind)
    }
}

impl From<StorageError> for IcError {
    fn from(err: StorageError) -> Self {
        with_class(classify_storage(&err.kind), &err.kind)
    }
}

impl From<serde_json::Error> for IcError {
    fn from(err: serde_json::Error) -> Self {
        IcError::new(Class::Internal, "serialization", format!("JSON error: {err}"))
    }
}

/// Is this a store "key not found"? Used by `get` to return `NULL` instead of an error.
pub fn is_key_not_found(err: &StoreError) -> bool {
    matches!(err.kind, StoreErrorKind::NotFound(_))
}

/// Is this a malformed key (for example a bare node name with no metadata file)?
pub fn is_invalid_key(err: &StoreError) -> bool {
    matches!(err.kind, StoreErrorKind::InvalidKey { .. })
}

pub type IcResult<T> = std::result::Result<T, IcError>;

/// Run `f`, converting errors and panics into an `icechunk_rust_error` value for R.
pub fn guard<F>(f: F) -> Robj
where
    F: FnOnce() -> IcResult<Robj>,
{
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        crate::runtime::enter();
        crate::callbacks::service_pending();
        f()
    })) {
        Ok(Ok(value)) => value,
        Ok(Err(err)) => err.into_robj(),
        Err(payload) => IcError::from_panic(&*payload).into_robj(),
    }
}

// The error codes conditions carry in `kind`, as icechunk-python's `ErrorKind`.
#[extendr]
fn ic_error_kinds() -> Vec<&'static str> {
    CODES.to_vec()
}

extendr_module! {
    mod error;
    fn ic_error_kinds;
}

#[cfg(test)]
mod tests {
    use super::*;
    use icechunk::{
        format::{Path, SnapshotId},
        store::KeyNotFoundError,
    };

    fn io() -> std::io::Error {
        std::io::Error::other("disk on fire")
    }

    fn pair(c: Classified) -> (Class, &'static str) {
        (c.class, c.code)
    }

    #[test]
    fn classes_nest_under_the_root() {
        for class in Class::ALL {
            let classes = class.classes();
            assert_eq!(classes.last(), Some(&"icechunk_error"));
            if let Some(name) = class.python_name() {
                assert_eq!(Class::from_python(name), class);
            }
        }
        assert_eq!(Class::from_python("NoSuchError"), Class::Root);
    }

    #[test]
    fn every_table_row_names_a_class_and_a_code() {
        for table in [
            SESSION_TABLE,
            REPOSITORY_TABLE,
            STORAGE_TABLE,
            REF_TABLE,
            FORMAT_TABLE,
            VIRTUAL_REF_TABLE,
            STORE_TABLE,
            KEY_NOT_FOUND_TABLE,
        ] {
            for &(variant, class, code) in table {
                assert_ne!(Class::from_python(class), Class::Root, "{variant}: {class}");
                assert!(CODES.contains(&code), "{variant}: {code}");
            }
        }
    }

    #[test]
    fn classifies_like_icechunk_python() {
        use IcechunkFormatErrorKind as F;
        use RefErrorKind as R;
        use RepositoryErrorKind as Repo;
        use SessionErrorKind as S;
        use StoreErrorKind as St;

        assert_eq!(
            pair(classify_storage(&StorageErrorKind::ObjectNotFound)),
            (Class::Storage, "object-not-found")
        );
        assert_eq!(
            pair(classify_storage(&StorageErrorKind::BadPrefix("p".into()))),
            (Class::InvalidInput, "bad-prefix")
        );

        assert_eq!(
            pair(classify_ref(&R::RefNotFound("x".into()))),
            (Class::RefNotFound, "ref-not-found")
        );
        assert_eq!(
            pair(classify_ref(&R::TagAlreadyExists("v1".into()))),
            (Class::AlreadyExists, "tag-already-exists")
        );
        assert_eq!(
            pair(classify_ref(&R::Storage(StorageErrorKind::IOError(io())))),
            (Class::Storage, "io")
        );
        let id = SnapshotId::random();
        let conflict = classify_ref(&R::Conflict {
            expected_parent: Some(id.clone()),
            actual_parent: None,
        });
        assert_eq!(pair(conflict.clone()), (Class::Conflict, "branch-update-conflict"));
        assert_eq!(conflict.expected_parent, Some(id.to_string()));

        assert_eq!(
            pair(classify_format(&F::NodeNotFound { path: Path::root() })),
            (Class::NodeNotFound, "node-not-found")
        );
        assert_eq!(
            pair(classify_format(&F::TagPreviouslyDeleted { tag: "v1".into() })),
            (Class::AlreadyExists, "tag-previously-deleted")
        );
        let vref = VirtualReferenceErrorKind::NoContainerForUrl("s3://x".into());
        assert_eq!(
            pair(classify_format(&F::VirtualReferenceError(vref))),
            (Class::InvalidInput, "no-container-for-virtual-chunk")
        );

        assert_eq!(
            pair(classify_repository(&Repo::RepositoryDoesntExist)),
            (Class::RepositoryNotFound, "repository-not-found")
        );
        assert_eq!(
            pair(classify_repository(&Repo::CannotDeleteMain)),
            (Class::SessionState, "cannot-delete-main")
        );
        assert_eq!(
            pair(classify_repository(&Repo::StorageError(
                StorageErrorKind::ObjectNotFound
            ))),
            (Class::Storage, "object-not-found")
        );
        assert_eq!(
            pair(classify_repository(&Repo::FormatError(F::InvalidMagicNumbers))),
            (Class::Format, "invalid-file-format")
        );
        assert_eq!(
            pair(classify_repository(&Repo::Ref(R::InvalidRefName("..".into())))),
            (Class::InvalidInput, "invalid-ref-name")
        );
        let repo_conflict = Repo::Conflict { expected_parent: None, actual_parent: None };
        assert_eq!(
            pair(classify_repository(&repo_conflict)),
            (Class::Conflict, "branch-update-conflict")
        );
        assert_eq!(
            pair(classify_repository(&Repo::ConfigWasUpdated)),
            (Class::Conflict, "config-updated")
        );
        assert_eq!(
            pair(classify_repository(&Repo::RepoInfoUpdated)),
            (Class::Conflict, "repo-info-updated")
        );
        assert_eq!(
            pair(classify_repository(&Repo::RepoUpdateAttemptsLimit(3))),
            (Class::Conflict, "update-attempts-exhausted")
        );
        assert_eq!(
            pair(classify_repository(&Repo::IOError(io()))),
            (Class::Storage, "io")
        );
        assert_eq!(
            pair(classify_repository(&Repo::Other("?".into()))),
            (Class::Root, "unknown")
        );

        assert_eq!(
            pair(classify_session(&S::ReadOnlySession)),
            (Class::ReadOnly, "read-only-session")
        );
        assert_eq!(
            pair(classify_session(&S::RepositoryError(Repo::RepoInfoUpdated))),
            (Class::Conflict, "repo-info-updated")
        );
        assert_eq!(
            pair(classify_session(&S::StorageError(StorageErrorKind::ObjectNotFound))),
            (Class::Storage, "object-not-found")
        );
        assert_eq!(
            pair(classify_session(&S::FormatError(F::TagNotFound { tag: "v1".into() }))),
            (Class::RefNotFound, "tag-not-found")
        );
        let vref = VirtualReferenceErrorKind::InvalidCredentials("s3".into());
        assert_eq!(
            pair(classify_session(&S::VirtualReferenceError(vref))),
            (Class::InvalidInput, "invalid-credentials")
        );
        assert_eq!(
            pair(classify_session(&S::RefError(R::IOError(io())))),
            (Class::Storage, "io")
        );
        let inner = SessionError::capture(S::NoChangesToCommit);
        assert_eq!(
            pair(classify_session(&S::ManifestCreationError(Box::new(inner)))),
            (Class::SessionState, "no-changes-to-commit")
        );
        let commit_conflict =
            S::Conflict { expected_parent: None, actual_parent: Some(id) };
        assert_eq!(
            pair(classify_session(&commit_conflict)),
            (Class::Conflict, "commit-conflict")
        );
        let conflicts =
            vec![icechunk::conflicts::Conflict::NewNodeInInvalidGroup(Path::root())];
        let rebase = S::RebaseFailed { snapshot: SnapshotId::random(), conflicts };
        let failed = classify_session(&rebase);
        assert_eq!(pair(failed.clone()), (Class::RebaseFailed, "rebase-failed"));
        assert!(failed.snapshot.is_some());
        assert_eq!(failed.conflicts.len(), 1);
        assert_eq!(
            pair(classify_session(&S::AncestorNodeNotFound { prefix: Path::root() })),
            (Class::NodeNotFound, "ancestor-node-not-found")
        );
        assert_eq!(
            pair(classify_session(&S::OtherFlushError)),
            (Class::Internal, "flush")
        );
        assert_eq!(
            pair(classify_session(&S::Other("?".into()))),
            (Class::Root, "unknown")
        );

        let missing = St::NotFound(KeyNotFoundError::NodeNotFound { path: Path::root() });
        assert_eq!(
            pair(classify_store(&missing)),
            (Class::NodeNotFound, "node-not-found")
        );
        let v2 =
            St::NotFound(KeyNotFoundError::ZarrV2KeyNotFound { key: ".zarray".into() });
        assert_eq!(pair(classify_store(&v2)), (Class::NodeNotFound, "key-not-found"));
        assert_eq!(
            pair(classify_store(&St::SessionError(S::ReadOnlySession))),
            (Class::ReadOnly, "read-only-session")
        );
        assert_eq!(
            pair(classify_store(&St::RepositoryError(Repo::RepositoryDoesntExist))),
            (Class::RepositoryNotFound, "repository-not-found")
        );
        assert_eq!(
            pair(classify_store(&St::RefError(R::RefNotFound("x".into())))),
            (Class::RefNotFound, "ref-not-found")
        );
        assert_eq!(
            pair(classify_store(&St::ReadOnly)),
            (Class::ReadOnly, "read-only-store")
        );
        assert_eq!(
            pair(classify_store(&St::Other("?".into()))),
            (Class::Root, "unknown")
        );
    }

    /// Arms this binding matches explicitly rather than through a table: (function,
    /// variant, Python class or "wrap" for a nested kind, code). `_` is the wildcard.
    const EXPLICIT_ARMS: &[(&str, &str, &str, &str)] = &[
        ("session", "RepositoryError", "wrap", ""),
        ("session", "StorageError", "wrap", ""),
        ("session", "FormatError", "wrap", ""),
        ("session", "VirtualReferenceError", "wrap", ""),
        ("session", "RefError", "wrap", ""),
        ("session", "ManifestCreationError", "wrap", ""),
        ("session", "Conflict", "ConflictError", "commit-conflict"),
        ("session", "RebaseFailed", "RebaseFailedError", "rebase-failed"),
        ("session", "_", "IcechunkError", "unknown"),
        ("repository", "StorageError", "wrap", ""),
        ("repository", "FormatError", "wrap", ""),
        ("repository", "Ref", "wrap", ""),
        ("repository", "Conflict", "ConflictError", "branch-update-conflict"),
        ("repository", "ConfigWasUpdated", "ConflictError", "config-updated"),
        ("repository", "RepoInfoUpdated", "ConflictError", "repo-info-updated"),
        (
            "repository",
            "RepoUpdateAttemptsLimit",
            "ConflictError",
            "update-attempts-exhausted",
        ),
        ("repository", "_", "IcechunkError", "unknown"),
        ("ref", "Storage", "wrap", ""),
        ("ref", "Conflict", "ConflictError", "branch-update-conflict"),
        ("format", "VirtualReferenceError", "wrap", ""),
        ("format", "_", "IcechunkError", "unknown"),
        ("virtual_ref", "_", "IcechunkError", "unknown"),
        ("store", "SessionError", "wrap", ""),
        ("store", "RepositoryError", "wrap", ""),
        ("store", "RefError", "wrap", ""),
        ("store", "NotFound", "wrap", ""),
        ("store", "_", "IcechunkError", "unknown"),
        ("key_not_found", "_", "NodeNotFoundError", "key-not-found"),
    ];

    type Arms = std::collections::BTreeMap<(String, String), (String, String)>;

    fn ident(text: &str) -> &str {
        let end =
            text.find(|c: char| !(c.is_alphanumeric() || c == '_')).unwrap_or(text.len());
        &text[..end]
    }

    /// The (variant -> class, code) arms of icechunk-python's `classify_*` functions, with
    /// codes as strings, for the functions this binding mirrors.
    fn python_arms(
        source: &str,
        codes: &std::collections::HashMap<String, String>,
    ) -> Arms {
        let mut arms = Arms::new();
        let names = [
            "session",
            "repository",
            "storage",
            "ref",
            "format",
            "virtual_ref",
            "store",
            "key_not_found",
        ];
        for name in names {
            let header = format!("\nfn classify_{name}(");
            let start = source.find(&header).expect("classify function") + header.len();
            let end = source[start..].find("\nfn ").map_or(source.len(), |e| start + e);
            let body: String = source[start..end]
                .lines()
                .map(|l| l.split("//").next().unwrap_or(""))
                .collect::<Vec<_>>()
                .join("\n");
            let mut pending: Vec<String> = Vec::new();
            let mut conflict = false;
            let mut assign = |pending: &mut Vec<String>, class: &str, code: &str| {
                for variant in pending.drain(..) {
                    arms.insert(
                        (name.to_string(), variant),
                        (class.to_string(), code.to_string()),
                    );
                }
            };
            let mut i = body.find('{').expect("function body") + 1;
            while i < body.len() {
                let rest = &body[i..];
                let prev = body[..i].chars().last().unwrap_or(' ');
                if rest.starts_with("K::") && !(prev.is_alphanumeric() || prev == '_') {
                    pending.push(ident(&rest[3..]).to_string());
                    i += 3;
                } else if rest.starts_with("_ =>") && prev.is_whitespace() {
                    pending.push("_".to_string());
                    i += 4;
                } else if let Some(after) = rest.strip_prefix("class(\"") {
                    let class = ident(after);
                    let code_at = after.find("codes::").expect("code") + 7;
                    let code = &codes[ident(&after[code_at..])];
                    assign(&mut pending, class, code);
                    i += 7;
                } else if let Some(after) = rest.strip_prefix("general(codes::") {
                    let code = &codes[ident(after)];
                    assign(&mut pending, "IcechunkError", code);
                    i += 15;
                } else if rest.starts_with("Classified::Conflict") {
                    conflict = true;
                    i += 20;
                } else if conflict && rest.starts_with("codes::") {
                    let code = &codes[ident(&rest[7..])];
                    assign(&mut pending, "ConflictError", code);
                    conflict = false;
                    i += 7;
                } else if rest.starts_with("Classified::RebaseFailed") {
                    assign(&mut pending, "RebaseFailedError", "rebase-failed");
                    i += 24;
                } else if rest.starts_with("classify_") {
                    assign(&mut pending, "wrap", "");
                    i += 9;
                } else {
                    i += rest.chars().next().map_or(1, char::len_utf8);
                }
            }
        }
        arms
    }

    fn r_arms() -> Arms {
        let tables = [
            ("session", SESSION_TABLE),
            ("repository", REPOSITORY_TABLE),
            ("storage", STORAGE_TABLE),
            ("ref", REF_TABLE),
            ("format", FORMAT_TABLE),
            ("virtual_ref", VIRTUAL_REF_TABLE),
            ("store", STORE_TABLE),
            ("key_not_found", KEY_NOT_FOUND_TABLE),
        ];
        let mut arms = Arms::new();
        for (name, table) in tables {
            for &(variant, class, code) in table {
                arms.insert(
                    (name.to_string(), variant.to_string()),
                    (class.to_string(), code.to_string()),
                );
            }
        }
        for &(name, variant, class, code) in EXPLICIT_ARMS {
            arms.insert(
                (name.to_string(), variant.to_string()),
                (class.to_string(), code.to_string()),
            );
        }
        arms
    }

    /// Inside an Icechunk checkout, the classification must match icechunk-python's
    /// `errors.rs` arm for arm, and the codes its `ErrorKind` list: a variant renamed, added or
    /// reclassified there fails this test (a renamed core variant fails Python's build first).
    #[test]
    fn classification_matches_icechunk_python() {
        let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let Some(path) = dir
            .ancestors()
            .map(|a| a.join("icechunk-python/src/errors.rs"))
            .find(|p| p.exists())
        else {
            eprintln!("icechunk-python/src/errors.rs not found: not inside a checkout");
            return;
        };
        let source = std::fs::read_to_string(path).expect("read errors.rs");

        let block_start = source.find("error_kinds! {").expect("error_kinds! block");
        let block = &source[block_start..];
        let block = &block[..block.find("\n    }").expect("end of error_kinds!")];
        let mut codes = std::collections::HashMap::new();
        let mut python_codes = Vec::new();
        for line in block.lines() {
            if let Some((name, code)) = line.trim().split_once(" => \"") {
                let code = code.trim_end_matches("\",").trim_end_matches('"');
                codes.insert(name.to_string(), code.to_string());
                python_codes.push(code.to_string());
            }
        }
        let r_codes: Vec<String> = CODES
            .iter()
            .filter(|c| {
                !["closed-handle", "interrupted", "write-cancelled", "invalid-argument"]
                    .contains(c)
            })
            .map(|c| c.to_string())
            .collect();
        assert_eq!(
            r_codes, python_codes,
            "codes differ from icechunk-python's ErrorKind"
        );

        let python = python_arms(&source, &codes);
        let r = r_arms();
        for (key, value) in &python {
            assert_eq!(
                r.get(key),
                Some(value),
                "icechunk-python classifies {key:?} as {value:?}"
            );
        }
        for (key, value) in &r {
            assert!(
                python.contains_key(key),
                "{key:?} -> {value:?} is not in icechunk-python"
            );
        }
    }

    #[test]
    fn json_errors_are_internal() {
        let err = serde_json::from_str::<u8>("x").unwrap_err();
        let ic = IcError::from(err);
        assert_eq!(ic.class(), Class::Internal);
        assert!(ic.message.starts_with("JSON error"));
    }

    #[test]
    fn panic_payloads() {
        let string: Box<dyn Any + Send> = Box::new(String::from("boom"));
        assert!(IcError::from_panic(&*string).message.ends_with("boom"));
        let other: Box<dyn Any + Send> = Box::new(42_u8);
        assert!(IcError::from_panic(&*other).message.ends_with("unknown panic payload"));
    }
}
