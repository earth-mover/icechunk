//! Icechunk data types and serialization.
//!
//! Defines ID types ([`SnapshotId`], [`ManifestId`], [`ChunkId`], [`NodeId`]),
//! [`Path`] for normalized Zarr paths, and [`ByteRange`]/[`ChunkIndices`] for
//! chunk addressing. Submodules define snapshots, manifests, and transaction logs.

use core::fmt;
use std::{
    cmp::Ordering,
    collections::HashSet,
    convert::Infallible,
    fmt::{Debug, Display},
    hash::Hash,
    marker::PhantomData,
    ops::Range,
    sync::LazyLock,
};

use ::flatbuffers::InvalidFlatbuffer;
use bytes::Bytes;
use chrono::{DateTime, SubsecRound as _, TimeDelta, Utc};
use flatbuffers::generated;
use format_constants::FileTypeBin;
use manifest::VirtualReferenceErrorKind;
use rand::{RngExt as _, rng};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use icechunk_types::error::ICError;
use icechunk_types::sealed;

/// User attributes stored on arrays and groups.
pub mod attributes;
/// The header and zstd frame every metadata file shares.
pub mod envelope;
/// The filesystem layout of the `repo.d` protocol.
pub mod layout_v1;
/// Chunk reference tables.
pub mod manifest;

/// Generated Flatbuffer types for binary serialization.
#[path = "./flatbuffers/all_generated.rs"]
#[allow(clippy::all, warnings)]
pub mod flatbuffers;
/// Generated Flatbuffer types of the Icechunk 3 format.
#[path = "./flatbuffers_v3/v3_generated.rs"]
#[allow(clippy::all, warnings)]
pub mod flatbuffers_v3;

/// Repository metadata (version, properties).
pub mod repo_info;
/// The repo info file: [`envelope`] around a [`repo_info::RepoInfo`].
pub mod repo_info_file;
/// Flatbuffer serialization.
pub mod serializers;
/// Repository state at a point in time.
pub mod snapshot;
/// Change records for commits.
pub mod transaction_log;
/// The Icechunk 3 format.
pub mod v3;
/// Writer features listed in the repo info.
pub mod writer_features;

pub const CONFIG_FILE_PATH: &str = "config.yaml";
pub const REPO_INFO_FILE_PATH: &str = "repo";
pub const CHUNKS_FILE_PATH: &str = "chunks";
pub const MANIFESTS_FILE_PATH: &str = "manifests";
pub const SNAPSHOTS_FILE_PATH: &str = "snapshots";
pub const TRANSACTION_LOGS_FILE_PATH: &str = "transactions";
pub const OVERWRITTEN_FILES_PATH: &str = "overwritten";
pub const V1_REFS_FILE_PATH: &str = "refs";

pub use icechunk_types::{Path, PathError};

/// Marker trait for object ID type tags (sealed).
pub trait FileTypeTag: sealed::Sealed {}

/// The id of a file in object store
#[derive(Hash, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ObjectId<const SIZE: usize, T: FileTypeTag>(
    #[serde(with = "serde_bytes")] pub [u8; SIZE],
    PhantomData<T>,
);

/// Type tag for [`SnapshotId`].
#[derive(Debug, Hash, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SnapshotTag;

/// Type tag for [`ManifestId`].
#[derive(Debug, Hash, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ManifestTag;

/// Type tag for [`ChunkId`].
#[derive(Debug, Hash, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ChunkTag;

/// Type tag for [`AttributesId`].
#[derive(Debug, Hash, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AttributesTag;

/// Type tag for [`NodeId`].
#[derive(Debug, Hash, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct NodeTag;

impl sealed::Sealed for SnapshotTag {}
impl sealed::Sealed for ManifestTag {}
impl sealed::Sealed for ChunkTag {}
impl sealed::Sealed for AttributesTag {}
impl sealed::Sealed for NodeTag {}
impl FileTypeTag for SnapshotTag {}
impl FileTypeTag for ManifestTag {}
impl FileTypeTag for ChunkTag {}
impl FileTypeTag for AttributesTag {}
impl FileTypeTag for NodeTag {}

// A 1e-9 conflict probability requires 2^33 ~ 8.5 bn chunks
// using this site for the calculations: https://www.bdayprob.com/

/// Unique identifier for a snapshot.
pub type SnapshotId = ObjectId<12, SnapshotTag>;
/// Unique identifier for a manifest file.
pub type ManifestId = ObjectId<12, ManifestTag>;
/// Unique identifier for a chunk.
pub type ChunkId = ObjectId<12, ChunkTag>;
/// Unique identifier for an attributes blob.
pub type AttributesId = ObjectId<12, AttributesTag>;

/// The internal id of an array or group.
///
/// Icechunk 2 ids are 8 random bytes stored in bytes 12..20, with bytes 0..12
/// zero. Icechunk 3 ids are described in [`v3::ids`].
// A literal, not `{ v3::ids::NODE_ID_LEN }`: rustc 1.95 ICEs ("broken MIR")
// relating the unevaluated anon const in closure captures.
pub type NodeId = ObjectId<20, NodeTag>;
const _: () = assert!(v3::ids::NODE_ID_LEN == 20);

/// Where an Icechunk 2 id's 8 bytes start in a [`NodeId`].
const V2_ID_START: usize = v3::ids::NODE_ID_LEN - 8;

impl NodeId {
    /// An IC2 node id: 8 random bytes in bytes 12..20, bytes 0..12 zero.
    // A 1e-9 conflict probability requires 2^17.55 ~ 200k nodes
    pub fn random_v2() -> Self {
        let mut buf = [0u8; v3::ids::NODE_ID_LEN];
        rng().fill(&mut buf[V2_ID_START..]);
        Self::new(buf)
    }

    /// The id an IC2 file stores as `bytes`.
    pub fn from_v2_bytes(bytes: [u8; 8]) -> Self {
        let mut buf = [0u8; v3::ids::NODE_ID_LEN];
        buf[V2_ID_START..].copy_from_slice(&bytes);
        Self::new(buf)
    }

    /// The 8 bytes an IC2 file stores for this id, or `None` if it is not an
    /// IC2 id.
    pub fn v2_bytes(&self) -> Option<[u8; 8]> {
        let (high, low) = self.0.split_at(V2_ID_START);
        if high.iter().any(|b| *b != 0) {
            return None;
        }
        low.try_into().ok()
    }

    /// The string users see: an IC2 id prints as the base32 of its 8 stored
    /// bytes (13 characters), any other id in full.
    pub fn to_display_string(&self) -> String {
        match self.v2_bytes() {
            Some(bytes) => base32::encode(base32::Alphabet::Crockford, &bytes),
            None => self.to_string(),
        }
    }

    /// Like [`NodeId::v2_bytes`], but an error for ids IC2 files can't store.
    pub fn try_v2_bytes(&self) -> Result<[u8; 8], IcechunkFormatErrorKind> {
        self.v2_bytes().ok_or_else(|| {
            IcechunkFormatErrorKind::V3(v3::V3Error::Invalid(format!(
                "node id {self} can't be stored in an Icechunk 2 file"
            )))
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum NodeType {
    Group,
    Array,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct Move {
    pub from: Path,
    pub to: Path,
    pub node_id: NodeId,
    pub node_type: NodeType,
}

impl From<NodeType> for generated::NodeType {
    fn from(value: NodeType) -> Self {
        match value {
            NodeType::Group => generated::NodeType::Group,
            NodeType::Array => generated::NodeType::Array,
        }
    }
}

impl NodeType {
    fn max_supported() -> u8 {
        generated::NodeType::ENUM_MAX
    }
}

impl TryFrom<generated::NodeType> for NodeType {
    type Error = IcechunkFormatErrorKind;

    fn try_from(value: generated::NodeType) -> Result<Self, Self::Error> {
        match value {
            generated::NodeType::Group => Ok(NodeType::Group),
            generated::NodeType::Array => Ok(NodeType::Array),
            generated::NodeType(v) => Err(IcechunkFormatErrorKind::InvalidNodeType {
                found: v,
                max_supported: Self::max_supported(),
            }),
        }
    }
}

impl<const SIZE: usize, T: FileTypeTag> ObjectId<SIZE, T> {
    pub fn random() -> Self {
        let mut buf = [0u8; SIZE];
        rng().fill(&mut buf[..]);
        Self(buf, PhantomData)
    }

    pub const fn new(buf: [u8; SIZE]) -> Self {
        Self(buf, PhantomData)
    }

    pub const FAKE: Self = Self([0; SIZE], PhantomData);
}

impl<const SIZE: usize, T: FileTypeTag> Debug for ObjectId<SIZE, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", String::from(self))
    }
}

impl<const SIZE: usize, T: FileTypeTag> TryFrom<&[u8]> for ObjectId<SIZE, T> {
    type Error = &'static str;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        let buf = value.try_into();
        buf.map(|buf| ObjectId(buf, PhantomData))
            .map_err(|_| "Invalid ObjectId buffer length")
    }
}

impl<const SIZE: usize, T: FileTypeTag> TryFrom<&str> for ObjectId<SIZE, T> {
    type Error = &'static str;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let bytes = base32::decode(base32::Alphabet::Crockford, value);
        let Some(bytes) = bytes else { return Err("Invalid ObjectId string") };
        Self::try_from(bytes.as_slice())
    }
}

impl<const SIZE: usize, T: FileTypeTag> ObjectId<SIZE, T> {
    /// Parses only the canonical encoding, the one [`Display`] writes.
    /// `TryFrom<&str>` also accepts lowercase, the `I`, `L` and `O` aliases
    /// and nonzero trailing bits, all names Icechunk never writes.
    pub fn from_canonical_str(value: &str) -> Option<Self> {
        let id = Self::try_from(value).ok()?;
        (String::from(&id) == value).then_some(id)
    }
}

impl<const SIZE: usize, T: FileTypeTag> From<&ObjectId<SIZE, T>> for String {
    fn from(value: &ObjectId<SIZE, T>) -> Self {
        base32::encode(base32::Alphabet::Crockford, &value.0)
    }
}

/// The Crockford base32 alphabet, which `base32` keeps private. Every [`ObjectId`]
/// starts with one of these, so a listing split on them covers every id.
pub static OBJECT_ID_FIRST_CHARS: LazyLock<HashSet<char>> =
    LazyLock::new(|| "0123456789ABCDEFGHJKMNPQRSTVWXYZ".chars().collect());

/// The 32 one-character id prefixes GC and stats list concurrently. Sorted, so
/// the order a listing fans out in does not depend on the hash set's iteration.
pub static OBJECT_ID_ONE_CHAR_PREFIXES: LazyLock<Vec<String>> = LazyLock::new(|| {
    let mut prefixes: Vec<String> =
        OBJECT_ID_FIRST_CHARS.iter().map(|c| c.to_string()).collect();
    prefixes.sort_unstable();
    prefixes
});

/// The 32 × 32 two-character id prefixes, sorted. Used to list large object
/// sets with more concurrency than the 32 one-character prefixes allow.
pub static OBJECT_ID_TWO_CHAR_PREFIXES: LazyLock<Vec<String>> = LazyLock::new(|| {
    let mut prefixes: Vec<String> = OBJECT_ID_ONE_CHAR_PREFIXES
        .iter()
        .flat_map(|a| OBJECT_ID_ONE_CHAR_PREFIXES.iter().map(move |b| format!("{a}{b}")))
        .collect();
    prefixes.sort_unstable();
    prefixes
});

impl<const SIZE: usize, T: FileTypeTag> From<[u8; SIZE]> for ObjectId<SIZE, T> {
    fn from(value: [u8; SIZE]) -> Self {
        ObjectId::new(value)
    }
}

impl<const SIZE: usize, T: FileTypeTag> TryInto<String> for ObjectId<SIZE, T> {
    type Error = Infallible;

    fn try_into(self) -> Result<String, Self::Error> {
        Ok(self.to_string())
    }
}

impl<const SIZE: usize, T: FileTypeTag> TryInto<ObjectId<SIZE, T>> for String {
    type Error = &'static str;

    fn try_into(self) -> Result<ObjectId<SIZE, T>, Self::Error> {
        self.as_str().try_into()
    }
}

impl<const SIZE: usize, T: FileTypeTag> Display for ObjectId<SIZE, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", String::from(self))
    }
}

/// An ND index to an element in a chunk grid.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ChunkIndices(pub Vec<u32>);

/// Byte offset within a chunk.
pub type ChunkOffset = u64;
/// Size of a chunk in bytes.
pub type ChunkLength = u64;

impl<'a> From<generated::ChunkIndices<'a>> for ChunkIndices {
    fn from(value: generated::ChunkIndices<'a>) -> Self {
        ChunkIndices(value.coords().iter().collect())
    }
}

/// A byte range within a chunk or object.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ByteRange {
    /// The fixed length range represented by the given `Range`
    Bounded(Range<ChunkOffset>),
    /// All bytes from the given offset (included) to the end of the object
    From(ChunkOffset),
    /// The last n bytes in the object
    Last(ChunkLength),
    /// All bytes up to the last n bytes in the object
    Until(ChunkOffset),
}

impl From<Range<ChunkOffset>> for ByteRange {
    fn from(value: Range<ChunkOffset>) -> Self {
        ByteRange::Bounded(value)
    }
}

impl ByteRange {
    pub fn from_offset(offset: ChunkOffset) -> Self {
        Self::From(offset)
    }

    pub fn from_offset_with_length(offset: ChunkOffset, length: ChunkOffset) -> Self {
        Self::Bounded(offset..offset + length)
    }

    pub fn to_offset(offset: ChunkOffset) -> Self {
        Self::Bounded(0..offset)
    }

    pub fn bounded(start: ChunkOffset, end: ChunkOffset) -> Self {
        (start..end).into()
    }

    pub const ALL: Self = Self::From(0);

    pub fn slice(&self, bytes: &Bytes) -> Bytes {
        match self {
            ByteRange::Bounded(range) => {
                bytes.slice(range.start as usize..range.end as usize)
            }
            ByteRange::From(from) => bytes.slice(*from as usize..),
            ByteRange::Last(n) => bytes.slice(bytes.len() - *n as usize..),
            ByteRange::Until(n) => bytes.slice(0usize..bytes.len() - *n as usize),
        }
    }
}

impl From<(Option<ChunkOffset>, Option<ChunkOffset>)> for ByteRange {
    fn from((start, end): (Option<ChunkOffset>, Option<ChunkOffset>)) -> Self {
        match (start, end) {
            (Some(start), Some(end)) => Self::Bounded(start..end),
            (Some(start), None) => Self::From(start),
            // NOTE: This is relied upon by zarr python
            (None, Some(end)) => Self::Until(end),
            (None, None) => Self::ALL,
        }
    }
}

/// Offset within a manifest table.
pub type TableOffset = u32;

/// Format-level error types.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum IcechunkFormatErrorKind {
    #[error(transparent)]
    VirtualReferenceError(#[from] VirtualReferenceErrorKind),
    #[error("node not found at `{path:?}`")]
    NodeNotFound { path: Path },
    #[error("chunk coordinates not found `{coords:?}`")]
    ChunkCoordinatesNotFound { coords: ChunkIndices },
    #[error("snapshot id not found `{snapshot_id}`")]
    SnapshotIdNotFound { snapshot_id: SnapshotId },
    #[error("branch already exists `{branch} -> {snapshot_id}`")]
    BranchAlreadyExists { branch: String, snapshot_id: SnapshotId },
    #[error("branch not found `{branch}`")]
    BranchNotFound { branch: String },
    #[error("tag already exists `{tag}`")]
    TagAlreadyExists { tag: String },
    #[error("icechunk does not allow tag reuse and tag was already deleted `{tag}`")]
    TagPreviouslyDeleted { tag: String },
    #[error("tag not found `{tag}`")]
    TagNotFound { tag: String },
    #[error("snapshot id is already present in the repository: `{snapshot_id}`")]
    DuplicateSnapshotId { snapshot_id: SnapshotId },
    #[error("manifest information cannot be found in snapshot for id `{manifest_id}`")]
    ManifestInfoNotFound { manifest_id: ManifestId },
    #[error("invalid magic numbers in file")]
    InvalidMagicNumbers, // TODO: add more info
    #[error(
        "invalid icechunk header size, got {found} bytes, expected at least {expected}"
    )]
    InvalidIcechunkHeaderSize { found: usize, expected: usize },
    #[error("invalid node type {found}, max supported value is {max_supported}")]
    InvalidNodeType { found: u8, max_supported: u8 },
    #[error(
        "this repository uses Icechunk format version {found}, but this library only supports up to version {max_supported}. Please upgrade the icechunk library"
    )]
    InvalidSpecVersion { found: u8, max_supported: u8 },
    #[error("this operation is not supported for Icechunk format version {version}")]
    UnsupportedOperationForVersion { version: u8 },
    #[error("Icechunk cannot read this file type, expected {expected:?} got {got}")]
    InvalidFileType { expected: FileTypeBin, got: u8 }, // TODO: add more info
    #[error("Icechunk encountered an unknown file type code {got}")]
    UnknownFileType { got: u8 },
    #[error("Icechunk cannot read file, invalid compression algorithm")]
    InvalidCompressionAlgorithm, // TODO: add more info
    #[error("Invalid Icechunk metadata file")]
    InvalidFlatBuffer(#[from] InvalidFlatbuffer),
    #[error("error during metadata deserialization")]
    DeserializationError(#[from] Box<rmp_serde::decode::Error>),
    #[error("error during metadata serialization")]
    SerializationError(#[from] Box<rmp_serde::encode::Error>),
    #[error("error during metadata serialization")]
    SerializationErrorFlexBuffers(#[from] Box<flexbuffers::SerializationError>),
    #[error("error during metadata deserialization")]
    DeserializationErrorFlexBuffers(#[from] Box<flexbuffers::DeserializationError>),
    #[error("I/O error")]
    IO(#[from] std::io::Error),
    #[error("path error")]
    Path(#[from] PathError),
    #[error("invalid timestamp in file")]
    InvalidTimestamp,
    #[error(
        "update timestamp is invalid, please verify if the machine clock has drifted: update time: `{new_time}`, latest update time: `{latest_time}`"
    )]
    InvalidUpdateTimestamp { latest_time: DateTime<Utc>, new_time: DateTime<Utc> },
    #[error("invalid feature flag name: {name}")]
    InvalidFeatureFlagName { name: String },
    #[error("invalid feature flag id: {id}")]
    InvalidFeatureFlagId { id: u16 },
    #[error("{feature_description} is disabled by a feature flag ({feature_flag})")]
    FeatureFlagDisabled { feature_description: String, feature_flag: String },
    #[error(
        "compressed chunk location present but no decompression dictionary available"
    )]
    MissingLocationCompressionDictionary,
    #[error("Invalid array metadata: {0}")]
    InvalidArrayMetadata(String),
    #[error("Move operation missing required field '{0}'")]
    MissingRequiredField(String),
    #[error(
        "invalid writer feature name `{name}`: names use only lowercase ASCII letters, digits and `-` and end in `-v<n>`; names with `.` are reserved"
    )]
    InvalidWriterFeatureName { name: String },
    #[error("invalid writer feature change: {0}")]
    InvalidWriterFeatureChange(String),
    #[error(
        "this repo info has spec version {found} in its Repo table, but a spec 2.x repo info must have 2"
    )]
    InvalidRepoInfoSpecVersion { found: u8 },
    #[error("malformed repo info: {0}")]
    MalformedRepoInfo(String),
    #[error(transparent)]
    V3(#[from] v3::V3Error),
}

pub type IcechunkFormatError = ICError<IcechunkFormatErrorKind>;

impl From<Infallible> for IcechunkFormatErrorKind {
    fn from(value: Infallible) -> Self {
        match value {}
    }
}

pub type IcechunkResult<T> = Result<T, IcechunkFormatError>;

/// Binary format constants (file types, spec versions, compression).
pub mod format_constants {
    use std::sync::LazyLock;

    use icechunk_types::ICResultExt as _;
    use serde::{Deserialize, Serialize};

    use super::{IcechunkFormatError, IcechunkFormatErrorKind};

    /// Binary file type identifier in the file header.
    #[repr(u8)]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum FileTypeBin {
        Snapshot = 1u8,
        Manifest = 2,
        Attributes = 3,
        TransactionLog = 4,
        Chunk = 5,
        RepoInfo = 6,
        // 7 was FilesystemStub on the fs-storage branch; it stays retired.
        V3NodeLeaf = 8,
        V3ChunkRefsLeaf = 9,
        V3BTreeLeaf = 10,
        V3BTreeDeltaLeaf = 11,
        V3Internal = 12,
        V3RecordLeaf = 13,
    }

    impl TryFrom<u8> for FileTypeBin {
        type Error = String;

        fn try_from(value: u8) -> Result<Self, Self::Error> {
            match value {
                n if n == FileTypeBin::Snapshot as u8 => Ok(FileTypeBin::Snapshot),
                n if n == FileTypeBin::Manifest as u8 => Ok(FileTypeBin::Manifest),
                n if n == FileTypeBin::Attributes as u8 => Ok(FileTypeBin::Attributes),
                n if n == FileTypeBin::RepoInfo as u8 => Ok(FileTypeBin::RepoInfo),
                n if n == FileTypeBin::TransactionLog as u8 => {
                    Ok(FileTypeBin::TransactionLog)
                }
                n if n == FileTypeBin::Chunk as u8 => Ok(FileTypeBin::Chunk),
                n if n == FileTypeBin::V3NodeLeaf as u8 => Ok(FileTypeBin::V3NodeLeaf),
                n if n == FileTypeBin::V3ChunkRefsLeaf as u8 => {
                    Ok(FileTypeBin::V3ChunkRefsLeaf)
                }
                n if n == FileTypeBin::V3BTreeLeaf as u8 => Ok(FileTypeBin::V3BTreeLeaf),
                n if n == FileTypeBin::V3BTreeDeltaLeaf as u8 => {
                    Ok(FileTypeBin::V3BTreeDeltaLeaf)
                }
                n if n == FileTypeBin::V3Internal as u8 => Ok(FileTypeBin::V3Internal),
                n if n == FileTypeBin::V3RecordLeaf as u8 => {
                    Ok(FileTypeBin::V3RecordLeaf)
                }
                n => Err(format!("Bad file type code: {n}")),
            }
        }
    }

    /// Icechunk format specification version.
    #[repr(u8)]
    #[derive(
        Debug,
        Clone,
        Copy,
        PartialEq,
        Eq,
        Serialize,
        Deserialize,
        Default,
        PartialOrd,
        Ord,
    )]
    pub enum SpecVersionBin {
        V1 = 1u8,
        V2 = 2u8,
        #[default]
        V3 = 3u8,
        // When adding new versions here, don't forget to update the
        // PySpecVersion enum in icechunk-python/src/repository.rs too!
    }

    impl TryFrom<u8> for SpecVersionBin {
        type Error = IcechunkFormatErrorKind;

        fn try_from(value: u8) -> Result<Self, Self::Error> {
            match value {
                n if n == SpecVersionBin::V1 as u8 => Ok(SpecVersionBin::V1),
                n if n == SpecVersionBin::V2 as u8 => Ok(SpecVersionBin::V2),
                n if n == SpecVersionBin::V3 as u8 => Ok(SpecVersionBin::V3),
                n => Err(IcechunkFormatErrorKind::InvalidSpecVersion {
                    found: n,
                    max_supported: Self::current() as u8,
                }),
            }
        }
    }

    impl SpecVersionBin {
        pub fn current() -> Self {
            Default::default()
        }
    }

    impl std::fmt::Display for SpecVersionBin {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let s = match self {
                SpecVersionBin::V1 => "1.0",
                SpecVersionBin::V2 => "2.0",
                SpecVersionBin::V3 => "3.0",
            };
            write!(f, "{s}")
        }
    }

    /// Compression algorithm used for metadata files.
    #[repr(u8)]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum CompressionAlgorithmBin {
        Zstd = 1u8,
    }

    impl TryFrom<u8> for CompressionAlgorithmBin {
        type Error = String;

        fn try_from(value: u8) -> Result<Self, Self::Error> {
            match value {
                n if n == CompressionAlgorithmBin::Zstd as u8 => {
                    Ok(CompressionAlgorithmBin::Zstd)
                }
                n => Err(format!("Bad cmpression algorithm code: {n}")),
            }
        }
    }

    pub const ICECHUNK_FORMAT_MAGIC_BYTES: &[u8] = "ICE🧊CHUNK".as_bytes();
    // offsets assume a 12-byte magic
    const _: () = assert!(ICECHUNK_FORMAT_MAGIC_BYTES.len() == 12);

    // Binary file header layout: magic | impl name | spec version | file type | compression.
    // Reader (check_header) and writer (binary_file_header) both derive offsets from these.
    pub const ICECHUNK_IMPL_NAME_LEN: usize = 24;
    pub const ICECHUNK_SPEC_VERSION_OFFSET: usize =
        ICECHUNK_FORMAT_MAGIC_BYTES.len() + ICECHUNK_IMPL_NAME_LEN;
    pub const ICECHUNK_FILE_TYPE_OFFSET: usize = ICECHUNK_SPEC_VERSION_OFFSET + 1;
    pub const ICECHUNK_COMPRESSION_OFFSET: usize = ICECHUNK_FILE_TYPE_OFFSET + 1;
    pub const ICECHUNK_FILE_HEADER_LEN: usize = ICECHUNK_COMPRESSION_OFFSET + 1;

    // Object-metadata keys use letters only. Azure needs a valid C# identifier, which
    // bars `-`, and nginx-fronted S3 gateways drop header names that contain `_`.
    // The `_DEPRECATED` keys name what repositories written before that change carry.
    pub const LATEST_ICECHUNK_FORMAT_VERSION_METADATA_KEY: &str = "icspecver";
    pub const LATEST_ICECHUNK_FORMAT_VERSION_METADATA_KEY_DEPRECATED: &str =
        "ic_spec_ver";

    // The Cargo spelling, so a prerelease stamps `ic-2.3.0-alpha.1`. The PyPI version
    // of that same build is `2.3.0a1`, so compare the two parsed, never as strings.
    pub const ICECHUNK_LIB_VERSION: &str = env!("CARGO_PKG_VERSION");

    pub static ICECHUNK_CLIENT_NAME: LazyLock<String> =
        LazyLock::new(|| "ic-".to_string() + ICECHUNK_LIB_VERSION);
    pub const ICECHUNK_CLIENT_NAME_METADATA_KEY: &str = "icclient";
    pub const ICECHUNK_CLIENT_NAME_METADATA_KEY_DEPRECATED: &str = "ic_client";

    pub const ICECHUNK_FILE_TYPE_SNAPSHOT: &str = "snapshot";
    pub const ICECHUNK_FILE_TYPE_MANIFEST: &str = "manifest";
    pub const ICECHUNK_FILE_TYPE_TRANSACTION_LOG: &str = "transaction-log";
    pub const ICECHUNK_FILE_TYPE_REPO_INFO: &str = "repo-info";
    pub const ICECHUNK_FILE_TYPE_METADATA_KEY: &str = "icfiletype";
    pub const ICECHUNK_FILE_TYPE_METADATA_KEY_DEPRECATED: &str = "ic_file_type";

    pub const ICECHUNK_COMPRESSION_METADATA_KEY: &str = "iccompalg";
    pub const ICECHUNK_COMPRESSION_METADATA_KEY_DEPRECATED: &str = "ic_comp_alg";
    pub const ICECHUNK_COMPRESSION_ZSTD: &str = "zstd";

    /// Decoded contents of a metadata file's binary header.
    ///
    /// Parsing of `impl_name` and `app_name` is best effort only.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct FileHeader {
        /// Raw, trimmed implementation/client string, e.g. `"ic-2.1.0"`.
        pub impl_name: String,
        /// Best-effort app name: `impl_name` before the first `'-'` (e.g. `"ic"`).
        pub app_name: String,
        /// Best-effort version: `impl_name` after the first `'-'` (e.g. `"2.1.0"`);
        /// `None` if there is no `'-'`.
        pub app_version: Option<String>,
        pub spec_version: SpecVersionBin,
        pub file_type: FileTypeBin,
        pub compression: CompressionAlgorithmBin,
    }

    /// Parse a file header from the first [`ICECHUNK_FILE_HEADER_LEN`] bytes of any
    /// metadata file.
    ///
    /// Discovers (does not assert) the file type, so it works for every metadata
    /// file kind. Tolerant about the impl-name string content.
    pub fn parse_file_header(buf: &[u8]) -> Result<FileHeader, IcechunkFormatError> {
        use IcechunkFormatErrorKind as K;

        if buf.len() < ICECHUNK_FILE_HEADER_LEN {
            return Err(K::InvalidIcechunkHeaderSize {
                found: buf.len(),
                expected: ICECHUNK_FILE_HEADER_LEN,
            })
            .capture();
        }
        if !buf.starts_with(ICECHUNK_FORMAT_MAGIC_BYTES) {
            return Err(K::InvalidMagicNumbers).capture();
        }

        let impl_bytes =
            &buf[ICECHUNK_FORMAT_MAGIC_BYTES.len()..ICECHUNK_SPEC_VERSION_OFFSET];
        let impl_name =
            String::from_utf8_lossy(impl_bytes).trim_end_matches([' ', '\0']).to_string();
        let (app_name, app_version) = match impl_name.split_once('-') {
            Some((name, version)) => (name.to_string(), Some(version.to_string())),
            None => (impl_name.clone(), None),
        };

        let spec_version =
            SpecVersionBin::try_from(buf[ICECHUNK_SPEC_VERSION_OFFSET]).capture()?;

        let file_type_byte = buf[ICECHUNK_FILE_TYPE_OFFSET];
        let file_type = FileTypeBin::try_from(file_type_byte)
            .map_err(|_| K::UnknownFileType { got: file_type_byte })
            .capture()?;

        let compression =
            CompressionAlgorithmBin::try_from(buf[ICECHUNK_COMPRESSION_OFFSET])
                .map_err(|_| K::InvalidCompressionAlgorithm)
                .capture()?;

        Ok(FileHeader {
            impl_name,
            app_name,
            app_version,
            spec_version,
            file_type,
            compression,
        })
    }
}

/// A timestamp for a new snapshot or repo update: `now`, but strictly after
/// `previous`, the timestamp it must follow (the parent snapshot, or the latest
/// update in the ops log).
///
/// Icechunk stores these timestamps in microseconds and requires each to be
/// strictly after the one before. The clock may not have moved past `previous`:
/// in the browser `Utc::now()` is `Date.now()`, which has millisecond
/// resolution, and `previous` may come from another machine whose clock is a
/// little ahead. Then the result is `previous` plus one microsecond.
pub fn timestamp_after(now: DateTime<Utc>, previous: DateTime<Utc>) -> DateTime<Utc> {
    // The bound is a whole microsecond, and storage truncates to microseconds,
    // so whichever wins is stored strictly after `previous`. A `now` in the same
    // microsecond as `previous` loses to the bound.
    now.max(previous.trunc_subsecs(6) + TimeDelta::microseconds(1))
}

#[inline(always)]
#[expect(clippy::needless_pass_by_value)]
pub fn lookup_index_by_key<'a, T: ::flatbuffers::Follow<'a> + 'a, K: Ord>(
    v: ::flatbuffers::Vector<'a, T>,
    key: K,
    f: fn(&<T as ::flatbuffers::Follow<'a>>::Inner, &K) -> Ordering,
) -> Option<usize> {
    if v.is_empty() {
        return None;
    }

    let mut left: usize = 0;
    let mut right = v.len() - 1;

    while left <= right {
        let mid = (left + right) / 2;
        let value = v.get(mid);
        match f(&value, &key) {
            Ordering::Equal => return Some(mid),
            Ordering::Less => left = mid + 1,
            Ordering::Greater => {
                if mid == 0 {
                    return None;
                }
                right = mid - 1;
            }
        }
    }

    None
}

// This macro is used for creating property tests
// which check that serializing and deserializing
// an instance of a type T is equivalent to the
// identity function
// Given pairs of test names and arbitraries to be used
// for the tests, e.g., (n1, a1), (n2, a2),... (nx, ax)
// the tests can be created by doing
// roundtrip_serialization_tests!(n1 - a1, n2 - a2, .... nx - ax)
#[macro_export]
macro_rules! roundtrip_serialization_tests {
    ($($test_name: ident - $generator: ident), +) => {
        $(
            proptest!{
                #[icechunk_macros::test]
                fn $test_name(elem in $generator()) {
                    let bytes = rmp_serde::to_vec(&elem).unwrap();
                    let roundtrip = rmp_serde::from_slice(&bytes).unwrap();
                    assert_eq!(elem, roundtrip);
                }
            }
        )*
    }
}

#[cfg(test)]
pub mod strategies;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategies::{attributes_id, spec_version};
    use pretty_assertions::assert_eq;
    use proptest::prelude::*;

    roundtrip_serialization_tests!(
        serialize_and_deserialize_attribute_ids - attributes_id,
        serialize_and_deserialize_spec_version_bin - spec_version
    );

    #[icechunk_macros::test]
    fn test_timestamp_after() {
        let previous = DateTime::from_timestamp_micros(1_700_000_000_000_000).unwrap();
        let us = TimeDelta::microseconds;
        // the clock moved on: keep it as is
        assert_eq!(
            timestamp_after(previous + TimeDelta::nanoseconds(2_500), previous),
            previous + TimeDelta::nanoseconds(2_500)
        );
        // the same tick, the same microsecond, or behind: one microsecond after
        assert_eq!(timestamp_after(previous, previous), previous + us(1));
        assert_eq!(
            timestamp_after(previous + TimeDelta::nanoseconds(500), previous),
            previous + us(1)
        );
        assert_eq!(
            timestamp_after(previous - TimeDelta::seconds(1), previous),
            previous + us(1)
        );
    }

    #[icechunk_macros::test]
    fn test_object_id_serialization() {
        let sid = SnapshotId::new([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
        assert_eq!(
            serde_json::to_string(&sid).unwrap(),
            r#"[[0,1,2,3,4,5,6,7,8,9,10,11],null]"#
        );
        assert_eq!(String::from(&sid), "000G40R40M30E209185G");
        assert_eq!(sid, SnapshotId::try_from("000G40R40M30E209185G").unwrap());
        let sid = SnapshotId::random();
        assert_eq!(
            serde_json::from_slice::<SnapshotId>(
                serde_json::to_vec(&sid).unwrap().as_slice()
            )
            .unwrap(),
            sid,
        );
    }

    #[icechunk_macros::test]
    fn only_the_canonical_encoding_parses_strictly() {
        let id = SnapshotId::new([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
        let canonical = "000G40R40M30E209185G";
        assert_eq!(SnapshotId::from_canonical_str(canonical), Some(id.clone()));
        for alias in [
            "000g40r40m30e209185g",
            "OOOG40R40M30E209185G",
            "000G40R40M30E2O9I85G",
            "000G40R40M30E2O9L85G",
            // the last character's low 4 bits are padding
            "000G40R40M30E209185H",
        ] {
            assert_eq!(SnapshotId::try_from(alias), Ok(id.clone()), "{alias}");
            assert_eq!(SnapshotId::from_canonical_str(alias), None, "{alias}");
        }
        for wrong in
            ["", &canonical[1..], &format!("{canonical}0"), "000G40R40M30E209185U"]
        {
            assert_eq!(SnapshotId::from_canonical_str(wrong), None, "{wrong}");
        }
    }

    #[icechunk_macros::test]
    fn test_object_id_first_chars_are_every_possible_first_char() {
        // The first character encodes the top 5 bits of the first byte.
        let first_chars: HashSet<char> = (0..=u8::MAX)
            .filter_map(|first_byte| {
                let mut buf = [0u8; 12];
                buf[0] = first_byte;
                String::from(&SnapshotId::new(buf)).chars().next()
            })
            .collect();
        assert_eq!(first_chars, *OBJECT_ID_FIRST_CHARS);
    }

    #[icechunk_macros::test]
    fn two_char_prefixes_cover_the_alphabet() {
        let p = &*OBJECT_ID_TWO_CHAR_PREFIXES;
        assert_eq!(p.len(), 1024);
        assert!(p.windows(2).all(|w| w[0] < w[1]), "sorted and distinct");
        assert!(p.iter().all(
            |s| s.len() == 2 && s.chars().all(|c| OBJECT_ID_FIRST_CHARS.contains(&c))
        ));
        // every random id starts with exactly one of them
        for _ in 0..1000 {
            let id = ChunkId::random().to_string();
            assert_eq!(p.iter().filter(|s| id.starts_with(s.as_str())).count(), 1);
        }
    }

    #[icechunk_macros::test]
    fn test_unknown_spec_version_gives_nice_error() {
        use format_constants::SpecVersionBin;

        let future_version: u8 = 4;
        let result = SpecVersionBin::try_from(future_version);
        assert!(result.is_err());
        let err = result.unwrap_err();

        let msg = err.to_string();
        assert!(
            msg.contains("format version 4"),
            "Error should mention the found version: {msg}"
        );
        assert!(
            msg.contains("upgrade the icechunk library"),
            "Error should suggest upgrading: {msg}"
        );
    }

    /// Build a binary file header with an arbitrary impl string (right-padded to
    /// `ICECHUNK_IMPL_NAME_LEN`, mirroring [`envelope::binary_file_header`]),
    /// so tests can exercise `parse_file_header` directly.
    fn make_header(impl_name: &str, spec: u8, file_type: u8, compression: u8) -> Vec<u8> {
        use format_constants::*;
        let mut buf = Vec::with_capacity(ICECHUNK_FILE_HEADER_LEN);
        buf.extend_from_slice(ICECHUNK_FORMAT_MAGIC_BYTES);
        let padded = format!("{impl_name:<ICECHUNK_IMPL_NAME_LEN$}");
        buf.extend_from_slice(&padded.as_bytes()[..ICECHUNK_IMPL_NAME_LEN]);
        buf.push(spec);
        buf.push(file_type);
        buf.push(compression);
        buf
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_roundtrip() {
        use format_constants::*;
        let mut buf = make_header(
            ICECHUNK_CLIENT_NAME.as_str(),
            SpecVersionBin::V2 as u8,
            FileTypeBin::Snapshot as u8,
            CompressionAlgorithmBin::Zstd as u8,
        );
        // body bytes after the header must be ignored
        buf.extend_from_slice(b"a compressed body would go here");

        let header = parse_file_header(&buf).unwrap();
        assert_eq!(header.impl_name, *ICECHUNK_CLIENT_NAME);
        assert_eq!(header.app_name, "ic");
        assert_eq!(header.app_version.as_deref(), Some(ICECHUNK_LIB_VERSION));
        assert_eq!(header.spec_version, SpecVersionBin::V2);
        assert_eq!(header.file_type, FileTypeBin::Snapshot);
        assert_eq!(header.compression, CompressionAlgorithmBin::Zstd);
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_trims_padding() {
        use format_constants::*;
        // exactly the header, no body: the 24-byte impl field is space-padded
        let buf = make_header(
            "ic-9.9.9",
            SpecVersionBin::V1 as u8,
            FileTypeBin::Manifest as u8,
            CompressionAlgorithmBin::Zstd as u8,
        );
        let header = parse_file_header(&buf).unwrap();
        assert_eq!(header.impl_name, "ic-9.9.9");
        assert_eq!(header.app_name, "ic");
        assert_eq!(header.app_version.as_deref(), Some("9.9.9"));
        assert_eq!(header.spec_version, SpecVersionBin::V1);
        assert_eq!(header.file_type, FileTypeBin::Manifest);
        assert_eq!(header.compression, CompressionAlgorithmBin::Zstd);
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_splits_on_first_dash() {
        use format_constants::*;
        let buf = make_header(
            "ic-2.0.0-alpha.4",
            SpecVersionBin::V2 as u8,
            FileTypeBin::RepoInfo as u8,
            CompressionAlgorithmBin::Zstd as u8,
        );
        let header = parse_file_header(&buf).unwrap();
        assert_eq!(header.impl_name, "ic-2.0.0-alpha.4");
        assert_eq!(header.app_name, "ic");
        assert_eq!(header.app_version.as_deref(), Some("2.0.0-alpha.4"));
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_no_dash_fallback() {
        use format_constants::*;
        let buf = make_header(
            "icjs",
            SpecVersionBin::V2 as u8,
            FileTypeBin::TransactionLog as u8,
            CompressionAlgorithmBin::Zstd as u8,
        );
        let header = parse_file_header(&buf).unwrap();
        assert_eq!(header.impl_name, "icjs");
        assert_eq!(header.app_name, "icjs");
        assert_eq!(header.app_version, None);
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_bad_magic() {
        use format_constants::*;
        let mut buf = make_header(
            "ic-1.0.0",
            SpecVersionBin::V2 as u8,
            FileTypeBin::Snapshot as u8,
            CompressionAlgorithmBin::Zstd as u8,
        );
        buf[0] = b'X';
        let err = parse_file_header(&buf).unwrap_err();
        assert!(matches!(err.kind(), IcechunkFormatErrorKind::InvalidMagicNumbers));
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_too_short() {
        use format_constants::*;
        let buf = vec![0u8; ICECHUNK_FILE_HEADER_LEN - 1];
        let err = parse_file_header(&buf).unwrap_err();
        assert!(matches!(
            err.kind(),
            IcechunkFormatErrorKind::InvalidIcechunkHeaderSize { .. }
        ));
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_unknown_file_type() {
        use format_constants::*;
        let buf = make_header(
            "ic-1.0.0",
            SpecVersionBin::V2 as u8,
            99,
            CompressionAlgorithmBin::Zstd as u8,
        );
        let err = parse_file_header(&buf).unwrap_err();
        assert!(matches!(
            err.kind(),
            IcechunkFormatErrorKind::UnknownFileType { got: 99 }
        ));
    }

    #[icechunk_macros::test]
    fn test_file_type_7_is_unknown() {
        use format_constants::*;
        assert!(FileTypeBin::try_from(7).is_err());
        let buf = make_header(
            "ic-1.0.0",
            SpecVersionBin::V2 as u8,
            7,
            CompressionAlgorithmBin::Zstd as u8,
        );
        let err = parse_file_header(&buf).unwrap_err();
        assert!(matches!(
            err.kind(),
            IcechunkFormatErrorKind::UnknownFileType { got: 7 }
        ));
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_compression_zero() {
        use format_constants::*;
        let buf = make_header(
            "ic-1.0.0",
            SpecVersionBin::V2 as u8,
            FileTypeBin::RepoInfo as u8,
            0,
        );
        let err = parse_file_header(&buf).unwrap_err();
        assert!(matches!(
            err.kind(),
            IcechunkFormatErrorKind::InvalidCompressionAlgorithm
        ));
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_first_unassigned_file_type() {
        use format_constants::*;
        let buf = make_header(
            "ic-1.0.0",
            SpecVersionBin::V2 as u8,
            14,
            CompressionAlgorithmBin::Zstd as u8,
        );
        let err = parse_file_header(&buf).unwrap_err();
        assert!(matches!(
            err.kind(),
            IcechunkFormatErrorKind::UnknownFileType { got: 14 }
        ));
    }

    #[icechunk_macros::test]
    fn test_parse_file_header_bad_spec_version() {
        use format_constants::*;
        let buf = make_header(
            "ic-1.0.0",
            99,
            FileTypeBin::Snapshot as u8,
            CompressionAlgorithmBin::Zstd as u8,
        );
        let err = parse_file_header(&buf).unwrap_err();
        assert!(matches!(
            err.kind(),
            IcechunkFormatErrorKind::InvalidSpecVersion { found: 99, .. }
        ));
    }

    #[icechunk_macros::test]
    fn test_object_metadata_keys_are_portable() {
        use format_constants::*;
        for key in [
            LATEST_ICECHUNK_FORMAT_VERSION_METADATA_KEY,
            ICECHUNK_CLIENT_NAME_METADATA_KEY,
            ICECHUNK_FILE_TYPE_METADATA_KEY,
            ICECHUNK_COMPRESSION_METADATA_KEY,
        ] {
            assert!(
                !key.is_empty()
                    && key.starts_with(|c: char| c.is_ascii_alphabetic())
                    && key.chars().all(|c| c.is_ascii_alphanumeric()),
                "{key} must be ASCII alphanumeric and start with a letter: \
                 Azure rejects `-` and nginx-fronted S3 gateways drop `_`"
            );
        }
    }

    mod ic2_node_ids {
        use super::*;
        use crate::{
            manifest::{ChunkInfo, ChunkPayload, Manifest, NativeChunkRef},
            snapshot::{NodeData, NodeSnapshot, Snapshot},
            transaction_log::TransactionLog,
            v3::ids::{WriterId, new_handle},
        };
        use pretty_assertions::assert_eq;

        fn group(id: NodeId) -> NodeSnapshot {
            NodeSnapshot {
                id,
                path: Path::root(),
                user_data: Bytes::new(),
                node_data: NodeData::Group,
            }
        }

        fn snapshot_with(id: NodeId) -> IcechunkResult<Snapshot> {
            Snapshot::from_iter(
                None,
                None,
                format_constants::SpecVersionBin::V2,
                "",
                None,
                vec![],
                None,
                [Ok(group(id))],
            )
        }

        fn tx_log_with(id: NodeId) -> IcechunkResult<TransactionLog> {
            let empty = Vec::<NodeId>::new();
            TransactionLog::new_from_parts(
                &SnapshotId::random(),
                vec![id].into_iter(),
                empty.clone().into_iter(),
                empty.clone().into_iter(),
                empty.clone().into_iter(),
                empty.clone().into_iter(),
                empty.into_iter(),
                Vec::<(NodeId, std::vec::IntoIter<ChunkIndices>)>::new().into_iter(),
                std::iter::empty(),
            )
        }

        #[icechunk_macros::test]
        fn v2_ids_keep_their_stored_bytes() -> IcechunkResult<()> {
            let id = NodeId::random_v2();
            assert_eq!(&id.0[0..12], &[0; 12]);
            let stored: [u8; 8] = id.0[12..20].try_into().unwrap();
            assert_eq!(id.v2_bytes(), Some(stored));
            assert_eq!(NodeId::from_v2_bytes(stored), id);

            let snapshot = snapshot_with(id.clone())?;
            let snapshot = Snapshot::from_buffer(
                format_constants::SpecVersionBin::V2,
                snapshot.bytes().to_vec(),
            )?;
            assert_eq!(snapshot.get_node(&Path::root())?.id, id);

            let tx = tx_log_with(id.clone())?;
            assert!(tx.group_created(&id));
            assert_eq!(tx.new_groups().collect::<Vec<_>>(), vec![id]);
            Ok(())
        }

        #[icechunk_macros::test]
        fn display_strings() {
            let id = NodeId::from_v2_bytes([0, 1, 2, 3, 4, 5, 6, 7]);
            assert_eq!(id.to_display_string(), "000G40R40M30E");
            assert_eq!(id.to_display_string().len(), 13);
            let handle = new_handle();
            assert_eq!(handle.to_display_string(), handle.to_string());
            assert_eq!(handle.to_display_string().len(), 32);
        }

        #[icechunk_macros::test]
        fn ic2_writers_reject_ic3_ids() {
            let handle = new_handle();
            assert_eq!(handle.v2_bytes(), None);
            assert!(matches!(
                snapshot_with(handle.clone()).map_err(|e| e.kind),
                Err(IcechunkFormatErrorKind::V3(_))
            ));
            assert!(matches!(
                tx_log_with(handle.clone()).map_err(|e| e.kind),
                Err(IcechunkFormatErrorKind::V3(_))
            ));
            let tx = tx_log_with(NodeId::random_v2()).unwrap();
            assert!(!tx.group_created(&handle));
            assert!(!tx.chunks_updated(&handle));
        }

        #[icechunk_macros::tokio_test]
        async fn ic2_manifests_reject_ic3_ids_and_native_refs() {
            let inline = ChunkPayload::Inline(Bytes::from_static(b"x"));
            let native = ChunkPayload::Native(NativeChunkRef {
                writer: WriterId::random(),
                seq: 0,
                offset: 0,
                length: 1,
            });
            for (node, payload) in
                [(new_handle(), inline.clone()), (NodeId::random_v2(), native)]
            {
                let chunk = ChunkInfo { node, coord: ChunkIndices(vec![0]), payload };
                let res = Manifest::from_iter(&ManifestId::random(), [chunk], None).await;
                assert!(matches!(
                    res.map_err(|e| e.kind),
                    Err(IcechunkFormatErrorKind::V3(_))
                ));
            }

            let chunk = ChunkInfo {
                node: NodeId::random_v2(),
                coord: ChunkIndices(vec![0]),
                payload: inline,
            };
            let manifest = Manifest::from_iter(&ManifestId::random(), [chunk], None)
                .await
                .unwrap()
                .unwrap();
            assert!(
                manifest
                    .get_chunk_payload(&new_handle(), &ChunkIndices(vec![0]))
                    .is_err()
            );
        }
    }
}
