//! The Icechunk 3 repo info: refs, the newest snapshot entries and ops, and the
//! embedded roots of the snapshot and ops trees.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, SubsecRound as _, Utc};
use flatbuffers::{FlatBufferBuilder, ForwardsUOffset, Vector, WIPOffset};
use icechunk_types::ICResultExt as _;

use super::{
    V3Error, V3Result,
    page::{
        ObjectKind, TreeRootData, read_record_leaf, read_tree_root, root,
        write_record_leaf, write_tree_root,
    },
    varint::{get_uvarint, get_uvarint_usize, put_uvarint},
};
use crate::{
    IcechunkFormatErrorKind, IcechunkResult, SnapshotId,
    flatbuffers_v3::ic_3 as fb,
    format_constants::SpecVersionBin,
    repo_info::{RepoState, RepoStatus, StoredRepoStatus, UpdateType},
    snapshot::SnapshotProperties,
};

fn malformed(m: impl std::fmt::Display) -> V3Error {
    V3Error::Malformed(m.to_string())
}

fn time_of_micros(us: u64) -> V3Result<DateTime<Utc>> {
    i64::try_from(us)
        .ok()
        .and_then(DateTime::from_timestamp_micros)
        .ok_or_else(|| malformed(format!("time of {us} µs")))
}

/// µs since the epoch; sub-µs precision and times before the epoch are `Invalid`.
fn micros(at: DateTime<Utc>, what: &str) -> V3Result<u64> {
    if !at.timestamp_subsec_nanos().is_multiple_of(1000) {
        return Err(V3Error::Invalid(format!("{what} {at} is not a whole number of µs")));
    }
    u64::try_from(at.timestamp_micros())
        .map_err(|_| V3Error::Invalid(format!("{what} {at} before the epoch")))
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_uvarint(out, b.len() as u64);
    out.extend_from_slice(b);
}

fn put_id(out: &mut Vec<u8>, id: &SnapshotId) {
    out.extend_from_slice(&id.0);
}

fn put_time(out: &mut Vec<u8>, at: DateTime<Utc>, what: &str) -> V3Result<()> {
    put_uvarint(out, micros(at, what)?);
    Ok(())
}

/// Reads one value front to back; every read past the end is `Malformed`.
struct ValueReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ValueReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        ValueReader { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> V3Result<&'a [u8]> {
        let out = self
            .pos
            .checked_add(n)
            .and_then(|end| self.buf.get(self.pos..end))
            .ok_or_else(|| {
                malformed(format!(
                    "value of {} bytes ends before {n} bytes at {}",
                    self.buf.len(),
                    self.pos
                ))
            })?;
        self.pos += n;
        Ok(out)
    }

    fn byte(&mut self) -> V3Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn uvarint(&mut self) -> V3Result<u64> {
        get_uvarint(self.buf, &mut self.pos)
    }

    fn bytes(&mut self) -> V3Result<&'a [u8]> {
        let n = get_uvarint_usize(self.buf, &mut self.pos)?;
        self.take(n)
    }

    fn string(&mut self) -> V3Result<String> {
        let b = self.bytes()?;
        String::from_utf8(b.to_vec()).map_err(|e| malformed(format!("string: {e}")))
    }

    fn id(&mut self) -> V3Result<SnapshotId> {
        snapshot_id_of(self.take(12)?)
    }

    fn time(&mut self) -> V3Result<DateTime<Utc>> {
        time_of_micros(self.uvarint()?)
    }

    fn finish(self) -> V3Result<()> {
        if self.pos != self.buf.len() {
            return Err(malformed(format!(
                "{} bytes after the value",
                self.buf.len() - self.pos
            )));
        }
        Ok(())
    }
}

pub fn snapshot_key(id: &SnapshotId) -> Vec<u8> {
    id.0.to_vec()
}

pub fn snapshot_id_of(key: &[u8]) -> V3Result<SnapshotId> {
    <[u8; 12]>::try_from(key)
        .map(SnapshotId::new)
        .map_err(|_| malformed(format!("snapshot key of {} bytes", key.len())))
}

/// Big-endian, so keys order as their versions.
pub fn op_key(version: u64) -> Vec<u8> {
    version.to_be_bytes().to_vec()
}

pub fn op_version_of(key: &[u8]) -> V3Result<u64> {
    <[u8; 8]>::try_from(key)
        .map(u64::from_be_bytes)
        .map_err(|_| malformed(format!("op key of {} bytes", key.len())))
}

const HAS_PARENT: u8 = 1;
const HAS_MERGE_SOURCE: u8 = 2;
const HAS_MERGED_ANCESTORS: u8 = 4;
const HISTORY_MAY_BE_MISSING: u8 = 8;
const KNOWN_FLAGS: u8 =
    HAS_PARENT | HAS_MERGE_SOURCE | HAS_MERGED_ANCESTORS | HISTORY_MAY_BE_MISSING;

/// The repo info's record of a snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct SnapshotEntry {
    pub parent_id: Option<SnapshotId>,
    pub merge_source: Option<SnapshotId>,
    /// Kept ancestors reached through merges that expiration released. Ascending,
    /// and neither the parent nor the merge source.
    pub merged_ancestors: Vec<SnapshotId>,
    /// Icechunk 2 expiration may have removed history before this snapshot. Set by
    /// the upgrade from Icechunk 2.
    pub history_may_be_missing: bool,
    /// Stored in µs.
    pub flushed_at: DateTime<Utc>,
    pub generation: u64,
    pub message: String,
    pub metadata: SnapshotProperties,
}

impl SnapshotEntry {
    /// The parent, the merge source and the merged ancestors.
    pub fn links(&self) -> impl Iterator<Item = &SnapshotId> {
        self.parent_id.iter().chain(&self.merge_source).chain(&self.merged_ancestors)
    }

    /// Why `merged_ancestors` can't be stored, if it can't.
    fn merged_ancestors_error(&self) -> Option<String> {
        let m = &self.merged_ancestors;
        if !m.windows(2).all(|w| w[0] < w[1]) {
            return Some("merged ancestors don't ascend".to_string());
        }
        m.iter()
            .find(|id| {
                Some(*id) == self.parent_id.as_ref()
                    || Some(*id) == self.merge_source.as_ref()
            })
            .map(|id| format!("merged ancestor {id} is the parent or the merge source"))
    }

    pub fn encode(&self) -> V3Result<Vec<u8>> {
        if let Some(why) = self.merged_ancestors_error() {
            return Err(V3Error::Invalid(why));
        }
        let flags = self.parent_id.as_ref().map_or(0, |_| HAS_PARENT)
            | self.merge_source.as_ref().map_or(0, |_| HAS_MERGE_SOURCE)
            | if self.merged_ancestors.is_empty() { 0 } else { HAS_MERGED_ANCESTORS }
            | if self.history_may_be_missing { HISTORY_MAY_BE_MISSING } else { 0 };
        let mut out = vec![flags];
        self.parent_id
            .iter()
            .chain(&self.merge_source)
            .for_each(|id| put_id(&mut out, id));
        if !self.merged_ancestors.is_empty() {
            put_uvarint(&mut out, self.merged_ancestors.len() as u64);
            self.merged_ancestors.iter().for_each(|id| put_id(&mut out, id));
        }
        put_time(&mut out, self.flushed_at, "flushed_at")?;
        put_uvarint(&mut out, self.generation);
        put_bytes(&mut out, self.message.as_bytes());
        put_uvarint(&mut out, self.metadata.len() as u64);
        for (name, value) in &self.metadata {
            put_bytes(&mut out, name.as_bytes());
            put_bytes(&mut out, &json_bytes(name, value)?);
        }
        Ok(out)
    }

    pub fn decode(value: &[u8]) -> V3Result<Self> {
        let mut r = ValueReader::new(value);
        let flags = r.byte()?;
        if flags & !KNOWN_FLAGS != 0 {
            return Err(malformed(format!("snapshot entry flags {flags:#04x}")));
        }
        let parent_id = (flags & HAS_PARENT != 0).then(|| r.id()).transpose()?;
        let merge_source = (flags & HAS_MERGE_SOURCE != 0).then(|| r.id()).transpose()?;
        let mut merged_ancestors = Vec::new();
        if flags & HAS_MERGED_ANCESTORS != 0 {
            let count = r.uvarint()?;
            if count == 0 {
                return Err(malformed("snapshot entry with 0 merged ancestors"));
            }
            for _ in 0..count {
                merged_ancestors.push(r.id()?);
            }
        }
        let flushed_at = r.time()?;
        let generation = r.uvarint()?;
        let message = r.string()?;
        let count = r.uvarint()?;
        let mut metadata = SnapshotProperties::new();
        for _ in 0..count {
            let name = r.string()?;
            let value = serde_json::from_slice(r.bytes()?)
                .map_err(|e| malformed(format!("metadata {name:?}: {e}")))?;
            if metadata.last_key_value().is_some_and(|(last, _)| *last >= name) {
                return Err(malformed(format!("metadata name {name:?} does not ascend")));
            }
            metadata.insert(name, value);
        }
        r.finish()?;
        let entry = SnapshotEntry {
            parent_id,
            merge_source,
            merged_ancestors,
            history_may_be_missing: flags & HISTORY_MAY_BE_MISSING != 0,
            flushed_at,
            generation,
            message,
            metadata,
        };
        match entry.merged_ancestors_error() {
            Some(why) => Err(malformed(format!("snapshot entry: {why}"))),
            None => Ok(entry),
        }
    }
}

fn json_bytes(name: &str, value: &serde_json::Value) -> V3Result<Vec<u8>> {
    serde_json::to_vec(value)
        .map_err(|e| V3Error::Invalid(format!("metadata {name:?}: {e}")))
}

/// One change of the repository's state.
#[derive(Clone, Debug, PartialEq)]
pub struct Op {
    /// Stored in µs.
    pub updated_at: DateTime<Utc>,
    pub update_type: UpdateType,
}

/// The kind bytes of v3.fbs's op table.
mod kind {
    pub(super) const REPO_INITIALIZED: u8 = 1;
    pub(super) const REPO_MIGRATED: u8 = 2;
    pub(super) const CONFIG_CHANGED: u8 = 3;
    pub(super) const METADATA_CHANGED: u8 = 4;
    pub(super) const TAG_CREATED: u8 = 5;
    pub(super) const TAG_DELETED: u8 = 6;
    pub(super) const BRANCH_CREATED: u8 = 7;
    pub(super) const BRANCH_DELETED: u8 = 8;
    pub(super) const BRANCH_RESET: u8 = 9;
    pub(super) const NEW_COMMIT: u8 = 10;
    pub(super) const COMMIT_AMENDED: u8 = 11;
    pub(super) const NEW_DETACHED_SNAPSHOT: u8 = 12;
    pub(super) const GC_RAN: u8 = 13;
    pub(super) const EXPIRATION_RAN: u8 = 14;
    pub(super) const FEATURE_FLAG_CHANGED: u8 = 15;
    pub(super) const REPO_STATUS_CHANGED: u8 = 16;
    pub(super) const BRANCH_MERGED: u8 = 17;
    pub(super) const COMMITS_SQUASHED: u8 = 18;
}

impl Op {
    pub fn encode(&self) -> V3Result<Vec<u8>> {
        use UpdateType as U;
        let mut out = Vec::new();
        put_time(&mut out, self.updated_at, "updated_at")?;
        let s = |out: &mut Vec<u8>, s: &str| put_bytes(out, s.as_bytes());
        match &self.update_type {
            U::RepoInitializedUpdate => out.push(kind::REPO_INITIALIZED),
            U::RepoMigratedUpdate { from_version, to_version } => {
                out.extend([kind::REPO_MIGRATED, *from_version as u8, *to_version as u8]);
            }
            U::ConfigChangedUpdate => out.push(kind::CONFIG_CHANGED),
            U::MetadataChangedUpdate => out.push(kind::METADATA_CHANGED),
            U::TagCreatedUpdate { name } => {
                out.push(kind::TAG_CREATED);
                s(&mut out, name);
            }
            U::TagDeletedUpdate { name, previous_snap_id } => {
                out.push(kind::TAG_DELETED);
                s(&mut out, name);
                put_id(&mut out, previous_snap_id);
            }
            U::BranchCreatedUpdate { name } => {
                out.push(kind::BRANCH_CREATED);
                s(&mut out, name);
            }
            U::BranchDeletedUpdate { name, previous_snap_id } => {
                out.push(kind::BRANCH_DELETED);
                s(&mut out, name);
                put_id(&mut out, previous_snap_id);
            }
            U::BranchResetUpdate { name, previous_snap_id } => {
                out.push(kind::BRANCH_RESET);
                s(&mut out, name);
                put_id(&mut out, previous_snap_id);
            }
            U::NewCommitUpdate { branch, new_snap_id } => {
                out.push(kind::NEW_COMMIT);
                s(&mut out, branch);
                put_id(&mut out, new_snap_id);
            }
            U::CommitAmendedUpdate { branch, previous_snap_id, new_snap_id } => {
                out.push(kind::COMMIT_AMENDED);
                s(&mut out, branch);
                put_id(&mut out, previous_snap_id);
                put_id(&mut out, new_snap_id);
            }
            U::NewDetachedSnapshotUpdate { new_snap_id } => {
                out.push(kind::NEW_DETACHED_SNAPSHOT);
                put_id(&mut out, new_snap_id);
            }
            U::GCRanUpdate => out.push(kind::GC_RAN),
            U::ExpirationRanUpdate => out.push(kind::EXPIRATION_RAN),
            U::FeatureFlagChanged { id, new_value } => {
                out.push(kind::FEATURE_FLAG_CHANGED);
                put_uvarint(&mut out, u64::from(*id));
                out.push(match new_value {
                    None => 0,
                    Some(false) => 1,
                    Some(true) => 2,
                });
            }
            U::RepoStatusChangedUpdate { status } => {
                out.extend([kind::REPO_STATUS_CHANGED, status.availability_code()]);
                put_time(&mut out, status.set_at(), "status set_at")?;
                match status.limited_availability_reason() {
                    None => out.push(0),
                    Some(reason) => {
                        out.push(1);
                        s(&mut out, reason);
                    }
                }
            }
            U::BranchMergedUpdate { branch, new_snap_id, source_snap_id } => {
                out.push(kind::BRANCH_MERGED);
                s(&mut out, branch);
                put_id(&mut out, new_snap_id);
                put_id(&mut out, source_snap_id);
            }
            // ic[impl squash.ops-log.update]
            U::CommitsSquashedUpdate {
                branch,
                previous_snap_id,
                new_snap_id,
                onto_snap_id,
            } => {
                out.push(kind::COMMITS_SQUASHED);
                s(&mut out, branch);
                put_id(&mut out, previous_snap_id);
                put_id(&mut out, new_snap_id);
                put_id(&mut out, onto_snap_id);
            }
        }
        Ok(out)
    }

    pub fn decode(value: &[u8]) -> V3Result<Self> {
        use UpdateType as U;
        let mut r = ValueReader::new(value);
        let updated_at = r.time()?;
        let spec_version = |b: u8| {
            SpecVersionBin::try_from(b)
                .map_err(|_| malformed(format!("spec version {b}")))
        };
        let update_type = match r.byte()? {
            kind::REPO_INITIALIZED => U::RepoInitializedUpdate,
            kind::REPO_MIGRATED => U::RepoMigratedUpdate {
                from_version: spec_version(r.byte()?)?,
                to_version: spec_version(r.byte()?)?,
            },
            kind::CONFIG_CHANGED => U::ConfigChangedUpdate,
            kind::METADATA_CHANGED => U::MetadataChangedUpdate,
            kind::TAG_CREATED => U::TagCreatedUpdate { name: r.string()? },
            kind::TAG_DELETED => {
                U::TagDeletedUpdate { name: r.string()?, previous_snap_id: r.id()? }
            }
            kind::BRANCH_CREATED => U::BranchCreatedUpdate { name: r.string()? },
            kind::BRANCH_DELETED => {
                U::BranchDeletedUpdate { name: r.string()?, previous_snap_id: r.id()? }
            }
            kind::BRANCH_RESET => {
                U::BranchResetUpdate { name: r.string()?, previous_snap_id: r.id()? }
            }
            kind::NEW_COMMIT => {
                U::NewCommitUpdate { branch: r.string()?, new_snap_id: r.id()? }
            }
            kind::COMMIT_AMENDED => U::CommitAmendedUpdate {
                branch: r.string()?,
                previous_snap_id: r.id()?,
                new_snap_id: r.id()?,
            },
            kind::NEW_DETACHED_SNAPSHOT => {
                U::NewDetachedSnapshotUpdate { new_snap_id: r.id()? }
            }
            kind::GC_RAN => U::GCRanUpdate,
            kind::EXPIRATION_RAN => U::ExpirationRanUpdate,
            kind::FEATURE_FLAG_CHANGED => {
                let id = r.uvarint()?;
                let id = u16::try_from(id)
                    .map_err(|_| malformed(format!("feature flag id {id}")))?;
                let new_value = match r.byte()? {
                    0 => None,
                    1 => Some(false),
                    2 => Some(true),
                    b => return Err(malformed(format!("feature flag setting {b}"))),
                };
                U::FeatureFlagChanged { id, new_value }
            }
            kind::REPO_STATUS_CHANGED => {
                let availability = r.byte()?;
                let set_at = r.time()?;
                let reason = match r.byte()? {
                    0 => None,
                    1 => Some(r.string()?),
                    b => return Err(malformed(format!("status reason presence {b}"))),
                };
                U::RepoStatusChangedUpdate {
                    status: StoredRepoStatus::from_stored(availability, set_at, reason),
                }
            }
            kind::BRANCH_MERGED => U::BranchMergedUpdate {
                branch: r.string()?,
                new_snap_id: r.id()?,
                source_snap_id: r.id()?,
            },
            kind::COMMITS_SQUASHED => U::CommitsSquashedUpdate {
                branch: r.string()?,
                previous_snap_id: r.id()?,
                new_snap_id: r.id()?,
                onto_snap_id: r.id()?,
            },
            k => return Err(malformed(format!("op kind {k}"))),
        };
        r.finish()?;
        Ok(Op { updated_at, update_type })
    }
}

macro_rules! random_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        /// All zeros by default, a placeholder until a root is written.
        #[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
        pub struct $name(pub [u8; 12]);

        impl $name {
            pub fn random() -> Self {
                Self(rand::random())
            }

            /// The 24 lowercase hex digits of [`Display`](std::fmt::Display).
            pub fn parse(hex: &str) -> Option<Self> {
                if hex.len() != 24 || !hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
                    return None;
                }
                let mut bytes = [0u8; 12];
                for (i, byte) in bytes.iter_mut().enumerate() {
                    *byte = u8::from_str_radix(hex.get(2 * i..2 * i + 2)?, 16).ok()?;
                }
                Some(Self(bytes))
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}({self})", stringify!($name))
            }
        }
    };
}

random_id!(
    /// The random id of one catalog update, the same in each of its attempts.
    ChangeId
);

random_id!(
    /// A root's random token, fresh for every create attempt of the root. Each root
    /// records the token of the root it was built on.
    RootToken
);

/// The contents of one version of the repo info.
#[derive(Clone, Debug, PartialEq)]
pub struct RepoInfoData {
    pub token: RootToken,
    pub change_id: ChangeId,
    /// The token of version `N - 1`; for the first version, `catalog/created`'s.
    pub base_token: RootToken,
    pub status: StoredRepoStatus,
    pub config: Option<Vec<u8>>,
    pub metadata: SnapshotProperties,
    pub enabled_feature_flags: Vec<u16>,
    pub disabled_feature_flags: Vec<u16>,
    pub branches: BTreeMap<String, SnapshotId>,
    pub tags: BTreeMap<String, SnapshotId>,
    pub deleted_tags: BTreeSet<String>,
    pub snapshots: BTreeMap<SnapshotId, SnapshotEntry>,
    pub snapshot_tree: TreeRootData,
    pub ops: BTreeMap<u64, Op>,
    pub ops_tree: TreeRootData,
}

impl RepoInfoData {
    pub fn resolve_branch(&self, name: &str) -> IcechunkResult<SnapshotId> {
        self.branches
            .get(name)
            .cloned()
            .ok_or_else(|| IcechunkFormatErrorKind::BranchNotFound {
                branch: name.to_string(),
            })
            .capture()
    }

    pub fn resolve_tag(&self, name: &str) -> IcechunkResult<SnapshotId> {
        self.tags
            .get(name)
            .cloned()
            .ok_or_else(|| IcechunkFormatErrorKind::TagNotFound { tag: name.to_string() })
            .capture()
    }

    /// Stores `status` with its time truncated to µs, as Icechunk 2 does.
    pub fn set_status(&mut self, status: &RepoStatus) {
        self.status = StoredRepoStatus::new(&RepoStatus {
            set_at: status.set_at.trunc_subsecs(6),
            ..status.clone()
        });
    }

    /// As `RepoInfo::update_feature_flag`.
    pub fn set_feature_flag(&mut self, id: u16, enabled: Option<bool>) {
        let without = |flags: &[u16]| -> Vec<u16> {
            flags.iter().copied().filter(|f| *f != id).collect()
        };
        let with = |flags: &[u16]| -> Vec<u16> {
            flags
                .iter()
                .copied()
                .chain([id])
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        };
        let (enabled_flags, disabled_flags) = match enabled {
            Some(true) => {
                (with(&self.enabled_feature_flags), without(&self.disabled_feature_flags))
            }
            Some(false) => {
                (without(&self.enabled_feature_flags), with(&self.disabled_feature_flags))
            }
            None => (
                without(&self.enabled_feature_flags),
                without(&self.disabled_feature_flags),
            ),
        };
        self.enabled_feature_flags = enabled_flags;
        self.disabled_feature_flags = disabled_flags;
    }

    pub fn newest_op(&self) -> Option<(u64, &Op)> {
        self.ops.last_key_value().map(|(v, op)| (*v, op))
    }
}

impl RepoState for RepoInfoData {
    fn feature_flag_enabled(&self, id: u16) -> IcechunkResult<Option<bool>> {
        Ok(if self.enabled_feature_flags.contains(&id) {
            Some(true)
        } else if self.disabled_feature_flags.contains(&id) {
            Some(false)
        } else {
            None
        })
    }

    fn status(&self) -> IcechunkResult<RepoStatus> {
        Ok(self.status.repo_status())
    }
}

type RefsOffset<'a> = WIPOffset<Vector<'a, ForwardsUOffset<fb::Ref<'a>>>>;

fn write_refs<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    refs: &BTreeMap<String, SnapshotId>,
) -> RefsOffset<'a> {
    let refs: Vec<_> = refs
        .iter()
        .map(|(name, id)| {
            let args = fb::RefArgs {
                name: Some(fbb.create_string(name)),
                snapshot: Some(&fb::ObjectId12(id.0)),
            };
            fb::Ref::create(fbb, &args)
        })
        .collect();
    fbb.create_vector(&refs)
}

fn read_refs(
    refs: Option<Vector<'_, ForwardsUOffset<fb::Ref<'_>>>>,
    what: &str,
) -> V3Result<BTreeMap<String, SnapshotId>> {
    let mut out = BTreeMap::new();
    for r in refs.iter().flat_map(|v| v.iter()) {
        if out.insert(r.name().to_string(), SnapshotId::new(r.snapshot().0)).is_some() {
            return Err(malformed(format!("{what} {:?} stored twice", r.name())));
        }
    }
    Ok(out)
}

/// The records of an embedded record leaf, keys strictly ascending.
fn read_records<K: Ord, V>(
    base: &[u8],
    leaf: fb::RecordLeaf<'_>,
    what: &str,
    key: fn(&[u8]) -> V3Result<K>,
    value: fn(&[u8]) -> V3Result<V>,
) -> V3Result<BTreeMap<K, V>> {
    let records = read_record_leaf(base, leaf)?;
    if records.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err(malformed(format!("{what} keys do not ascend")));
    }
    records.iter().map(|(k, v)| Ok((key(k)?, value(v)?))).collect()
}

/// `FlatBuffers` payload of a repo info.
pub fn encode_repo_info(info: &RepoInfoData) -> V3Result<Vec<u8>> {
    let snapshots = info
        .snapshots
        .iter()
        .map(|(id, e)| Ok((snapshot_key(id), e.encode()?)))
        .collect::<V3Result<Vec<_>>>()?;
    let ops = info
        .ops
        .iter()
        .map(|(v, op)| Ok((op_key(*v), op.encode()?)))
        .collect::<V3Result<Vec<_>>>()?;
    let set_at = micros(info.status.set_at(), "status set_at")?;

    let mut fbb = FlatBufferBuilder::new();
    let reason = info.status.limited_availability_reason().map(|r| fbb.create_string(r));
    let status = fb::RepoStatus::create(
        &mut fbb,
        &fb::RepoStatusArgs {
            availability: info.status.availability_code(),
            set_at,
            limited_availability_reason: reason,
        },
    );
    let config = info.config.as_ref().map(|c| fbb.create_vector(c));
    let metadata = info
        .metadata
        .iter()
        .map(|(name, value)| {
            let value = json_bytes(name, value)?;
            let args = fb::MetadataItemArgs {
                name: Some(fbb.create_string(name)),
                value: Some(fbb.create_vector(&value)),
            };
            Ok(fb::MetadataItem::create(&mut fbb, &args))
        })
        .collect::<V3Result<Vec<_>>>()?;
    let metadata = fbb.create_vector(&metadata);
    let enabled_feature_flags = fbb.create_vector(&info.enabled_feature_flags);
    let disabled_feature_flags = fbb.create_vector(&info.disabled_feature_flags);
    let branches = write_refs(&mut fbb, &info.branches);
    let tags = write_refs(&mut fbb, &info.tags);
    let deleted_tags: Vec<_> =
        info.deleted_tags.iter().map(|t| fbb.create_string(t)).collect();
    let deleted_tags = fbb.create_vector(&deleted_tags);
    let snapshots = write_record_leaf(&mut fbb, &snapshots)?;
    let snapshot_tree =
        write_tree_root(&mut fbb, &info.snapshot_tree, ObjectKind::RecordLeaf)?;
    let ops = write_record_leaf(&mut fbb, &ops)?;
    let ops_tree = write_tree_root(&mut fbb, &info.ops_tree, ObjectKind::RecordLeaf)?;

    let repo_info = fb::RepoInfo::create(
        &mut fbb,
        &fb::RepoInfoArgs {
            spec_version: SpecVersionBin::V3 as u8,
            token: Some(&fb::ObjectId12(info.token.0)),
            change_id: Some(&fb::ObjectId12(info.change_id.0)),
            base_token: Some(&fb::ObjectId12(info.base_token.0)),
            status: Some(status),
            config,
            metadata: Some(metadata),
            enabled_feature_flags: Some(enabled_feature_flags),
            disabled_feature_flags: Some(disabled_feature_flags),
            branches: Some(branches),
            tags: Some(tags),
            deleted_tags: Some(deleted_tags),
            snapshots: Some(snapshots),
            snapshot_tree: Some(snapshot_tree),
            ops: Some(ops),
            ops_tree: Some(ops_tree),
        },
    );
    fbb.finish(repo_info, None);
    Ok(fbb.finished_data().to_vec())
}

pub fn decode_repo_info(payload: &[u8]) -> V3Result<RepoInfoData> {
    let r = root::<fb::RepoInfo<'_>>(payload)?;
    if r.spec_version() != SpecVersionBin::V3 as u8 {
        return Err(malformed(format!("repo info of spec version {}", r.spec_version())));
    }
    let s = r.status();
    let status = StoredRepoStatus::from_stored(
        s.availability(),
        time_of_micros(s.set_at())?,
        s.limited_availability_reason().map(String::from),
    );
    let mut metadata = SnapshotProperties::new();
    for item in r.metadata().iter().flat_map(|v| v.iter()) {
        let value = serde_json::from_slice(item.value().bytes())
            .map_err(|e| malformed(format!("metadata {:?}: {e}", item.name())))?;
        if metadata.insert(item.name().to_string(), value).is_some() {
            return Err(malformed(format!("metadata {:?} stored twice", item.name())));
        }
    }
    let flags =
        |v: Option<Vector<'_, u16>>| v.map(|v| v.iter().collect()).unwrap_or_default();
    Ok(RepoInfoData {
        token: RootToken(r.token().0),
        change_id: ChangeId(r.change_id().0),
        base_token: RootToken(r.base_token().0),
        status,
        config: r.config().map(|c| c.bytes().to_vec()),
        metadata,
        enabled_feature_flags: flags(r.enabled_feature_flags()),
        disabled_feature_flags: flags(r.disabled_feature_flags()),
        branches: read_refs(r.branches(), "branch")?,
        tags: read_refs(r.tags(), "tag")?,
        deleted_tags: r
            .deleted_tags()
            .map(|v| v.iter().map(String::from).collect())
            .unwrap_or_default(),
        snapshots: read_records(
            payload,
            r.snapshots(),
            "snapshot",
            snapshot_id_of,
            SnapshotEntry::decode,
        )?,
        snapshot_tree: read_tree_root(
            payload,
            r.snapshot_tree(),
            ObjectKind::RecordLeaf,
        )?,
        ops: read_records(payload, r.ops(), "op", op_version_of, Op::decode)?,
        ops_tree: read_tree_root(payload, r.ops_tree(), ObjectKind::RecordLeaf)?,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use chrono::{DateTime, Utc};
    use flatbuffers::FlatBufferBuilder;
    use serde_json::json;

    use super::*;
    use crate::{
        IcechunkFormatErrorKind, SnapshotId,
        flatbuffers_v3::ic_3 as fb,
        format_constants::{FileTypeBin, SpecVersionBin, parse_file_header},
        repo_info::{RepoInfo, RepoState, StoredRepoStatus, UpdateType},
        snapshot::{SnapshotInfo, SnapshotProperties},
        v3::{
            V3Error, V3Result,
            page::{
                ChildRef, LeafEntries, LeafOrInternal, ObjectKind, Page, PageId,
                TreeRootData, decode_object, encode_object, write_record_leaf,
                write_tree_root,
            },
            varint::put_uvarint,
        },
    };

    fn id(b: u8) -> SnapshotId {
        SnapshotId::new([b; 12])
    }

    fn t(us: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_micros(us).unwrap()
    }

    fn props(items: &[(&str, serde_json::Value)]) -> SnapshotProperties {
        items.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()
    }

    fn entry(
        parent_id: Option<SnapshotId>,
        merge_source: Option<SnapshotId>,
    ) -> SnapshotEntry {
        SnapshotEntry {
            parent_id,
            merge_source,
            merged_ancestors: Vec::new(),
            history_may_be_missing: false,
            flushed_at: t(1_700_000_000_123_456),
            generation: 42,
            message: "a commit".into(),
            metadata: props(&[
                ("author", json!("me")),
                ("n", json!([1, 2, {"x": null}])),
            ]),
        }
    }

    fn is_malformed<T>(r: V3Result<T>) -> bool {
        r.is_err_and(|e| matches!(e, V3Error::Malformed(_)))
    }

    fn put_str(out: &mut Vec<u8>, s: &[u8]) {
        put_uvarint(out, s.len() as u64);
        out.extend_from_slice(s);
    }

    /// An entry without parent or merge source: flags, time 1, generation 1, the
    /// message, then `metadata` as stored.
    fn raw_entry(message: &[u8], metadata: &[(&[u8], &[u8])]) -> Vec<u8> {
        let mut out = vec![0];
        put_uvarint(&mut out, 1);
        put_uvarint(&mut out, 1);
        put_str(&mut out, message);
        put_uvarint(&mut out, metadata.len() as u64);
        for (name, value) in metadata {
            put_str(&mut out, name);
            put_str(&mut out, value);
        }
        out
    }

    #[test]
    fn snapshot_entries_round_trip() {
        for (parent, merge) in [
            (None, None),
            (Some(id(1)), None),
            (None, Some(id(2))),
            (Some(id(1)), Some(id(2))),
        ] {
            let e = entry(parent, merge);
            assert_eq!(SnapshotEntry::decode(&e.encode().unwrap()).unwrap(), e);
        }
        let e = SnapshotEntry {
            message: "größer → 快照 🧊".into(),
            metadata: SnapshotProperties::new(),
            ..entry(Some(id(3)), None)
        };
        assert_eq!(SnapshotEntry::decode(&e.encode().unwrap()).unwrap(), e);
        assert!(SnapshotEntry::decode(&raw_entry(b"", &[])).is_ok());
    }

    #[test]
    fn malformed_snapshot_entries_are_refused() {
        let valid = entry(Some(id(1)), Some(id(2))).encode().unwrap();

        let mut unknown_flag = valid.clone();
        unknown_flag[0] |= 0b1_0000;
        assert!(is_malformed(SnapshotEntry::decode(&unknown_flag)));
        let mut marked = valid.clone();
        marked[0] |= 0b1000;
        assert!(SnapshotEntry::decode(&marked).unwrap().history_may_be_missing);

        assert!(is_malformed(SnapshotEntry::decode(&valid[..valid.len() - 1])));
        assert!(is_malformed(SnapshotEntry::decode(&valid[..5])));
        assert!(is_malformed(SnapshotEntry::decode(&[])));

        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(is_malformed(SnapshotEntry::decode(&trailing)));

        let descending = raw_entry(b"m", &[(b"b", b"1"), (b"a", b"1")]);
        assert!(is_malformed(SnapshotEntry::decode(&descending)));
        let repeated = raw_entry(b"m", &[(b"a", b"1"), (b"a", b"2")]);
        assert!(is_malformed(SnapshotEntry::decode(&repeated)));

        let not_json = raw_entry(b"m", &[(b"a", b"{")]);
        assert!(is_malformed(SnapshotEntry::decode(&not_json)));

        assert!(is_malformed(SnapshotEntry::decode(&raw_entry(&[0xff], &[]))));
        let bad_name = raw_entry(b"m", &[(&[0xc3], b"1")]);
        assert!(is_malformed(SnapshotEntry::decode(&bad_name)));
    }

    #[test]
    fn snapshot_entries_round_trip_merged_ancestors() {
        for merged in [vec![id(3)], vec![id(3), id(4), id(9)]] {
            for (parent, merge) in
                [(None, None), (Some(id(1)), None), (Some(id(1)), Some(id(2)))]
            {
                let e = SnapshotEntry {
                    merged_ancestors: merged.clone(),
                    ..entry(parent, merge)
                };
                let stored = e.encode().unwrap();
                assert_eq!(stored[0] & 0b100, 0b100);
                assert_eq!(SnapshotEntry::decode(&stored).unwrap(), e);
            }
        }
        // an entry without merged ancestors is stored as before
        let stored = entry(Some(id(1)), Some(id(2))).encode().unwrap();
        assert_eq!(stored[0], 0b011);
    }

    #[test]
    fn snapshot_entries_round_trip_the_history_mark() {
        for (parent, merge) in
            [(None, None), (Some(id(1)), None), (Some(id(1)), Some(id(2)))]
        {
            let plain = entry(parent, merge);
            let marked = SnapshotEntry { history_may_be_missing: true, ..plain.clone() };
            let stored = marked.encode().unwrap();
            assert_eq!(stored[0] & 0b1000, 0b1000);
            assert_eq!(SnapshotEntry::decode(&stored).unwrap(), marked);
            // the mark is the only difference
            let mut unmarked = stored.clone();
            unmarked[0] &= !0b1000;
            assert_eq!(unmarked, plain.encode().unwrap());
        }
        let both = SnapshotEntry {
            merged_ancestors: vec![id(3)],
            history_may_be_missing: true,
            ..entry(Some(id(1)), Some(id(2)))
        };
        let stored = both.encode().unwrap();
        assert_eq!(stored[0], 0b1111);
        assert_eq!(SnapshotEntry::decode(&stored).unwrap(), both);
        // an entry without the mark is stored as before
        assert_eq!(entry(Some(id(1)), Some(id(2))).encode().unwrap()[0], 0b011);
    }

    #[test]
    fn snapshot_entry_links() {
        let e = SnapshotEntry {
            merged_ancestors: vec![id(3), id(4)],
            ..entry(Some(id(1)), Some(id(2)))
        };
        assert_eq!(e.links().cloned().collect::<Vec<_>>(), [id(1), id(2), id(3), id(4)]);
        assert_eq!(entry(None, None).links().count(), 0);
    }

    /// Flags, parent 1, merge source 2, then `merged` as stored, then the rest of a
    /// valid entry.
    fn raw_merged(count: u64, merged: &[SnapshotId]) -> Vec<u8> {
        let mut out = vec![0b111];
        out.extend_from_slice(&id(1).0);
        out.extend_from_slice(&id(2).0);
        put_uvarint(&mut out, count);
        for m in merged {
            out.extend_from_slice(&m.0);
        }
        out.extend_from_slice(&raw_entry(b"m", &[])[1..]);
        out
    }

    #[test]
    fn malformed_merged_ancestors_are_refused() {
        assert!(SnapshotEntry::decode(&raw_merged(2, &[id(3), id(4)])).is_ok());
        // a count of 0
        assert!(is_malformed(SnapshotEntry::decode(&raw_merged(0, &[]))));
        // not ascending, repeated
        assert!(is_malformed(SnapshotEntry::decode(&raw_merged(2, &[id(4), id(3)]))));
        assert!(is_malformed(SnapshotEntry::decode(&raw_merged(2, &[id(3), id(3)]))));
        // the parent, the merge source
        assert!(is_malformed(SnapshotEntry::decode(&raw_merged(1, &[id(1)]))));
        assert!(is_malformed(SnapshotEntry::decode(&raw_merged(1, &[id(2)]))));
        // fewer ids than the count
        assert!(is_malformed(SnapshotEntry::decode(&raw_merged(3, &[id(3), id(4)]))));

        let invalid = |merged: Vec<SnapshotId>| {
            let e = SnapshotEntry {
                merged_ancestors: merged,
                ..entry(Some(id(1)), Some(id(2)))
            };
            matches!(e.encode(), Err(V3Error::Invalid(_)))
        };
        assert!(invalid(vec![id(4), id(3)]));
        assert!(invalid(vec![id(1)]));
        assert!(invalid(vec![id(2)]));
    }

    #[test]
    fn snapshot_entries_need_microsecond_times() {
        let mut e = entry(None, None);
        e.flushed_at = DateTime::from_timestamp_nanos(1_700_000_000_123_456_789);
        assert!(matches!(e.encode(), Err(V3Error::Invalid(_))));
    }

    fn all_update_types() -> Vec<UpdateType> {
        let name = || "main/ü".to_string();
        vec![
            UpdateType::RepoInitializedUpdate,
            UpdateType::RepoMigratedUpdate {
                from_version: SpecVersionBin::V2,
                to_version: SpecVersionBin::V3,
            },
            UpdateType::ConfigChangedUpdate,
            UpdateType::MetadataChangedUpdate,
            UpdateType::TagCreatedUpdate { name: name() },
            UpdateType::TagDeletedUpdate { name: name(), previous_snap_id: id(1) },
            UpdateType::BranchCreatedUpdate { name: name() },
            UpdateType::BranchDeletedUpdate { name: name(), previous_snap_id: id(2) },
            UpdateType::BranchResetUpdate { name: name(), previous_snap_id: id(3) },
            UpdateType::NewCommitUpdate { branch: name(), new_snap_id: id(4) },
            UpdateType::CommitAmendedUpdate {
                branch: name(),
                previous_snap_id: id(5),
                new_snap_id: id(6),
            },
            UpdateType::NewDetachedSnapshotUpdate { new_snap_id: id(7) },
            UpdateType::GCRanUpdate,
            UpdateType::ExpirationRanUpdate,
            UpdateType::FeatureFlagChanged { id: 300, new_value: None },
            UpdateType::FeatureFlagChanged { id: 1, new_value: Some(false) },
            UpdateType::FeatureFlagChanged { id: u16::MAX, new_value: Some(true) },
            UpdateType::RepoStatusChangedUpdate {
                status: StoredRepoStatus::from_stored(1, t(5), Some("read only".into())),
            },
            UpdateType::RepoStatusChangedUpdate {
                status: StoredRepoStatus::from_stored(0, t(6), None),
            },
            UpdateType::RepoStatusChangedUpdate {
                status: StoredRepoStatus::from_stored(77, t(7), Some(String::new())),
            },
            UpdateType::BranchMergedUpdate {
                branch: name(),
                new_snap_id: id(8),
                source_snap_id: id(9),
            },
            UpdateType::CommitsSquashedUpdate {
                branch: name(),
                previous_snap_id: id(10),
                new_snap_id: id(11),
                onto_snap_id: id(12),
            },
        ]
    }

    // ic[verify squash.ops-log.update]
    #[test]
    fn ops_round_trip() {
        for (i, update_type) in all_update_types().into_iter().enumerate() {
            let op = Op { updated_at: t(1_000_000 + i as i64), update_type };
            assert_eq!(Op::decode(&op.encode().unwrap()).unwrap(), op);
        }
    }

    #[test]
    fn malformed_ops_are_refused() {
        let raw = |kind: u8, payload: &[u8]| {
            let mut out = Vec::new();
            put_uvarint(&mut out, 9);
            out.push(kind);
            out.extend_from_slice(payload);
            out
        };
        assert!(Op::decode(&raw(1, &[])).is_ok());
        assert!(is_malformed(Op::decode(&raw(0, &[]))));
        assert!(is_malformed(Op::decode(&raw(19, &[]))));

        let op = Op {
            updated_at: t(9),
            update_type: UpdateType::CommitAmendedUpdate {
                branch: "main".into(),
                previous_snap_id: id(1),
                new_snap_id: id(2),
            },
        };
        let valid = op.encode().unwrap();
        assert!(is_malformed(Op::decode(&valid[..valid.len() - 1])));
        assert!(is_malformed(Op::decode(&valid[..1])));
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(is_malformed(Op::decode(&trailing)));

        assert!(Op::decode(&raw(15, &[5, 2])).is_ok());
        assert!(is_malformed(Op::decode(&raw(15, &[5, 3]))));
        assert!(is_malformed(Op::decode(&raw(2, &[2, 9]))));
        assert!(is_malformed(Op::decode(&raw(5, &[1, 0xff]))));
    }

    #[test]
    fn keys_order_as_their_values() {
        let versions = [0, 1, 255, 256, u64::MAX];
        for a in versions {
            assert_eq!(op_version_of(&op_key(a)).unwrap(), a);
            for b in versions {
                assert_eq!(op_key(a) < op_key(b), a < b);
            }
        }
        assert!(is_malformed(op_version_of(&[0; 7])));
        assert_eq!(snapshot_id_of(&snapshot_key(&id(4))).unwrap(), id(4));
        assert!(is_malformed(snapshot_id_of(&[0; 11])));
    }

    fn empty_record_tree() -> TreeRootData {
        TreeRootData {
            height: 0,
            root: LeafOrInternal::Leaf(LeafEntries::Record(Vec::new())),
            entry_count: 0,
            object_count: 0,
            stored_bytes: 0,
        }
    }

    fn minimal_info() -> RepoInfoData {
        RepoInfoData {
            token: RootToken([0; 12]),
            change_id: ChangeId([0; 12]),
            base_token: RootToken([0; 12]),
            status: StoredRepoStatus::from_stored(0, t(1), None),
            config: None,
            metadata: SnapshotProperties::new(),
            enabled_feature_flags: Vec::new(),
            disabled_feature_flags: Vec::new(),
            branches: BTreeMap::new(),
            tags: BTreeMap::new(),
            deleted_tags: BTreeSet::new(),
            snapshots: BTreeMap::new(),
            snapshot_tree: empty_record_tree(),
            ops: BTreeMap::new(),
            ops_tree: empty_record_tree(),
        }
    }

    fn full_info() -> RepoInfoData {
        let tree_entry = entry(None, None);
        let children = (0..2u8)
            .map(|i| ChildRef {
                first_key: op_key(u64::from(i) * 100),
                id: PageId::new([i + 20; 12]),
                entries: 100,
                stored_bytes: 4_000,
                objects: 1,
            })
            .collect();
        RepoInfoData {
            token: RootToken([7; 12]),
            change_id: ChangeId([8; 12]),
            base_token: RootToken([9; 12]),
            status: StoredRepoStatus::from_stored(
                1,
                t(5_000_000),
                Some("maintenance".into()),
            ),
            config: Some(vec![1, 2, 3, 0, 255]),
            metadata: props(&[("owner", json!("team")), ("size", json!(3))]),
            enabled_feature_flags: vec![1, 5],
            disabled_feature_flags: vec![2],
            branches: [("main".to_string(), id(3)), ("dev".to_string(), id(2))].into(),
            tags: [("v1".to_string(), id(1))].into(),
            deleted_tags: ["old".to_string()].into(),
            snapshots: [
                (id(1), entry(None, None)),
                (id(2), entry(Some(id(1)), None)),
                (id(3), entry(Some(id(1)), Some(id(2)))),
            ]
            .into(),
            snapshot_tree: TreeRootData {
                height: 0,
                root: LeafOrInternal::Leaf(LeafEntries::Record(vec![(
                    snapshot_key(&id(0)),
                    tree_entry.encode().unwrap(),
                )])),
                entry_count: 1,
                object_count: 0,
                stored_bytes: 0,
            },
            ops: [
                (
                    200,
                    Op {
                        updated_at: t(10),
                        update_type: UpdateType::ConfigChangedUpdate,
                    },
                ),
                (
                    201,
                    Op {
                        updated_at: t(11),
                        update_type: UpdateType::NewCommitUpdate {
                            branch: "main".into(),
                            new_snap_id: id(3),
                        },
                    },
                ),
            ]
            .into(),
            ops_tree: TreeRootData {
                height: 1,
                root: LeafOrInternal::Internal { level: 1, children },
                entry_count: 200,
                object_count: 2,
                stored_bytes: 8_000,
            },
        }
    }

    #[test]
    fn random_ids_print_and_parse_as_hex() {
        let token = RootToken([0xab; 12]);
        assert_eq!(token.to_string(), "ab".repeat(12));
        assert_eq!(RootToken::parse(&token.to_string()), Some(token));
        let change = ChangeId::random();
        assert_eq!(ChangeId::parse(&change.to_string()), Some(change));
        assert_ne!(ChangeId::random(), ChangeId::random());
        for bad in
            ["", &"ab".repeat(11), &"AB".repeat(12), &"ab".repeat(13), &"g0".repeat(12)]
        {
            assert_eq!(RootToken::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn repo_infos_round_trip() {
        let info = full_info();
        assert_eq!(decode_repo_info(&encode_repo_info(&info).unwrap()).unwrap(), info);
        let info = RepoInfoData { config: None, ..full_info() };
        assert_eq!(decode_repo_info(&encode_repo_info(&info).unwrap()).unwrap(), info);
        let info = minimal_info();
        assert_eq!(decode_repo_info(&encode_repo_info(&info).unwrap()).unwrap(), info);
    }

    /// A repo info table with the given spec version, snapshot keys and branches, as
    /// stored.
    fn raw_repo_info(
        spec_version: u8,
        snapshot_keys: &[Vec<u8>],
        branches: &[(&str, SnapshotId)],
    ) -> Vec<u8> {
        let value = entry(None, None).encode().unwrap();
        let records: Vec<_> =
            snapshot_keys.iter().map(|k| (k.clone(), value.clone())).collect();
        let mut fbb = FlatBufferBuilder::new();
        let status = fb::RepoStatus::create(&mut fbb, &fb::RepoStatusArgs::default());
        let snapshots = write_record_leaf(&mut fbb, &records).unwrap();
        let snapshot_tree =
            write_tree_root(&mut fbb, &empty_record_tree(), ObjectKind::RecordLeaf)
                .unwrap();
        let ops = write_record_leaf(&mut fbb, &[]).unwrap();
        let ops_tree =
            write_tree_root(&mut fbb, &empty_record_tree(), ObjectKind::RecordLeaf)
                .unwrap();
        let branches: Vec<_> = branches
            .iter()
            .map(|(name, snap)| {
                let args = fb::RefArgs {
                    name: Some(fbb.create_string(name)),
                    snapshot: Some(&fb::ObjectId12(snap.0)),
                };
                fb::Ref::create(&mut fbb, &args)
            })
            .collect();
        let branches = fbb.create_vector(&branches);
        let info = fb::RepoInfo::create(
            &mut fbb,
            &fb::RepoInfoArgs {
                spec_version,
                token: Some(&fb::ObjectId12([0; 12])),
                change_id: Some(&fb::ObjectId12([0; 12])),
                base_token: Some(&fb::ObjectId12([0; 12])),
                status: Some(status),
                branches: Some(branches),
                snapshots: Some(snapshots),
                snapshot_tree: Some(snapshot_tree),
                ops: Some(ops),
                ops_tree: Some(ops_tree),
                ..Default::default()
            },
        );
        fbb.finish(info, None);
        fbb.finished_data().to_vec()
    }

    #[test]
    fn malformed_repo_infos_are_refused() {
        let keys = [snapshot_key(&id(1)), snapshot_key(&id(2))];
        let decoded =
            decode_repo_info(&raw_repo_info(3, &keys, &[("main", id(1))])).unwrap();
        assert_eq!(decoded.snapshots.len(), 2);
        assert_eq!(decoded.branches, [("main".to_string(), id(1))].into());

        assert!(is_malformed(decode_repo_info(&raw_repo_info(2, &keys, &[]))));
        assert!(is_malformed(decode_repo_info(&raw_repo_info(3, &[vec![1; 11]], &[]))));
        let twice = [("main", id(1)), ("main", id(2))];
        assert!(is_malformed(decode_repo_info(&raw_repo_info(3, &keys, &twice))));
    }

    #[test]
    fn repo_info_objects_use_the_repo_info_file_type() {
        let payload = encode_repo_info(&full_info()).unwrap();
        let object = encode_object(ObjectKind::RepoInfo, &payload, 3).unwrap();
        let header = parse_file_header(&object).unwrap();
        assert_eq!(header.file_type, FileTypeBin::RepoInfo);
        assert_eq!(header.file_type as u8, 6);
        assert_eq!(header.spec_version, SpecVersionBin::V3);
        assert_eq!(
            decode_object(ObjectKind::RepoInfo, &object, 1 << 20).unwrap(),
            payload
        );
        assert!(Page::decode(ObjectKind::RepoInfo, payload).is_err());
    }

    #[test]
    fn repo_state_of_a_repo_info() {
        let info = full_info();
        assert_eq!(info.feature_flag_enabled(5).unwrap(), Some(true));
        assert_eq!(info.feature_flag_enabled(2).unwrap(), Some(false));
        assert_eq!(info.feature_flag_enabled(3).unwrap(), None);

        let ic2 = RepoInfo::initial(
            SpecVersionBin::V2,
            SnapshotInfo {
                id: id(1),
                parent_id: None,
                flushed_at: t(1),
                message: "m".into(),
                metadata: Default::default(),
                pruned_ancestor_tx_logs: vec![],
                merge_source: None,
            },
            100,
            None::<&()>,
            Some(t(1)),
        )
        .with_raw_status_for_tests(&info.status)
        .unwrap();
        assert_eq!(RepoState::status(&info).unwrap(), RepoState::status(&ic2).unwrap());
        assert_eq!(
            RepoState::status(&full_info()).unwrap(),
            full_info().status.repo_status()
        );
    }

    #[test]
    fn feature_flags_are_set_as_in_icechunk_2() {
        let mut info = full_info();
        info.set_feature_flag(2, Some(true));
        assert_eq!(
            (info.enabled_feature_flags.clone(), info.disabled_feature_flags.clone()),
            (vec![1, 2, 5], vec![])
        );
        info.set_feature_flag(1, Some(false));
        assert_eq!(
            (info.enabled_feature_flags.clone(), info.disabled_feature_flags.clone()),
            (vec![2, 5], vec![1])
        );
        info.set_feature_flag(5, None);
        assert_eq!(
            (info.enabled_feature_flags.clone(), info.disabled_feature_flags.clone()),
            (vec![2], vec![1])
        );
        assert_eq!(info.feature_flag_enabled(1).unwrap(), Some(false));
    }

    #[test]
    fn statuses_are_set_with_microsecond_times() {
        let mut info = minimal_info();
        let status = RepoStatus {
            availability: crate::repo_info::RepoAvailability::ReadOnly,
            set_at: DateTime::from_timestamp_nanos(1_700_000_000_123_456_789),
            limited_availability_reason: Some("why".into()),
        };
        info.set_status(&status);
        assert_eq!(info.status.set_at(), t(1_700_000_000_123_456));
        let decoded = decode_repo_info(&encode_repo_info(&info).unwrap()).unwrap();
        assert_eq!(
            RepoState::status(&decoded).unwrap(),
            RepoStatus { set_at: t(1_700_000_000_123_456), ..status }
        );
    }

    #[test]
    fn refs_resolve() {
        let info = full_info();
        assert_eq!(info.resolve_branch("dev").unwrap(), id(2));
        assert_eq!(info.resolve_tag("v1").unwrap(), id(1));
        assert!(matches!(
            info.resolve_branch("nope").unwrap_err().kind(),
            IcechunkFormatErrorKind::BranchNotFound { branch } if branch == "nope"
        ));
        assert!(matches!(
            info.resolve_tag("nope").unwrap_err().kind(),
            IcechunkFormatErrorKind::TagNotFound { tag } if tag == "nope"
        ));
        assert_eq!(info.newest_op().map(|(v, _)| v), Some(201));
        assert_eq!(minimal_info().newest_op(), None);
    }
}
