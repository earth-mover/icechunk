//! Version info, branches, and tags for a repository.

use itertools::Itertools as _;
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::{BTreeSet, HashMap},
};
use tracing::trace;

use crate::{
    IcechunkFormatError, IcechunkFormatErrorKind, IcechunkResult, SnapshotId,
    flatbuffers::generated,
    format_constants::SpecVersionBin,
    lookup_index_by_key,
    snapshot::{SnapshotInfo, SnapshotProperties},
    writer_features::{FeatureName, WriterFeature},
};

use chrono::{DateTime, Utc};
use flatbuffers::{UnionWIPOffset, VerifierOptions, WIPOffset};
use icechunk_types::ICResultExt as _;

/// Ops-log entries per repo info file when the repository's configuration
/// doesn't set `num_updates_per_repo_info_file`.
pub const DEFAULT_NUM_UPDATES_PER_REPO_INFO_FILE: u16 = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepoAvailability {
    Online,
    ReadOnly,
    // The stored Offline (reserved) and undefined values read as ReadOnly,
    // see `StoredRepoStatus::repo_status`; they are never written.
}

impl From<RepoAvailability> for generated::RepoAvailability {
    fn from(value: RepoAvailability) -> Self {
        match value {
            RepoAvailability::Online => generated::RepoAvailability::Online,
            RepoAvailability::ReadOnly => generated::RepoAvailability::ReadOnly,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoStatus {
    pub availability: RepoAvailability,
    pub set_at: DateTime<Utc>,
    pub limited_availability_reason: Option<String>,
}

/// A `RepoStatus` table exactly as stored, including availability values this
/// library never writes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StoredRepoStatus {
    #[serde(serialize_with = "serialize_raw_availability")]
    availability: generated::RepoAvailability,
    set_at: DateTime<Utc>,
    limited_availability_reason: Option<String>,
}

fn serialize_raw_availability<S: serde::Serializer>(
    availability: &generated::RepoAvailability,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match availability.variant_name() {
        Some(name) => serializer.serialize_str(name),
        None => serializer.serialize_u8(availability.0),
    }
}

impl StoredRepoStatus {
    pub(crate) fn new(status: &RepoStatus) -> Self {
        StoredRepoStatus {
            availability: status.availability.into(),
            set_at: status.set_at,
            limited_availability_reason: status.limited_availability_reason.clone(),
        }
    }

    pub(crate) fn from_stored(
        availability: u8,
        set_at: DateTime<Utc>,
        limited_availability_reason: Option<String>,
    ) -> Self {
        StoredRepoStatus {
            availability: generated::RepoAvailability(availability),
            set_at,
            limited_availability_reason,
        }
    }

    pub(crate) fn availability_code(&self) -> u8 {
        self.availability.0
    }

    pub(crate) fn set_at(&self) -> DateTime<Utc> {
        self.set_at
    }

    pub(crate) fn limited_availability_reason(&self) -> Option<&str> {
        self.limited_availability_reason.as_deref()
    }

    /// Any status as stored, including values this library never writes.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn for_tests(
        availability: generated::RepoAvailability,
        set_at: DateTime<Utc>,
        limited_availability_reason: Option<String>,
    ) -> Self {
        Self { availability, set_at, limited_availability_reason }
    }

    /// The status as read: `Offline` and undefined availabilities read as
    /// `ReadOnly`
    pub fn repo_status(&self) -> RepoStatus {
        let stored_reason = self.limited_availability_reason.as_deref();
        let (availability, limited_availability_reason) = match self.availability {
            generated::RepoAvailability::Online => {
                (RepoAvailability::Online, stored_reason.map(String::from))
            }
            generated::RepoAvailability::ReadOnly => {
                (RepoAvailability::ReadOnly, stored_reason.map(String::from))
            }
            raw => {
                let synthetic = match raw.variant_name() {
                    Some(name) => {
                        format!(
                            "availability {name} ({}) is reserved, read as ReadOnly",
                            raw.0
                        )
                    }
                    None => format!("undefined availability {}, read as ReadOnly", raw.0),
                };
                let reason = match stored_reason {
                    Some(stored) => format!("{synthetic}; {stored}"),
                    None => synthetic,
                };
                (RepoAvailability::ReadOnly, Some(reason))
            }
        };
        RepoStatus { availability, set_at: self.set_at, limited_availability_reason }
    }

    fn to_fb<'bldr>(
        &self,
        builder: &mut flatbuffers::FlatBufferBuilder<'bldr>,
    ) -> WIPOffset<generated::RepoStatus<'bldr>> {
        let limited_availability_reason =
            self.limited_availability_reason.as_deref().map(|r| builder.create_string(r));
        generated::RepoStatus::create(
            builder,
            &generated::RepoStatusArgs {
                availability: self.availability,
                set_at: self.set_at.timestamp_micros() as u64,
                limited_availability_reason,
            },
        )
    }
}

/// Why `writer_features`, as stored, makes a repo info malformed: unsorted or
/// duplicated names.
fn writer_features_defects(writer_features: &[FeatureName]) -> Vec<String> {
    let mut defects = Vec::new();
    if !writer_features.is_sorted() {
        defects.push("writer_features is not sorted".into());
    }
    if writer_features.iter().collect::<BTreeSet<_>>().len() != writer_features.len() {
        defects.push("writer_features has duplicates".into());
    }
    defects
}

/// The status of a repo info storing `status` and `writer_features`: a malformed
/// repo info reads as `ReadOnly`, with a reason naming the defects before any
/// other reason.
pub(crate) fn status_as_read(
    status: &StoredRepoStatus,
    writer_features: &[FeatureName],
) -> RepoStatus {
    let status = status.repo_status();
    let defects = writer_features_defects(writer_features);
    if defects.is_empty() {
        return status;
    }
    let malformed = format!("malformed repo info: {}", defects.join("; "));
    let reason = match status.limited_availability_reason {
        Some(reason) => format!("{malformed}; {reason}"),
        None => malformed,
    };
    RepoStatus {
        availability: RepoAvailability::ReadOnly,
        set_at: status.set_at,
        limited_availability_reason: Some(reason),
    }
}

/// See [`RepoInfo::check_writable_shape`].
pub(crate) fn check_writer_features_shape(
    writer_features: &[FeatureName],
) -> IcechunkResult<()> {
    let defects = writer_features_defects(writer_features);
    if defects.is_empty() {
        Ok(())
    } else {
        Err(IcechunkFormatErrorKind::MalformedRepoInfo(defects.join("; "))).capture()
    }
}

impl TryFrom<generated::RepoStatus<'_>> for StoredRepoStatus {
    type Error = IcechunkFormatError;

    fn try_from(fb_status: generated::RepoStatus<'_>) -> Result<Self, Self::Error> {
        Ok(StoredRepoStatus {
            availability: fb_status.availability(),
            set_at: timestamp_to_timestamp(fb_status.set_at())?,
            limited_availability_reason: fb_status
                .limited_availability_reason()
                .map(|s| s.to_string()),
        })
    }
}

/// What every rebuild of a repo info carries over: the writer features and the
/// status, exactly as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoHeader {
    writer_features: Vec<FeatureName>,
    status: StoredRepoStatus,
}

impl RepoHeader {
    /// The header of a new repo info.
    pub fn new(writer_features: &[WriterFeature], status: &RepoStatus) -> Self {
        let names: BTreeSet<FeatureName> =
            writer_features.iter().copied().map(FeatureName::from).collect();
        Self::from_names(names.into_iter().collect(), status)
    }

    fn from_names(writer_features: Vec<FeatureName>, status: &RepoStatus) -> Self {
        Self { status: StoredRepoStatus::new(status), writer_features }
    }

    /// The same writer features with a new status.
    fn with_status(self, status: &RepoStatus) -> Self {
        Self::from_names(self.writer_features, status)
    }

    pub fn writer_features(&self) -> &[FeatureName] {
        &self.writer_features
    }

    pub fn status(&self) -> &StoredRepoStatus {
        &self.status
    }
}

impl RepoStatus {
    pub fn error_msg(&self) -> String {
        format!(
            "Repo status is {0:?}, set at {1}, reason: {2:?}",
            self.availability, self.set_at, self.limited_availability_reason
        )
    }
}

// TODO: should we not implement serialize and let the session fetch the repo info?
#[derive(PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RepoInfoDeserializer")]
pub struct RepoInfo {
    buffer: Vec<u8>,
}

/// Deserialization goes through [`RepoInfo::from_buffer`] so that a `RepoInfo`
/// can never hold an unverified buffer, which the unchecked accessors rely on.
#[derive(Deserialize)]
struct RepoInfoDeserializer {
    buffer: Vec<u8>,
}

impl TryFrom<RepoInfoDeserializer> for RepoInfo {
    type Error = IcechunkFormatError;

    fn try_from(value: RepoInfoDeserializer) -> Result<Self, Self::Error> {
        RepoInfo::from_buffer(value.buffer)
    }
}

impl std::fmt::Debug for RepoInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let tags = self.tags().map(Vec::from_iter).unwrap_or_default();
        let tags =
            tags.into_iter().map(|(name, snap)| format!("{name} -> {snap}")).join(", ");
        let branches = self.branches().map(Vec::from_iter).unwrap_or_default();
        let branches = branches
            .into_iter()
            .map(|(name, snap)| format!("{name} -> {snap}"))
            .join(", ");
        let snaps = self.snapshot_and_parent_ids().unwrap_or_default();
        let snaps = snaps
            .into_iter()
            .map(|(id, parent_id)| {
                format!(
                    "{} -> {}",
                    id,
                    parent_id.map(|s| s.to_string()).unwrap_or_default()
                )
            })
            .join(", ");
        // FIXME: add other fields
        f.debug_struct("RepoInfo")
            .field("tags", &tags)
            .field("branches", &branches)
            .field("snapshots", &snaps)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeBase {
    /// The source is the target or is behind it.
    AlreadyMerged,
    Unique(SnapshotId),
    /// More than one lowest common ancestor, sorted by id.
    Ambiguous(Vec<SnapshotId>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateType {
    RepoInitializedUpdate,
    RepoMigratedUpdate {
        from_version: SpecVersionBin,
        to_version: SpecVersionBin,
    },
    RepoStatusChangedUpdate {
        /// The new status, as stored
        status: StoredRepoStatus,
    },
    ConfigChangedUpdate,
    MetadataChangedUpdate,
    TagCreatedUpdate {
        name: String,
    },
    TagDeletedUpdate {
        name: String,
        previous_snap_id: SnapshotId,
    },
    BranchCreatedUpdate {
        name: String,
    },
    BranchDeletedUpdate {
        name: String,
        previous_snap_id: SnapshotId,
    },
    BranchResetUpdate {
        name: String,
        previous_snap_id: SnapshotId,
    },
    NewCommitUpdate {
        branch: String,
        new_snap_id: SnapshotId,
    },
    CommitAmendedUpdate {
        branch: String,
        previous_snap_id: SnapshotId,
        new_snap_id: SnapshotId,
    },
    BranchMergedUpdate {
        branch: String,
        new_snap_id: SnapshotId,
        source_snap_id: SnapshotId,
    },
    NewDetachedSnapshotUpdate {
        new_snap_id: SnapshotId,
    },
    GCRanUpdate,
    ExpirationRanUpdate,
    FeatureFlagChanged {
        id: u16,
        new_value: Option<bool>,
    },
}

static ROOT_OPTIONS: VerifierOptions = VerifierOptions {
    max_depth: 10,
    max_tables: 50_000_000,
    // Large enough that any buffer the builder can produce is readable: the
    // builder refuses to grow past FLATBUFFERS_MAX_BUFFER_SIZE, and the
    // verifier's counter runs at most MAX_APPARENT_SIZE_INFLATION times the
    // buffer it walks. Saturating because the product doesn't fit a 32 bit
    // usize (wasm32), where it lands on usize::MAX instead.
    max_apparent_size: crate::serializers::MAX_APPARENT_SIZE_INFLATION
        .saturating_mul(flatbuffers::FLATBUFFERS_MAX_BUFFER_SIZE),
    ignore_missing_null_terminator: true,
};

/// The verifier limits applied to every repo info buffer we read.
#[cfg(test)]
pub(crate) fn root_options() -> &'static VerifierOptions {
    &ROOT_OPTIONS
}

#[derive(Debug, Clone)]
pub struct UpdateInfo<I> {
    pub update_type: UpdateType,
    pub update_time: DateTime<Utc>,
    pub previous_updates: I,
}

pub(crate) type UpdateTuple<'a> =
    IcechunkResult<(UpdateType, DateTime<Utc>, Option<&'a str>)>;

type LatestUpdatesResult<'bldr> = IcechunkResult<(
    WIPOffset<
        flatbuffers::Vector<
            'bldr,
            flatbuffers::ForwardsUOffset<generated::Update<'bldr>>,
        >,
    >,
    Option<WIPOffset<&'bldr str>>,
)>;

impl RepoInfo {
    #[expect(clippy::too_many_arguments)]
    pub fn new<
        'a,
        I: IntoIterator<Item = IcechunkResult<(UpdateType, DateTime<Utc>, Option<&'a str>)>>,
        EFFIt: DoubleEndedIterator<Item = u16> + ExactSizeIterator,
        DFFIt: DoubleEndedIterator<Item = u16> + ExactSizeIterator,
    >(
        spec_version: SpecVersionBin,
        tags: impl IntoIterator<Item = (&'a str, SnapshotId)>,
        branches: impl IntoIterator<Item = (&'a str, SnapshotId)>,
        deleted_tags: impl IntoIterator<Item = &'a str>,
        snapshots: impl IntoIterator<Item = SnapshotInfo>,
        metadata: &SnapshotProperties,
        update: UpdateInfo<I>,
        backup_path: Option<&'a str>,
        num_updates_per_file: u16,
        previous_info: Option<&'a str>,
        config_bytes: Option<&[u8]>,
        sorted_enabled_feature_flags: Option<EFFIt>,
        sorted_disabled_feature_flags: Option<DFFIt>,
        header: &RepoHeader,
    ) -> IcechunkResult<Self> {
        check_update_supported(spec_version, &update.update_type)?;
        let mut snapshots: Vec<_> = snapshots.into_iter().collect();
        snapshots.sort_by_key(|a| a.id.0);
        let tags = resolve_ref_iter(&snapshots, tags)?;
        let branches = resolve_ref_iter(&snapshots, branches)?;
        let mut deleted_tags: Vec<_> = deleted_tags.into_iter().collect();
        deleted_tags.sort();
        Self::from_parts(
            spec_version,
            tags,
            branches,
            deleted_tags,
            snapshots,
            metadata,
            |builder| {
                Self::mk_latest_updates(
                    builder,
                    update,
                    backup_path,
                    num_updates_per_file,
                    previous_info,
                )
            },
            config_bytes,
            sorted_enabled_feature_flags,
            sorted_disabled_feature_flags,
            header,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn from_parts<
        'a,
        F: for<'bldr> FnOnce(
            &mut flatbuffers::FlatBufferBuilder<'bldr>,
        ) -> LatestUpdatesResult<'bldr>,
        EFFIt: DoubleEndedIterator<Item = u16> + ExactSizeIterator,
        DFFIt: DoubleEndedIterator<Item = u16> + ExactSizeIterator,
    >(
        spec_version: SpecVersionBin,
        sorted_tags: impl IntoIterator<Item = (&'a str, u32)>,
        sorted_branches: impl IntoIterator<Item = (&'a str, u32)>,
        sorted_deleted_tags: impl IntoIterator<Item = &'a str>,
        sorted_snapshots: impl IntoIterator<Item = SnapshotInfo>,
        metadata: &SnapshotProperties,
        build_updates: F,
        config_bytes: Option<&[u8]>,
        sorted_enabled_feature_flags: Option<EFFIt>,
        sorted_disabled_feature_flags: Option<DFFIt>,
        header: &RepoHeader,
    ) -> IcechunkResult<Self> {
        trace!("Creating new repo info from parts");
        let mut builder = flatbuffers::FlatBufferBuilder::with_capacity(4_096);
        let tags = sorted_tags
            .into_iter()
            .map(|(name, offset)| {
                let args = generated::RefArgs {
                    name: Some(builder.create_string(name)),
                    snapshot_index: offset,
                };
                generated::Ref::create(&mut builder, &args)
            })
            .collect::<Vec<_>>();
        let tags = builder.create_vector(&tags);

        let mut main_found = false;
        let branches = sorted_branches
            .into_iter()
            .map(|(name, offset)| {
                if name == icechunk_types::DEFAULT_BRANCH {
                    main_found = true;
                }
                let args = generated::RefArgs {
                    name: Some(builder.create_string(name)),
                    snapshot_index: offset,
                };
                generated::Ref::create(&mut builder, &args)
            })
            .collect::<Vec<_>>();
        if !main_found {
            return Err(IcechunkFormatErrorKind::BranchNotFound {
                branch: icechunk_types::DEFAULT_BRANCH.to_string(),
            })
            .capture();
        }

        let branches = builder.create_vector(&branches);

        let deleted_tags = sorted_deleted_tags
            .into_iter()
            .map(|name| builder.create_string(name))
            .collect::<Vec<_>>();
        let deleted_tags = builder.create_vector(&deleted_tags);

        let snapshots: Vec<_> = sorted_snapshots.into_iter().collect();
        debug_assert!(snapshots.is_sorted_by(|a, b| a.id.0 <= b.id.0));

        let snapshot_index: HashMap<_, _> =
            snapshots.iter().enumerate().map(|(ix, sn)| (sn.id.clone(), ix)).collect();

        // TODO: we should check no loops
        let snapshots: Vec<_> = snapshots
            .iter()
            .map(|snap| {
                let id = &snap.id.0;
                let id = generated::ObjectId12::new(id);
                let parent_offset = match snap.parent_id.as_ref() {
                    Some(parent_id) => {
                        let index = snapshot_index
                            .get(parent_id)
                            .ok_or_else(|| IcechunkFormatErrorKind::SnapshotIdNotFound {
                                snapshot_id: snap.id.clone(),
                            })
                            .capture()?;
                        Ok(*index as i32)
                    }
                    None => Ok::<_, IcechunkFormatError>(-1),
                }?;
                let merge_source_offset = match snap.merge_source.as_ref() {
                    Some(_) if spec_version < SpecVersionBin::V3 => {
                        Err(IcechunkFormatErrorKind::UnsupportedOperationForVersion {
                            version: spec_version as u8,
                        })
                        .capture()
                    }
                    // FIXME(ic3): a merge source must stay in the snapshot list
                    // while its merge commit exists; GC and expiration on V3 must keep
                    // it (design-docs/021-merge.md, "Garbage collection and expiration").
                    Some(source_id) => {
                        let index = snapshot_index
                            .get(source_id)
                            .ok_or_else(|| IcechunkFormatErrorKind::SnapshotIdNotFound {
                                snapshot_id: source_id.clone(),
                            })
                            .capture()?;
                        Ok(*index as i32)
                    }
                    None => Ok(-1),
                }?;

                let metadata_items: Vec<_> = snap
                    .metadata
                    .iter()
                    .map(|(k, v)| {
                        let name = builder.create_shared_string(k.as_str());
                        let serialized =
                            flexbuffers::to_vec(v).map_err(Box::new).capture()?;
                        let value = builder.create_vector(serialized.as_slice());
                        let item = generated::MetadataItem::create(
                            &mut builder,
                            &generated::MetadataItemArgs {
                                name: Some(name),
                                value: Some(value),
                            },
                        );
                        Ok::<_, IcechunkFormatError>(item)
                    })
                    .try_collect()?;

                let metadata = builder.create_vector(metadata_items.as_slice());

                // Absent vector when empty, so unexpired snapshots stay
                // byte-identical to the pre-feature encoding.
                let pruned_ancestor_tx_logs = if snap.pruned_ancestor_tx_logs.is_empty() {
                    None
                } else {
                    let ids: Vec<_> = snap
                        .pruned_ancestor_tx_logs
                        .iter()
                        .map(|id| generated::ObjectId12::new(&id.0))
                        .collect();
                    Some(builder.create_vector(ids.as_slice()))
                };
                debug_assert_eq!(
                    pruned_ancestor_tx_logs.is_none(),
                    snap.pruned_ancestor_tx_logs.is_empty(),
                    "empty pruned_ancestor_tx_logs must serialize as a null vector, \
                     not a present empty one"
                );

                let args = generated::SnapshotInfoArgs {
                    id: Some(&id),
                    parent_offset,
                    flushed_at: snap.flushed_at.timestamp_micros() as u64,
                    message: Some(builder.create_string(snap.message.as_str())),
                    metadata: Some(metadata),
                    pruned_ancestor_tx_logs,
                    merge_source_offset,
                };
                Ok::<_, IcechunkFormatError>(generated::SnapshotInfo::create(
                    &mut builder,
                    &args,
                ))
            })
            .try_collect()?;
        let snapshots = builder.create_vector(&snapshots);

        let status = header.status.to_fb(&mut builder);
        let writer_features = (!header.writer_features.is_empty()).then(|| {
            let names: Vec<_> = header
                .writer_features
                .iter()
                .map(|name| builder.create_string(name.as_str()))
                .collect();
            builder.create_vector(&names)
        });

        let metadata_items: Vec<_> = metadata
            .iter()
            .map(|(k, v)| {
                let name = builder.create_shared_string(k.as_str());
                let serialized = flexbuffers::to_vec(v).map_err(Box::new).capture()?;
                let value = builder.create_vector(serialized.as_slice());
                let item = generated::MetadataItem::create(
                    &mut builder,
                    &generated::MetadataItemArgs { name: Some(name), value: Some(value) },
                );
                Ok::<_, IcechunkFormatError>(item)
            })
            .try_collect()?;

        let metadata = builder.create_vector(metadata_items.as_slice());

        let enabled_feature_flags =
            sorted_enabled_feature_flags.map(|it| builder.create_vector_from_iter(it));
        let disabled_feature_flags =
            sorted_disabled_feature_flags.map(|it| builder.create_vector_from_iter(it));

        let (latest_updates, repo_before_updates) = build_updates(&mut builder)?;

        let config = config_bytes.map(|bytes| builder.create_vector(bytes));

        // TODO: provide accessors for last_updated_at, status, metadata, etc.
        let repo_args = generated::RepoArgs {
            tags: Some(tags),
            branches: Some(branches),
            deleted_tags: Some(deleted_tags),
            snapshots: Some(snapshots),
            spec_version: spec_version as u8,
            status: Some(status),
            metadata: Some(metadata),
            latest_updates: Some(latest_updates),
            repo_before_updates,
            config,
            enabled_feature_flags,
            disabled_feature_flags,
            writer_features,
            ..Default::default()
        };
        let repo = generated::Repo::create(&mut builder, &repo_args);
        builder.finish(repo, Some("Ichk"));
        let (mut buffer, offset) = builder.collapse();
        buffer.drain(0..offset);
        buffer.shrink_to_fit();
        Ok(Self { buffer })
    }

    fn mk_latest_updates<
        'bldr,
        'a,
        I: IntoIterator<Item = IcechunkResult<(UpdateType, DateTime<Utc>, Option<&'a str>)>>,
    >(
        builder: &mut flatbuffers::FlatBufferBuilder<'bldr>,
        update: UpdateInfo<I>,
        backup_path: Option<&'a str>,
        num_updates_per_file: u16,
        previous_info: Option<&'a str>,
    ) -> LatestUpdatesResult<'bldr> {
        // replace the backup path in the last update, that must be None, by the new backup path
        let mut previous_updates = update.previous_updates.into_iter();
        let last_update = previous_updates
            .next()
            .map(|maybe_data| {
                let (ut, dt, path) = maybe_data?;
                if path.is_some() {
                    return Err(IcechunkFormatErrorKind::MalformedRepoInfo(
                        "the newest ops log entry has a backup path".to_string(),
                    ))
                    .capture();
                }
                Ok((ut, dt, backup_path))
            })
            .transpose()?
            .map(Ok);
        // A backup_path points to the previous repo info file. It is only meaningful
        // when there are previous updates (you can't back up what doesn't exist).
        // However, previous updates CAN exist without a backup_path: during migration,
        // synthetic ops log entries are generated with no prior repo info file to
        // reference. (This differs from RepoInitializedUpdate, which has neither
        // previous updates nor a backup path.)
        if backup_path.is_some() && last_update.is_none() {
            return Err(IcechunkFormatErrorKind::MalformedRepoInfo(
                "the ops log has no entries".to_string(),
            ))
            .capture();
        }

        // Reject updates whose timestamp is not strictly newer than the top of the ops log
        if let Some(Ok((_, latest_time, _))) = &last_update
            && update.update_time <= *latest_time
        {
            return Err(IcechunkFormatErrorKind::InvalidUpdateTimestamp {
                latest_time: *latest_time,
                new_time: update.update_time,
            })
            .capture();
        }

        let new_updates: Box<dyn Iterator<Item = _>> =
            if let Some(last_update) = last_update {
                Box::new(
                    [Ok((update.update_type, update.update_time, None)), last_update]
                        .into_iter(),
                )
            } else {
                Box::new([Ok((update.update_type, update.update_time, None))].into_iter())
            };

        let all_updates = new_updates.into_iter().chain(previous_updates);
        // If we didn't overflow (all previous updates fit in the new file),
        // preserve the old file's chain pointer so older history remains reachable.
        let mut repo_before_updates = previous_info;

        let num_updates = num_updates_per_file as usize;
        let mut updates = Vec::new();
        for maybe_data in all_updates {
            let (u_type, u_time, file) = maybe_data?;

            // Once we've reached the target file size, look for a valid overflow
            // point: an entry whose backup_path we can use as the chain pointer.
            // Entries without a backup_path (e.g. synthetic migration entries)
            // can't serve as overflow — keep them in the file instead.
            if updates.len() >= num_updates
                && let Some(bp) = file
            {
                repo_before_updates = Some(bp);
                break;
            }

            let (update_type_type, update_type) = update_type_to_fb(builder, &u_type)?;
            let file = file.map(|file| builder.create_string(file));
            updates.push(generated::Update::create(
                builder,
                &generated::UpdateArgs {
                    update_type_type,
                    update_type: Some(update_type),
                    updated_at: u_time.timestamp_micros() as u64,
                    backup_path: file,
                },
            ));
        }

        debug_assert!(!updates.is_empty(), "Must have at least one update in repo file");

        let updates = builder.create_vector(&updates);
        let repo_before_updates = repo_before_updates.map(|s| builder.create_string(s));
        Ok((updates, repo_before_updates))
    }

    fn mk_latest_updates_passthrough<'bldr, 'a>(
        builder: &mut flatbuffers::FlatBufferBuilder<'bldr>,
        updates: impl IntoIterator<Item = UpdateTuple<'a>>,
        repo_before_updates: Option<&'a str>,
    ) -> LatestUpdatesResult<'bldr> {
        let mut fb_updates = Vec::new();
        for maybe_data in updates {
            let (u_type, u_time, file) = maybe_data?;
            let (update_type_type, update_type) = update_type_to_fb(builder, &u_type)?;
            let file = file.map(|file| builder.create_string(file));
            fb_updates.push(generated::Update::create(
                builder,
                &generated::UpdateArgs {
                    update_type_type,
                    update_type: Some(update_type),
                    updated_at: u_time.timestamp_micros() as u64,
                    backup_path: file,
                },
            ));
        }
        if fb_updates.is_empty() {
            return Err(IcechunkFormatErrorKind::MalformedRepoInfo(
                "the ops log has no entries".to_string(),
            ))
            .capture();
        }
        let updates = builder.create_vector(&fb_updates);
        let repo_before_updates = repo_before_updates.map(|s| builder.create_string(s));
        Ok((updates, repo_before_updates))
    }

    pub fn initial<C: Serialize>(
        spec_version: SpecVersionBin,
        snapshot: SnapshotInfo,
        num_updates_per_file: u16,
        config: Option<&C>,
        update_time: Option<DateTime<Utc>>,
        writer_features: &[WriterFeature],
    ) -> Self {
        #[expect(clippy::expect_used)]
        let config_bytes =
            config.map(|c| flexbuffers::to_vec(c).expect("Cannot serialize config"));
        // This method is basically constant, so it's OK to unwrap in it
        #[expect(clippy::expect_used)]
        Self::from_parts(
            spec_version,
            [],
            [("main", 0)],
            [],
            [snapshot],
            &Default::default(),
            |builder| {
                Self::mk_latest_updates(
                    builder,
                    UpdateInfo {
                        update_type: UpdateType::RepoInitializedUpdate,
                        update_time: update_time.unwrap_or_else(Utc::now),
                        previous_updates: [],
                    },
                    None,
                    num_updates_per_file,
                    None,
                )
            },
            config_bytes.as_deref(),
            None::<std::iter::Empty<u16>>,
            None::<std::iter::Empty<u16>>,
            &RepoHeader::new(
                writer_features,
                &RepoStatus {
                    availability: RepoAvailability::Online,
                    set_at: update_time.unwrap_or_else(Utc::now),
                    limited_availability_reason: None,
                },
            ),
        )
        .expect("Cannot generate initial snapshot")
    }

    /// Read the raw config bytes from the `FlatBuffer` (for pass-through in mutations).
    pub fn config_bytes_raw(&self) -> IcechunkResult<Option<Vec<u8>>> {
        Ok(self.root()?.config().map(|v| v.bytes().to_vec()))
    }

    /// The `num_updates_per_repo_info_file` key of the stored configuration,
    /// `None` when there is no configuration or the key is unset. Reads only
    /// this key, so other keys this library can't decode don't matter. A value
    /// it can't decode (wrong type, out of range, or a configuration that
    /// isn't a map) reads as unset, with a warning (spec 2.2).
    pub fn num_updates_per_repo_info_file(&self) -> IcechunkResult<Option<u16>> {
        use flexbuffers::{FlexBufferType, ReaderError};
        const KEY: &str = "num_updates_per_repo_info_file";
        let undecodable = |reason: String| {
            tracing::warn!(
                "ignoring the repository configuration key `{KEY}`, this Icechunk library can't decode its value: {reason}"
            );
            None
        };
        let Some(config) = self.root()?.config() else {
            return Ok(None);
        };
        let config = match flexbuffers::Reader::get_root(config.bytes())
            .and_then(|root| root.get_map())
        {
            Ok(config) => config,
            Err(e) => {
                return Ok(undecodable(format!("the configuration isn't a map: {e}")));
            }
        };
        let value = match config.index(KEY) {
            Ok(value) => value,
            Err(ReaderError::KeyNotFound) => return Ok(None),
            Err(e) => return Ok(undecodable(e.to_string())),
        };
        let wrong_value = |found: String| {
            undecodable(format!(
                "expected an integer from 0 to {}, found {found}",
                u16::MAX
            ))
        };
        let n = match value.flexbuffer_type() {
            FlexBufferType::Null => return Ok(None),
            FlexBufferType::UInt => value.get_u64().map(i128::from),
            FlexBufferType::Int => value.get_i64().map(i128::from),
            other => return Ok(wrong_value(format!("{other:?}"))),
        };
        Ok(match n {
            Ok(n) => u16::try_from(n).ok().or_else(|| wrong_value(n.to_string())),
            Err(e) => undecodable(e.to_string()),
        })
    }

    pub fn metadata(&self) -> IcechunkResult<SnapshotProperties> {
        self.root()?
            .metadata()
            .unwrap_or_default()
            .iter()
            .map(|item| {
                let key = item.name().to_string();
                let value = flexbuffers::from_slice(item.value().bytes())
                    .map_err(Box::new)
                    .capture()?;
                Ok((key, value))
            })
            .try_collect()
    }

    /// The repository status. A malformed repo info reads as `ReadOnly`, with
    /// a reason naming the defects before any other reason.
    pub fn status(&self) -> IcechunkResult<RepoStatus> {
        Ok(status_as_read(&self.raw_status()?, &self.raw_writer_features()?))
    }

    /// The status as stored.
    pub fn raw_status(&self) -> IcechunkResult<StoredRepoStatus> {
        self.root()?.status().try_into()
    }

    /// The writer features exactly as listed, empty when absent.
    pub fn raw_writer_features(&self) -> IcechunkResult<Vec<FeatureName>> {
        Ok(self
            .root()?
            .writer_features()
            .map(|names| names.iter().map(FeatureName::new).collect())
            .unwrap_or_default())
    }

    /// The listed writer features, sorted and without duplicates.
    pub fn writer_features(&self) -> IcechunkResult<BTreeSet<FeatureName>> {
        Ok(self.raw_writer_features()?.into_iter().collect())
    }

    /// The header every rebuild of this repo info copies.
    pub fn header(&self) -> IcechunkResult<RepoHeader> {
        Ok(RepoHeader {
            writer_features: self.raw_writer_features()?,
            status: self.raw_status()?,
        })
    }

    /// A [`IcechunkFormatErrorKind::MalformedRepoInfo`] error if this repo
    /// info is malformed: its writer features, as stored, are unsorted or
    /// duplicated. A malformed repo info is readable but not modifiable.
    pub fn check_writable_shape(&self) -> IcechunkResult<()> {
        check_writer_features_shape(&self.raw_writer_features()?)
    }

    /// The same repo info with `writer_features` and `status` stored exactly
    /// as given, including malformed shapes and values this library never
    /// writes.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn with_raw_header_for_tests(
        &self,
        writer_features: Vec<FeatureName>,
        status: StoredRepoStatus,
    ) -> IcechunkResult<Self> {
        let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
        let latest_updates = self.latest_updates()?;
        let rbu = self.repo_before_updates()?;
        Self::from_parts(
            self.spec_version()?,
            self.all_tags()?,
            self.all_branches()?,
            self.deleted_tags()?,
            snaps,
            &self.metadata()?,
            |builder| Self::mk_latest_updates_passthrough(builder, latest_updates, rbu),
            self.config_bytes_raw()?.as_deref(),
            self.enabled_feature_flags()?,
            self.disabled_feature_flags()?,
            &RepoHeader { writer_features, status },
        )
    }

    pub fn enabled_feature_flags(
        &self,
    ) -> IcechunkResult<Option<impl DoubleEndedIterator<Item = u16> + ExactSizeIterator>>
    {
        Ok(self.root()?.enabled_feature_flags().map(|v| v.iter()))
    }

    pub fn disabled_feature_flags(
        &self,
    ) -> IcechunkResult<Option<impl DoubleEndedIterator<Item = u16> + ExactSizeIterator>>
    {
        Ok(self.root()?.disabled_feature_flags().map(|v| v.iter()))
    }

    /// None means not set, use the default value
    /// Some(true) means enabled
    /// Some(false) means disabled
    pub fn feature_flag_enabled(&self, id: u16) -> IcechunkResult<Option<bool>> {
        let root = self.root()?;
        if root
            .enabled_feature_flags()
            .and_then(|v| v.lookup_by_key(id, |this, key| this.cmp(key)))
            .is_some()
        {
            return Ok(Some(true));
        }
        if root
            .disabled_feature_flags()
            .and_then(|v| v.lookup_by_key(id, |this, key| this.cmp(key)))
            .is_some()
        {
            return Ok(Some(false));
        }
        Ok(None)
    }

    fn all_tags(&self) -> IcechunkResult<impl Iterator<Item = (&str, u32)>> {
        Ok(self.root()?.tags().iter().map(|r| (r.name(), r.snapshot_index())))
    }

    fn all_branches(&self) -> IcechunkResult<impl Iterator<Item = (&str, u32)>> {
        Ok(self.root()?.branches().iter().map(|r| (r.name(), r.snapshot_index())))
    }

    pub fn deleted_tags(&self) -> IcechunkResult<impl Iterator<Item = &str>> {
        Ok(self.root()?.deleted_tags().iter())
    }

    pub fn all_snapshots(
        &self,
    ) -> IcechunkResult<impl Iterator<Item = IcechunkResult<SnapshotInfo>>> {
        let root = self.root()?;
        Ok(root.snapshots().iter().map(move |snap| mk_snapshot_info(&root, &snap)))
    }

    /// Reads the ids from the flatbuffer. It does not deserialize snapshot metadata.
    fn snapshot_and_parent_ids(
        &self,
    ) -> IcechunkResult<Vec<(SnapshotId, Option<SnapshotId>)>> {
        let root = self.root()?;
        root.snapshots()
            .iter()
            .map(|snap| {
                let parent_id = parent_index(&root, &snap)?
                    .map(|ix| snapshot_at(&root, ix).map(|p| SnapshotId::new(p.id().0)))
                    .transpose()?;
                Ok((SnapshotId::new(snap.id().0), parent_id))
            })
            .try_collect()
    }

    /// Doesn't check the validity of `flag_id`
    pub fn update_feature_flag(
        &self,
        spec_version: SpecVersionBin,
        flag_id: u16,
        enabled: Option<bool>,
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
        let (eff, dff): (Option<Vec<_>>, Option<Vec<_>>) = match enabled {
            Some(false) => {
                let e = self
                    .enabled_feature_flags()?
                    .map(|it| it.filter(|x| *x != flag_id).collect());

                let mut d: BTreeSet<_> = self
                    .disabled_feature_flags()?
                    .map(|it| it.collect())
                    .unwrap_or_default();
                d.insert(flag_id);
                let d = d.into_iter().collect();
                (e, Some(d))
            }
            Some(true) => {
                let d = self
                    .disabled_feature_flags()?
                    .map(|it| it.filter(|x| *x != flag_id).collect());

                let mut e: BTreeSet<_> = self
                    .enabled_feature_flags()?
                    .map(|it| it.collect())
                    .unwrap_or_default();
                e.insert(flag_id);
                let e = e.into_iter().collect();
                (Some(e), d)
            }
            None => {
                let e = self
                    .enabled_feature_flags()?
                    .map(|it| it.filter(|x| *x != flag_id).collect());
                let d = self
                    .disabled_feature_flags()?
                    .map(|it| it.filter(|x| *x != flag_id).collect());
                (e, d)
            }
        };

        let latest_updates = self.latest_updates()?;
        let rbu = self.repo_before_updates()?;
        Self::from_parts(
            spec_version,
            self.all_tags()?,
            self.all_branches()?,
            self.deleted_tags()?,
            snaps,
            &self.metadata()?,
            |builder| {
                Self::mk_latest_updates(
                    builder,
                    UpdateInfo {
                        update_type: UpdateType::FeatureFlagChanged {
                            id: flag_id,
                            new_value: enabled,
                        },
                        update_time: Utc::now(),
                        previous_updates: latest_updates,
                    },
                    Some(previous_file),
                    num_updates_per_file,
                    rbu,
                )
            },
            self.config_bytes_raw()?.as_deref(),
            eff.map(|it| it.into_iter()),
            dff.map(|it| it.into_iter()),
            &self.header()?,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub fn add_snapshot(
        &self,
        spec_version: SpecVersionBin,
        snap: SnapshotInfo,
        branch: Option<&str>,
        update_type: UpdateType,
        update_time: Option<DateTime<Utc>>, // for testing
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        check_update_supported(spec_version, &update_type)?;
        let mut snapshots: Vec<_> = self.all_snapshots()?.try_collect()?;
        let new_index = match snapshots.binary_search_by_key(&&snap.id, |snap| &snap.id) {
            Ok(_) => Err(IcechunkFormatErrorKind::DuplicateSnapshotId {
                snapshot_id: snap.id.clone(),
            })
            .capture(),
            Err(idx) => Ok(idx),
        }?;

        snapshots.insert(new_index, snap);

        let tags = self.all_tags()?.map(|(name, idx)| {
            if idx as usize >= new_index { (name, idx + 1) } else { (name, idx) }
        });
        let branches = self.all_branches()?.map(|(name, idx)| {
            if Some(name) == branch {
                (name, new_index as u32)
            } else if idx as usize >= new_index {
                (name, idx + 1)
            } else {
                (name, idx)
            }
        });

        let latest_updates = self.latest_updates()?;
        let rbu = self.repo_before_updates()?;
        let res = Self::from_parts(
            spec_version,
            tags,
            branches,
            self.deleted_tags()?,
            snapshots,
            &self.metadata()?,
            |builder| {
                Self::mk_latest_updates(
                    builder,
                    UpdateInfo {
                        update_type,
                        update_time: update_time.unwrap_or_else(Utc::now),
                        previous_updates: latest_updates,
                    },
                    Some(previous_file),
                    num_updates_per_file,
                    rbu,
                )
            },
            self.config_bytes_raw()?.as_deref(),
            self.enabled_feature_flags()?,
            self.disabled_feature_flags()?,
            &self.header()?,
        )?;
        Ok(res)
    }

    pub fn add_branch(
        &self,
        spec_version: SpecVersionBin,
        name: &str,
        snap: &SnapshotId,
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        if let Ok(snapshot_id) = self.resolve_branch(name) {
            return Err(IcechunkFormatErrorKind::BranchAlreadyExists {
                branch: name.to_string(),
                snapshot_id,
            })
            .capture();
        }

        match self.resolve_snapshot_index(snap)? {
            Some(snap_idx) => {
                let mut branches: Vec<_> = self.all_branches()?.collect();
                branches.push((name, snap_idx as u32));
                branches.sort_by_key(|(name1, _)| *name1);
                let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
                let latest_updates = self.latest_updates()?;
                let rbu = self.repo_before_updates()?;
                Ok(Self::from_parts(
                    spec_version,
                    self.all_tags()?,
                    branches,
                    self.deleted_tags()?,
                    snaps,
                    &self.metadata()?,
                    |builder| {
                        Self::mk_latest_updates(
                            builder,
                            UpdateInfo {
                                update_type: UpdateType::BranchCreatedUpdate {
                                    name: name.to_string(),
                                },
                                update_time: Utc::now(),
                                previous_updates: latest_updates,
                            },
                            Some(previous_file),
                            num_updates_per_file,
                            rbu,
                        )
                    },
                    self.config_bytes_raw()?.as_deref(),
                    self.enabled_feature_flags()?,
                    self.disabled_feature_flags()?,
                    &self.header()?,
                )?)
            }
            None => Err(IcechunkFormatErrorKind::SnapshotIdNotFound {
                snapshot_id: snap.clone(),
            })
            .capture(),
        }
    }

    pub fn delete_branch(
        &self,
        spec_version: SpecVersionBin,
        name: &str,
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        match self.resolve_branch(name) {
            Ok(previous_snap_id) => {
                let mut branches: Vec<_> = self.all_branches()?.collect();
                // retain preserves order
                branches.retain(|(n, _)| n != &name);
                let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
                let latest_updates = self.latest_updates()?;
                let rbu = self.repo_before_updates()?;
                Self::from_parts(
                    spec_version,
                    self.all_tags()?,
                    branches,
                    self.deleted_tags()?,
                    snaps,
                    &self.metadata()?,
                    |builder| {
                        Self::mk_latest_updates(
                            builder,
                            UpdateInfo {
                                update_type: UpdateType::BranchDeletedUpdate {
                                    name: name.to_string(),
                                    previous_snap_id,
                                },
                                update_time: Utc::now(),
                                previous_updates: latest_updates,
                            },
                            Some(previous_file),
                            num_updates_per_file,
                            rbu,
                        )
                    },
                    self.config_bytes_raw()?.as_deref(),
                    self.enabled_feature_flags()?,
                    self.disabled_feature_flags()?,
                    &self.header()?,
                )
            }
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::BranchNotFound { .. },
                ..
            }) => {
                Err(IcechunkFormatErrorKind::BranchNotFound { branch: name.to_string() })
                    .capture()
            }
            Err(err) => Err(err),
        }
    }

    pub fn update_branch(
        &self,
        spec_version: SpecVersionBin,
        name: &str,
        new_snap: &SnapshotId,
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        let previous_snap_id = self.resolve_branch(name)?;
        match self.resolve_snapshot_index(new_snap)? {
            Some(snap_idx) => {
                let branches = self.all_branches()?.map(|(br, idx)| {
                    if br == name { (br, snap_idx as u32) } else { (br, idx) }
                });
                let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
                let latest_updates = self.latest_updates()?;
                let rbu = self.repo_before_updates()?;
                Ok(Self::from_parts(
                    spec_version,
                    self.all_tags()?,
                    branches,
                    self.deleted_tags()?,
                    snaps,
                    &self.metadata()?,
                    |builder| {
                        Self::mk_latest_updates(
                            builder,
                            UpdateInfo {
                                update_type: UpdateType::BranchResetUpdate {
                                    name: name.to_string(),
                                    previous_snap_id,
                                },
                                update_time: Utc::now(),
                                previous_updates: latest_updates,
                            },
                            Some(previous_file),
                            num_updates_per_file,
                            rbu,
                        )
                    },
                    self.config_bytes_raw()?.as_deref(),
                    self.enabled_feature_flags()?,
                    self.disabled_feature_flags()?,
                    &self.header()?,
                )?)
            }
            None => Err(IcechunkFormatErrorKind::SnapshotIdNotFound {
                snapshot_id: new_snap.clone(),
            })
            .capture(),
        }
    }

    pub fn add_tag(
        &self,
        spec_version: SpecVersionBin,
        name: &str,
        snap: &SnapshotId,
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        if self.resolve_tag(name).is_ok() {
            return Err(IcechunkFormatErrorKind::TagAlreadyExists {
                tag: name.to_string(),
            })
            .capture();
        }
        if self.tag_was_deleted(name)? {
            return Err(IcechunkFormatErrorKind::TagPreviouslyDeleted {
                tag: name.to_string(),
            })
            .capture();
        }

        match self.resolve_snapshot_index(snap)? {
            Some(snap_idx) => {
                let mut tags: Vec<_> = self.all_tags()?.collect();
                tags.push((name, snap_idx as u32));
                tags.sort_by_key(|(name1, _)| *name1);
                let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
                let latest_updates = self.latest_updates()?;
                let rbu = self.repo_before_updates()?;
                Ok(Self::from_parts(
                    spec_version,
                    tags,
                    self.all_branches()?,
                    self.deleted_tags()?,
                    snaps,
                    &self.metadata()?,
                    |builder| {
                        Self::mk_latest_updates(
                            builder,
                            UpdateInfo {
                                update_type: UpdateType::TagCreatedUpdate {
                                    name: name.to_string(),
                                },
                                update_time: Utc::now(),
                                previous_updates: latest_updates,
                            },
                            Some(previous_file),
                            num_updates_per_file,
                            rbu,
                        )
                    },
                    self.config_bytes_raw()?.as_deref(),
                    self.enabled_feature_flags()?,
                    self.disabled_feature_flags()?,
                    &self.header()?,
                )?)
            }
            None => Err(IcechunkFormatErrorKind::SnapshotIdNotFound {
                snapshot_id: snap.clone(),
            })
            .capture(),
        }
    }

    pub fn delete_tag(
        &self,
        spec_version: SpecVersionBin,
        name: &str,
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        match self.resolve_tag(name) {
            Ok(previous_snap_id) => {
                let mut tags: Vec<_> = self.all_tags()?.collect();
                // retain preserves order
                tags.retain(|(n, _)| n != &name);

                let mut deleted_tags: BTreeSet<_> = self.deleted_tags()?.collect();
                debug_assert!(!deleted_tags.contains(name));
                deleted_tags.insert(name);

                let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
                let latest_updates = self.latest_updates()?;
                let rbu = self.repo_before_updates()?;
                Self::from_parts(
                    spec_version,
                    tags,
                    self.all_branches()?,
                    deleted_tags,
                    snaps,
                    &self.metadata()?,
                    |builder| {
                        Self::mk_latest_updates(
                            builder,
                            UpdateInfo {
                                update_type: UpdateType::TagDeletedUpdate {
                                    name: name.to_string(),
                                    previous_snap_id,
                                },
                                update_time: Utc::now(),
                                previous_updates: latest_updates,
                            },
                            Some(previous_file),
                            num_updates_per_file,
                            rbu,
                        )
                    },
                    self.config_bytes_raw()?.as_deref(),
                    self.enabled_feature_flags()?,
                    self.disabled_feature_flags()?,
                    &self.header()?,
                )
            }
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::TagNotFound { .. },
                ..
            }) => Err(IcechunkFormatErrorKind::TagNotFound { tag: name.to_string() })
                .capture(),
            Err(err) => Err(err),
        }
    }

    pub fn set_metadata(
        &self,
        spec_version: SpecVersionBin,
        metadata: &SnapshotProperties,
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
        let latest_updates = self.latest_updates()?;
        let rbu = self.repo_before_updates()?;
        Self::from_parts(
            spec_version,
            self.all_tags()?,
            self.all_branches()?,
            self.deleted_tags()?,
            snaps,
            metadata,
            |builder| {
                Self::mk_latest_updates(
                    builder,
                    UpdateInfo {
                        update_type: UpdateType::MetadataChangedUpdate,
                        update_time: Utc::now(),
                        previous_updates: latest_updates,
                    },
                    Some(previous_file),
                    num_updates_per_file,
                    rbu,
                )
            },
            self.config_bytes_raw()?.as_deref(),
            self.enabled_feature_flags()?,
            self.disabled_feature_flags()?,
            &self.header()?,
        )
    }

    /// Update the embedded configuration and record a `ConfigChangedUpdate` in the op log.
    pub fn set_config<C: Serialize>(
        &self,
        spec_version: SpecVersionBin,
        config: &C,
        previous_file: &str,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        let config_bytes = flexbuffers::to_vec(config).map_err(Box::new).capture()?;
        let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
        let latest_updates = self.latest_updates()?;
        let rbu = self.repo_before_updates()?;
        Self::from_parts(
            spec_version,
            self.all_tags()?,
            self.all_branches()?,
            self.deleted_tags()?,
            snaps,
            &self.metadata()?,
            |builder| {
                Self::mk_latest_updates(
                    builder,
                    UpdateInfo {
                        update_type: UpdateType::ConfigChangedUpdate,
                        update_time: Utc::now(),
                        previous_updates: latest_updates,
                    },
                    Some(previous_file),
                    num_updates_per_file,
                    rbu,
                )
            },
            Some(config_bytes.as_slice()),
            self.enabled_feature_flags()?,
            self.disabled_feature_flags()?,
            &self.header()?,
        )
    }

    /// Set the repository status.
    ///
    /// When `update_config` is `Some((previous_file, num_updates_per_file))`, a
    /// `RepoStatusChangedUpdate` entry is appended to the ops log (normal behavior).
    ///
    /// When `update_config` is `None`, the status is changed silently: the existing
    /// ops log entries are preserved as-is with no new entry added.
    pub fn set_status(
        &self,
        spec_version: SpecVersionBin,
        status: &RepoStatus,
        update_config: Option<(&str, u16)>,
    ) -> IcechunkResult<Self> {
        let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
        let latest_updates = self.latest_updates()?;
        let rbu = self.repo_before_updates()?;
        let header = self.header()?.with_status(status);
        if let Some((previous_file, num_updates_per_file)) = update_config {
            let status_update = header.status.clone();
            Self::from_parts(
                spec_version,
                self.all_tags()?,
                self.all_branches()?,
                self.deleted_tags()?,
                snaps,
                &self.metadata()?,
                |builder| {
                    Self::mk_latest_updates(
                        builder,
                        UpdateInfo {
                            update_type: UpdateType::RepoStatusChangedUpdate {
                                status: status_update,
                            },
                            update_time: Utc::now(),
                            previous_updates: latest_updates,
                        },
                        Some(previous_file),
                        num_updates_per_file,
                        rbu,
                    )
                },
                self.config_bytes_raw()?.as_deref(),
                self.enabled_feature_flags()?,
                self.disabled_feature_flags()?,
                &header,
            )
        } else {
            Self::from_parts(
                spec_version,
                self.all_tags()?,
                self.all_branches()?,
                self.deleted_tags()?,
                snaps,
                &self.metadata()?,
                |builder| {
                    Self::mk_latest_updates_passthrough(builder, latest_updates, rbu)
                },
                self.config_bytes_raw()?.as_deref(),
                self.enabled_feature_flags()?,
                self.disabled_feature_flags()?,
                &header,
            )
        }
    }

    /// Add and remove writer features, keeping the status.
    /// Appends a `RepoStatusChangedUpdate` at `update_time`
    /// carrying the full new status, and refuses a change that changes nothing.
    pub fn with_writer_features(
        &self,
        spec_version: SpecVersionBin,
        add: &[WriterFeature],
        remove: &[WriterFeature],
        previous_file: &str,
        update_time: DateTime<Utc>,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        let names = |features: &[WriterFeature]| -> Vec<FeatureName> {
            features.iter().copied().map(FeatureName::from).collect()
        };
        self.change_writer_features(
            spec_version,
            &names(add),
            &names(remove),
            previous_file,
            update_time,
            num_updates_per_file,
        )
    }

    /// [`RepoInfo::with_writer_features`] for any name that follows the
    /// specification's grammar, such as features this implementation doesn't
    /// define.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn with_writer_features_for_tests(
        &self,
        spec_version: SpecVersionBin,
        add: &[FeatureName],
        remove: &[FeatureName],
        previous_file: &str,
        update_time: DateTime<Utc>,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        for name in add {
            FeatureName::parse(name.as_str())?;
        }
        self.change_writer_features(
            spec_version,
            add,
            remove,
            previous_file,
            update_time,
            num_updates_per_file,
        )
    }

    fn change_writer_features(
        &self,
        spec_version: SpecVersionBin,
        add: &[FeatureName],
        remove: &[FeatureName],
        previous_file: &str,
        update_time: DateTime<Utc>,
        num_updates_per_file: u16,
    ) -> IcechunkResult<Self> {
        let invalid = |msg: String| {
            Err(IcechunkFormatErrorKind::InvalidWriterFeatureChange(msg)).capture()
        };
        if add.is_empty() && remove.is_empty() {
            return invalid("no writer feature to add or remove".to_string());
        }
        let listed = self.writer_features()?;
        let mut features = listed.clone();
        for name in remove {
            if !features.remove(name) {
                return invalid(format!("{name} is not listed"));
            }
        }
        for name in add {
            if listed.contains(name) || !features.insert(name.clone()) {
                return invalid(format!("{name} is already listed"));
            }
        }

        let header =
            RepoHeader::from_names(features.into_iter().collect(), &self.status()?);
        let snaps: Vec<_> = self.all_snapshots()?.try_collect()?;
        let latest_updates = self.latest_updates()?;
        let rbu = self.repo_before_updates()?;
        Self::from_parts(
            spec_version,
            self.all_tags()?,
            self.all_branches()?,
            self.deleted_tags()?,
            snaps,
            &self.metadata()?,
            |builder| {
                Self::mk_latest_updates(
                    builder,
                    UpdateInfo {
                        update_type: UpdateType::RepoStatusChangedUpdate {
                            status: header.status.clone(),
                        },
                        update_time,
                        previous_updates: latest_updates,
                    },
                    Some(previous_file),
                    num_updates_per_file,
                    rbu,
                )
            },
            self.config_bytes_raw()?.as_deref(),
            self.enabled_feature_flags()?,
            self.disabled_feature_flags()?,
            &header,
        )
    }

    /// Check that `buffer` passes every check [`RepoInfo::from_buffer`] applies.
    pub fn verify_buffer(buffer: &[u8]) -> IcechunkResult<()> {
        let root =
            flatbuffers::root_with_opts::<generated::Repo<'_>>(&ROOT_OPTIONS, buffer)
                .capture()?;
        // The flatbuffers verifier only checks structure. Our accessors index
        // into `snapshots` with these values, so they must be in range.
        let num_snaps = root.snapshots().len();
        for r in root.tags().iter().chain(root.branches().iter()) {
            check_snapshot_index(r.snapshot_index() as usize, num_snaps)?;
        }
        for snap in root.snapshots().iter() {
            parent_index(&root, &snap)?;
            merge_source_index(&root, &snap)?;
        }
        Ok(())
    }

    pub fn from_buffer(buffer: Vec<u8>) -> IcechunkResult<RepoInfo> {
        Self::verify_buffer(buffer.as_slice())?;
        Ok(RepoInfo { buffer })
    }

    pub fn bytes(&self) -> &[u8] {
        self.buffer.as_slice()
    }

    #[expect(unsafe_code)]
    fn root(&self) -> IcechunkResult<generated::Repo<'_>> {
        // SAFETY: every RepoInfo holds a verified buffer: `from_buffer` and the
        // `Deserialize` impl verify, and `from_parts` builds with our own
        // serialization code. We skip validation here because these accessors are
        // called many times per repo info, and each check is O(file).
        Ok(unsafe { flatbuffers::root_unchecked::<generated::Repo<'_>>(&self.buffer) })
    }

    pub fn tag_names(&self) -> IcechunkResult<impl Iterator<Item = &str>> {
        Ok(self.root()?.tags().iter().map(|r| r.name()))
    }

    pub fn branch_names(&self) -> IcechunkResult<impl Iterator<Item = &str>> {
        Ok(self.root()?.branches().iter().map(|r| r.name()))
    }

    pub fn tags(&self) -> IcechunkResult<impl Iterator<Item = (&str, SnapshotId)>> {
        self.resolve_refs(self.all_tags()?)
    }

    pub fn branches(&self) -> IcechunkResult<impl Iterator<Item = (&str, SnapshotId)>> {
        self.resolve_refs(self.all_branches()?)
    }

    fn resolve_refs<'a>(
        &'a self,
        refs: impl Iterator<Item = (&'a str, u32)>,
    ) -> IcechunkResult<impl Iterator<Item = (&'a str, SnapshotId)>> {
        let root = self.root()?;
        let resolved: Vec<_> = refs
            .map(|(name, idx)| {
                let snap = snapshot_at(&root, idx as usize)?;
                Ok::<_, IcechunkFormatError>((name, SnapshotId::new(snap.id().0)))
            })
            .try_collect()?;
        Ok(resolved.into_iter())
    }

    pub fn resolve_tag(&self, name: &str) -> IcechunkResult<SnapshotId> {
        let root = self.root()?;
        let res = root
            .tags()
            .lookup_by_key(name, |r, key| r.name().cmp(key))
            .ok_or_else(|| IcechunkFormatErrorKind::TagNotFound { tag: name.to_string() })
            .capture()?;
        let snap = snapshot_at(&root, res.snapshot_index() as usize)?;
        Ok(SnapshotId::new(snap.id().0))
    }

    pub fn tag_was_deleted(&self, name: &str) -> IcechunkResult<bool> {
        let root = self.root()?;
        let res = root.deleted_tags().lookup_by_key(name, |name, key| name.cmp(key));
        Ok(res.is_some())
    }

    pub fn resolve_branch(&self, name: &str) -> IcechunkResult<SnapshotId> {
        let root = self.root()?;
        let res = root
            .branches()
            .lookup_by_key(name, |r, key| r.name().cmp(key))
            .ok_or_else(|| IcechunkFormatErrorKind::BranchNotFound {
                branch: name.to_string(),
            })
            .capture()?;
        let snap = snapshot_at(&root, res.snapshot_index() as usize)?;
        Ok(SnapshotId::new(snap.id().0))
    }

    /// The spec version in the `Repo` table: 2 or 3 (spec 1 repositories
    /// have no repo info).
    pub fn spec_version(&self) -> IcechunkResult<SpecVersionBin> {
        let raw = self.root()?.spec_version();
        match raw {
            n if n == SpecVersionBin::V2 as u8 => Ok(SpecVersionBin::V2),
            n if n == SpecVersionBin::V3 as u8 => Ok(SpecVersionBin::V3),
            n if n < SpecVersionBin::V2 as u8 => {
                Err(IcechunkFormatErrorKind::InvalidRepoInfoSpecVersion { found: n })
                    .capture()
            }
            n => Err(IcechunkFormatErrorKind::InvalidSpecVersion {
                found: n,
                max_supported: SpecVersionBin::current() as u8,
            })
            .capture(),
        }
    }

    pub fn latest_updates(
        &self,
    ) -> IcechunkResult<impl Iterator<Item = UpdateTuple<'_>>> {
        let res = self.root()?.latest_updates().iter().map(|up| self.update_to_tuple(up));
        Ok(res)
    }

    fn update_to_tuple<'a>(
        &'a self,
        update: generated::Update<'a>,
    ) -> IcechunkResult<(UpdateType, DateTime<Utc>, Option<&'a str>)> {
        let ty = self.mk_update_type(&update)?;
        let ts = timestamp_to_timestamp(update.updated_at())?;
        let bp = update.backup_path();
        Ok((ty, ts, bp))
    }

    fn mk_update_type(
        &self,
        update: &generated::Update<'_>,
    ) -> IcechunkResult<UpdateType> {
        // The verifier guarantees a table for every defined union tag, so
        // these accessors return `Some`; a format error keeps it panic free.
        fn table<T>(table: Option<T>) -> IcechunkResult<T> {
            table
                .ok_or_else(|| {
                    IcechunkFormatErrorKind::InvalidFlatBuffer(
                        flatbuffers::InvalidFlatbuffer::InconsistentUnion {
                            field: Cow::Borrowed("update_type_type"),
                            field_type: Cow::Borrowed("UpdateType"),
                            error_trace: Default::default(),
                        },
                    )
                })
                .capture()
        }
        match update.update_type_type() {
            generated::UpdateType::RepoInitializedUpdate => {
                Ok(UpdateType::RepoInitializedUpdate)
            }
            generated::UpdateType::RepoMigratedUpdate => {
                let up = table(update.update_type_as_repo_migrated_update())?;
                let from_raw = up.from_version();
                let to_raw = up.to_version();
                Ok(UpdateType::RepoMigratedUpdate {
                    from_version: from_raw
                        .try_into()
                        .map_err(|_| IcechunkFormatErrorKind::InvalidSpecVersion {
                            found: from_raw,
                            max_supported: SpecVersionBin::current() as u8,
                        })
                        .capture()?,
                    to_version: to_raw
                        .try_into()
                        .map_err(|_| IcechunkFormatErrorKind::InvalidSpecVersion {
                            found: to_raw,
                            max_supported: SpecVersionBin::current() as u8,
                        })
                        .capture()?,
                })
            }
            generated::UpdateType::RepoStatusChangedUpdate => {
                let up = table(update.update_type_as_repo_status_changed_update())?;
                let status = up
                    .status()
                    .ok_or_else(|| {
                        IcechunkFormatErrorKind::InvalidFlatBuffer(
                            flatbuffers::InvalidFlatbuffer::MissingRequiredField {
                                required: Cow::Borrowed("RepoStatusChangedUpdate.status"),
                                error_trace: Default::default(),
                            },
                        )
                    })
                    .capture()?
                    .try_into()?;

                Ok(UpdateType::RepoStatusChangedUpdate { status })
            }
            generated::UpdateType::ConfigChangedUpdate => {
                Ok(UpdateType::ConfigChangedUpdate)
            }
            generated::UpdateType::MetadataChangedUpdate => {
                Ok(UpdateType::MetadataChangedUpdate)
            }
            generated::UpdateType::TagCreatedUpdate => {
                let up = table(update.update_type_as_tag_created_update())?;
                Ok(UpdateType::TagCreatedUpdate { name: up.name().to_string() })
            }
            generated::UpdateType::TagDeletedUpdate => {
                let up = table(update.update_type_as_tag_deleted_update())?;
                let previous_snap_id = SnapshotId::new(up.previous_snap_id().0);
                Ok(UpdateType::TagDeletedUpdate {
                    name: up.name().to_string(),
                    previous_snap_id,
                })
            }
            generated::UpdateType::BranchCreatedUpdate => {
                let up = table(update.update_type_as_branch_created_update())?;
                Ok(UpdateType::BranchCreatedUpdate { name: up.name().to_string() })
            }
            generated::UpdateType::BranchDeletedUpdate => {
                let up = table(update.update_type_as_branch_deleted_update())?;
                let previous_snap_id = SnapshotId::new(up.previous_snap_id().0);
                Ok(UpdateType::BranchDeletedUpdate {
                    name: up.name().to_string(),
                    previous_snap_id,
                })
            }
            generated::UpdateType::BranchResetUpdate => {
                let up = table(update.update_type_as_branch_reset_update())?;
                let previous_snap_id = SnapshotId::new(up.previous_snap_id().0);
                Ok(UpdateType::BranchResetUpdate {
                    name: up.name().to_string(),
                    previous_snap_id,
                })
            }
            generated::UpdateType::NewCommitUpdate => {
                let up = table(update.update_type_as_new_commit_update())?;
                let new_snap_id = SnapshotId::new(up.new_snap_id().0);
                Ok(UpdateType::NewCommitUpdate {
                    branch: up.branch().to_string(),
                    new_snap_id,
                })
            }
            generated::UpdateType::CommitAmendedUpdate => {
                let up = table(update.update_type_as_commit_amended_update())?;
                let previous_snap_id = SnapshotId::new(up.previous_snap_id().0);
                let new_snap_id = SnapshotId::new(up.new_snap_id().0);
                Ok(UpdateType::CommitAmendedUpdate {
                    branch: up.branch().to_string(),
                    previous_snap_id,
                    new_snap_id,
                })
            }
            generated::UpdateType::BranchMergedUpdate => {
                let up = table(update.update_type_as_branch_merged_update())?;
                Ok(UpdateType::BranchMergedUpdate {
                    branch: up.branch().to_string(),
                    new_snap_id: SnapshotId::new(up.new_snap_id().0),
                    source_snap_id: SnapshotId::new(up.source_snap_id().0),
                })
            }
            generated::UpdateType::NewDetachedSnapshotUpdate => {
                let up = table(update.update_type_as_new_detached_snapshot_update())?;
                let new_snap_id = SnapshotId::new(up.new_snap_id().0);
                Ok(UpdateType::NewDetachedSnapshotUpdate { new_snap_id })
            }
            generated::UpdateType::GCRanUpdate => Ok(UpdateType::GCRanUpdate),
            generated::UpdateType::ExpirationRanUpdate => {
                Ok(UpdateType::ExpirationRanUpdate)
            }
            generated::UpdateType::FeatureFlagChangedUpdate => {
                let up = table(update.update_type_as_feature_flag_changed_update())?;
                Ok(UpdateType::FeatureFlagChanged {
                    id: up.id(),
                    new_value: if up.is_set() { Some(up.new_value()) } else { None },
                })
            }
            _ => Err(IcechunkFormatErrorKind::InvalidFlatBuffer(
                flatbuffers::InvalidFlatbuffer::InconsistentUnion {
                    field: Cow::Borrowed("latest_update_type"),
                    field_type: Cow::Borrowed("UpdateType"),
                    error_trace: Default::default(),
                },
            ))
            .capture(),
        }
    }

    // FIXME(ic3): parents only. GC and expiration reachability must also follow merge
    // edges: use `mark_reachable` (design-docs/021-merge.md, "Garbage collection and
    // expiration").
    pub fn ancestry<'a>(
        &'a self,
        snapshot: &SnapshotId,
    ) -> IcechunkResult<impl Iterator<Item = IcechunkResult<SnapshotInfo>> + Send + use<'a>>
    {
        let root = self.root()?;
        if let Some(start) = self.resolve_snapshot_index(snapshot)? {
            let mut next = Some(start);
            // a chain without a cycle visits every snapshot at most once
            let mut steps_left = root.snapshots().len();
            let iter = std::iter::from_fn(move || {
                let ix = next.take()?;
                if steps_left == 0 {
                    return Some(
                        Err(IcechunkFormatErrorKind::MalformedRepoInfo(
                            "the snapshot parents form a cycle".to_string(),
                        ))
                        .capture(),
                    );
                }
                steps_left -= 1;
                let snap = snapshot_at(&root, ix).and_then(|snap| {
                    next = parent_index(&root, &snap)?;
                    mk_snapshot_info(&root, &snap)
                });
                Some(snap)
            });
            Ok(iter)
        } else {
            Err(IcechunkFormatErrorKind::SnapshotIdNotFound {
                snapshot_id: snapshot.clone(),
            })
            .capture()
        }
    }

    pub fn find_snapshot(&self, id: &SnapshotId) -> IcechunkResult<SnapshotInfo> {
        // ancestry found the snapshot, and it is always the first element
        self.ancestry(id)?.next().unwrap_or_else(|| {
            Err(IcechunkFormatErrorKind::SnapshotIdNotFound { snapshot_id: id.clone() })
                .capture()
        })
    }

    /// The lowest common ancestor of `target` and `source` over parents and merge sources.
    pub fn merge_base(
        &self,
        target: &SnapshotId,
        source: &SnapshotId,
    ) -> IcechunkResult<MergeBase> {
        let root = self.root()?;
        let index_of = |id: &SnapshotId| {
            self.resolve_snapshot_index(id)?
                .ok_or_else(|| IcechunkFormatErrorKind::SnapshotIdNotFound {
                    snapshot_id: id.clone(),
                })
                .capture()
        };
        let (target_ix, source_ix) = (index_of(target)?, index_of(source)?);
        let len = root.snapshots().len();

        let mut behind_target = vec![false; len];
        mark_reachable(&root, &mut behind_target, vec![target_ix])?;
        if behind_target[source_ix] {
            return Ok(MergeBase::AlreadyMerged);
        }
        let mut behind_source = vec![false; len];
        mark_reachable(&root, &mut behind_source, vec![source_ix])?;

        let common: Vec<usize> =
            (0..len).filter(|&ix| behind_target[ix] && behind_source[ix]).collect();
        if common.is_empty() {
            return Err(IcechunkFormatErrorKind::MalformedRepoInfo(format!(
                "snapshots {target} and {source} have no common ancestor"
            )))
            .capture();
        }

        let edges: Vec<_> =
            common.iter().map(|&ix| snapshot_edges(&root, ix)).try_collect()?;
        let mut dominated = vec![false; len];
        mark_reachable(
            &root,
            &mut dominated,
            edges.into_iter().flatten().flatten().collect(),
        )?;

        let mut lowest: Vec<SnapshotId> = common
            .into_iter()
            .filter(|&ix| !dominated[ix])
            .map(|ix| snapshot_at(&root, ix).map(|snap| SnapshotId::new(snap.id().0)))
            .try_collect()?;
        match lowest.len() {
            // every common ancestor is behind another one
            0 => Err(IcechunkFormatErrorKind::MalformedRepoInfo(format!(
                "the snapshots behind {target} and {source} form a cycle"
            )))
            .capture(),
            1 => Ok(MergeBase::Unique(lowest.swap_remove(0))),
            _ => {
                lowest.sort();
                Ok(MergeBase::Ambiguous(lowest))
            }
        }
    }

    pub fn repo_before_updates(&self) -> IcechunkResult<Option<&str>> {
        Ok(self.root()?.repo_before_updates())
    }

    fn resolve_snapshot_index(&self, id: &SnapshotId) -> IcechunkResult<Option<usize>> {
        Ok(lookup_index_by_key(self.root()?.snapshots(), &id.0, |snap, key| {
            snap.id().0.cmp(key)
        }))
    }
}

/// What the write checks read from a repo info of any spec version.
pub trait RepoState {
    /// The stored setting of a feature flag; `None` if the repo info doesn't set it.
    fn feature_flag_enabled(&self, id: u16) -> IcechunkResult<Option<bool>>;
    fn writer_features(&self) -> IcechunkResult<BTreeSet<FeatureName>>;
    fn check_writable_shape(&self) -> IcechunkResult<()>;
    fn status(&self) -> IcechunkResult<RepoStatus>;
}

impl RepoState for RepoInfo {
    fn feature_flag_enabled(&self, id: u16) -> IcechunkResult<Option<bool>> {
        RepoInfo::feature_flag_enabled(self, id)
    }

    fn writer_features(&self) -> IcechunkResult<BTreeSet<FeatureName>> {
        RepoInfo::writer_features(self)
    }

    fn check_writable_shape(&self) -> IcechunkResult<()> {
        RepoInfo::check_writable_shape(self)
    }

    fn status(&self) -> IcechunkResult<RepoStatus> {
        RepoInfo::status(self)
    }
}

/// Merges exist only in spec version 3 and later.
fn check_update_supported(
    spec_version: SpecVersionBin,
    update_type: &UpdateType,
) -> IcechunkResult<()> {
    match update_type {
        UpdateType::BranchMergedUpdate { .. } if spec_version < SpecVersionBin::V3 => {
            Err(IcechunkFormatErrorKind::UnsupportedOperationForVersion {
                version: spec_version as u8,
            })
            .capture()
        }
        _ => Ok(()),
    }
}

fn resolve_ref_iter<'a>(
    sorted_snapshots: &[SnapshotInfo],
    it: impl IntoIterator<Item = (&'a str, SnapshotId)>,
) -> IcechunkResult<Vec<(&'a str, u32)>> {
    let mut res: Vec<_> = it
        .into_iter()
        .map(|(name, id)| {
            let idx = sorted_snapshots
                .binary_search_by_key(&&id.0, |snap| &snap.id.0)
                .map_err(|_| IcechunkFormatErrorKind::SnapshotIdNotFound {
                    snapshot_id: id.clone(),
                })
                .capture()? as u32;
            Ok::<_, IcechunkFormatError>((name, idx))
        })
        .try_collect()?;
    res.sort_by_key(|(name1, _)| *name1);
    Ok(res)
}

fn check_snapshot_index(index: usize, num_snaps: usize) -> IcechunkResult<()> {
    if index < num_snaps {
        Ok(())
    } else {
        Err(IcechunkFormatErrorKind::InvalidFlatBuffer(
            flatbuffers::InvalidFlatbuffer::RangeOutOfBounds {
                range: index..index + 1,
                error_trace: Default::default(),
            },
        ))
        .capture()
    }
}

fn timestamp_to_timestamp(ts: u64) -> IcechunkResult<DateTime<Utc>> {
    let ts: i64 =
        ts.try_into().map_err(|_| IcechunkFormatErrorKind::InvalidTimestamp).capture()?;
    DateTime::from_timestamp_micros(ts)
        .ok_or(IcechunkFormatErrorKind::InvalidTimestamp)
        .capture()
}

/// The snapshot at a stored index, a format error when it is out of range.
fn snapshot_at<'a>(
    repo: &generated::Repo<'a>,
    index: usize,
) -> IcechunkResult<generated::SnapshotInfo<'a>> {
    let snapshots = repo.snapshots();
    if index < snapshots.len() {
        Ok(snapshots.get(index))
    } else {
        Err(IcechunkFormatErrorKind::MalformedRepoInfo(format!(
            "snapshot index {index} is out of range, the repo info has {} snapshots",
            snapshots.len()
        )))
        .capture()
    }
}

/// The index of `snap`'s parent: `None` for -1, a format error for any other
/// negative offset or one out of range.
fn parent_index(
    repo: &generated::Repo<'_>,
    snap: &generated::SnapshotInfo<'_>,
) -> IcechunkResult<Option<usize>> {
    stored_snapshot_index(repo, snap, "parent offset", snap.parent_offset())
}

/// The index of `snap`'s merge source, validated like `parent_index`.
fn merge_source_index(
    repo: &generated::Repo<'_>,
    snap: &generated::SnapshotInfo<'_>,
) -> IcechunkResult<Option<usize>> {
    stored_snapshot_index(repo, snap, "merge source offset", snap.merge_source_offset())
}

/// The indexes of the parent and the merge source of the snapshot at `index`.
fn snapshot_edges(
    repo: &generated::Repo<'_>,
    index: usize,
) -> IcechunkResult<[Option<usize>; 2]> {
    let snap = snapshot_at(repo, index)?;
    Ok([parent_index(repo, &snap)?, merge_source_index(repo, &snap)?])
}

/// Marks `pending` and every snapshot reachable from it over parents and merge
/// sources. A marked snapshot is never expanded again, so this visits each
/// snapshot at most once, cycles included.
fn mark_reachable(
    repo: &generated::Repo<'_>,
    marks: &mut [bool],
    mut pending: Vec<usize>,
) -> IcechunkResult<()> {
    while let Some(ix) = pending.pop() {
        if !marks[ix] {
            marks[ix] = true;
            pending.extend(snapshot_edges(repo, ix)?.into_iter().flatten());
        }
    }
    Ok(())
}

/// A snapshot index stored in `snap`'s `field`: `None` for -1, a format
/// error for any other negative offset or one out of range.
fn stored_snapshot_index(
    repo: &generated::Repo<'_>,
    snap: &generated::SnapshotInfo<'_>,
    field: &str,
    offset: i32,
) -> IcechunkResult<Option<usize>> {
    match offset {
        -1 => Ok(None),
        offset => usize::try_from(offset)
            .ok()
            .filter(|ix| *ix < repo.snapshots().len())
            .map(Some)
            .ok_or_else(|| {
                IcechunkFormatErrorKind::MalformedRepoInfo(format!(
                    "snapshot {} has {field} {offset}, the repo info has {} snapshots",
                    SnapshotId::new(snap.id().0),
                    repo.snapshots().len()
                ))
            })
            .capture(),
    }
}

fn mk_snapshot_info(
    repo: &generated::Repo<'_>,
    snap: &generated::SnapshotInfo<'_>,
) -> IcechunkResult<SnapshotInfo> {
    let flushed_at = timestamp_to_timestamp(snap.flushed_at())?;
    let parent_id = parent_index(repo, snap)?
        .map(|ix| snapshot_at(repo, ix).map(|parent| parent.id()))
        .transpose()?;
    let merge_source = merge_source_index(repo, snap)?
        .map(|ix| snapshot_at(repo, ix).map(|source| SnapshotId::new(source.id().0)))
        .transpose()?;
    let metadata = snap
        .metadata()
        .map(|items| {
            let items = items
                .iter()
                .map(|item| {
                    let name = item.name().to_string();
                    let value = flexbuffers::from_slice(item.value().bytes())
                        .map_err(Box::new)
                        .capture()?;
                    Ok::<_, IcechunkFormatError>((name, value))
                })
                .try_collect()?;
            Ok::<_, IcechunkFormatError>(items)
        })
        .transpose()?
        .unwrap_or_default();

    let pruned_ancestor_tx_logs = snap
        .pruned_ancestor_tx_logs()
        .map(|ids| ids.iter().map(|oid| SnapshotId::new(oid.0)).collect())
        .unwrap_or_default();

    Ok(SnapshotInfo {
        id: SnapshotId::new(snap.id().0),
        flushed_at,
        message: snap.message().to_string(),
        metadata,
        parent_id: parent_id.map(|buf| SnapshotId::new(buf.0)),
        pruned_ancestor_tx_logs,
        merge_source,
    })
}

fn update_type_to_fb<'bldr>(
    builder: &mut flatbuffers::FlatBufferBuilder<'bldr>,
    update: &UpdateType,
) -> IcechunkResult<(generated::UpdateType, WIPOffset<UnionWIPOffset>)> {
    match update {
        UpdateType::RepoInitializedUpdate => Ok((
            generated::UpdateType::RepoInitializedUpdate,
            generated::RepoInitializedUpdate::create(
                builder,
                &generated::RepoInitializedUpdateArgs {},
            )
            .as_union_value(),
        )),
        UpdateType::RepoMigratedUpdate { from_version, to_version } => Ok((
            generated::UpdateType::RepoMigratedUpdate,
            generated::RepoMigratedUpdate::create(
                builder,
                &generated::RepoMigratedUpdateArgs {
                    from_version: *from_version as u8,
                    to_version: *to_version as u8,
                },
            )
            .as_union_value(),
        )),
        UpdateType::RepoStatusChangedUpdate { status } => {
            let status = status.to_fb(builder);

            Ok((
                generated::UpdateType::RepoStatusChangedUpdate,
                generated::RepoStatusChangedUpdate::create(
                    builder,
                    &generated::RepoStatusChangedUpdateArgs { status: Some(status) },
                )
                .as_union_value(),
            ))
        }
        UpdateType::ConfigChangedUpdate => Ok((
            generated::UpdateType::ConfigChangedUpdate,
            generated::ConfigChangedUpdate::create(
                builder,
                &generated::ConfigChangedUpdateArgs {},
            )
            .as_union_value(),
        )),
        UpdateType::MetadataChangedUpdate => Ok((
            generated::UpdateType::MetadataChangedUpdate,
            generated::MetadataChangedUpdate::create(
                builder,
                &generated::MetadataChangedUpdateArgs {},
            )
            .as_union_value(),
        )),
        UpdateType::TagCreatedUpdate { name } => {
            let name = Some(builder.create_string(name));
            Ok((
                generated::UpdateType::TagCreatedUpdate,
                generated::TagCreatedUpdate::create(
                    builder,
                    &generated::TagCreatedUpdateArgs { name },
                )
                .as_union_value(),
            ))
        }
        UpdateType::TagDeletedUpdate { name, previous_snap_id } => {
            let name = Some(builder.create_string(name));
            let object_id12 = generated::ObjectId12::new(&previous_snap_id.0);
            let previous_snap_id = Some(&object_id12);
            Ok((
                generated::UpdateType::TagDeletedUpdate,
                generated::TagDeletedUpdate::create(
                    builder,
                    &generated::TagDeletedUpdateArgs { name, previous_snap_id },
                )
                .as_union_value(),
            ))
        }
        UpdateType::BranchCreatedUpdate { name } => {
            let name = Some(builder.create_string(name));
            Ok((
                generated::UpdateType::BranchCreatedUpdate,
                generated::BranchCreatedUpdate::create(
                    builder,
                    &generated::BranchCreatedUpdateArgs { name },
                )
                .as_union_value(),
            ))
        }
        UpdateType::BranchDeletedUpdate { name, previous_snap_id } => {
            let name = Some(builder.create_string(name));
            let object_id12 = generated::ObjectId12::new(&previous_snap_id.0);
            let previous_snap_id = Some(&object_id12);
            Ok((
                generated::UpdateType::BranchDeletedUpdate,
                generated::BranchDeletedUpdate::create(
                    builder,
                    &generated::BranchDeletedUpdateArgs { name, previous_snap_id },
                )
                .as_union_value(),
            ))
        }
        UpdateType::BranchResetUpdate { name, previous_snap_id } => {
            let name = Some(builder.create_string(name));
            let object_id12 = generated::ObjectId12::new(&previous_snap_id.0);
            let previous_snap_id = Some(&object_id12);
            Ok((
                generated::UpdateType::BranchResetUpdate,
                generated::BranchResetUpdate::create(
                    builder,
                    &generated::BranchResetUpdateArgs { name, previous_snap_id },
                )
                .as_union_value(),
            ))
        }
        UpdateType::NewCommitUpdate { branch, new_snap_id } => {
            let branch = Some(builder.create_string(branch));
            let object_id12 = generated::ObjectId12::new(&new_snap_id.0);
            let new_snap_id = Some(&object_id12);
            Ok((
                generated::UpdateType::NewCommitUpdate,
                generated::NewCommitUpdate::create(
                    builder,
                    &generated::NewCommitUpdateArgs { branch, new_snap_id },
                )
                .as_union_value(),
            ))
        }
        UpdateType::CommitAmendedUpdate { branch, previous_snap_id, new_snap_id } => {
            let branch = Some(builder.create_string(branch));
            let object_id12 = generated::ObjectId12::new(&previous_snap_id.0);
            let previous_snap_id = Some(&object_id12);
            let object_id12 = generated::ObjectId12::new(&new_snap_id.0);
            let new_snap_id = Some(&object_id12);
            Ok((
                generated::UpdateType::CommitAmendedUpdate,
                generated::CommitAmendedUpdate::create(
                    builder,
                    &generated::CommitAmendedUpdateArgs {
                        branch,
                        previous_snap_id,
                        new_snap_id,
                    },
                )
                .as_union_value(),
            ))
        }
        UpdateType::BranchMergedUpdate { branch, new_snap_id, source_snap_id } => {
            let branch = Some(builder.create_string(branch));
            let new_snap_id = generated::ObjectId12::new(&new_snap_id.0);
            let source_snap_id = generated::ObjectId12::new(&source_snap_id.0);
            Ok((
                generated::UpdateType::BranchMergedUpdate,
                generated::BranchMergedUpdate::create(
                    builder,
                    &generated::BranchMergedUpdateArgs {
                        branch,
                        new_snap_id: Some(&new_snap_id),
                        source_snap_id: Some(&source_snap_id),
                    },
                )
                .as_union_value(),
            ))
        }
        UpdateType::NewDetachedSnapshotUpdate { new_snap_id } => {
            let object_id12 = generated::ObjectId12::new(&new_snap_id.0);
            let new_snap_id = Some(&object_id12);
            Ok((
                generated::UpdateType::NewDetachedSnapshotUpdate,
                generated::NewDetachedSnapshotUpdate::create(
                    builder,
                    &generated::NewDetachedSnapshotUpdateArgs { new_snap_id },
                )
                .as_union_value(),
            ))
        }
        UpdateType::GCRanUpdate => Ok((
            generated::UpdateType::GCRanUpdate,
            generated::GCRanUpdate::create(builder, &generated::GCRanUpdateArgs {})
                .as_union_value(),
        )),
        UpdateType::ExpirationRanUpdate => Ok((
            generated::UpdateType::ExpirationRanUpdate,
            generated::ExpirationRanUpdate::create(
                builder,
                &generated::ExpirationRanUpdateArgs {},
            )
            .as_union_value(),
        )),
        UpdateType::FeatureFlagChanged { id, new_value } => Ok((
            generated::UpdateType::FeatureFlagChangedUpdate,
            generated::FeatureFlagChangedUpdate::create(
                builder,
                &generated::FeatureFlagChangedUpdateArgs {
                    id: *id,
                    new_value: new_value.unwrap_or_default(),
                    is_set: new_value.is_some(),
                },
            )
            .as_union_value(),
        )),
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::roundtrip_serialization_tests;
    use proptest::prelude::*;
    use std::collections::HashSet;

    fn a_snapshot_info(message: &str) -> SnapshotInfo {
        SnapshotInfo {
            id: SnapshotId::random(),
            parent_id: None,
            flushed_at: DateTime::from_timestamp_micros(1_000_000).unwrap(),
            message: message.to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        }
    }

    // Every RepoInfo holds a buffer that was verified, either on read or when we
    // built it, which is what makes the unchecked accessors sound.
    fn valid_repo_info() -> impl Strategy<Value = RepoInfo> {
        proptest::collection::vec(any::<String>(), 1..5).prop_map(|messages| {
            RepoInfo::initial(
                SpecVersionBin::current(),
                a_snapshot_info(messages.first().map_or("initial", |m| m.as_str())),
                100,
                None::<&()>,
                None,
                &[],
            )
        })
    }

    roundtrip_serialization_tests!(serialize_and_deserialize_repo_info - valid_repo_info);

    /// Builds a minimal repo buffer by hand, bypassing the checks in
    /// `from_parts`, so tests can produce malformed indices.
    fn raw_repo_buffer(
        tag_index: Option<u32>,
        branch_index: u32,
        parent_offsets: &[i32],
    ) -> Vec<u8> {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        fn mk_ref<'b>(
            b: &mut flatbuffers::FlatBufferBuilder<'b>,
            name: &str,
            snapshot_index: u32,
        ) -> WIPOffset<generated::Ref<'b>> {
            let name = Some(b.create_string(name));
            generated::Ref::create(b, &generated::RefArgs { name, snapshot_index })
        }
        let tags: Vec<_> =
            tag_index.into_iter().map(|ix| mk_ref(&mut builder, "tag", ix)).collect();
        let tags = builder.create_vector(&tags);
        let branch = mk_ref(&mut builder, "main", branch_index);
        let branches = builder.create_vector(&[branch]);
        let deleted_tags = builder.create_vector::<WIPOffset<&str>>(&[]);
        let snapshots: Vec<_> = parent_offsets
            .iter()
            .enumerate()
            .map(|(i, &parent_offset)| {
                let mut id = [0u8; 12];
                id[0] = i as u8;
                let id = generated::ObjectId12::new(&id);
                let message = Some(builder.create_string(""));
                generated::SnapshotInfo::create(
                    &mut builder,
                    &generated::SnapshotInfoArgs {
                        id: Some(&id),
                        parent_offset,
                        merge_source_offset: -1,
                        flushed_at: 1_000_000,
                        message,
                        metadata: None,
                        pruned_ancestor_tx_logs: None,
                    },
                )
            })
            .collect();
        let snapshots = builder.create_vector(&snapshots);
        let status = generated::RepoStatus::create(
            &mut builder,
            &generated::RepoStatusArgs {
                availability: RepoAvailability::Online.into(),
                set_at: 1_000_000,
                limited_availability_reason: None,
            },
        );
        let latest_updates =
            builder.create_vector::<WIPOffset<generated::Update<'_>>>(&[]);
        let repo = generated::Repo::create(
            &mut builder,
            &generated::RepoArgs {
                spec_version: SpecVersionBin::current() as u8,
                tags: Some(tags),
                branches: Some(branches),
                deleted_tags: Some(deleted_tags),
                snapshots: Some(snapshots),
                status: Some(status),
                latest_updates: Some(latest_updates),
                ..Default::default()
            },
        );
        builder.finish(repo, None);
        builder.finished_data().to_vec()
    }

    #[test]
    fn raw_repo_buffer_is_valid_when_indices_are_in_range() {
        let info = RepoInfo::from_buffer(raw_repo_buffer(Some(1), 1, &[-1, 0])).unwrap();
        assert_eq!(
            info.ancestry(&info.resolve_branch("main").unwrap()).unwrap().count(),
            2
        );
        assert!(info.tags().unwrap().count() == 1);
    }

    #[test]
    fn verify_rejects_out_of_range_ref_snapshot_index() {
        assert!(RepoInfo::from_buffer(raw_repo_buffer(Some(5), 0, &[-1])).is_err());
        assert!(RepoInfo::from_buffer(raw_repo_buffer(None, 5, &[-1])).is_err());
    }

    #[test]
    fn verify_rejects_out_of_range_parent_offset() {
        assert!(RepoInfo::from_buffer(raw_repo_buffer(None, 0, &[-1, 7])).is_err());
    }

    #[test]
    fn ancestry_with_cyclic_parents_errors_instead_of_looping() {
        // snapshot 0 -> 1 -> 0 -> ...
        let info = RepoInfo::from_buffer(raw_repo_buffer(None, 0, &[1, 0])).unwrap();
        let start = info.resolve_branch("main").unwrap();
        let results: Vec<_> = info.ancestry(&start).unwrap().collect();
        assert_eq!(results.len(), 3);
        assert!(results[..2].iter().all(|r| r.is_ok()));
        assert!(results[2].is_err());
    }

    #[test]
    fn status_changed_update_without_status_is_an_error_not_a_panic() {
        // A repo file whose ops log has a RepoStatusChangedUpdate with no `status`
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let tags = builder.create_vector::<WIPOffset<generated::Ref<'_>>>(&[]);
        let name = Some(builder.create_string("main"));
        let main = generated::Ref::create(
            &mut builder,
            &generated::RefArgs { name, snapshot_index: 0 },
        );
        let branches = builder.create_vector(&[main]);
        let deleted_tags = builder.create_vector::<WIPOffset<&str>>(&[]);
        let id = generated::ObjectId12::new(&[0u8; 12]);
        let message = Some(builder.create_string(""));
        let snap = generated::SnapshotInfo::create(
            &mut builder,
            &generated::SnapshotInfoArgs {
                id: Some(&id),
                parent_offset: -1,
                merge_source_offset: -1,
                flushed_at: 1_000_000,
                message,
                metadata: None,
                pruned_ancestor_tx_logs: None,
            },
        );
        let snapshots = builder.create_vector(&[snap]);
        let status = generated::RepoStatus::create(
            &mut builder,
            &generated::RepoStatusArgs {
                availability: RepoAvailability::Online.into(),
                set_at: 1_000_000,
                limited_availability_reason: None,
            },
        );
        let status_update = generated::RepoStatusChangedUpdate::create(
            &mut builder,
            &generated::RepoStatusChangedUpdateArgs { status: None },
        );
        let update = generated::Update::create(
            &mut builder,
            &generated::UpdateArgs {
                update_type_type: generated::UpdateType::RepoStatusChangedUpdate,
                update_type: Some(status_update.as_union_value()),
                updated_at: 1_000_000,
                backup_path: None,
            },
        );
        let latest_updates = builder.create_vector(&[update]);
        let repo = generated::Repo::create(
            &mut builder,
            &generated::RepoArgs {
                spec_version: SpecVersionBin::current() as u8,
                tags: Some(tags),
                branches: Some(branches),
                deleted_tags: Some(deleted_tags),
                snapshots: Some(snapshots),
                status: Some(status),
                latest_updates: Some(latest_updates),
                ..Default::default()
            },
        );
        builder.finish(repo, None);

        let info = RepoInfo::from_buffer(builder.finished_data().to_vec()).unwrap();
        let updates: Vec<_> = info.latest_updates().unwrap().collect();
        assert_eq!(updates.len(), 1);
        assert!(updates[0].is_err());
    }

    #[test]
    fn deserializing_an_unverified_buffer_fails() {
        // a RepoInfo whose buffer is not a repo file at all
        let bytes = rmp_serde::to_vec(&RepoInfo { buffer: vec![0u8; 64] }).unwrap();
        assert!(
            rmp_serde::from_slice::<RepoInfo>(bytes.as_slice()).is_err(),
            "deserialization must not produce a RepoInfo with an unverified buffer"
        );
    }

    #[test]
    fn repo_info_with_more_than_ten_million_snapshots_is_usable()
    -> Result<(), Box<dyn std::error::Error>> {
        // flatbuffers' default verifier options cap a buffer at 1M tables, and
        // every snapshot is one table. Repos this size must still be readable.
        let n = 10_000_001;
        let snapshots: Vec<_> = (0..n).map(|_| a_snapshot_info("")).collect();
        let branch_target = snapshots[0].id.clone();
        let info = RepoInfo::new(
            SpecVersionBin::current(),
            [],
            [("main", branch_target)],
            [],
            snapshots,
            &Default::default(),
            UpdateInfo {
                update_type: UpdateType::RepoInitializedUpdate,
                update_time: Utc::now(),
                previous_updates: Vec::<UpdateTuple<'_>>::new(),
            },
            None,
            10,
            None,
            None,
            None::<std::iter::Empty<u16>>,
            None::<std::iter::Empty<u16>>,
            &RepoHeader::new(
                &[],
                &RepoStatus {
                    availability: RepoAvailability::Online,
                    set_at: Utc::now(),
                    limited_availability_reason: None,
                },
            ),
        )?;

        let info = RepoInfo::from_buffer(info.bytes().to_vec())?;
        assert_eq!(info.all_snapshots()?.count(), n);
        assert!(info.branch_names()?.any(|name| name == "main"));
        Ok(())
    }

    #[test]
    fn test_add_snapshot() -> Result<(), Box<dyn std::error::Error>> {
        let id1 = SnapshotId::random();
        let snap1 = SnapshotInfo {
            id: id1.clone(),
            parent_id: None,
            // needs to be micro second rounded
            flushed_at: DateTime::from_timestamp_micros(1_000_000).unwrap(),
            message: "snap 1".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };
        let repo = RepoInfo::initial(
            SpecVersionBin::current(),
            snap1.clone(),
            100,
            None::<&()>,
            None,
            &[],
        );
        assert_eq!(repo.all_snapshots()?.next().unwrap().unwrap(), snap1);

        let id2 = SnapshotId::random();
        let snap2 = SnapshotInfo {
            id: id2.clone(),
            parent_id: Some(id1.clone()),
            flushed_at: DateTime::from_timestamp_micros(2_000_000).unwrap(),
            message: "snap 2".to_string(),
            ..snap1.clone()
        };
        let repo = repo.add_snapshot(
            SpecVersionBin::current(),
            snap2.clone(),
            Some("main"),
            UpdateType::NewCommitUpdate {
                branch: "main".to_string(),
                new_snap_id: snap2.id.clone(),
            },
            None,
            "foo/bar",
            100,
        )?;
        assert_eq!(&repo.resolve_branch("main")?, &snap2.id);
        assert_eq!(repo.repo_before_updates()?, None);

        let all: HashSet<_> = repo.all_snapshots()?.try_collect()?;
        assert_eq!(all, HashSet::from_iter([snap1.clone(), snap2.clone()]));

        let anc: Vec<_> = repo.ancestry(&id1)?.try_collect()?;
        assert_eq!(anc, std::slice::from_ref(&snap1));

        let anc: Vec<_> = repo.ancestry(&id2)?.try_collect()?;
        assert_eq!(anc, [snap2.clone(), snap1.clone()]);

        assert!(repo.ancestry(&SnapshotId::random()).is_err());

        let id3 = SnapshotId::random();
        let snap3 = SnapshotInfo {
            id: id3.clone(),
            parent_id: Some(id2.clone()),
            flushed_at: DateTime::from_timestamp_micros(3_000_000).unwrap(),
            message: "snap 3".to_string(),
            ..snap2.clone()
        };
        let repo = repo.add_snapshot(
            SpecVersionBin::current(),
            snap3.clone(),
            Some("main"),
            UpdateType::NewCommitUpdate {
                branch: "main".to_string(),
                new_snap_id: snap3.id.clone(),
            },
            None,
            "foo",
            100,
        )?;
        assert_eq!(&repo.resolve_branch("main")?, &snap3.id);
        let all: HashSet<_> = repo.all_snapshots()?.try_collect()?;
        assert_eq!(
            all,
            HashSet::from_iter([snap1.clone(), snap2.clone(), snap3.clone()])
        );

        let all: HashSet<_> = repo.all_snapshots()?.try_collect()?;
        assert_eq!(
            all,
            HashSet::from_iter([snap1.clone(), snap2.clone(), snap3.clone()])
        );

        let anc: Vec<_> = repo.ancestry(&id3)?.try_collect()?;
        assert_eq!(anc, [snap3.clone(), snap2.clone(), snap1.clone()]);
        Ok(())
    }

    #[test]
    fn test_pruned_ancestor_tx_logs_roundtrip() -> Result<(), Box<dyn std::error::Error>>
    {
        let root_id = SnapshotId::random();
        let root = SnapshotInfo {
            id: root_id.clone(),
            parent_id: None,
            flushed_at: DateTime::from_timestamp_micros(1_000_000).unwrap(),
            message: "root".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };
        let repo = RepoInfo::initial(
            SpecVersionBin::current(),
            root.clone(),
            100,
            None::<&()>,
            None,
            &[],
        );

        // an edited snapshot carrying a non-empty list
        let pruned =
            vec![SnapshotId::random(), SnapshotId::random(), SnapshotId::random()];
        let tip_id = SnapshotId::random();
        let tip = SnapshotInfo {
            id: tip_id.clone(),
            parent_id: Some(root_id.clone()),
            flushed_at: DateTime::from_timestamp_micros(2_000_000).unwrap(),
            message: "tip".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: pruned.clone(),
            merge_source: None,
        };
        let repo = repo.add_snapshot(
            SpecVersionBin::current(),
            tip.clone(),
            Some("main"),
            UpdateType::NewCommitUpdate {
                branch: "main".to_string(),
                new_snap_id: tip_id.clone(),
            },
            None,
            "foo",
            100,
        )?;

        // the list survives serialization verbatim, order preserved
        let read_tip = repo.find_snapshot(&tip_id)?;
        assert_eq!(read_tip.pruned_ancestor_tx_logs, pruned);

        // an unedited snapshot reads back as empty (absent vector)
        let read_root = repo.find_snapshot(&root_id)?;
        assert!(read_root.pruned_ancestor_tx_logs.is_empty());
        Ok(())
    }

    fn info_at(
        id: u8,
        parent: Option<u8>,
        merge_source: Option<u8>,
        micros: i64,
    ) -> SnapshotInfo {
        SnapshotInfo {
            id: SnapshotId::new([id; 12]),
            parent_id: parent.map(|p| SnapshotId::new([p; 12])),
            flushed_at: at(micros),
            message: format!("snap {id}"),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: merge_source.map(|m| SnapshotId::new([m; 12])),
        }
    }

    fn add_detached(
        repo: &RepoInfo,
        spec_version: SpecVersionBin,
        snap: SnapshotInfo,
    ) -> IcechunkResult<RepoInfo> {
        let micros = snap.flushed_at.timestamp_micros();
        let new_snap_id = snap.id.clone();
        repo.add_snapshot(
            spec_version,
            snap,
            None,
            UpdateType::NewDetachedSnapshotUpdate { new_snap_id },
            Some(at(micros)),
            "backup",
            100,
        )
    }

    /// `A <- B` and `C`, with parent `A` and merge source `B`, `main` at `C`.
    fn merged_repo(spec_version: SpecVersionBin) -> IcechunkResult<RepoInfo> {
        let a = info_at(0x10, None, None, 1_000_000);
        let repo = RepoInfo::initial(
            spec_version,
            a,
            100,
            None::<&()>,
            Some(at(1_000_000)),
            &[],
        );
        let repo = add_detached(
            &repo,
            spec_version,
            info_at(0x20, Some(0x10), None, 2_000_000),
        )?;
        let c = info_at(0x30, Some(0x10), Some(0x20), 3_000_000);
        repo.add_snapshot(
            spec_version,
            c.clone(),
            Some("main"),
            UpdateType::BranchMergedUpdate {
                branch: "main".to_string(),
                new_snap_id: c.id,
                source_snap_id: SnapshotId::new([0x20; 12]),
            },
            Some(at(3_000_000)),
            "backup",
            100,
        )
    }

    #[test]
    fn merge_source_round_trips() -> Result<(), Box<dyn std::error::Error>> {
        let (b, c) = (SnapshotId::new([0x20; 12]), SnapshotId::new([0x30; 12]));
        let repo = merged_repo(SpecVersionBin::V3)?;
        let read_c = repo.find_snapshot(&c)?;
        assert_eq!(read_c.merge_source, Some(b.clone()));
        assert_eq!(read_c.parent_id, Some(SnapshotId::new([0x10; 12])));
        assert_eq!(repo.find_snapshot(&b)?.merge_source, None);
        let repo = RepoInfo::from_buffer(repo.bytes().to_vec())?;
        assert_eq!(repo.find_snapshot(&c)?.merge_source, Some(b));
        Ok(())
    }

    #[test]
    fn merge_source_survives_index_shifts() -> Result<(), Box<dyn std::error::Error>> {
        let (b, c) = (SnapshotId::new([0x20; 12]), SnapshotId::new([0x30; 12]));
        let repo = merged_repo(SpecVersionBin::V3)?;
        // sorts between A and B, so B and C move one index up
        let repo = add_detached(
            &repo,
            SpecVersionBin::V3,
            info_at(0x15, Some(0x10), None, 4_000_000),
        )?;
        let read_c = repo.find_snapshot(&c)?;
        assert_eq!(read_c.merge_source, Some(b));
        assert_eq!(read_c.parent_id, Some(SnapshotId::new([0x10; 12])));
        Ok(())
    }

    #[test]
    fn unknown_merge_source_is_not_found() -> Result<(), Box<dyn std::error::Error>> {
        let repo = merged_repo(SpecVersionBin::V3)?;
        let res = add_detached(
            &repo,
            SpecVersionBin::V3,
            info_at(0x40, Some(0x30), Some(0x99), 4_000_000),
        );
        assert!(matches!(
            res,
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::SnapshotIdNotFound { snapshot_id },
                ..
            }) if snapshot_id == SnapshotId::new([0x99; 12])
        ));
        Ok(())
    }

    #[test]
    fn merge_source_needs_spec_version_3() {
        assert!(matches!(
            merged_repo(SpecVersionBin::V2),
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::UnsupportedOperationForVersion {
                    version: 2
                },
                ..
            })
        ));
    }

    #[test]
    fn branch_merged_update_round_trips() -> Result<(), Box<dyn std::error::Error>> {
        let repo = merged_repo(SpecVersionBin::V3)?;
        let repo = RepoInfo::from_buffer(repo.bytes().to_vec())?;
        let (newest, updated_at, _) =
            repo.latest_updates()?.next().ok_or("empty ops log")??;
        assert_eq!(updated_at, at(3_000_000));
        assert_eq!(
            newest,
            UpdateType::BranchMergedUpdate {
                branch: "main".to_string(),
                new_snap_id: SnapshotId::new([0x30; 12]),
                source_snap_id: SnapshotId::new([0x20; 12]),
            }
        );
        Ok(())
    }

    #[test]
    fn repo_info_without_merges_does_not_store_merge_source()
    -> Result<(), Box<dyn std::error::Error>> {
        let snaps = [
            info_at(0x10, None, None, 1_000_000),
            info_at(0x20, Some(0x10), None, 2_000_000),
            info_at(0x30, Some(0x20), None, 3_000_000),
        ];
        let build = |snaps: Vec<SnapshotInfo>| {
            RepoInfo::new(
                SpecVersionBin::V2,
                [("t", SnapshotId::new([0x20; 12]))],
                [("main", SnapshotId::new([0x30; 12]))],
                [],
                snaps,
                &Default::default(),
                UpdateInfo {
                    update_type: UpdateType::RepoInitializedUpdate,
                    update_time: at(1_000_000),
                    previous_updates: [],
                },
                None,
                100,
                None,
                None,
                None::<std::iter::Empty<u16>>,
                None::<std::iter::Empty<u16>>,
                &RepoHeader::new(&[], &read_only("r")),
            )
        };
        let built = build(snaps.to_vec())?;
        let round_tripped = build(built.all_snapshots()?.try_collect()?)?;
        assert_eq!(built.bytes(), round_tripped.bytes());
        let stored = |snap: &generated::SnapshotInfo<'_>| {
            snap._tab.vtable().get(generated::SnapshotInfo::VT_MERGE_SOURCE_OFFSET) != 0
        };
        for info in [&built, &round_tripped] {
            assert!(info.root()?.snapshots().iter().all(|snap| !stored(&snap)));
            assert!(
                info.root()?
                    .snapshots()
                    .iter()
                    .all(|snap| snap.merge_source_offset() == -1)
            );
        }

        // the check above does see a stored merge source
        let merged = merged_repo(SpecVersionBin::V3)?;
        let stored_ids: Vec<_> = merged
            .root()?
            .snapshots()
            .iter()
            .filter(stored)
            .map(|snap| SnapshotId::new(snap.id().0))
            .collect();
        assert_eq!(stored_ids, [SnapshotId::new([0x30; 12])]);
        Ok(())
    }

    #[test]
    fn branch_merged_update_needs_spec_version_3()
    -> Result<(), Box<dyn std::error::Error>> {
        let repo = RepoInfo::initial(
            SpecVersionBin::V2,
            info_at(0x10, None, None, 1_000_000),
            100,
            None::<&()>,
            Some(at(1_000_000)),
            &[],
        );
        let c = info_at(0x30, Some(0x10), None, 2_000_000);
        let res = repo.add_snapshot(
            SpecVersionBin::V2,
            c.clone(),
            Some("main"),
            UpdateType::BranchMergedUpdate {
                branch: "main".to_string(),
                new_snap_id: c.id,
                source_snap_id: SnapshotId::new([0x10; 12]),
            },
            Some(at(2_000_000)),
            "backup",
            100,
        );
        assert!(matches!(
            res,
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::UnsupportedOperationForVersion {
                    version: 2
                },
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn out_of_range_merge_source_offsets_are_errors_not_panics()
    -> Result<(), Box<dyn std::error::Error>> {
        // parsing rejects merge source offsets past the end, or negative other
        // than -1
        for offset in [1, 5, -2, i32::MIN] {
            let err = crafted_snapshots_with_merges(&[-1], &[offset], 0, 0)
                .err()
                .and_then(|e| e.downcast::<IcechunkFormatError>().ok())
                .map(|e| e.kind);
            assert!(
                matches!(err, Some(IcechunkFormatErrorKind::MalformedRepoInfo(_))),
                "{offset}: {err:?}"
            );
        }
        let (info, ids) = crafted_snapshots_with_merges(&[-1, 0], &[-1, 0], 1, 0)?;
        assert_eq!(info.find_snapshot(&ids[1])?.merge_source, Some(ids[0].clone()));
        Ok(())
    }

    type Graph = (RepoInfo, HashMap<&'static str, SnapshotId>);
    type Edge = (&'static str, Option<&'static str>, Option<&'static str>);

    /// A V3 repo info with one snapshot per `(name, parent, merge source)`,
    /// `main` at the first one, and the ids by name.
    fn graph(snaps: &[Edge]) -> Result<Graph, Box<dyn std::error::Error>> {
        let ids: HashMap<_, _> =
            snaps.iter().map(|(name, _, _)| (*name, SnapshotId::random())).collect();
        let infos = snaps.iter().map(|(name, parent, merge_source)| SnapshotInfo {
            id: ids[name].clone(),
            parent_id: parent.map(|p| ids[p].clone()),
            flushed_at: at(1_000_000),
            message: name.to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: merge_source.map(|m| ids[m].clone()),
        });
        let repo = RepoInfo::new(
            SpecVersionBin::V3,
            [],
            [("main", ids[snaps[0].0].clone())],
            [],
            infos,
            &Default::default(),
            UpdateInfo {
                update_type: UpdateType::RepoInitializedUpdate,
                update_time: at(1_000_000),
                previous_updates: [],
            },
            None,
            100,
            None,
            None,
            None::<std::iter::Empty<u16>>,
            None::<std::iter::Empty<u16>>,
            &RepoHeader::new(&[], &read_only("r")),
        )?;
        Ok((repo, ids))
    }

    const FIRST_MERGE: [Edge; 6] = [
        ("M", None, None),
        ("S1", Some("M"), None),
        ("S2", Some("S1"), None),
        ("S3", Some("S2"), None),
        ("T1", Some("M"), None),
        ("T2", Some("T1"), None),
    ];

    const LATER_MERGE: [Edge; 4] = [
        ("X", Some("T2"), Some("S3")),
        ("T3", Some("X"), None),
        ("S4", Some("S3"), None),
        ("S5", Some("S4"), None),
    ];

    fn later_merge(more: &[Edge]) -> Result<Graph, Box<dyn std::error::Error>> {
        graph(&[&FIRST_MERGE[..], &LATER_MERGE[..], more].concat())
    }

    #[test]
    fn merge_base_first_merge() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = graph(&FIRST_MERGE)?;
        assert_eq!(
            repo.merge_base(&ids["T2"], &ids["S3"])?,
            MergeBase::Unique(ids["M"].clone())
        );
        Ok(())
    }

    #[test]
    fn merge_base_later_merge() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = later_merge(&[])?;
        assert_eq!(
            repo.merge_base(&ids["T3"], &ids["S5"])?,
            MergeBase::Unique(ids["S3"].clone())
        );
        Ok(())
    }

    #[test]
    fn merge_base_nothing_to_merge() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = later_merge(&[])?;
        for source in ["S3", "S2", "T3"] {
            assert_eq!(
                repo.merge_base(&ids["T3"], &ids[source])?,
                MergeBase::AlreadyMerged
            );
        }
        Ok(())
    }

    #[test]
    fn merge_base_unmoved_target() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = graph(&FIRST_MERGE)?;
        assert_eq!(
            repo.merge_base(&ids["M"], &ids["S3"])?,
            MergeBase::Unique(ids["M"].clone())
        );
        Ok(())
    }

    #[test]
    fn merge_base_opposite_direction() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = later_merge(&[])?;
        assert_eq!(
            repo.merge_base(&ids["S5"], &ids["T3"])?,
            MergeBase::Unique(ids["S3"].clone())
        );
        Ok(())
    }

    #[test]
    fn merge_base_sync_loop() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = later_merge(&[
            ("Z", Some("S5"), Some("X")),
            ("S6", Some("Z"), None),
            ("T4", Some("T3"), None),
        ])?;
        assert_eq!(
            repo.merge_base(&ids["T4"], &ids["S6"])?,
            MergeBase::Unique(ids["X"].clone())
        );
        Ok(())
    }

    #[test]
    fn merge_base_amended_source() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) =
            later_merge(&[("S3'", Some("S2"), None), ("S4'", Some("S3'"), None)])?;
        assert_eq!(
            repo.merge_base(&ids["T3"], &ids["S4'"])?,
            MergeBase::Unique(ids["S2"].clone())
        );
        Ok(())
    }

    #[test]
    fn merge_base_reset_source() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = later_merge(&[("R1", Some("S1"), None)])?;
        assert_eq!(
            repo.merge_base(&ids["T3"], &ids["R1"])?,
            MergeBase::Unique(ids["S1"].clone())
        );
        Ok(())
    }

    #[test]
    fn merge_base_criss_cross() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = graph(&[
            ("M", None, None),
            ("T1", Some("M"), None),
            ("S1", Some("M"), None),
            ("X", Some("T1"), Some("S1")),
            ("Z", Some("S1"), Some("T1")),
            ("T2", Some("X"), None),
            ("S2", Some("Z"), None),
        ])?;
        let mut expected = vec![ids["S1"].clone(), ids["T1"].clone()];
        expected.sort();
        assert_eq!(
            repo.merge_base(&ids["T2"], &ids["S2"])?,
            MergeBase::Ambiguous(expected)
        );
        Ok(())
    }

    #[test]
    fn merge_base_unknown_id() -> Result<(), Box<dyn std::error::Error>> {
        let (repo, ids) = graph(&FIRST_MERGE)?;
        let unknown = SnapshotId::random();
        for (target, source) in [(&ids["T2"], &unknown), (&unknown, &ids["S3"])] {
            assert!(matches!(
                repo.merge_base(target, source),
                Err(IcechunkFormatError {
                    kind: IcechunkFormatErrorKind::SnapshotIdNotFound { snapshot_id },
                    ..
                }) if snapshot_id == unknown
            ));
        }
        Ok(())
    }

    #[test]
    fn merge_base_without_common_ancestor_is_malformed()
    -> Result<(), Box<dyn std::error::Error>> {
        let (info, ids) = crafted_snapshots(&[-1, -1], 0, 0)?;
        assert!(is_malformed(&info.merge_base(&ids[0], &ids[1])));
        Ok(())
    }

    #[test]
    fn merge_base_over_a_parent_cycle_is_malformed()
    -> Result<(), Box<dyn std::error::Error>> {
        // 0 and 1 are each other's parent, 2 is on 0 and 3 on 1
        let (info, ids) = crafted_snapshots(&[1, 0, 0, 1], 0, 0)?;
        assert!(is_malformed(&info.merge_base(&ids[2], &ids[3])));
        Ok(())
    }

    #[test]
    fn test_tags_and_branches() -> Result<(), Box<dyn std::error::Error>> {
        let id1 = SnapshotId::random();
        let snap1 = SnapshotInfo {
            id: id1.clone(),
            parent_id: None,
            // needs to be micro second rounded
            flushed_at: DateTime::from_timestamp_micros(1_000_000).unwrap(),
            message: "snap 1".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };
        let repo = RepoInfo::initial(
            SpecVersionBin::current(),
            snap1.clone(),
            100,
            None::<&()>,
            None,
            &[],
        );
        let repo = repo.add_branch(SpecVersionBin::current(), "foo", &id1, "foo", 100)?;
        let repo = repo.add_branch(SpecVersionBin::current(), "bar", &id1, "bar", 100)?;
        assert!(matches!(
            repo.add_branch(
                SpecVersionBin::current(),
                "bad-snap",
                &SnapshotId::random(),
                "bad",
                100
            ),
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::SnapshotIdNotFound { .. },
                ..
            })
        ));
        // cannot add existing
        assert!(matches!(
            repo.add_branch(SpecVersionBin::current(), "bar", &id1, "/foo/bar", 100),
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::BranchAlreadyExists { .. },
                ..
            })
        ));

        assert_eq!(
            repo.all_branches()?.collect::<HashSet<_>>(),
            [("main", 0), ("foo", 0), ("bar", 0)].into()
        );

        let id2 = SnapshotId::random();
        let snap2 = SnapshotInfo {
            id: id2.clone(),
            parent_id: Some(id1.clone()),
            flushed_at: Utc::now(),
            message: "snap 2".to_string(),
            ..snap1.clone()
        };
        let repo = repo.add_snapshot(
            SpecVersionBin::current(),
            snap2.clone(),
            Some("main"),
            UpdateType::NewCommitUpdate {
                branch: "main".to_string(),
                new_snap_id: snap2.id.clone(),
            },
            None,
            "foo",
            100,
        )?;
        let repo =
            repo.add_branch(SpecVersionBin::current(), "baz", &id2, "/foo/bar", 100)?;
        assert_eq!(repo.resolve_branch("main")?, id2.clone());
        assert_eq!(repo.resolve_branch("foo")?, id1.clone());
        assert_eq!(repo.resolve_branch("bar")?, id1.clone());
        assert_eq!(repo.resolve_branch("baz")?, id2.clone());

        let repo = repo.delete_branch(SpecVersionBin::current(), "bar", "bar", 100)?;
        assert!(repo.resolve_branch("bar").is_err());
        assert_eq!(
            repo.all_branches()?.map(|(n, _)| n).collect::<HashSet<_>>(),
            ["main", "foo", "baz"].into()
        );

        assert!(
            repo.delete_branch(SpecVersionBin::current(), "bad-branch", "bad", 100)
                .is_err()
        );

        // tags
        let repo = repo.add_tag(SpecVersionBin::current(), "tag1", &id1, "tag1", 100)?;
        let repo = repo.add_tag(SpecVersionBin::current(), "tag2", &id2, "tag2", 100)?;
        assert!(
            repo.add_tag(
                SpecVersionBin::current(),
                "bad-snap",
                &SnapshotId::random(),
                "bad",
                100
            )
            .is_err()
        );
        assert!(
            repo.add_tag(SpecVersionBin::current(), "tag1", &id1, "tag1-again", 100)
                .is_err()
        );
        assert_eq!(repo.resolve_tag("tag1")?, id1.clone());
        assert_eq!(repo.resolve_tag("tag2")?, id2.clone());
        assert_eq!(
            repo.all_tags()?.map(|(n, _)| n).collect::<HashSet<_>>(),
            ["tag1", "tag2"].into()
        );

        // delete tags
        let repo = repo.add_tag(SpecVersionBin::current(), "tag3", &id1, "tag3", 100)?;
        let repo =
            repo.delete_tag(SpecVersionBin::current(), "tag3", "delete-tag3", 100)?;
        assert_eq!(
            repo.all_tags()?.map(|(n, _)| n).collect::<HashSet<_>>(),
            ["tag1", "tag2"].into()
        );
        // cannot add deleted
        assert!(
            repo.add_tag(SpecVersionBin::current(), "tag3", &id1, "tag3-again", 100)
                .is_err()
        );
        // cannot delete deleted
        assert!(
            repo.delete_tag(SpecVersionBin::current(), "tag3", "delete-tag3-again", 100)
                .is_err()
        );
        assert_eq!(
            repo.all_tags()?.map(|(n, _)| n).collect::<HashSet<_>>(),
            ["tag1", "tag2"].into()
        );
        Ok(())
    }

    #[test]
    fn test_repo_info_updates() -> Result<(), Box<dyn std::error::Error>> {
        let id1 = SnapshotId::random();
        let snap1 = SnapshotInfo {
            id: id1.clone(),
            parent_id: None,
            // needs to be micro second rounded
            flushed_at: DateTime::from_timestamp_micros(1_000_000).unwrap(),
            message: "snap 1".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };

        let num_updates_per_file: u16 = 10;
        let n = num_updates_per_file as usize;

        // check updates for a new repo
        let mut repo = RepoInfo::initial(
            SpecVersionBin::current(),
            snap1,
            num_updates_per_file,
            None::<&()>,
            None,
            &[],
        );
        assert_eq!(repo.latest_updates()?.count(), 1);
        let (last_update, _, file) = repo.latest_updates()?.next().unwrap()?;
        assert!(file.is_none());
        assert_eq!(last_update, UpdateType::RepoInitializedUpdate);
        assert!(repo.repo_before_updates()?.is_none());
        // check updates after num_updates_per_file changes
        // fill the first page of updates by adding branches
        for i in 1..=(n - 1) {
            repo = repo.add_branch(
                SpecVersionBin::current(),
                i.to_string().as_str(),
                &id1,
                (i - 1).to_string().as_str(),
                num_updates_per_file,
            )?;
        }

        assert_eq!(repo.latest_updates()?.count(), n);
        let updates = repo.latest_updates()?;

        // check all other updates
        for (idx, update) in updates.enumerate() {
            let (update, _, file) = update?;
            if idx == n - 1 {
                assert_eq!(update, UpdateType::RepoInitializedUpdate);
                assert_eq!(file, Some("0"));
            } else {
                assert_eq!(
                    update,
                    UpdateType::BranchCreatedUpdate { name: (n - 1 - idx).to_string() }
                );
                if idx == 0 {
                    assert!(file.is_none());
                } else {
                    assert_eq!(file, Some((n - 1 - idx).to_string().as_str()));
                }
            }
        }
        assert!(repo.repo_before_updates()?.is_none());

        // Now, if we add another change, it won't fit in the first "page" of repo updates
        repo = repo.add_tag(
            SpecVersionBin::current(),
            "tag",
            &id1,
            "first-branches",
            num_updates_per_file,
        )?;
        // the file only contains the first "page" worth of updates
        assert_eq!(repo.latest_updates()?.count(), n);
        // next file is the oldest change
        assert_eq!(repo.repo_before_updates()?, Some("0"));
        let mut updates = repo.latest_updates()?;
        // last change is the tag creation
        let (last_update, _, file) = updates.next().unwrap()?;
        assert_eq!(last_update, UpdateType::TagCreatedUpdate { name: "tag".to_string() });
        assert!(file.is_none());

        // next change is a branch creation backed up to first-branches
        let (last_update, _, file) = updates.next().unwrap()?;
        assert_eq!(
            last_update,
            UpdateType::BranchCreatedUpdate { name: (n - 1).to_string() }
        );
        assert_eq!(file, Some("first-branches"));

        // all other changes are branch creation (repo creation is in the next page)
        for (idx, update) in updates.enumerate() {
            let (update, _, file) = update?;
            assert_eq!(file, Some((n - 2 - idx).to_string().as_str()));
            assert_eq!(
                update,
                UpdateType::BranchCreatedUpdate { name: (n - 2 - idx).to_string() }
            );
        }

        Ok(())
    }

    #[test]
    fn test_update_timestamp_ordering_rejected() -> Result<(), Box<dyn std::error::Error>>
    {
        let flushed_at = DateTime::from_timestamp_micros(1_000_000).unwrap();
        let id1 = SnapshotId::random();
        let snap1 = SnapshotInfo {
            id: id1.clone(),
            parent_id: None,
            flushed_at,
            message: "snap 1".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };
        let repo = RepoInfo::initial(
            SpecVersionBin::current(),
            snap1,
            100,
            None::<&()>,
            Some(flushed_at),
            &[],
        );

        // Attempting add_snapshot with a timestamp equal to the top of the ops log
        // should fail
        let id2 = SnapshotId::random();
        let snap2 = SnapshotInfo {
            id: id2.clone(),
            parent_id: Some(id1.clone()),
            flushed_at: DateTime::from_timestamp_micros(1_000_000).unwrap(),
            message: "snap 2".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };
        let result = repo.add_snapshot(
            SpecVersionBin::current(),
            snap2,
            Some("main"),
            UpdateType::NewCommitUpdate {
                branch: "main".to_string(),
                new_snap_id: id2.clone(),
            },
            Some(flushed_at),
            "backup",
            100,
        );
        assert!(matches!(
            result,
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::InvalidUpdateTimestamp { .. },
                ..
            })
        ));

        // Attempting add_snapshot with a timestamp older than the top of the ops log
        // should also fail
        let flushed_at = DateTime::from_timestamp_micros(500_000).unwrap();
        let id3 = SnapshotId::random();
        let snap3 = SnapshotInfo {
            id: id3.clone(),
            parent_id: Some(id1.clone()),
            flushed_at,
            message: "snap 3".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };
        let result = repo.add_snapshot(
            SpecVersionBin::current(),
            snap3,
            Some("main"),
            UpdateType::NewCommitUpdate {
                branch: "main".to_string(),
                new_snap_id: id3.clone(),
            },
            Some(flushed_at),
            "backup",
            100,
        );
        assert!(matches!(
            result,
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::InvalidUpdateTimestamp { .. },
                ..
            })
        ));

        // Attempting add_snapshot with a strictly newer timestamp should succeed
        let flushed_at = DateTime::from_timestamp_micros(2_000_000).unwrap();
        let id4 = SnapshotId::random();
        let snap4 = SnapshotInfo {
            id: id4.clone(),
            parent_id: Some(id1.clone()),
            flushed_at,
            message: "snap 4".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };
        let result = repo.add_snapshot(
            SpecVersionBin::current(),
            snap4,
            Some("main"),
            UpdateType::NewCommitUpdate {
                branch: "main".to_string(),
                new_snap_id: id4.clone(),
            },
            Some(flushed_at),
            "backup",
            100,
        );
        assert!(result.is_ok());

        Ok(())
    }

    /// Verify that `set_status` with `update_config = None` (silent mode)
    /// changes the repo status without appending an entry to the ops log.
    #[test]
    fn test_set_status_silent() -> Result<(), Box<dyn std::error::Error>> {
        let id1 = SnapshotId::random();
        let snap1 = SnapshotInfo {
            id: id1.clone(),
            parent_id: None,
            flushed_at: DateTime::from_timestamp_micros(1_000_000).unwrap(),
            message: "snap 1".to_string(),
            metadata: Default::default(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        };

        let repo = RepoInfo::initial(
            SpecVersionBin::current(),
            snap1,
            100,
            None::<&()>,
            None,
            &[],
        );

        // Add a branch to have more than one ops log entry
        let repo =
            repo.add_branch(SpecVersionBin::current(), "dev", &id1, "backup0", 100)?;

        let updates_before: Vec<_> =
            repo.latest_updates()?.collect::<Result<Vec<_>, _>>()?;
        let rbu_before = repo.repo_before_updates()?;
        let num_updates_before = updates_before.len();

        // Normal set_status: should add a RepoStatusChangedUpdate entry
        let new_status = RepoStatus {
            availability: RepoAvailability::ReadOnly,
            set_at: Utc::now(),
            limited_availability_reason: Some("maintenance".to_string()),
        };
        let repo_normal = repo.set_status(
            SpecVersionBin::current(),
            &new_status,
            Some(("backup1", 100)),
        )?;
        let updates_after_normal: Vec<_> =
            repo_normal.latest_updates()?.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(updates_after_normal.len(), num_updates_before + 1);
        assert!(matches!(
            &updates_after_normal[0].0,
            UpdateType::RepoStatusChangedUpdate { .. }
        ));
        let normal_status = repo_normal.status()?;
        assert_eq!(normal_status.availability, RepoAvailability::ReadOnly);
        assert_eq!(
            normal_status.limited_availability_reason.as_deref(),
            Some("maintenance")
        );

        // Silent set_status: should NOT add an ops log entry
        let silent_status = RepoStatus {
            availability: RepoAvailability::ReadOnly,
            set_at: Utc::now(),
            limited_availability_reason: None,
        };
        let repo_silent =
            repo.set_status(SpecVersionBin::current(), &silent_status, None)?;

        let updates_after_silent: Vec<_> =
            repo_silent.latest_updates()?.collect::<Result<Vec<_>, _>>()?;
        // Ops log unchanged: same number of entries, same content
        assert_eq!(updates_after_silent.len(), num_updates_before);
        for (before, after) in updates_before.iter().zip(updates_after_silent.iter()) {
            assert_eq!(before.0, after.0);
            assert_eq!(before.1, after.1);
            assert_eq!(before.2, after.2);
        }
        assert_eq!(repo_silent.repo_before_updates()?, rbu_before);

        // But the status itself IS changed
        let silent_result_status = repo_silent.status()?;
        assert_eq!(silent_result_status.availability, RepoAvailability::ReadOnly);
        assert!(silent_result_status.limited_availability_reason.is_none());

        Ok(())
    }

    fn fs_layout() -> Vec<FeatureName> {
        vec![FeatureName::from(WriterFeature::FilesystemLayoutV1)]
    }

    fn read_only(reason: &str) -> RepoStatus {
        RepoStatus {
            availability: RepoAvailability::ReadOnly,
            set_at: DateTime::from_timestamp_micros(5_000_000).unwrap(),
            limited_availability_reason: Some(reason.to_string()),
        }
    }

    /// A repo info listing `filesystem-layout-v1`, with a branch `dev`, a tag
    /// `t` and a `ReadOnly` status with a reason.
    fn featured_repo() -> Result<(RepoInfo, SnapshotId), Box<dyn std::error::Error>> {
        let snap1 = a_snapshot_info("snap 1");
        let id1 = snap1.id.clone();
        let repo = RepoInfo::initial(
            SpecVersionBin::current(),
            snap1,
            100,
            None::<&()>,
            None,
            &[WriterFeature::FilesystemLayoutV1],
        );
        let repo = repo.add_branch(SpecVersionBin::current(), "dev", &id1, "b0", 100)?;
        let repo = repo.add_tag(SpecVersionBin::current(), "t", &id1, "b1", 100)?;
        let repo = repo.set_status(
            SpecVersionBin::current(),
            &read_only("maintenance"),
            Some(("b2", 100)),
        )?;
        Ok((repo, id1))
    }

    fn status_entries(
        info: &RepoInfo,
    ) -> Result<Vec<StoredRepoStatus>, Box<dyn std::error::Error>> {
        Ok(info
            .latest_updates()?
            .map_ok(|(update, _, _)| update)
            .filter_map_ok(|update| match update {
                UpdateType::RepoStatusChangedUpdate { status } => Some(status),
                _ => None,
            })
            .try_collect()?)
    }

    type Mutator = Box<dyn Fn(&RepoInfo) -> IcechunkResult<RepoInfo>>;

    #[test]
    fn every_mutator_keeps_writer_features() -> Result<(), Box<dyn std::error::Error>> {
        let (base, id1) = featured_repo()?;
        assert_eq!(base.raw_writer_features()?, fs_layout());
        let v = SpecVersionBin::current();
        let snap2 = SnapshotInfo { parent_id: Some(id1.clone()), ..a_snapshot_info("2") };
        let new_status = RepoStatus {
            availability: RepoAvailability::Online,
            set_at: DateTime::from_timestamp_micros(9_000_000).unwrap(),
            limited_availability_reason: None,
        };
        let id = id1.clone();
        let mutators: Vec<(&str, Mutator)> = vec![
            (
                "update_feature_flag",
                Box::new(move |r| r.update_feature_flag(v, 3, Some(false), "bk", 100)),
            ),
            (
                "add_snapshot",
                Box::new(move |r| {
                    r.add_snapshot(
                        v,
                        snap2.clone(),
                        Some("main"),
                        UpdateType::NewCommitUpdate {
                            branch: "main".to_string(),
                            new_snap_id: snap2.id.clone(),
                        },
                        None,
                        "bk",
                        100,
                    )
                }),
            ),
            ("add_branch", Box::new(move |r| r.add_branch(v, "other", &id, "bk", 100))),
            ("delete_branch", Box::new(move |r| r.delete_branch(v, "dev", "bk", 100))),
            (
                "update_branch",
                Box::new({
                    let id = id1.clone();
                    move |r| r.update_branch(v, "dev", &id, "bk", 100)
                }),
            ),
            (
                "add_tag",
                Box::new({
                    let id = id1.clone();
                    move |r| r.add_tag(v, "t2", &id, "bk", 100)
                }),
            ),
            ("delete_tag", Box::new(move |r| r.delete_tag(v, "t", "bk", 100))),
            (
                "set_metadata",
                Box::new(move |r| {
                    r.set_metadata(
                        v,
                        &[("k".to_string(), serde_json::json!(1))].into(),
                        "bk",
                        100,
                    )
                }),
            ),
            (
                "set_config",
                Box::new(move |r| {
                    r.set_config(v, &HashMap::from([("k", 1u32)]), "bk", 100)
                }),
            ),
            (
                "set_status",
                Box::new({
                    let s = new_status.clone();
                    move |r| r.set_status(v, &s, Some(("bk", 100)))
                }),
            ),
        ];
        assert_eq!(mutators.len(), 10);

        for (name, mutate) in mutators {
            let after = RepoInfo::from_buffer(mutate(&base)?.bytes().to_vec())?;
            assert_eq!(after.raw_writer_features()?, fs_layout(), "{name}");
            if name == "set_status" {
                assert_eq!(after.status()?, new_status);
                assert_eq!(status_entries(&after)?[0], after.raw_status()?);
            } else {
                assert_eq!(after.header()?, base.header()?, "{name}");
                assert_eq!(after.status()?, read_only("maintenance"), "{name}");
            }
        }
        Ok(())
    }

    #[test]
    fn writer_features_round_trip_with_a_plain_status()
    -> Result<(), Box<dyn std::error::Error>> {
        let at = DateTime::from_timestamp_micros(3_000_000).unwrap();
        let online = RepoStatus {
            availability: RepoAvailability::Online,
            set_at: at,
            limited_availability_reason: None,
        };
        let plain = RepoInfo::initial(
            SpecVersionBin::current(),
            a_snapshot_info("1"),
            100,
            None::<&()>,
            Some(at),
            &[],
        );
        assert!(plain.raw_writer_features()?.is_empty());
        assert!(plain.root()?.writer_features().is_none(), "never an empty vector");

        let layout = RepoInfo::initial(
            SpecVersionBin::current(),
            a_snapshot_info("1"),
            100,
            None::<&()>,
            Some(at),
            &[WriterFeature::FilesystemLayoutV1],
        );
        let layout = RepoInfo::from_buffer(layout.bytes().to_vec())?;
        assert_eq!(layout.raw_writer_features()?, fs_layout());
        assert_eq!(layout.writer_features()?, fs_layout().into_iter().collect());
        let raw = layout.raw_status()?;
        assert_eq!(raw.availability, generated::RepoAvailability::Online);
        assert_eq!(raw.limited_availability_reason, None);
        assert_eq!(raw.repo_status(), online);
        assert_eq!(layout.status()?, online);
        layout.check_writable_shape()?;
        // creation is not a change of writer features
        assert_eq!(layout.latest_updates()?.count(), 1);

        let layout = layout.set_status(
            SpecVersionBin::current(),
            &read_only("why"),
            Some(("b", 100)),
        )?;
        let layout = RepoInfo::from_buffer(layout.bytes().to_vec())?;
        assert_eq!(layout.status()?, read_only("why"));
        assert_eq!(layout.raw_status()?.repo_status(), read_only("why"));
        Ok(())
    }

    #[test]
    fn with_writer_features_add_then_remove() -> Result<(), Box<dyn std::error::Error>> {
        let v = SpecVersionBin::current();
        let repo = RepoInfo::initial(
            v,
            a_snapshot_info("1"),
            100,
            None::<&()>,
            Some(DateTime::from_timestamp_micros(1_000_000).unwrap()),
            &[],
        );
        let repo = repo.set_status(v, &read_only("r"), Some(("b0", 100)))?;
        let entries_before = repo.latest_updates()?.count();

        // whole microseconds, as stored
        let t1 =
            DateTime::from_timestamp_micros(Utc::now().timestamp_micros() + 1_000_000)
                .unwrap();
        let added = repo.with_writer_features(
            v,
            &[WriterFeature::FilesystemLayoutV1],
            &[],
            "b-add",
            t1,
            100,
        )?;
        let added = RepoInfo::from_buffer(added.bytes().to_vec())?;
        assert_eq!(added.raw_writer_features()?, fs_layout());
        assert_eq!(added.status()?, read_only("r"));
        assert_eq!(added.raw_status()?, repo.raw_status()?);
        let updates: Vec<_> = added.latest_updates()?.try_collect()?;
        assert_eq!(updates.len(), entries_before + 1);
        let (entry, entry_time, entry_backup) = &updates[0];
        assert_eq!(
            entry,
            &UpdateType::RepoStatusChangedUpdate { status: added.raw_status()? }
        );
        assert_eq!(*entry_time, t1);
        assert_eq!(*entry_backup, None);
        assert_eq!(updates[1].2, Some("b-add"));
        // the entry's status equals the previous one: a change of writer features
        let UpdateType::RepoStatusChangedUpdate { status } = entry else {
            unreachable!()
        };
        assert_eq!(status.repo_status(), repo.status()?);

        let t2 = t1 + chrono::Duration::seconds(1);
        let removed = added.with_writer_features(
            v,
            &[],
            &[WriterFeature::FilesystemLayoutV1],
            "b-remove",
            t2,
            100,
        )?;
        let removed = RepoInfo::from_buffer(removed.bytes().to_vec())?;
        assert!(removed.raw_writer_features()?.is_empty());
        assert!(removed.root()?.writer_features().is_none());
        assert_eq!(removed.status()?, read_only("r"));
        let updates: Vec<_> = removed.latest_updates()?.try_collect()?;
        assert_eq!(updates.len(), entries_before + 2);
        assert_eq!(
            updates[0].0,
            UpdateType::RepoStatusChangedUpdate { status: removed.raw_status()? }
        );
        assert_eq!(updates[1].2, Some("b-remove"));
        assert_eq!(updates[2].2, Some("b-add"));

        let t3 = t2 + chrono::Duration::seconds(1);
        let no_change = |r: IcechunkResult<RepoInfo>| {
            matches!(
                r,
                Err(IcechunkFormatError {
                    kind: IcechunkFormatErrorKind::InvalidWriterFeatureChange(_),
                    ..
                })
            )
        };
        assert!(no_change(added.with_writer_features(
            v,
            &[WriterFeature::FilesystemLayoutV1],
            &[],
            "b",
            t3,
            100
        )));
        assert!(no_change(removed.with_writer_features(
            v,
            &[],
            &[WriterFeature::FilesystemLayoutV1],
            "b",
            t3,
            100
        )));
        assert!(no_change(removed.with_writer_features(v, &[], &[], "b", t3, 100)));
        Ok(())
    }

    #[test]
    fn raw_writer_features_are_copied_unchanged() -> Result<(), Box<dyn std::error::Error>>
    {
        let v = SpecVersionBin::current();
        let snap = a_snapshot_info("1");
        let id = snap.id.clone();
        let raw = vec![
            FeatureName::new("b-v1"),
            FeatureName::new("a-v1"),
            FeatureName::new("a-v1"),
        ];
        let header = RepoHeader {
            status: StoredRepoStatus::new(&read_only("r")),
            writer_features: raw.clone(),
        };
        let repo = RepoInfo::new(
            v,
            [],
            [("main", id.clone())],
            [],
            [snap],
            &Default::default(),
            UpdateInfo {
                update_type: UpdateType::RepoInitializedUpdate,
                update_time: DateTime::from_timestamp_micros(1_000_000).unwrap(),
                previous_updates: Vec::<UpdateTuple<'_>>::new(),
            },
            None,
            100,
            None,
            None,
            None::<std::iter::Empty<u16>>,
            None::<std::iter::Empty<u16>>,
            &header,
        )?;
        let fb_names = |r: &RepoInfo| -> Vec<Vec<u8>> {
            r.root()
                .unwrap()
                .writer_features()
                .unwrap()
                .iter()
                .map(|s| s.as_bytes().to_vec())
                .collect()
        };
        let changed = repo.add_branch(v, "dev", &id, "bk", 100)?;
        assert_eq!(fb_names(&changed), fb_names(&repo));
        assert_eq!(changed.raw_writer_features()?, raw);
        assert_eq!(changed.header()?, repo.header()?);
        assert_eq!(
            changed.writer_features()?,
            [FeatureName::new("a-v1"), FeatureName::new("b-v1")].into()
        );
        Ok(())
    }

    #[test]
    fn with_writer_features_for_tests_checks_the_grammar()
    -> Result<(), Box<dyn std::error::Error>> {
        let v = SpecVersionBin::current();
        let repo = RepoInfo::initial(
            v,
            a_snapshot_info("1"),
            100,
            None::<&()>,
            Some(DateTime::from_timestamp_micros(1_000_000).unwrap()),
            &[],
        );
        let now = Utc::now();
        for bad in ["Test-Feature-v1", "org.example.feature-v1", "feature"] {
            assert!(matches!(
                repo.with_writer_features_for_tests(
                    v,
                    &[FeatureName::new(bad)],
                    &[],
                    "b",
                    now,
                    100
                ),
                Err(IcechunkFormatError {
                    kind: IcechunkFormatErrorKind::InvalidWriterFeatureName { .. },
                    ..
                })
            ));
        }
        let test_feature = FeatureName::parse("test-feature-v1")?;
        let with_test = repo.with_writer_features_for_tests(
            v,
            std::slice::from_ref(&test_feature),
            &[],
            "b",
            now,
            100,
        )?;
        assert_eq!(with_test.raw_writer_features()?, vec![test_feature]);
        assert_eq!(with_test.status()?, repo.status()?);
        Ok(())
    }

    fn at(micros: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_micros(micros).unwrap()
    }

    fn stored(
        availability: u8,
        set_at: DateTime<Utc>,
        reason: Option<&str>,
    ) -> StoredRepoStatus {
        StoredRepoStatus::for_tests(
            generated::RepoAvailability(availability),
            set_at,
            reason.map(String::from),
        )
    }

    fn plain_repo() -> RepoInfo {
        RepoInfo::initial(
            SpecVersionBin::current(),
            a_snapshot_info("1"),
            100,
            None::<&()>,
            Some(at(1_000_000)),
            &[],
        )
    }

    fn is_malformed<T>(result: &IcechunkResult<T>) -> bool {
        matches!(
            result,
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::MalformedRepoInfo(_),
                ..
            })
        )
    }

    /// Readable, and read as not `Online`, with a one line reason without
    /// double quotes.
    fn assert_reads_as_malformed(
        info: &RepoInfo,
        name: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let status = info.status()?;
        assert_eq!(status.availability, RepoAvailability::ReadOnly, "{name}");
        assert_eq!(status.set_at, info.raw_status()?.repo_status().set_at, "{name}");
        let reason = status.limited_availability_reason.unwrap_or_default();
        assert!(reason.starts_with("malformed repo info: "), "{name}: {reason}");
        assert!(!reason.contains(['"', '\n', '\r']), "{name}: {reason}");
        Ok(())
    }

    #[test]
    fn malformed_shapes_are_readable_but_not_writable()
    -> Result<(), Box<dyn std::error::Error>> {
        let set_at = at(5_000_000);
        let online = stored(0, set_at, None);
        let (a, b) = (FeatureName::new("a-v1"), FeatureName::new("b-v1"));
        let rows = [
            ("unsorted features", vec![b.clone(), a.clone()]),
            ("duplicate features", vec![a.clone(), a.clone()]),
        ];

        for (name, features) in rows {
            let info =
                plain_repo().with_raw_header_for_tests(features, online.clone())?;
            let info = RepoInfo::from_buffer(info.bytes().to_vec())?;
            assert_reads_as_malformed(&info, name)?;
            info.raw_status()?;
            info.latest_updates()?.try_collect::<_, Vec<_>, _>()?;
            assert!(is_malformed(&info.check_writable_shape()), "{name}");
        }

        // the malformed reason comes first, then the Offline one, then the stored one
        let unsorted_offline = plain_repo().with_raw_header_for_tests(
            vec![b.clone(), a.clone()],
            stored(2, set_at, Some("down")),
        )?;
        assert_eq!(
            unsorted_offline.status()?,
            RepoStatus {
                availability: RepoAvailability::ReadOnly,
                set_at,
                limited_availability_reason: Some(
                    "malformed repo info: writer_features is not sorted; availability \
                     Offline (2) is reserved, read as ReadOnly; down"
                        .to_string()
                ),
            }
        );

        let well_formed: Vec<(&str, Vec<FeatureName>, StoredRepoStatus)> = vec![
            ("plain", vec![], online.clone()),
            ("plain Offline", vec![], stored(2, set_at, None)),
            ("plain undefined", vec![], stored(9, set_at, None)),
            ("features", vec![a.clone(), b.clone()], online.clone()),
            ("features Offline", fs_layout(), stored(2, set_at, None)),
        ];
        for (name, features, status) in well_formed {
            let info = plain_repo().with_raw_header_for_tests(features, status)?;
            let info = RepoInfo::from_buffer(info.bytes().to_vec())?;
            info.check_writable_shape().unwrap_or_else(|e| panic!("{name}: {e}"));
            assert!(
                !info
                    .status()?
                    .limited_availability_reason
                    .is_some_and(|r| r.starts_with("malformed")),
                "{name}"
            );
        }
        Ok(())
    }

    #[test]
    fn offline_and_undefined_availability_read_as_read_only()
    -> Result<(), Box<dyn std::error::Error>> {
        let set_at = at(5_000_000);
        let cases = [
            (2, None, "availability Offline (2) is reserved, read as ReadOnly"),
            (
                2,
                Some("down"),
                "availability Offline (2) is reserved, read as ReadOnly; down",
            ),
            (9, None, "undefined availability 9, read as ReadOnly"),
            (255, Some("x"), "undefined availability 255, read as ReadOnly; x"),
        ];
        for (raw, reason, expected) in cases {
            let expected = RepoStatus {
                availability: RepoAvailability::ReadOnly,
                set_at,
                limited_availability_reason: Some(expected.to_string()),
            };
            let info = plain_repo()
                .with_raw_header_for_tests(vec![], stored(raw, set_at, reason))?;
            let info = RepoInfo::from_buffer(info.bytes().to_vec())?;
            assert_eq!(info.status()?, expected);
            assert_eq!(info.raw_status()?.availability.0, raw);
        }
        Ok(())
    }

    #[test]
    fn writer_feature_change_persists_offline_as_read_only()
    -> Result<(), Box<dyn std::error::Error>> {
        let v = SpecVersionBin::current();
        let set_at = at(5_000_000);
        let offline = plain_repo()
            .with_raw_header_for_tests(vec![], stored(2, set_at, Some("down")))?;
        let mapped = offline.status()?;
        assert_eq!(mapped.availability, RepoAvailability::ReadOnly);

        let t1 = at(Utc::now().timestamp_micros() + 1_000_000);
        let added = offline.with_writer_features(
            v,
            &[WriterFeature::FilesystemLayoutV1],
            &[],
            "b-add",
            t1,
            100,
        )?;
        let added = RepoInfo::from_buffer(added.bytes().to_vec())?;
        let raw = added.raw_status()?;
        assert_eq!(raw.availability, generated::RepoAvailability::ReadOnly);
        assert_eq!(
            raw.limited_availability_reason.as_deref(),
            Some("availability Offline (2) is reserved, read as ReadOnly; down")
        );
        assert_eq!(raw.set_at, set_at);
        assert_eq!(added.status()?, mapped);
        assert_eq!(status_entries(&added)?[0], added.raw_status()?);
        added.check_writable_shape()?;

        let removed = added.with_writer_features(
            v,
            &[],
            &[WriterFeature::FilesystemLayoutV1],
            "b-remove",
            t1 + chrono::Duration::seconds(1),
            100,
        )?;
        let raw = removed.raw_status()?;
        assert_eq!(raw.availability, generated::RepoAvailability::ReadOnly);
        assert_eq!(removed.status()?, mapped);
        Ok(())
    }

    #[test]
    fn repo_info_spec_version_is_2_or_3() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(plain_repo().spec_version()?, SpecVersionBin::current());
        let v1 = RepoInfo::initial(
            SpecVersionBin::V1,
            a_snapshot_info("1"),
            100,
            None::<&()>,
            None,
            &[],
        );
        let v1 = RepoInfo::from_buffer(v1.bytes().to_vec())?;
        assert!(matches!(
            v1.spec_version(),
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::InvalidRepoInfoSpecVersion { found: 1 },
                ..
            })
        ));
        let v3 = RepoInfo::initial(
            SpecVersionBin::V3,
            a_snapshot_info("1"),
            100,
            None::<&()>,
            None,
            &[],
        );
        let v3 = RepoInfo::from_buffer(v3.bytes().to_vec())?;
        assert_eq!(v3.spec_version()?, SpecVersionBin::V3);
        Ok(())
    }

    type CraftedUpdates = for<'b> fn(
        &mut flatbuffers::FlatBufferBuilder<'b>,
    ) -> Vec<WIPOffset<generated::Update<'b>>>;

    /// A repo info whose ops log is built by `updates`, unverified.
    fn crafted(updates: CraftedUpdates) -> IcechunkResult<RepoInfo> {
        RepoInfo::from_parts(
            SpecVersionBin::current(),
            [],
            [("main", 0)],
            [],
            [a_snapshot_info("1")],
            &Default::default(),
            |builder| {
                let updates = updates(builder);
                Ok((builder.create_vector(&updates), None))
            },
            None,
            None::<std::iter::Empty<u16>>,
            None::<std::iter::Empty<u16>>,
            &RepoHeader::new(&[], &read_only("r")),
        )
    }

    fn update<'b>(
        builder: &mut flatbuffers::FlatBufferBuilder<'b>,
        update_type_type: generated::UpdateType,
        update_type: WIPOffset<UnionWIPOffset>,
        backup_path: Option<&str>,
    ) -> WIPOffset<generated::Update<'b>> {
        let backup_path = backup_path.map(|p| builder.create_string(p));
        generated::Update::create(
            builder,
            &generated::UpdateArgs {
                update_type_type,
                update_type: Some(update_type),
                updated_at: 1_000_000,
                backup_path,
            },
        )
    }

    fn gc_ran(
        builder: &mut flatbuffers::FlatBufferBuilder<'_>,
    ) -> WIPOffset<UnionWIPOffset> {
        generated::GCRanUpdate::create(builder, &generated::GCRanUpdateArgs {})
            .as_union_value()
    }

    #[test]
    fn crafted_ops_log_entries_are_errors_not_panics()
    -> Result<(), Box<dyn std::error::Error>> {
        // a union tag without its table fails verification
        let tag_without_table = crafted(|b| {
            // the generated builder refuses to omit a required field
            let start = b.start_table();
            b.push_slot(
                generated::Update::VT_UPDATE_TYPE_TYPE,
                generated::UpdateType::TagCreatedUpdate,
                generated::UpdateType::NONE,
            );
            b.push_slot(generated::Update::VT_UPDATED_AT, 1_000_000u64, 0);
            vec![WIPOffset::new(b.end_table(start).value())]
        })?;
        assert!(RepoInfo::from_buffer(tag_without_table.bytes().to_vec()).is_err());

        let status_without_status = crafted(|b| {
            let up = generated::RepoStatusChangedUpdate::create(
                b,
                &generated::RepoStatusChangedUpdateArgs { status: None },
            )
            .as_union_value();
            vec![update(b, generated::UpdateType::RepoStatusChangedUpdate, up, None)]
        })?;
        let unknown_tag = crafted(|b| {
            let up = gc_ran(b);
            vec![update(b, generated::UpdateType(200), up, None)]
        })?;
        for info in [status_without_status, unknown_tag] {
            let info = RepoInfo::from_buffer(info.bytes().to_vec())?;
            assert!(info.latest_updates()?.try_collect::<_, Vec<_>, _>().is_err());
        }
        Ok(())
    }

    #[test]
    fn malformed_ops_log_is_an_error_when_changing()
    -> Result<(), Box<dyn std::error::Error>> {
        let v = SpecVersionBin::current();
        let empty = crafted(|_| vec![])?;
        let newest_with_backup = crafted(|b| {
            let up = gc_ran(b);
            vec![update(b, generated::UpdateType::GCRanUpdate, up, Some("bk"))]
        })?;
        for info in [empty, newest_with_backup] {
            let info = RepoInfo::from_buffer(info.bytes().to_vec())?;
            let id = info.resolve_branch("main")?;
            assert!(matches!(
                info.add_branch(v, "dev", &id, "bk2", 100),
                Err(IcechunkFormatError {
                    kind: IcechunkFormatErrorKind::MalformedRepoInfo(_),
                    ..
                })
            ));
        }
        let empty = RepoInfo::from_buffer(crafted(|_| vec![])?.bytes().to_vec())?;
        assert!(matches!(
            empty.set_status(v, &read_only("r2"), None),
            Err(IcechunkFormatError {
                kind: IcechunkFormatErrorKind::MalformedRepoInfo(_),
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn deepest_path_of_a_large_ops_log_verifies() -> Result<(), Box<dyn std::error::Error>>
    {
        let v = SpecVersionBin::current();
        let mut repo = RepoInfo::initial(
            v,
            a_snapshot_info("1"),
            1000,
            None::<&()>,
            Some(at(1_000_000)),
            &[WriterFeature::FilesystemLayoutV1],
        );
        for i in 0..999 {
            repo = repo.set_status(
                v,
                &RepoStatus {
                    availability: RepoAvailability::ReadOnly,
                    set_at: at(2_000_000 + i),
                    limited_availability_reason: Some(format!("reason {i}")),
                },
                Some((&format!("b{i}"), 1000)),
            )?;
        }
        let repo = RepoInfo::from_buffer(repo.bytes().to_vec())?;
        let entries = status_entries(&repo)?;
        assert_eq!(repo.latest_updates()?.count(), 1000);
        assert_eq!(entries.len(), 999);
        assert!(entries.iter().all(|s| s.limited_availability_reason.is_some()));

        // Repo → Update → RepoStatusChangedUpdate → status
        let depth = |max_depth| {
            let opts = VerifierOptions { max_depth, ..ROOT_OPTIONS };
            flatbuffers::root_with_opts::<generated::Repo<'_>>(&opts, repo.bytes())
                .is_ok()
        };
        assert!(depth(4));
        assert!(!depth(3));
        Ok(())
    }

    fn snapshot_ref<'b>(
        builder: &mut flatbuffers::FlatBufferBuilder<'b>,
        name: &str,
        snapshot_index: u32,
    ) -> WIPOffset<generated::Ref<'b>> {
        let name = builder.create_string(name);
        generated::Ref::create(
            builder,
            &generated::RefArgs { name: Some(name), snapshot_index },
        )
    }

    /// A verified repo info whose snapshots (sorted ids, returned) have the
    /// given parent offsets, with `main` and tag `t` at the given indexes.
    fn crafted_snapshots(
        parent_offsets: &[i32],
        main: u32,
        tag: u32,
    ) -> Result<(RepoInfo, Vec<SnapshotId>), Box<dyn std::error::Error>> {
        let merge_offsets = vec![-1; parent_offsets.len()];
        crafted_snapshots_with_merges(parent_offsets, &merge_offsets, main, tag)
    }

    /// Like `crafted_snapshots`, with the given merge source offsets.
    fn crafted_snapshots_with_merges(
        parent_offsets: &[i32],
        merge_source_offsets: &[i32],
        main: u32,
        tag: u32,
    ) -> Result<(RepoInfo, Vec<SnapshotId>), Box<dyn std::error::Error>> {
        let mut ids: Vec<_> =
            parent_offsets.iter().map(|_| SnapshotId::random()).collect();
        ids.sort_by_key(|id| id.0);
        let mut b = flatbuffers::FlatBufferBuilder::new();
        let snapshots: Vec<_> = ids
            .iter()
            .zip(parent_offsets.iter().zip(merge_source_offsets))
            .map(|(id, (parent_offset, merge_source_offset))| {
                let oid = generated::ObjectId12::new(&id.0);
                let message = b.create_string("m");
                generated::SnapshotInfo::create(
                    &mut b,
                    &generated::SnapshotInfoArgs {
                        id: Some(&oid),
                        parent_offset: *parent_offset,
                        flushed_at: 1_000_000,
                        message: Some(message),
                        metadata: None,
                        pruned_ancestor_tx_logs: None,
                        merge_source_offset: *merge_source_offset,
                    },
                )
            })
            .collect();
        let snapshots = b.create_vector(&snapshots);
        let branches = [snapshot_ref(&mut b, "main", main)];
        let branches = b.create_vector(&branches);
        let tags = [snapshot_ref(&mut b, "t", tag)];
        let tags = b.create_vector(&tags);
        let deleted_tags = b.create_vector::<flatbuffers::ForwardsUOffset<&str>>(&[]);
        let status = StoredRepoStatus::new(&read_only("r")).to_fb(&mut b);
        let up = generated::RepoInitializedUpdate::create(
            &mut b,
            &generated::RepoInitializedUpdateArgs {},
        )
        .as_union_value();
        let updates =
            [update(&mut b, generated::UpdateType::RepoInitializedUpdate, up, None)];
        let latest_updates = b.create_vector(&updates);
        let repo = generated::Repo::create(
            &mut b,
            &generated::RepoArgs {
                spec_version: SpecVersionBin::V2 as u8,
                tags: Some(tags),
                branches: Some(branches),
                deleted_tags: Some(deleted_tags),
                snapshots: Some(snapshots),
                status: Some(status),
                latest_updates: Some(latest_updates),
                ..Default::default()
            },
        );
        b.finish(repo, Some("Ichk"));
        Ok((RepoInfo::from_buffer(b.finished_data().to_vec())?, ids))
    }

    #[test]
    fn out_of_range_snapshot_indexes_are_errors_not_panics()
    -> Result<(), Box<dyn std::error::Error>> {
        let parse_error = |offsets: &[i32], main, tag| {
            crafted_snapshots(offsets, main, tag)
                .err()
                .and_then(|e| e.downcast::<IcechunkFormatError>().ok())
                .map(|e| e.kind)
        };

        // parsing rejects branch and tag indexes past the end
        for (main, tag) in [(1, 0), (0, 3)] {
            let err = parse_error(&[-1], main, tag);
            assert!(
                matches!(
                    err,
                    Some(IcechunkFormatErrorKind::InvalidFlatBuffer(
                        flatbuffers::InvalidFlatbuffer::RangeOutOfBounds { .. }
                    ))
                ),
                "{main} {tag}: {err:?}"
            );
        }

        // parsing rejects parent offsets past the end, or negative other than -1
        for offsets in [&[1], &[5], &[-2], &[i32::MIN]] {
            let err = parse_error(offsets, 0, 0);
            assert!(
                matches!(err, Some(IcechunkFormatErrorKind::MalformedRepoInfo(_))),
                "{offsets:?}: {err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn snapshot_parent_cycles_are_errors_not_hangs()
    -> Result<(), Box<dyn std::error::Error>> {
        // a self-parent, a two-cycle, and a two-cycle beside a root
        for (offsets, in_cycle) in
            [(vec![0], vec![0]), (vec![1, 0], vec![0, 1]), (vec![-1, 2, 1], vec![1, 2])]
        {
            let (info, ids) = crafted_snapshots(&offsets, 0, 0)?;
            for ix in in_cycle {
                assert!(is_malformed(
                    &info.ancestry(&ids[ix])?.try_collect::<_, Vec<_>, _>()
                ));
                info.find_snapshot(&ids[ix])?;
            }
        }
        let (info, ids) = crafted_snapshots(&[-1, 2, 1], 0, 0)?;
        assert_eq!(info.ancestry(&ids[0])?.try_collect::<_, Vec<_>, _>()?.len(), 1);
        Ok(())
    }

    fn with_config(config: Option<&serde_json::Value>) -> RepoInfo {
        RepoInfo::initial(
            SpecVersionBin::current(),
            a_snapshot_info("initial"),
            100,
            config,
            None,
            &[],
        )
    }

    #[test]
    fn num_updates_per_repo_info_file_reads_the_configured_value()
    -> Result<(), Box<dyn std::error::Error>> {
        for n in [0, 7, 1_000, u16::MAX] {
            let info = with_config(Some(&serde_json::json!({
                "inline_chunk_threshold_bytes": 12,
                "num_updates_per_repo_info_file": n,
            })));
            assert_eq!(info.num_updates_per_repo_info_file()?, Some(n));
        }
        Ok(())
    }

    #[test]
    fn num_updates_per_repo_info_file_is_none_when_unset()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(with_config(None).num_updates_per_repo_info_file()?, None);
        let empty = serde_json::json!({});
        assert_eq!(with_config(Some(&empty)).num_updates_per_repo_info_file()?, None);
        let other_keys = serde_json::json!({"inline_chunk_threshold_bytes": 12});
        assert_eq!(
            with_config(Some(&other_keys)).num_updates_per_repo_info_file()?,
            None
        );
        // how serde writes an unset `Option` field
        let null = serde_json::json!({"num_updates_per_repo_info_file": null});
        assert_eq!(with_config(Some(&null)).num_updates_per_repo_info_file()?, None);
        Ok(())
    }

    #[test]
    fn num_updates_per_repo_info_file_ignores_keys_it_does_not_read()
    -> Result<(), Box<dyn std::error::Error>> {
        // values no `RepositoryConfig` decodes, next to the one key we read
        let config = serde_json::json!({
            "caching": "not a caching config",
            "compression": [1, 2, 3],
            "a_key_from_the_future": {"nested": true},
            "num_updates_per_repo_info_file": 5,
        });
        assert_eq!(with_config(Some(&config)).num_updates_per_repo_info_file()?, Some(5));
        Ok(())
    }

    #[test]
    fn num_updates_per_repo_info_file_it_cannot_decode_reads_as_unset() {
        for value in [
            serde_json::json!("1000"),
            serde_json::json!(-1),
            serde_json::json!(65_536),
            serde_json::json!(1.5),
            serde_json::json!(true),
            serde_json::json!([1]),
            serde_json::json!({"n": 1}),
        ] {
            let config = serde_json::json!({ "num_updates_per_repo_info_file": value });
            let res = with_config(Some(&config)).num_updates_per_repo_info_file();
            assert!(matches!(res, Ok(None)), "{value}: {res:?}");
        }
    }

    #[test]
    fn a_configuration_that_is_not_a_map_reads_as_unset() {
        let res = with_config(Some(&serde_json::json!([1, 2])))
            .num_updates_per_repo_info_file();
        assert!(matches!(res, Ok(None)), "{res:?}");
    }
}
