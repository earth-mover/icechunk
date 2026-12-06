//! Edits of the repo info.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};

use super::{RepoInfoV3, snapshots::SnapshotTable};
use crate::{
    RepositoryConfig,
    asset_manager::{AssetManager, Modification},
    config::UndecodableConfig,
    feature_flags::{
        CREATE_BRANCH_FLAG, CREATE_TAG_FLAG, CommitFlag, DELETE_BRANCH_FLAG,
        DELETE_TAG_FLAG, RESET_BRANCH_FLAG, UPDATE_CONFIG_FLAG,
        UPDATE_REPOSITORY_METADATA_FLAG, raise_if_commit_flags_disabled,
        raise_if_feature_flag_disabled,
    },
    format::{
        IcechunkFormatErrorKind, SnapshotId,
        repo_info::{RepoAvailability, RepoHeader, RepoStatus, UpdateType},
        snapshot::SnapshotProperties,
        timestamp_after,
        v3::repo_info::{Op, RepoInfoData, SnapshotEntry},
        writer_features::WriterFeature,
    },
    ic3::{
        invalid,
        snapshot::{SnapshotV3, TreeSel},
    },
    refs::{Ref, RefErrorKind},
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    session::CommitMethod,
};

#[derive(Debug, Clone)]
pub(crate) enum RepoEdit {
    SetConfig {
        config: Box<RepositoryConfig>,
        undecodable: UndecodableConfig,
    },
    /// `merge`: add to the stored metadata instead of replacing it.
    SetMetadata {
        metadata: SnapshotProperties,
        merge: bool,
    },
    SetStatus(RepoStatus),
    SetFeatureFlag {
        id: u16,
        value: Option<bool>,
    },
    CreateBranch {
        name: String,
        snapshot: SnapshotId,
    },
    ResetBranch {
        name: String,
        to: SnapshotId,
        from: Option<SnapshotId>,
    },
    DeleteBranch {
        name: String,
    },
    CreateTag {
        name: String,
        snapshot: SnapshotId,
    },
    DeleteTag {
        name: String,
    },
    AddSnapshot(NewSnapshot),
}

#[derive(Debug, Clone)]
pub(crate) struct NewSnapshot {
    pub(crate) id: SnapshotId,
    pub(crate) flushed_at: DateTime<Utc>,
    pub(crate) generation: u64,
    pub(crate) message: String,
    pub(crate) metadata: SnapshotProperties,
    pub(crate) merge_source: Option<SnapshotId>,
    pub(crate) target: SnapshotTarget,
    pub(crate) required_flags: Vec<CommitFlag>,
}

impl NewSnapshot {
    pub(crate) fn new(
        snapshot: &SnapshotV3,
        merge_source: Option<SnapshotId>,
        target: SnapshotTarget,
        required_flags: &[CommitFlag],
    ) -> Self {
        NewSnapshot {
            id: snapshot.id().clone(),
            flushed_at: snapshot.data.flushed_at,
            generation: snapshot.data.generation,
            message: snapshot.data.message.clone(),
            metadata: snapshot.metadata().clone(),
            merge_source,
            target,
            required_flags: required_flags.to_vec(),
        }
    }

    fn entry(
        &self,
        parent: SnapshotId,
        merge_source: Option<SnapshotId>,
    ) -> SnapshotEntry {
        SnapshotEntry {
            parent_id: Some(parent),
            merge_source,
            flushed_at: self.flushed_at,
            generation: self.generation,
            message: self.message.clone(),
            metadata: self.metadata.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum SnapshotTarget {
    /// A commit, merge or amend on a branch whose tip must be `expected_tip`.
    Branch {
        name: String,
        expected_tip: SnapshotId,
        method: CommitMethod,
        merge_source_branch: Option<String>,
    },
    /// A snapshot no branch follows, with its parent.
    Detached { parent: SnapshotId },
}

impl RepoEdit {
    pub(crate) fn modification(&self) -> Modification {
        match self {
            RepoEdit::SetStatus(_) => Modification::StatusOnly,
            _ => Modification::Any,
        }
    }
}

fn format_error(kind: IcechunkFormatErrorKind) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::FormatError(kind))
}

fn ref_not_found(name: &str) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(
        name.to_string(),
    )))
}

fn flag(info: &RepoInfoData, id: u16, description: &str) -> RepositoryResult<()> {
    raise_if_feature_flag_disabled(info, id, description).inject()
}

/// The first repo info: `main` on `snapshot`, its entry, the op `RepoInitializedUpdate`
/// at `version`, status online, empty trees. Writer features are stored as
/// `RepoInfo::initial` stores them.
pub(crate) fn initial(
    snapshot: &SnapshotV3,
    config: Option<Vec<u8>>,
    writer_features: &[WriterFeature],
    now: DateTime<Utc>,
    version: u64,
) -> RepositoryResult<RepoInfoData> {
    let header = RepoHeader::new(
        writer_features,
        &RepoStatus {
            availability: RepoAvailability::Online,
            set_at: now,
            limited_availability_reason: None,
        },
    );
    let entry = SnapshotEntry {
        parent_id: None,
        merge_source: None,
        flushed_at: snapshot.data.flushed_at,
        generation: snapshot.data.generation,
        message: snapshot.data.message.clone(),
        metadata: snapshot.metadata().clone(),
    };
    let op = Op { updated_at: now, update_type: UpdateType::RepoInitializedUpdate };
    Ok(RepoInfoData {
        nonce: [0; 12],
        status: header.status().clone(),
        writer_features: header.writer_features().to_vec(),
        config,
        metadata: SnapshotProperties::new(),
        enabled_feature_flags: Vec::new(),
        disabled_feature_flags: Vec::new(),
        branches: [(Ref::DEFAULT_BRANCH.to_string(), snapshot.id().clone())].into(),
        tags: Default::default(),
        deleted_tags: Default::default(),
        snapshots: [(snapshot.id().clone(), entry)].into(),
        snapshot_tree: TreeSel::CatalogSnapshots.empty_root(),
        ops: [(version, op)].into(),
        ops_tree: TreeSel::CatalogOps.empty_root(),
    })
}

/// `base` with `edit` applied and its op added at `base.n + 1`, at `now` or, if
/// `now` is not after the newest op, one microsecond after it. The trees are untouched.
pub(crate) async fn apply(
    am: &Arc<AssetManager>,
    base: &RepoInfoV3,
    edit: &RepoEdit,
    now: DateTime<Utc>,
) -> RepositoryResult<RepoInfoData> {
    let mut next = base.data.clone();
    let update_type = change(am, &base.data, &mut next, edit).await?;
    // the ops are strictly ordered by time
    let now = base
        .data
        .newest_op()
        .map_or(now, |(_, newest)| timestamp_after(now, newest.updated_at));
    let version = base
        .n
        .checked_add(1)
        .ok_or_else(|| invalid("repo info version numbers are exhausted"))?;
    next.ops.insert(version, Op { updated_at: now, update_type });
    Ok(next)
}

/// Checks `edit` against `base` and applies it to `next`, a copy of `base`.
async fn change(
    am: &Arc<AssetManager>,
    base: &RepoInfoData,
    next: &mut RepoInfoData,
    edit: &RepoEdit,
) -> RepositoryResult<UpdateType> {
    let mut table = SnapshotTable::new(Arc::clone(am), base);
    match edit {
        RepoEdit::SetConfig { config, undecodable } => {
            flag(base, UPDATE_CONFIG_FLAG, "config update")?;
            let stored =
                config.to_stored(undecodable, base.config.as_deref()).inject()?;
            let bytes = flexbuffers::to_vec(&stored)
                .map_err(Box::new)
                .capture::<IcechunkFormatErrorKind>()
                .inject()?;
            next.config = Some(bytes);
            Ok(UpdateType::ConfigChangedUpdate)
        }
        RepoEdit::SetMetadata { metadata, merge } => {
            flag(base, UPDATE_REPOSITORY_METADATA_FLAG, "repository metadata update")?;
            if *merge {
                next.metadata.extend(metadata.clone());
            } else {
                next.metadata = metadata.clone();
            }
            Ok(UpdateType::MetadataChangedUpdate)
        }
        RepoEdit::SetStatus(status) => {
            next.set_status(status);
            Ok(UpdateType::RepoStatusChangedUpdate { status: next.status.clone() })
        }
        RepoEdit::SetFeatureFlag { id, value } => {
            next.set_feature_flag(*id, *value);
            Ok(UpdateType::FeatureFlagChanged { id: *id, new_value: *value })
        }
        RepoEdit::CreateBranch { name, snapshot } => {
            flag(base, CREATE_BRANCH_FLAG, "branch creation")?;
            table.expect(snapshot).await?;
            if let Some(existing) = base.branches.get(name) {
                return Err(format_error(IcechunkFormatErrorKind::BranchAlreadyExists {
                    branch: name.clone(),
                    snapshot_id: existing.clone(),
                }));
            }
            next.branches.insert(name.clone(), snapshot.clone());
            Ok(UpdateType::BranchCreatedUpdate { name: name.clone() })
        }
        RepoEdit::ResetBranch { name, to, from } => {
            flag(base, RESET_BRANCH_FLAG, "branch reset")?;
            if let Some(from) = from {
                let tip = base.resolve_branch(name).inject()?;
                if tip != *from {
                    return Err(RepositoryError::capture(
                        RepositoryErrorKind::Conflict {
                            expected_parent: Some(from.clone()),
                            actual_parent: Some(tip),
                        },
                    ));
                }
            }
            let previous = base.branches.get(name).ok_or_else(|| ref_not_found(name))?;
            table.expect(to).await?;
            next.branches.insert(name.clone(), to.clone());
            Ok(UpdateType::BranchResetUpdate {
                name: name.clone(),
                previous_snap_id: previous.clone(),
            })
        }
        RepoEdit::DeleteBranch { name } => {
            flag(base, DELETE_BRANCH_FLAG, "branch delete")?;
            let previous =
                next.branches.remove(name).ok_or_else(|| ref_not_found(name))?;
            Ok(UpdateType::BranchDeletedUpdate {
                name: name.clone(),
                previous_snap_id: previous,
            })
        }
        RepoEdit::CreateTag { name, snapshot } => {
            flag(base, CREATE_TAG_FLAG, "tag creation")?;
            table.expect(snapshot).await?;
            if base.tags.contains_key(name) {
                return Err(RepositoryError::capture(RepositoryErrorKind::Ref(
                    RefErrorKind::TagAlreadyExists(name.clone()),
                )));
            }
            if base.deleted_tags.contains(name) {
                return Err(format_error(
                    IcechunkFormatErrorKind::TagPreviouslyDeleted { tag: name.clone() },
                ));
            }
            next.tags.insert(name.clone(), snapshot.clone());
            Ok(UpdateType::TagCreatedUpdate { name: name.clone() })
        }
        RepoEdit::DeleteTag { name } => {
            flag(base, DELETE_TAG_FLAG, "tag delete")?;
            let previous = next.tags.remove(name).ok_or_else(|| ref_not_found(name))?;
            next.deleted_tags.insert(name.clone());
            Ok(UpdateType::TagDeletedUpdate {
                name: name.clone(),
                previous_snap_id: previous,
            })
        }
        RepoEdit::AddSnapshot(snap) => match &snap.target {
            SnapshotTarget::Branch {
                name,
                expected_tip,
                method,
                merge_source_branch,
            } => {
                let target = BranchTarget {
                    branch: name,
                    expected_tip,
                    method: *method,
                    merge_source_branch: merge_source_branch.as_deref(),
                };
                add_on_branch(&mut table, base, next, snap, target).await
            }
            SnapshotTarget::Detached { parent } => {
                raise_if_commit_flags_disabled(base, "flush", &snap.required_flags)
                    .inject()?;
                let parent_entry = table.expect(parent).await?;
                check_generation(snap, &[parent_entry.generation])?;
                check_new_id(base, &snap.id)?;
                next.snapshots.insert(
                    snap.id.clone(),
                    snap.entry(parent.clone(), snap.merge_source.clone()),
                );
                Ok(UpdateType::NewDetachedSnapshotUpdate { new_snap_id: snap.id.clone() })
            }
        },
    }
}

/// The generation of `snap` must be above each of `others`.
fn check_generation(snap: &NewSnapshot, others: &[u64]) -> RepositoryResult<()> {
    match others.iter().max() {
        Some(max) if snap.generation <= *max => Err(invalid(format!(
            "snapshot {} of generation {} is not above generation {max}",
            snap.id, snap.generation
        ))),
        _ => Ok(()),
    }
}

/// Snapshot objects are created create-only, so the tree isn't searched: an id names
/// one snapshot.
fn check_new_id(base: &RepoInfoData, id: &SnapshotId) -> RepositoryResult<()> {
    if base.snapshots.contains_key(id) {
        return Err(format_error(IcechunkFormatErrorKind::DuplicateSnapshotId {
            snapshot_id: id.clone(),
        }));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
struct BranchTarget<'a> {
    branch: &'a str,
    expected_tip: &'a SnapshotId,
    method: CommitMethod,
    merge_source_branch: Option<&'a str>,
}

/// As `do_commit_v2`.
async fn add_on_branch(
    table: &mut SnapshotTable<'_>,
    base: &RepoInfoData,
    next: &mut RepoInfoData,
    snap: &NewSnapshot,
    target: BranchTarget<'_>,
) -> RepositoryResult<UpdateType> {
    let BranchTarget { branch, expected_tip, method, merge_source_branch } = target;
    raise_if_commit_flags_disabled(base, "commit", &snap.required_flags).inject()?;
    let tip = base.resolve_branch(branch).inject()?;
    if tip != *expected_tip {
        return Err(RepositoryError::capture(RepositoryErrorKind::Conflict {
            expected_parent: Some(expected_tip.clone()),
            actual_parent: Some(tip),
        }));
    }
    if let (Some(source_branch), Some(expected)) =
        (merge_source_branch, &snap.merge_source)
    {
        let actual = base.resolve_branch(source_branch).inject()?;
        if actual != *expected {
            return Err(RepositoryError::capture(
                RepositoryErrorKind::MergeSourceMoved {
                    branch: source_branch.to_string(),
                    expected: expected.clone(),
                    actual,
                },
            ));
        }
    }
    let tip_entry = table.expect(expected_tip).await?;
    let parent = match method {
        CommitMethod::NewCommit => expected_tip.clone(),
        CommitMethod::Amend => tip_entry.parent_id.clone().ok_or_else(|| {
            RepositoryError::capture(RepositoryErrorKind::NoAmendForInitialCommit)
        })?,
    };
    let merge_source = match method {
        CommitMethod::NewCommit => snap.merge_source.clone(),
        CommitMethod::Amend => {
            snap.merge_source.clone().or_else(|| tip_entry.merge_source.clone())
        }
    };
    let source_generation = match &snap.merge_source {
        Some(source) => Some(table.expect(source).await?.generation),
        None => None,
    };
    let generations: Vec<u64> =
        [Some(tip_entry.generation), source_generation].into_iter().flatten().collect();
    check_generation(snap, &generations)?;
    check_new_id(base, &snap.id)?;
    next.snapshots.insert(snap.id.clone(), snap.entry(parent, merge_source));
    next.branches.insert(branch.to_string(), snap.id.clone());
    let branch = branch.to_string();
    let new_snap_id = snap.id.clone();
    Ok(match (method, &snap.merge_source) {
        (CommitMethod::NewCommit, None) => {
            UpdateType::NewCommitUpdate { branch, new_snap_id }
        }
        (CommitMethod::NewCommit, Some(source)) => UpdateType::BranchMergedUpdate {
            branch,
            new_snap_id,
            source_snap_id: source.clone(),
        },
        (CommitMethod::Amend, _) => UpdateType::CommitAmendedUpdate {
            branch,
            previous_snap_id: expected_tip.clone(),
            new_snap_id,
        },
    })
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use chrono::SubsecRound as _;
    use icechunk_macros::tokio_test;
    use serde_json::json;

    use super::*;
    use crate::{
        asset_manager::catalog_tests::{
            Repo, TestResult, child, commit, detached, on_branch, repo, snapshot,
        },
        config::Ic3Config,
        feature_flags::{COMMIT_FLAG, MOVE_NODE_FLAG},
        format::{repo_info::RepoState as _, v3::ids::new_snapshot_id},
        ic3::{catalog::store::version_number, snapshot::TreeSel},
    };

    /// `edit` as the next change: one version up and exactly one new op, which is
    /// returned.
    async fn changed(
        repo: &Repo,
        edit: RepoEdit,
    ) -> Result<(Arc<RepoInfoV3>, UpdateType), Box<dyn Error>> {
        let before = repo.latest();
        let after = repo.change(edit).await?;
        assert_eq!(after.n, before.n + 1);
        let mut ops = after.data.ops.clone();
        let op = ops.remove(&after.n).ok_or("no op at the new version")?;
        assert_eq!(ops, before.data.ops);
        Ok((after, op.update_type))
    }

    async fn fails(repo: &Repo, edit: RepoEdit) -> RepositoryErrorKind {
        let before = repo.latest();
        let err = repo.change(edit).await.expect_err("the edit fails");
        assert_eq!(repo.latest().n, before.n);
        err.kind
    }

    fn status(availability: RepoAvailability) -> RepoStatus {
        RepoStatus {
            availability,
            set_at: Utc::now(),
            limited_availability_reason: Some("maintenance".to_string()),
        }
    }

    fn props(items: &[(&str, serde_json::Value)]) -> SnapshotProperties {
        items.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()
    }

    fn create_branch(name: &str, snapshot: &SnapshotId) -> RepoEdit {
        RepoEdit::CreateBranch { name: name.to_string(), snapshot: snapshot.clone() }
    }

    fn create_tag(name: &str, snapshot: &SnapshotId) -> RepoEdit {
        RepoEdit::CreateTag { name: name.to_string(), snapshot: snapshot.clone() }
    }

    fn reset(name: &str, to: &SnapshotId, from: Option<&SnapshotId>) -> RepoEdit {
        RepoEdit::ResetBranch {
            name: name.to_string(),
            to: to.clone(),
            from: from.cloned(),
        }
    }

    fn is_format(
        kind: &RepositoryErrorKind,
        f: impl Fn(&IcechunkFormatErrorKind) -> bool,
    ) -> bool {
        matches!(kind, RepositoryErrorKind::FormatError(k) if f(k))
    }

    fn is_not_found(kind: &RepositoryErrorKind) -> bool {
        is_format(kind, |k| {
            matches!(k, IcechunkFormatErrorKind::SnapshotIdNotFound { .. })
        })
    }

    fn is_invalid(kind: &RepositoryErrorKind) -> bool {
        is_format(kind, |k| {
            matches!(
                k,
                IcechunkFormatErrorKind::V3(crate::format::v3::V3Error::Invalid(_))
            )
        })
    }

    fn is_ref_not_found(kind: &RepositoryErrorKind, name: &str) -> bool {
        matches!(kind, RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(n)) if n == name)
    }

    #[tokio_test]
    async fn the_first_repo_info() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let n = version_number(&repo.created).ok_or("no version number")?;
        let info = repo.rival().fetch_repo_info_v3().await?;
        let first = repo.first.id();
        assert_eq!(info.n, n);
        assert_eq!(info.data.branches, [("main".to_string(), first.clone())].into());
        assert!(info.data.tags.is_empty() && info.data.deleted_tags.is_empty());
        let entries: Vec<_> = info.data.snapshots.iter().collect();
        assert_eq!(
            entries,
            [(
                first,
                &SnapshotEntry {
                    parent_id: None,
                    merge_source: None,
                    flushed_at: repo.first.data.flushed_at,
                    generation: 0,
                    message: repo.first.data.message.clone(),
                    metadata: SnapshotProperties::new(),
                }
            )]
        );
        let ops: Vec<_> =
            info.data.ops.iter().map(|(v, op)| (*v, &op.update_type)).collect();
        assert_eq!(ops, [(n, &UpdateType::RepoInitializedUpdate)]);
        assert_eq!(info.data.snapshot_tree, TreeSel::CatalogSnapshots.empty_root());
        assert_eq!(info.data.ops_tree, TreeSel::CatalogOps.empty_root());
        assert_eq!(info.data.status()?.availability, RepoAvailability::Online);
        assert!(info.data.writer_features.is_empty());
        assert_eq!(info.data.config, None);
        Ok(())
    }

    #[tokio_test]
    async fn every_edit_changes_its_part_and_adds_one_op() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let am = &repo.am;
        let first = repo.first.id().clone();

        let config = RepositoryConfig {
            inline_chunk_threshold_bytes: Some(17),
            ..RepositoryConfig::default()
        };
        let edit = RepoEdit::SetConfig {
            config: Box::new(config),
            undecodable: UndecodableConfig::default(),
        };
        let (info, op) = changed(&repo, edit).await?;
        assert_eq!(op, UpdateType::ConfigChangedUpdate);
        let stored = info.data.config.as_deref().ok_or("no config")?;
        assert_eq!(
            RepositoryConfig::from_stored(stored).0.inline_chunk_threshold_bytes,
            Some(17)
        );

        let edit =
            RepoEdit::SetMetadata { metadata: props(&[("a", json!(1))]), merge: false };
        let (info, op) = changed(&repo, edit).await?;
        assert_eq!(op, UpdateType::MetadataChangedUpdate);
        assert_eq!(info.data.metadata, props(&[("a", json!(1))]));
        let edit =
            RepoEdit::SetMetadata { metadata: props(&[("b", json!(2))]), merge: true };
        let (info, _) = changed(&repo, edit).await?;
        assert_eq!(info.data.metadata, props(&[("a", json!(1)), ("b", json!(2))]));
        let edit =
            RepoEdit::SetMetadata { metadata: props(&[("c", json!(3))]), merge: false };
        let (info, _) = changed(&repo, edit).await?;
        assert_eq!(info.data.metadata, props(&[("c", json!(3))]));

        let edit = RepoEdit::SetFeatureFlag { id: MOVE_NODE_FLAG, value: Some(false) };
        let (info, op) = changed(&repo, edit).await?;
        assert_eq!(
            op,
            UpdateType::FeatureFlagChanged { id: MOVE_NODE_FLAG, new_value: Some(false) }
        );
        assert_eq!(info.data.disabled_feature_flags, [MOVE_NODE_FLAG]);

        let (info, op) = changed(&repo, create_branch("dev", &first)).await?;
        assert_eq!(op, UpdateType::BranchCreatedUpdate { name: "dev".to_string() });
        assert_eq!(info.data.branches["dev"], first);

        let s1 = child(am, &repo.first).await?;
        let (info, op) = changed(&repo, commit(&s1, "dev", &first)).await?;
        assert_eq!(
            op,
            UpdateType::NewCommitUpdate {
                branch: "dev".to_string(),
                new_snap_id: s1.id().clone()
            }
        );
        assert_eq!(info.data.branches["dev"], *s1.id());
        let entry = &info.data.snapshots[s1.id()];
        assert_eq!(entry.parent_id.as_ref(), Some(&first));
        assert_eq!(entry.generation, 1);
        assert_eq!(entry.message, s1.data.message);
        assert_eq!(entry.metadata, *s1.metadata());
        assert_eq!(entry.flushed_at, s1.data.flushed_at);

        let s2 = snapshot(am, Some(&first), 2, Utc::now().trunc_subsecs(6)).await?;
        let merge = on_branch(
            &s2,
            "main",
            &first,
            CommitMethod::NewCommit,
            Some((s1.id(), Some("dev"))),
        );
        let (info, op) = changed(&repo, merge).await?;
        assert_eq!(
            op,
            UpdateType::BranchMergedUpdate {
                branch: "main".to_string(),
                new_snap_id: s2.id().clone(),
                source_snap_id: s1.id().clone(),
            }
        );
        assert_eq!(info.data.branches["main"], *s2.id());
        assert_eq!(info.data.snapshots[s2.id()].merge_source.as_ref(), Some(s1.id()));

        let s3 = child(am, &s2).await?;
        let amend = on_branch(&s3, "main", s2.id(), CommitMethod::Amend, None);
        let (info, op) = changed(&repo, amend).await?;
        assert_eq!(
            op,
            UpdateType::CommitAmendedUpdate {
                branch: "main".to_string(),
                previous_snap_id: s2.id().clone(),
                new_snap_id: s3.id().clone(),
            }
        );
        assert_eq!(info.data.branches["main"], *s3.id());
        let entry = &info.data.snapshots[s3.id()];
        assert_eq!(entry.parent_id.as_ref(), Some(&first));
        assert_eq!(entry.merge_source.as_ref(), Some(s1.id()));

        let s4 = child(am, &s3).await?;
        let (info, op) = changed(&repo, detached(&s4, s3.id())).await?;
        assert_eq!(
            op,
            UpdateType::NewDetachedSnapshotUpdate { new_snap_id: s4.id().clone() }
        );
        assert_eq!(info.data.snapshots[s4.id()].parent_id.as_ref(), Some(s3.id()));
        assert_eq!(info.data.branches["main"], *s3.id());

        let (info, op) = changed(&repo, reset("dev", s4.id(), Some(s1.id()))).await?;
        assert_eq!(
            op,
            UpdateType::BranchResetUpdate {
                name: "dev".to_string(),
                previous_snap_id: s1.id().clone()
            }
        );
        assert_eq!(info.data.branches["dev"], *s4.id());

        let (info, op) = changed(&repo, create_tag("v1", s4.id())).await?;
        assert_eq!(op, UpdateType::TagCreatedUpdate { name: "v1".to_string() });
        assert_eq!(info.data.tags["v1"], *s4.id());

        let (info, op) =
            changed(&repo, RepoEdit::DeleteTag { name: "v1".to_string() }).await?;
        assert_eq!(
            op,
            UpdateType::TagDeletedUpdate {
                name: "v1".to_string(),
                previous_snap_id: s4.id().clone()
            }
        );
        assert!(info.data.tags.is_empty());
        assert_eq!(info.data.deleted_tags, ["v1".to_string()].into());

        let (info, op) =
            changed(&repo, RepoEdit::DeleteBranch { name: "dev".to_string() }).await?;
        assert_eq!(
            op,
            UpdateType::BranchDeletedUpdate {
                name: "dev".to_string(),
                previous_snap_id: s4.id().clone()
            }
        );
        assert!(!info.data.branches.contains_key("dev"));

        let (info, op) =
            changed(&repo, RepoEdit::SetStatus(status(RepoAvailability::ReadOnly)))
                .await?;
        assert_eq!(
            op,
            UpdateType::RepoStatusChangedUpdate { status: info.data.status.clone() }
        );
        let read = info.data.status()?;
        assert_eq!(read.availability, RepoAvailability::ReadOnly);
        assert_eq!(read.limited_availability_reason.as_deref(), Some("maintenance"));
        let (info, _) =
            changed(&repo, RepoEdit::SetStatus(status(RepoAvailability::Online))).await?;
        assert_eq!(info.data.status()?.availability, RepoAvailability::Online);

        let seen = repo.rival().fetch_repo_info_v3().await?;
        assert_eq!(seen, info);
        Ok(())
    }

    #[tokio_test]
    async fn edits_fail_as_the_icechunk_2_updates_do() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let am = &repo.am;
        let first = repo.first.id().clone();
        let s1 = child(am, &repo.first).await?;
        repo.change(commit(&s1, "main", &first)).await?;
        repo.change(create_branch("dev", &first)).await?;
        repo.change(create_tag("t", &first)).await?;
        repo.change(create_tag("gone", &first)).await?;
        repo.change(RepoEdit::DeleteTag { name: "gone".to_string() }).await?;
        let unknown = new_snapshot_id(Utc::now())?;

        let kind = fails(&repo, create_branch("main", &first)).await;
        assert!(
            is_format(&kind, |k| matches!(
                k,
                IcechunkFormatErrorKind::BranchAlreadyExists { branch, snapshot_id }
                    if branch == "main" && snapshot_id == s1.id()
            )),
            "{kind:?}"
        );
        assert!(is_not_found(&fails(&repo, create_branch("new", &unknown)).await));

        let kind = fails(&repo, reset("dev", s1.id(), Some(s1.id()))).await;
        assert!(
            matches!(
                &kind,
                RepositoryErrorKind::Conflict { expected_parent, actual_parent }
                    if expected_parent.as_ref() == Some(s1.id()) && actual_parent.as_ref() == Some(&first)
            ),
            "{kind:?}"
        );
        let kind = fails(&repo, reset("nope", s1.id(), Some(&first))).await;
        assert!(
            is_format(&kind, |k| matches!(
                k,
                IcechunkFormatErrorKind::BranchNotFound { .. }
            )),
            "{kind:?}"
        );
        assert!(is_ref_not_found(
            &fails(&repo, reset("nope", s1.id(), None)).await,
            "nope"
        ));
        assert!(is_not_found(&fails(&repo, reset("dev", &unknown, None)).await));

        let kind =
            fails(&repo, RepoEdit::DeleteBranch { name: "nope".to_string() }).await;
        assert!(is_ref_not_found(&kind, "nope"), "{kind:?}");

        assert!(is_not_found(&fails(&repo, create_tag("new", &unknown)).await));
        let kind = fails(&repo, create_tag("t", &first)).await;
        assert!(
            matches!(&kind, RepositoryErrorKind::Ref(RefErrorKind::TagAlreadyExists(t)) if t == "t"),
            "{kind:?}"
        );
        let kind = fails(&repo, create_tag("gone", &first)).await;
        assert!(
            is_format(&kind, |k| matches!(
                k, IcechunkFormatErrorKind::TagPreviouslyDeleted { tag } if tag == "gone"
            )),
            "{kind:?}"
        );
        let kind = fails(&repo, RepoEdit::DeleteTag { name: "nope".to_string() }).await;
        assert!(is_ref_not_found(&kind, "nope"), "{kind:?}");

        // a commit on a branch: the branch, its tip, the merge source's branch
        let s2 = child(am, &s1).await?;
        let kind = fails(&repo, commit(&s2, "nope", s1.id())).await;
        assert!(
            is_format(&kind, |k| matches!(
                k,
                IcechunkFormatErrorKind::BranchNotFound { .. }
            )),
            "{kind:?}"
        );
        let kind = fails(&repo, commit(&s2, "main", &first)).await;
        assert!(
            matches!(
                &kind,
                RepositoryErrorKind::Conflict { expected_parent, actual_parent }
                    if expected_parent.as_ref() == Some(&first) && actual_parent.as_ref() == Some(s1.id())
            ),
            "{kind:?}"
        );
        let merge = on_branch(
            &s2,
            "main",
            s1.id(),
            CommitMethod::NewCommit,
            Some((s1.id(), Some("dev"))),
        );
        let kind = fails(&repo, merge).await;
        assert!(
            matches!(
                &kind,
                RepositoryErrorKind::MergeSourceMoved { branch, expected, actual }
                    if branch == "dev" && expected == s1.id() && *actual == first
            ),
            "{kind:?}"
        );

        // the tip's entry
        let base = repo.latest();
        let mut data = base.data.clone();
        data.branches.insert("ghost".to_string(), unknown.clone());
        let ghost = RepoInfoV3 { n: base.n, data };
        let on_ghost = commit(&s2, "ghost", &unknown);
        let err = apply(am, &ghost, &on_ghost, Utc::now().trunc_subsecs(6))
            .await
            .expect_err("no tip entry");
        assert!(is_not_found(&err.kind), "{err}");

        let amend = on_branch(&s1, "dev", &first, CommitMethod::Amend, None);
        let kind = fails(&repo, amend).await;
        assert!(matches!(kind, RepositoryErrorKind::NoAmendForInitialCommit), "{kind:?}");

        // generations
        let low = snapshot(am, Some(s1.id()), 1, Utc::now().trunc_subsecs(6)).await?;
        assert!(is_invalid(&fails(&repo, commit(&low, "main", s1.id())).await));
        let high = snapshot(am, Some(s1.id()), 10, Utc::now().trunc_subsecs(6)).await?;
        repo.change(detached(&high, s1.id())).await?;
        let between = snapshot(am, Some(s1.id()), 5, Utc::now().trunc_subsecs(6)).await?;
        let merge = on_branch(
            &between,
            "main",
            s1.id(),
            CommitMethod::NewCommit,
            Some((high.id(), None)),
        );
        assert!(is_invalid(&fails(&repo, merge).await));
        let merge = on_branch(
            &between,
            "main",
            s1.id(),
            CommitMethod::NewCommit,
            Some((&unknown, None)),
        );
        assert!(is_not_found(&fails(&repo, merge).await));

        // ids
        let duplicate = |kind: &RepositoryErrorKind| {
            is_format(kind, |k| {
                matches!(k, IcechunkFormatErrorKind::DuplicateSnapshotId { .. })
            })
        };
        assert!(duplicate(&fails(&repo, commit(&high, "main", s1.id())).await));
        assert!(duplicate(&fails(&repo, detached(&s1, &first)).await));

        // detached snapshots
        assert!(is_not_found(&fails(&repo, detached(&s2, &unknown)).await));
        assert!(is_invalid(&fails(&repo, detached(&s2, high.id())).await));
        Ok(())
    }

    #[tokio_test]
    async fn a_disabled_flag_refuses_its_edit() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let first = repo.first.id().clone();
        repo.change(create_branch("dev", &first)).await?;
        repo.change(create_tag("t", &first)).await?;
        let snap = child(&repo.am, &repo.first).await?;
        let flags = [CommitFlag { id: COMMIT_FLAG, noun: None }];
        let target = SnapshotTarget::Branch {
            name: "main".to_string(),
            expected_tip: first.clone(),
            method: CommitMethod::NewCommit,
            merge_source_branch: None,
        };
        let on_main =
            RepoEdit::AddSnapshot(NewSnapshot::new(&snap, None, target, &flags));
        let other = child(&repo.am, &repo.first).await?;
        let target = SnapshotTarget::Detached { parent: first.clone() };
        let off_branch =
            RepoEdit::AddSnapshot(NewSnapshot::new(&other, None, target, &flags));
        let cases = [
            (
                UPDATE_CONFIG_FLAG,
                RepoEdit::SetConfig {
                    config: Box::default(),
                    undecodable: UndecodableConfig::default(),
                },
            ),
            (
                UPDATE_REPOSITORY_METADATA_FLAG,
                RepoEdit::SetMetadata { metadata: props(&[]), merge: true },
            ),
            (CREATE_BRANCH_FLAG, create_branch("new", &first)),
            (RESET_BRANCH_FLAG, reset("dev", &first, None)),
            (DELETE_BRANCH_FLAG, RepoEdit::DeleteBranch { name: "dev".to_string() }),
            (CREATE_TAG_FLAG, create_tag("new", &first)),
            (DELETE_TAG_FLAG, RepoEdit::DeleteTag { name: "t".to_string() }),
            (COMMIT_FLAG, on_main),
            (COMMIT_FLAG, off_branch),
        ];
        for (flag, edit) in cases {
            repo.change(RepoEdit::SetFeatureFlag { id: flag, value: Some(false) })
                .await?;
            let kind = fails(&repo, edit.clone()).await;
            assert!(
                is_format(&kind, |k| matches!(
                    k,
                    IcechunkFormatErrorKind::FeatureFlagDisabled { .. }
                )),
                "{flag}: {kind:?}"
            );
            repo.change(RepoEdit::SetFeatureFlag { id: flag, value: None }).await?;
            repo.change(edit).await?;
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_read_only_repository_takes_only_status_edits() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let first = repo.first.id().clone();
        repo.change(RepoEdit::SetStatus(status(RepoAvailability::ReadOnly))).await?;
        let kind = fails(&repo, create_tag("t", &first)).await;
        assert!(matches!(kind, RepositoryErrorKind::ReadonlyRepository(_)), "{kind:?}");
        repo.change(RepoEdit::SetStatus(status(RepoAvailability::Online))).await?;
        repo.change(create_tag("t", &first)).await?;
        Ok(())
    }

    #[tokio_test]
    async fn op_times_increase() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let base = repo.latest();
        let (_, newest) = base.data.newest_op().ok_or("no op")?;
        let edit = create_tag("t", repo.first.id());
        let us = chrono::TimeDelta::microseconds;
        // a clock that did not advance, or is behind, goes one microsecond after the
        // newest op; one that moved on is kept
        for (now, expected) in [
            (newest.updated_at, newest.updated_at + us(1)),
            (
                newest.updated_at - chrono::TimeDelta::seconds(1),
                newest.updated_at + us(1),
            ),
            (newest.updated_at + us(5), newest.updated_at + us(5)),
        ] {
            let next = apply(&repo.am, &base, &edit, now).await?;
            assert!(next.tags.contains_key("t"));
            let (_, op) = next.newest_op().ok_or("no op")?;
            assert_eq!(op.updated_at, expected);
        }
        Ok(())
    }
}
