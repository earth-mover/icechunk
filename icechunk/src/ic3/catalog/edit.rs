//! Edits of the repo info.

use std::{collections::BTreeMap, ops::Range, sync::Arc};

use chrono::{DateTime, Utc};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};

use super::{
    RepoInfoV3,
    ops::ops_since,
    snapshots::{SnapshotTable, series_links, squash_series},
    squash::NewLinks,
};
use crate::{
    RepositoryConfig,
    asset_manager::{AssetManager, Modification},
    config::UndecodableConfig,
    feature_flags::{
        CREATE_BRANCH_FLAG, CREATE_TAG_FLAG, CommitFlag, DELETE_BRANCH_FLAG,
        DELETE_TAG_FLAG, EXPIRATION_FLAG, GARBAGE_COLLECTION_FLAG, RESET_BRANCH_FLAG,
        UPDATE_CONFIG_FLAG, UPDATE_REPOSITORY_METADATA_FLAG,
        raise_if_commit_flags_disabled, raise_if_feature_flag_disabled,
    },
    format::{
        IcechunkFormatErrorKind, SnapshotId,
        repo_info::{RepoAvailability, RepoStatus, StoredRepoStatus, UpdateType},
        snapshot::SnapshotProperties,
        timestamp_after,
        v3::{
            page::TreeRootData,
            repo_info::{
                ChangeId, Op, RepoInfoData, RootToken, SnapshotEntry, snapshot_key,
            },
            squash_links::squashed_links,
        },
    },
    ic3::{
        V3ResultExt as _,
        cow::{self, Mutation},
        invalid, malformed,
        pack::TreePolicy,
        snapshot::{SnapshotV3, TreeSel},
        tree::TreeReader,
    },
    refs::{Ref, RefErrorKind},
    repository::{
        RepositoryError, RepositoryErrorKind, RepositoryResult,
        session_to_repository_error,
    },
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
    Expire(Arc<ExpirePlan>),
    /// Recorded as `GCRanUpdate`. It edits no kept entry.
    RemoveSnapshots(Arc<Removal>),
}

/// Snapshot entries a change removes, planned on version `scanned_at`.
#[derive(Debug)]
pub(crate) struct Removal {
    pub(crate) scanned_at: u64,
    /// Ascending.
    pub(crate) removed: Vec<SnapshotId>,
    /// Index ranges of `removed`. At `scanned_at` no other entry had an id inside one.
    pub(crate) runs: Vec<Range<usize>>,
}

#[derive(Debug)]
pub(crate) struct ExpirePlan {
    pub(crate) removal: Removal,
    /// By ascending id.
    pub(crate) edited: Vec<(SnapshotId, NewLinks)>,
    /// The refs to delete, with their targets at `scanned_at`.
    pub(crate) delete_branches: BTreeMap<String, SnapshotId>,
    pub(crate) delete_tags: BTreeMap<String, SnapshotId>,
}

/// The snapshot tree an edit wrote, for the retry after a lost race.
#[derive(Debug, Default)]
pub(crate) struct EditMemo {
    /// The tree before and after.
    snapshot_tree: Option<(TreeRootData, TreeRootData)>,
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
        merged_ancestors: Vec<SnapshotId>,
    ) -> SnapshotEntry {
        SnapshotEntry {
            parent_id: Some(parent),
            merge_source,
            merged_ancestors,
            history_may_be_missing: false,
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
    /// A squash of the commits after `onto` on a branch whose tip must be `expected_tip`.
    Squash { name: String, expected_tip: SnapshotId, onto: SnapshotId },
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
/// at `version`, status online, empty trees.
pub(crate) fn initial(
    snapshot: &SnapshotV3,
    config: Option<Vec<u8>>,
    now: DateTime<Utc>,
    version: u64,
) -> RepositoryResult<RepoInfoData> {
    let status = StoredRepoStatus::new(&RepoStatus {
        availability: RepoAvailability::Online,
        set_at: now,
        limited_availability_reason: None,
    });
    let entry = SnapshotEntry {
        parent_id: None,
        merge_source: None,
        merged_ancestors: Vec::new(),
        history_may_be_missing: false,
        flushed_at: snapshot.data.flushed_at,
        generation: snapshot.data.generation,
        message: snapshot.data.message.clone(),
        metadata: snapshot.metadata().clone(),
    };
    let op = Op { updated_at: now, update_type: UpdateType::RepoInitializedUpdate };
    Ok(RepoInfoData {
        token: RootToken::default(),
        change_id: ChangeId::default(),
        base_token: RootToken::default(),
        status,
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
/// `now` is not after the newest op, one microsecond after it. An edit that removes or
/// rewrites entries also changes the snapshot tree.
pub(crate) async fn apply(
    am: &Arc<AssetManager>,
    base: &RepoInfoV3,
    edit: &RepoEdit,
    now: DateTime<Utc>,
    memo: &mut EditMemo,
) -> RepositoryResult<RepoInfoData> {
    let mut next = base.data.clone();
    let update_type = change(am, base, &mut next, edit, memo).await?;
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

/// Checks `edit` against `info` and applies it to `next`, a copy of `info.data`.
async fn change(
    am: &Arc<AssetManager>,
    info: &RepoInfoV3,
    next: &mut RepoInfoData,
    edit: &RepoEdit,
    memo: &mut EditMemo,
) -> RepositoryResult<UpdateType> {
    let base = &info.data;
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
                    placement: match method {
                        CommitMethod::NewCommit => Placement::NewCommit,
                        CommitMethod::Amend => Placement::Amend,
                    },
                    merge_source_branch: merge_source_branch.as_deref(),
                };
                add_on_branch(&mut table, base, next, snap, target).await
            }
            SnapshotTarget::Squash { name, expected_tip, onto } => {
                let target = BranchTarget {
                    branch: name,
                    expected_tip,
                    placement: Placement::Squash { onto },
                    merge_source_branch: None,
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
                    snap.entry(parent.clone(), snap.merge_source.clone(), Vec::new()),
                );
                Ok(UpdateType::NewDetachedSnapshotUpdate { new_snap_id: snap.id.clone() })
            }
        },
        RepoEdit::Expire(plan) => {
            flag(base, EXPIRATION_FLAG, "expiration")?;
            if !plan.delete_branches.is_empty() {
                flag(base, DELETE_BRANCH_FLAG, "branch delete")?;
            }
            if !plan.delete_tags.is_empty() {
                flag(base, DELETE_TAG_FLAG, "tag delete")?;
            }
            if plan.delete_branches.contains_key(Ref::DEFAULT_BRANCH) {
                return Err(invalid("an expiration can't delete the main branch"));
            }
            let added = check_removal(
                am,
                info,
                &plan.removal,
                &plan.delete_branches,
                &plan.delete_tags,
            )
            .await?;
            rewrite_entries(am, base, next, &plan.removal, &plan.edited, &added, memo)
                .await?;
            for name in plan.delete_branches.keys() {
                next.branches.remove(name);
            }
            for name in plan.delete_tags.keys() {
                next.tags.remove(name);
                next.deleted_tags.insert(name.clone());
            }
            Ok(UpdateType::ExpirationRanUpdate)
        }
        RepoEdit::RemoveSnapshots(removal) => {
            flag(base, GARBAGE_COLLECTION_FLAG, "garbage collection")?;
            let no_refs = BTreeMap::new();
            let added = check_removal(am, info, removal, &no_refs, &no_refs).await?;
            rewrite_entries(am, base, next, removal, &[], &added, memo).await?;
            Ok(UpdateType::GCRanUpdate)
        }
    }
}

/// What an op that landed after a plan's scan means for the plan, as the spec's
/// "Changes that land during a run" says.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OpEffect<'a> {
    /// Another expiration, a GC or a migration ran.
    StartOver,
    /// The op added this snapshot entry.
    Added(&'a SnapshotId),
    /// The op added the entry `added` in place of the tip `replaced`. `added` shares
    /// its pages with `replaced`, without a link to it.
    Replaced { added: &'a SnapshotId, replaced: &'a SnapshotId },
    /// Ref, config, metadata, status and flag changes. The refs are checked on their
    /// own.
    Neutral,
}

pub(crate) fn op_effect(update: &UpdateType) -> OpEffect<'_> {
    // no wildcard: every new op kind must be classified here
    match update {
        UpdateType::NewCommitUpdate { new_snap_id, .. }
        | UpdateType::BranchMergedUpdate { new_snap_id, .. }
        | UpdateType::NewDetachedSnapshotUpdate { new_snap_id } => {
            OpEffect::Added(new_snap_id)
        }
        UpdateType::CommitsSquashedUpdate { new_snap_id, previous_snap_id, .. }
        | UpdateType::CommitAmendedUpdate { new_snap_id, previous_snap_id, .. } => {
            OpEffect::Replaced { added: new_snap_id, replaced: previous_snap_id }
        }
        UpdateType::ExpirationRanUpdate
        | UpdateType::GCRanUpdate
        | UpdateType::RepoMigratedUpdate { .. } => OpEffect::StartOver,
        UpdateType::RepoInitializedUpdate
        | UpdateType::RepoStatusChangedUpdate { .. }
        | UpdateType::ConfigChangedUpdate
        | UpdateType::MetadataChangedUpdate
        | UpdateType::TagCreatedUpdate { .. }
        | UpdateType::TagDeletedUpdate { .. }
        | UpdateType::BranchCreatedUpdate { .. }
        | UpdateType::BranchDeletedUpdate { .. }
        | UpdateType::BranchResetUpdate { .. }
        | UpdateType::FeatureFlagChanged { .. } => OpEffect::Neutral,
    }
}

/// The plan doesn't hold on this version: the caller scans again.
fn start_over() -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::RepoInfoUpdated)
}

/// The spec's "Changes that land during a run": fails with `RepoInfoUpdated` when the
/// plan made on `removal.scanned_at` doesn't hold on `info`. Returns the ids of the
/// entries added since, ascending.
async fn check_removal(
    am: &Arc<AssetManager>,
    info: &RepoInfoV3,
    removal: &Removal,
    delete_branches: &BTreeMap<String, SnapshotId>,
    delete_tags: &BTreeMap<String, SnapshotId>,
) -> RepositoryResult<Vec<SnapshotId>> {
    if info.n < removal.scanned_at {
        return Err(invalid(format!(
            "a plan made on version {} can't apply to version {}",
            removal.scanned_at, info.n
        )));
    }
    let removed = |id: &SnapshotId| removal.removed.binary_search(id).is_ok();
    let base = &info.data;

    let moved = |refs: &BTreeMap<String, SnapshotId>,
                 planned: &BTreeMap<String, SnapshotId>| {
        planned.iter().any(|(name, target)| refs.get(name) != Some(target))
    };
    if moved(&base.branches, delete_branches) || moved(&base.tags, delete_tags) {
        return Err(start_over());
    }
    let kept_branches =
        base.branches.iter().filter(|(name, _)| !delete_branches.contains_key(*name));
    let kept_tags = base.tags.iter().filter(|(name, _)| !delete_tags.contains_key(*name));
    if kept_branches.chain(kept_tags).any(|(_, target)| removed(target)) {
        return Err(start_over());
    }

    let mut added = Vec::new();
    let mut table = SnapshotTable::new(Arc::clone(am), base);
    for (_, op) in ops_since(am, info, removal.scanned_at).await? {
        let new_id = match op_effect(&op.update_type) {
            OpEffect::StartOver => return Err(start_over()),
            OpEffect::Neutral => continue,
            OpEffect::Added(new_id) => new_id,
            // the plan removes the tip whose pages the new entry needs
            OpEffect::Replaced { replaced, .. } if removed(replaced) => {
                return Err(start_over());
            }
            OpEffect::Replaced { added, .. } => added,
        };
        // the plan would remove it; a new scan sees it as it is now
        if removed(new_id) {
            return Err(start_over());
        }
        // gone again only if another expiration or GC ran, which starts over anyway
        let Some(entry) = table.get(new_id).await? else { return Err(start_over()) };
        if entry.links().any(removed) {
            return Err(start_over());
        }
        added.push(new_id.clone());
    }
    added.sort();
    added.dedup();
    Ok(added)
}

/// The first key after `id`'s.
fn key_after(id: &SnapshotId) -> Vec<u8> {
    let mut key = snapshot_key(id);
    key.push(0);
    key
}

fn set_links(entry: &mut SnapshotEntry, links: &NewLinks) {
    entry.parent_id = links.parent_id.clone();
    entry.merge_source = links.merge_source.clone();
    entry.merged_ancestors = links.merged_ancestors.clone();
    // an expiration never removes the mark
    entry.history_may_be_missing |= links.history_may_be_missing;
}

/// Removes the entries of `removal` from `next` and gives `edited` their links, in
/// the repo info and, with one copy-on-write apply, in the snapshot tree of `base`.
async fn rewrite_entries(
    am: &Arc<AssetManager>,
    base: &RepoInfoData,
    next: &mut RepoInfoData,
    removal: &Removal,
    edited: &[(SnapshotId, NewLinks)],
    added: &[SnapshotId],
    memo: &mut EditMemo,
) -> RepositoryResult<()> {
    next.snapshots.retain(|id, _| removal.removed.binary_search(id).is_err());
    let mut muts: Vec<Mutation<Vec<u8>>> = Vec::new();
    for run in &removal.runs {
        let ids = removal
            .removed
            .get(run.clone())
            .ok_or_else(|| invalid(format!("run {run:?} is outside the removed ids")))?;
        // an entry added since the scan can have an id inside the run: it stays
        let mut rest = ids;
        while let (Some(first), Some(last)) = (rest.first(), rest.last()) {
            let next_added = added.get(added.partition_point(|a| a < first));
            // never 0: an added id is not a removed id, so `first < a`
            let cut = match next_added {
                Some(a) if a < last => rest.partition_point(|r| r < a),
                _ => rest.len(),
            };
            let (stretch, after) = rest.split_at(cut);
            if let (Some(lo), Some(hi)) = (stretch.first(), stretch.last()) {
                muts.push(Mutation::DeleteRange(snapshot_key(lo), key_after(hi)));
            }
            rest = after;
        }
    }
    for (id, links) in edited {
        if let Some(entry) = next.snapshots.get_mut(id) {
            set_links(entry, links);
            continue;
        }
        let (links, shown) = (links.clone(), id.clone());
        let update: cow::UpdateFn<Vec<u8>> = Box::new(move |stored| {
            let Some(stored) = stored else {
                return Err(malformed(format!(
                    "snapshot {shown}, which an expiration edits, is not in the repo info"
                )))
                .inject();
            };
            let mut entry = SnapshotEntry::decode(&stored).or_repo().inject()?;
            set_links(&mut entry, &links);
            Ok(Some(entry.encode().or_repo().inject()?))
        });
        muts.push(Mutation::Update(snapshot_key(id), update));
    }
    if muts.is_empty() {
        return Ok(());
    }
    // The same plan on the same tree gives the same tree: an entry added since the
    // scan that isn't in this tree changes no range's content.
    if let Some((_, after)) =
        memo.snapshot_tree.as_ref().filter(|(before, _)| *before == base.snapshot_tree)
    {
        next.snapshot_tree = after.clone();
        return Ok(());
    }
    // `cow::apply` wants one mutation per key, in key order
    muts.sort_by(|a, b| a.key().cmp(b.key()));
    let reader =
        TreeReader::for_repo_info(Arc::clone(am), &base.snapshot_tree, &base.ops_tree);
    let policy = TreePolicy::for_tree(am.ic3_config(), TreeSel::CatalogSnapshots);
    next.snapshot_tree =
        cow::apply(&reader, am, TreeSel::CatalogSnapshots, muts, &policy)
            .await
            .map_err(session_to_repository_error)?
            .root;
    memo.snapshot_tree = Some((base.snapshot_tree.clone(), next.snapshot_tree.clone()));
    Ok(())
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

/// Where `add_on_branch` puts the new snapshot, and what it replaces.
#[derive(Debug, Clone, Copy)]
enum Placement<'a> {
    NewCommit,
    Amend,
    Squash { onto: &'a SnapshotId },
}

#[derive(Debug, Clone, Copy)]
struct BranchTarget<'a> {
    branch: &'a str,
    expected_tip: &'a SnapshotId,
    placement: Placement<'a>,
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
    let BranchTarget { branch, expected_tip, placement, merge_source_branch } = target;
    let verb = match placement {
        Placement::Squash { .. } => "squash",
        Placement::NewCommit | Placement::Amend => "commit",
    };
    raise_if_commit_flags_disabled(base, verb, &snap.required_flags).inject()?;
    let tip = base.resolve_branch(branch).inject()?;
    // ic[impl squash.concurrent.tip-moved]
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
    // ic[impl squash.result.parent]
    let parent = match placement {
        Placement::NewCommit => expected_tip.clone(),
        Placement::Amend => tip_entry.parent_id.clone().ok_or_else(|| {
            RepositoryError::capture(RepositoryErrorKind::NoAmendForInitialCommit)
        })?,
        Placement::Squash { onto } => onto.clone(),
    };
    // an amend or a squash stands in for the commits it replaces, links and mark included
    // ic[impl squash.series.one]
    let links = match placement {
        Placement::NewCommit => None,
        Placement::Amend => {
            let series = [series_links(&tip_entry)];
            Some(squashed_links(&parent, &series))
        }
        Placement::Squash { onto } => {
            let series = squash_series(table, branch, expected_tip, onto).await?;
            Some(squashed_links(onto, &series))
        }
    };
    let (merge_source, merged_ancestors, history_may_be_missing) = match links {
        None => (snap.merge_source.clone(), Vec::new(), false),
        Some(links) => {
            // a merge source of the new snapshot replaces the one of the series
            let merge_source = snap.merge_source.clone().or(links.merge_source);
            let merged_ancestors = links
                .merged_ancestors
                .into_iter()
                .filter(|id| Some(id) != merge_source.as_ref())
                .collect();
            (merge_source, merged_ancestors, links.history_may_be_missing)
        }
    };
    let source_generation = match &snap.merge_source {
        Some(source) => Some(table.expect(source).await?.generation),
        None => None,
    };
    let generations: Vec<u64> =
        [Some(tip_entry.generation), source_generation].into_iter().flatten().collect();
    // each link of a series is below a commit of the series, which is at or below the tip
    // ic[impl squash.links.lower-generation]
    check_generation(snap, &generations)?;
    check_new_id(base, &snap.id)?;
    let mut entry = snap.entry(parent, merge_source, merged_ancestors);
    entry.history_may_be_missing = history_may_be_missing;
    // ic[impl squash.result.one-commit]
    // ic[impl squash.concurrent.atomic]
    // ic[impl squash.old.entries-kept]
    next.snapshots.insert(snap.id.clone(), entry);
    // the edit changes no other ref
    // ic[impl squash.old.refs-kept]
    next.branches.insert(branch.to_string(), snap.id.clone());
    let branch = branch.to_string();
    let new_snap_id = snap.id.clone();
    Ok(match (placement, &snap.merge_source) {
        (Placement::NewCommit, None) => {
            UpdateType::NewCommitUpdate { branch, new_snap_id }
        }
        (Placement::NewCommit, Some(source)) => UpdateType::BranchMergedUpdate {
            branch,
            new_snap_id,
            source_snap_id: source.clone(),
        },
        (Placement::Amend, _) => UpdateType::CommitAmendedUpdate {
            branch,
            previous_snap_id: expected_tip.clone(),
            new_snap_id,
        },
        // ic[impl squash.ops-log.update]
        (Placement::Squash { onto }, _) => UpdateType::CommitsSquashedUpdate {
            branch,
            previous_snap_id: expected_tip.clone(),
            new_snap_id,
            onto_snap_id: onto.clone(),
        },
    })
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, error::Error, num::NonZeroU16, pin::pin};

    use chrono::{SubsecRound as _, TimeDelta};
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;
    use serde_json::json;

    use super::*;
    use crate::{
        asset_manager::catalog_tests::{
            Repo, Rival, TestResult, child, commit, detached, on_branch, repo,
            rival_change, set_metadata, snapshot, tag,
        },
        config::{Ic3Config, RepoUpdateRetryConfig},
        feature_flags::{
            AMEND_FLAG, COMMIT_FLAG, EXPIRATION_FLAG, GARBAGE_COLLECTION_FLAG,
            MOVE_NODE_FLAG, SQUASH_FLAG,
        },
        format::{repo_info::RepoState as _, v3::ids::new_snapshot_id},
        ic3::{
            catalog::{
                snapshots::{all_entries, ancestry},
                squash::{Entries, Squashed, runs_of, squash},
                store::version_number,
            },
            snapshot::TreeSel,
        },
        storage::RetriesSettings,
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
                    merged_ancestors: Vec::new(),
                    history_may_be_missing: false,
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
        let err = apply(
            am,
            &ghost,
            &on_ghost,
            Utc::now().trunc_subsecs(6),
            &mut EditMemo::default(),
        )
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
        let us = TimeDelta::microseconds;
        // a clock that did not advance, or is behind, goes one microsecond after the
        // newest op; one that moved on is kept
        for (now, expected) in [
            (newest.updated_at, newest.updated_at + us(1)),
            (newest.updated_at - TimeDelta::seconds(1), newest.updated_at + us(1)),
            (newest.updated_at + us(5), newest.updated_at + us(5)),
        ] {
            let next =
                apply(&repo.am, &base, &edit, now, &mut EditMemo::default()).await?;
            assert!(next.tags.contains_key("t"));
            let (_, op) = next.newest_op().ok_or("no op")?;
            assert_eq!(op.updated_at, expected);
        }
        Ok(())
    }

    /// The spec's "Snapshot entry" table: an amend copies the list of the commit it
    /// amends.
    #[tokio_test]
    async fn an_amend_copies_merged_ancestors() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let a = child(&repo.am, &repo.first).await?;
        repo.change(commit(&a, "main", repo.first.id())).await?;
        let tip = child(&repo.am, &a).await?;
        repo.change(commit(&tip, "main", a.id())).await?;
        let side = child(&repo.am, &repo.first).await?;
        let base = repo.change(detached(&side, repo.first.id())).await?;

        // as an expiration would leave the tip
        let mut data = base.data.clone();
        data.snapshots.get_mut(tip.id()).ok_or("the tip's entry")?.merged_ancestors =
            vec![side.id().clone()];
        let base = RepoInfoV3 { n: base.n, data };

        let amended = snapshot(
            &repo.am,
            Some(a.id()),
            tip.data.generation + 1,
            Utc::now().trunc_subsecs(6),
        )
        .await?;
        let edit = on_branch(&amended, "main", tip.id(), CommitMethod::Amend, None);
        let next = apply(
            &repo.am,
            &base,
            &edit,
            Utc::now().trunc_subsecs(6),
            &mut EditMemo::default(),
        )
        .await?;
        let entry = next.snapshots.get(amended.id()).ok_or("the amended entry")?;
        assert_eq!(entry.parent_id.as_ref(), Some(a.id()));
        assert_eq!(entry.merged_ancestors, vec![side.id().clone()]);

        // a new commit doesn't
        let plain = child(&repo.am, &tip).await?;
        let next = apply(
            &repo.am,
            &base,
            &commit(&plain, "main", tip.id()),
            Utc::now().trunc_subsecs(6),
            &mut EditMemo::default(),
        )
        .await?;
        assert!(
            next.snapshots
                .get(plain.id())
                .ok_or("the new entry")?
                .merged_ancestors
                .is_empty()
        );
        Ok(())
    }

    /// An amend stands in for the commit it amends: it keeps the mark.
    #[tokio_test]
    async fn an_amend_copies_the_history_mark() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let tip = child(&repo.am, &repo.first).await?;
        let base = repo.change(commit(&tip, "main", repo.first.id())).await?;

        // as the upgrade leaves a snapshot whose parent is the initial snapshot
        let mut data = base.data.clone();
        data.snapshots
            .get_mut(tip.id())
            .ok_or("the tip's entry")?
            .history_may_be_missing = true;
        let base = RepoInfoV3 { n: base.n, data };

        let amended = snapshot(
            &repo.am,
            Some(repo.first.id()),
            tip.data.generation + 1,
            Utc::now().trunc_subsecs(6),
        )
        .await?;
        let edit = on_branch(&amended, "main", tip.id(), CommitMethod::Amend, None);
        let next = apply(
            &repo.am,
            &base,
            &edit,
            Utc::now().trunc_subsecs(6),
            &mut EditMemo::default(),
        )
        .await?;
        let entry = next.snapshots.get(amended.id()).ok_or("the amended entry")?;
        assert_eq!(entry.parent_id.as_ref(), Some(repo.first.id()));
        assert!(entry.history_may_be_missing);

        // a new commit and a detached snapshot don't
        let plain = child(&repo.am, &tip).await?;
        for edit in [commit(&plain, "main", tip.id()), detached(&plain, tip.id())] {
            let next = apply(
                &repo.am,
                &base,
                &edit,
                Utc::now().trunc_subsecs(6),
                &mut EditMemo::default(),
            )
            .await?;
            let entry = next.snapshots.get(plain.id()).ok_or("the new entry")?;
            assert!(!entry.history_may_be_missing);
        }
        Ok(())
    }

    /// Small marks, so that old entries are in the snapshot tree.
    fn small_marks() -> Ic3Config {
        Ic3Config {
            catalog_snapshots_low_bytes: Some(400),
            catalog_snapshots_high_bytes: Some(800),
            catalog_snapshot_leaf_target_bytes: Some(256),
            catalog_internal_target_bytes: Some(256),
            catalog_root_budget_bytes: Some(256),
            ..Ic3Config::default()
        }
    }

    /// `count` commits on `branch` from `tip`, one per millisecond of `clock`, so
    /// that their ids ascend.
    async fn commits(
        repo: &Repo,
        branch: &str,
        tip: &Arc<SnapshotV3>,
        count: usize,
        clock: &mut DateTime<Utc>,
    ) -> Result<Vec<Arc<SnapshotV3>>, Box<dyn Error>> {
        let mut out = Vec::new();
        let mut tip = Arc::clone(tip);
        for _ in 0..count {
            *clock += TimeDelta::milliseconds(1);
            let snap =
                snapshot(&repo.am, Some(tip.id()), tip.data.generation + 1, *clock)
                    .await?;
            repo.change(commit(&snap, branch, tip.id())).await?;
            out.push(Arc::clone(&snap));
            tip = snap;
        }
        Ok(out)
    }

    /// The plan that keeps `seeds`, the snapshots without a parent and what merges
    /// need, made on the latest version.
    async fn plan_for(
        repo: &Repo,
        seeds: &[&SnapshotId],
    ) -> Result<ExpirePlan, Box<dyn Error>> {
        let info = repo.latest();
        let mut entries = Entries::default();
        {
            let mut scan = pin!(all_entries(Arc::clone(&repo.am), &info.data));
            while let Some((id, entry)) = scan.try_next().await? {
                let seed = entry.parent_id.is_none() || seeds.contains(&&id);
                entries.push(id, &entry, seed);
            }
        }
        let (graph, seed) = entries.resolve()?;
        let Squashed { released, runs, edited, .. } = squash(&graph, &seed)?;
        Ok(ExpirePlan {
            removal: Removal { scanned_at: info.n, removed: released, runs },
            edited,
            delete_branches: BTreeMap::new(),
            delete_tags: BTreeMap::new(),
        })
    }

    async fn parents(
        repo: &Repo,
        info: &RepoInfoV3,
    ) -> Result<BTreeMap<SnapshotId, Option<SnapshotId>>, Box<dyn Error>> {
        Ok(all_entries(Arc::clone(&repo.am), &info.data)
            .map_ok(|(id, entry)| (id, entry.parent_id))
            .try_collect()
            .await?)
    }

    fn is_flag_disabled(kind: &RepositoryErrorKind) -> bool {
        is_format(kind, |k| {
            matches!(k, IcechunkFormatErrorKind::FeatureFlagDisabled { .. })
        })
    }

    #[tokio_test]
    async fn an_expiration_rewrites_entries_in_the_repo_info_and_in_the_tree()
    -> TestResult {
        let repo = repo(&small_marks()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 60, &mut clock).await?;
        let before = repo.latest();
        let first = repo.first.id();
        let (old, recent, tip) = (main[9].id(), main[57].id(), main[59].id());
        assert!(before.data.snapshot_tree.height >= 1);
        assert!(!before.data.snapshots.contains_key(old), "an entry of the tree");
        assert!(before.data.snapshots.contains_key(recent), "an entry of the repo info");

        let plan = plan_for(&repo, &[old, recent, tip]).await?;
        assert_eq!(plan.removal.removed.len(), 57);
        let (after, op) = changed(&repo, RepoEdit::Expire(Arc::new(plan))).await?;
        assert_eq!(op, UpdateType::ExpirationRanUpdate);

        let expected: BTreeMap<SnapshotId, Option<SnapshotId>> = [
            (first.clone(), None),
            (old.clone(), Some(first.clone())),
            (recent.clone(), Some(old.clone())),
            (tip.clone(), Some(recent.clone())),
        ]
        .into();
        assert_eq!(parents(&repo, &after).await?, expected);

        // the rest of an entry is as it was
        let mut table = SnapshotTable::new(Arc::clone(&repo.am), &after.data);
        let entry = table.expect(old).await?;
        assert_eq!((entry.generation, entry.message.as_str()), (10, "generation 10"));
        assert_eq!(table.get(main[20].id()).await?, None);

        let walked: Vec<SnapshotId> = ancestry(Arc::clone(&repo.am), after, tip.clone())
            .map_ok(|info| info.id)
            .try_collect()
            .await?;
        assert_eq!(walked, [tip.clone(), recent.clone(), old.clone(), first.clone()]);
        Ok(())
    }

    #[tokio_test]
    async fn an_expiration_deletes_refs() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 3, &mut clock).await?;
        repo.change(create_branch("old", main[0].id())).await?;
        repo.change(create_tag("v1", main[1].id())).await?;

        let mut plan = plan_for(&repo, &[main[2].id()]).await?;
        plan.delete_branches = [("old".to_string(), main[0].id().clone())].into();
        plan.delete_tags = [("v1".to_string(), main[1].id().clone())].into();
        let (after, op) = changed(&repo, RepoEdit::Expire(Arc::new(plan))).await?;
        assert_eq!(op, UpdateType::ExpirationRanUpdate);
        assert_eq!(after.data.branches.keys().collect::<Vec<_>>(), ["main"]);
        assert!(after.data.tags.is_empty());
        assert!(after.data.deleted_tags.contains("v1"));
        let left: Vec<&SnapshotId> = after.data.snapshots.keys().collect();
        assert_eq!(left.len(), 2);
        assert!(left.contains(&repo.first.id()) && left.contains(&main[2].id()));

        // the name of a deleted tag stays taken
        let kind = fails(&repo, create_tag("v1", main[2].id())).await;
        assert!(is_format(&kind, |k| matches!(
            k,
            IcechunkFormatErrorKind::TagPreviouslyDeleted { .. }
        )));
        Ok(())
    }

    #[tokio_test]
    async fn an_expiration_that_releases_nothing_is_recorded() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 2, &mut clock).await?;
        let before = repo.latest();
        let plan = plan_for(&repo, &[main[0].id(), main[1].id()]).await?;
        assert!(plan.removal.removed.is_empty() && plan.edited.is_empty());
        let (after, op) = changed(&repo, RepoEdit::Expire(Arc::new(plan))).await?;
        assert_eq!(op, UpdateType::ExpirationRanUpdate);
        assert_eq!(after.data.snapshots, before.data.snapshots);
        assert_eq!(after.data.snapshot_tree, before.data.snapshot_tree);
        Ok(())
    }

    #[tokio_test]
    async fn an_expiration_needs_its_flags() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 2, &mut clock).await?;
        repo.change(create_branch("old", main[0].id())).await?;
        let set = |id, value| RepoEdit::SetFeatureFlag { id, value };

        repo.change(set(EXPIRATION_FLAG, Some(false))).await?;
        let plan = plan_for(&repo, &[main[1].id()]).await?;
        assert!(is_flag_disabled(&fails(&repo, RepoEdit::Expire(Arc::new(plan))).await));
        repo.change(set(EXPIRATION_FLAG, None)).await?;

        repo.change(set(DELETE_BRANCH_FLAG, Some(false))).await?;
        let mut with_ref = plan_for(&repo, &[main[1].id()]).await?;
        with_ref.delete_branches = [("old".to_string(), main[0].id().clone())].into();
        let kind = fails(&repo, RepoEdit::Expire(Arc::new(with_ref))).await;
        assert!(is_flag_disabled(&kind));

        // without refs to delete, the delete flags are not needed
        let plan = plan_for(&repo, &[main[0].id(), main[1].id()]).await?;
        changed(&repo, RepoEdit::Expire(Arc::new(plan))).await?;

        // main is never deleted
        repo.change(set(DELETE_BRANCH_FLAG, None)).await?;
        let mut main_too = plan_for(&repo, &[main[0].id(), main[1].id()]).await?;
        main_too.delete_branches = [("main".to_string(), main[1].id().clone())].into();
        assert!(is_invalid(&fails(&repo, RepoEdit::Expire(Arc::new(main_too))).await));
        Ok(())
    }
    /// `main` with six commits and `side`, a detached snapshot on `main[1]`. The
    /// plan keeps `main[1]`, `main[5]` and the side snapshot: it removes `main[0]`
    /// and `main[2..5]`.
    async fn planned(
        repo: &Repo,
    ) -> Result<(Vec<Arc<SnapshotV3>>, Arc<SnapshotV3>, ExpirePlan), Box<dyn Error>> {
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(repo, "main", &repo.first, 6, &mut clock).await?;
        clock += TimeDelta::milliseconds(1);
        let side =
            snapshot(&repo.am, Some(main[1].id()), main[1].data.generation + 1, clock)
                .await?;
        repo.change(detached(&side, main[1].id())).await?;
        let plan = plan_for(repo, &[main[1].id(), main[5].id(), side.id()]).await?;
        assert_eq!(plan.removal.removed.len(), 4);
        Ok((main, side, plan))
    }

    /// Whether `edit` fails with the signal to start over, changing nothing.
    async fn is_start_over(repo: &Repo, edit: RepoEdit) -> bool {
        let before = repo.latest();
        match repo.change(edit).await {
            Ok(_) => false,
            Err(err) => {
                assert_eq!(repo.latest().n, before.n);
                matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated)
            }
        }
    }

    /// The table "Changes that land during a run", the rows where the plan holds.
    #[tokio_test]
    async fn a_plan_holds_over_changes_that_keep_its_snapshots() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let (main, side, plan) = planned(&repo).await?;
        let tip = &main[5];

        // a commit, a flush, an amend and a squash whose links are kept snapshots
        let next = child(&repo.am, tip).await?;
        repo.change(commit(&next, "main", tip.id())).await?;
        let flushed = child(&repo.am, &side).await?;
        repo.change(detached(&flushed, side.id())).await?;
        let amended = snapshot(
            &repo.am,
            Some(tip.id()),
            next.data.generation + 1,
            Utc::now().trunc_subsecs(6),
        )
        .await?;
        repo.change(on_branch(&amended, "main", next.id(), CommitMethod::Amend, None))
            .await?;
        let joined = squashed(&repo, &main[1], &amended).await?;
        repo.change(squash_on(&joined, "main", amended.id(), main[1].id())).await?;
        // refs onto kept snapshots, and changes that are not about snapshots
        repo.change(create_branch("b", main[1].id())).await?;
        repo.change(create_tag("t", side.id())).await?;
        repo.change(reset("b", tip.id(), None)).await?;
        repo.change(set_metadata("k", 1)).await?;
        repo.change(RepoEdit::SetFeatureFlag { id: MOVE_NODE_FLAG, value: Some(false) })
            .await?;

        let (after, op) = changed(&repo, RepoEdit::Expire(Arc::new(plan))).await?;
        assert_eq!(op, UpdateType::ExpirationRanUpdate);
        let left = parents(&repo, &after).await?;
        // what the plan kept, and everything added since
        let expected: Vec<&SnapshotId> = vec![
            repo.first.id(),
            main[1].id(),
            tip.id(),
            side.id(),
            next.id(),
            flushed.id(),
            amended.id(),
            joined.id(),
        ];
        assert_eq!(left.len(), expected.len());
        assert!(expected.iter().all(|id| left.contains_key(*id)));
        assert_eq!(left[tip.id()], Some(main[1].id().clone()));
        assert_eq!(left[amended.id()], Some(tip.id().clone()));
        assert_eq!(left[joined.id()], Some(main[1].id().clone()));
        assert_eq!(after.data.branches["b"], *tip.id());
        Ok(())
    }

    /// The rows where the plan doesn't hold.
    #[tokio_test]
    async fn a_plan_starts_over_when_it_would_break_a_change() -> TestResult {
        // a new entry links to a removed snapshot
        let linked = repo(&Ic3Config::default()).await?;
        let (main, _, plan) = planned(&linked).await?;
        let on_removed = child(&linked.am, &main[3]).await?;
        linked.change(detached(&on_removed, main[3].id())).await?;
        assert!(is_start_over(&linked, RepoEdit::Expire(Arc::new(plan))).await);

        // the other rows, each on its own repository
        let mut held = Vec::new();
        for row in [
            "merge",
            "squash",
            "branch",
            "tag",
            "reset",
            "expiration",
            "gc",
            "moved branch",
            "moved tag",
        ] {
            let repo = repo(&Ic3Config::default()).await?;
            let (main, side, mut plan) = planned(&repo).await?;
            match row {
                // a merge commit whose source is a removed snapshot
                "merge" => {
                    let tip = &main[5];
                    let merge = child(&repo.am, tip).await?;
                    let source = Some((main[3].id(), None));
                    let edit = on_branch(
                        &merge,
                        "main",
                        tip.id(),
                        CommitMethod::NewCommit,
                        source,
                    );
                    repo.change(edit).await?;
                }
                // a squash that replaces a removed tip with a snapshot of kept links
                "squash" => {
                    let (onto, tip) = (&main[1], &main[3]);
                    repo.change(reset("main", tip.id(), None)).await?;
                    let q = squashed(&repo, onto, tip).await?;
                    repo.change(squash_on(&q, "main", tip.id(), onto.id())).await?;
                }
                "branch" => {
                    repo.change(create_branch("b", main[3].id())).await?;
                }
                "tag" => {
                    repo.change(create_tag("t", main[3].id())).await?;
                }
                "reset" => {
                    repo.change(reset("main", main[2].id(), None)).await?;
                }
                // another expiration ran: one that releases nothing
                "expiration" => {
                    let all: Vec<&SnapshotId> = main.iter().map(|s| s.id()).collect();
                    let mut other = plan_for(&repo, &all).await?;
                    other.removal.removed.clear();
                    other.removal.runs.clear();
                    other.edited.clear();
                    repo.change(RepoEdit::Expire(Arc::new(other))).await?;
                }
                // a GC ran: one that removes nothing
                "gc" => {
                    let all: Vec<&SnapshotId> =
                        main.iter().chain([&side]).map(|s| s.id()).collect();
                    let removal = removal_for(&repo, &all).await?;
                    assert!(removal.removed.is_empty());
                    repo.change(RepoEdit::RemoveSnapshots(Arc::new(removal))).await?;
                }
                // a ref the plan deletes has moved, or is gone
                "moved branch" => {
                    repo.change(create_branch("old", main[0].id())).await?;
                    plan = plan_for(&repo, &[main[1].id(), main[5].id()]).await?;
                    plan.delete_branches =
                        [("old".to_string(), main[0].id().clone())].into();
                    repo.change(reset("old", main[1].id(), None)).await?;
                }
                _ => {
                    repo.change(create_tag("old", main[0].id())).await?;
                    plan = plan_for(&repo, &[main[1].id(), main[5].id()]).await?;
                    plan.delete_tags = [("old".to_string(), main[0].id().clone())].into();
                    repo.change(RepoEdit::DeleteTag { name: "old".to_string() }).await?;
                }
            }
            if !is_start_over(&repo, RepoEdit::Expire(Arc::new(plan))).await {
                held.push(row);
            }
        }
        assert!(held.is_empty(), "the plan held over {held:?}");
        Ok(())
    }

    /// A snapshot registered after the scan can have an id older than the entries
    /// the plan removes, and can already be in the tree.
    #[tokio_test]
    async fn an_entry_added_inside_a_removed_run_stays() -> TestResult {
        let repo = repo(&small_marks()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let early = commits(&repo, "main", &repo.first, 10, &mut clock).await?;
        // a snapshot flushed now and registered after the plan is made
        clock += TimeDelta::milliseconds(1);
        let late_id_time = clock;
        clock += TimeDelta::milliseconds(1);
        let main = commits(&repo, "main", &early[9], 50, &mut clock).await?;
        let (keep, tip) = (early[0].id(), main[49].id());
        let plan = plan_for(&repo, &[keep, tip]).await?;
        assert_eq!(plan.removal.runs.len(), 1);

        let late =
            snapshot(&repo.am, Some(keep), early[0].data.generation + 1, late_id_time)
                .await?;
        assert!(early[9].id() < late.id() && late.id() < main[0].id());
        repo.change(detached(&late, keep)).await?;
        // more commits push the late entry into the tree
        let more = commits(&repo, "main", &main[49], 30, &mut clock).await?;
        let before = repo.latest();
        assert!(!before.data.snapshots.contains_key(late.id()), "in the tree");

        let (after, _) = changed(&repo, RepoEdit::Expire(Arc::new(plan))).await?;
        let left = parents(&repo, &after).await?;
        assert_eq!(left.get(late.id()), Some(&Some(keep.clone())));
        assert_eq!(left.len(), 4 + more.len());
        assert!(!left.contains_key(early[5].id()) && !left.contains_key(main[5].id()));
        Ok(())
    }

    /// The retry after a lost race writes no snapshot tree page again when the tree
    /// is the one of the first attempt.
    #[tokio_test]
    async fn a_retried_expiration_reuses_its_pages() -> TestResult {
        let repo = repo(&small_marks()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 60, &mut clock).await?;
        // a tree with pages left to rewrite: every other one of the first 30 is kept
        let seeds: Vec<&SnapshotId> =
            main[..30].iter().step_by(2).chain([&main[59]]).map(|s| s.id()).collect();
        let plan = plan_for(&repo, &seeds).await?;

        let rival = rival_change(repo.rival(), tag("theirs", main[59].id()));
        repo.hooks.set_rival(rival, 1);
        repo.hooks.take();
        let after = repo.change(RepoEdit::Expire(Arc::new(plan))).await?;
        let op = after.data.ops[&after.n].update_type.clone();
        assert_eq!(op, UpdateType::ExpirationRanUpdate);
        assert!(after.data.tags.contains_key("theirs"));
        assert_eq!(parents(&repo, &after).await?.len(), 17);
        assert!(after.data.snapshot_tree.height >= 1);

        let log = repo.hooks.take();
        let (first, retry) = attempts(&log);
        assert!(!tree_pages(first).is_empty());
        // the first attempt's pages serve the retry
        assert!(tree_pages(retry).is_empty(), "the retry wrote pages: {log:?}");
        let versions =
            log.iter().filter(|l| l.starts_with("CREATE catalog/roots/")).count();
        assert_eq!(versions, 2);
        Ok(())
    }

    /// The requests of a change that lost one race: up to and including the first
    /// attempt's write of its version, and the rest.
    fn attempts(log: &[String]) -> (&[String], &[String]) {
        let lost = log
            .iter()
            .position(|l| l.starts_with("CREATE catalog/roots/"))
            .expect("a first attempt");
        log.split_at(lost + 1)
    }

    /// The snapshot tree pages among `requests`.
    fn tree_pages(requests: &[String]) -> Vec<&String> {
        requests.iter().filter(|l| l.starts_with("PUT catalog/snapshots/")).collect()
    }

    /// The retry after a lost race applies the plan again when the race moved the
    /// snapshot tree: the first attempt's tree lacks what the rival flushed.
    #[tokio_test]
    async fn a_retried_expiration_on_a_new_tree_writes_it_again() -> TestResult {
        let repo = repo(&small_marks()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 60, &mut clock).await?;
        let tip = &main[59];
        repo.change(create_branch("side", tip.id())).await?;
        // the rival's commits, written before the race and registered during it
        let mut side = Vec::new();
        let mut parent = Arc::clone(tip);
        for _ in 0..30 {
            clock += TimeDelta::milliseconds(1);
            let snap =
                snapshot(&repo.am, Some(parent.id()), parent.data.generation + 1, clock)
                    .await?;
            side.push(Arc::clone(&snap));
            parent = snap;
        }
        let seeds: Vec<&SnapshotId> =
            main[..30].iter().step_by(2).chain([tip]).map(|s| s.id()).collect();
        let plan = plan_for(&repo, &seeds).await?;
        let tree_before = repo.latest().data.snapshot_tree.clone();

        let (rival, chain) = (repo.rival(), side.clone());
        let tip_id = tip.id().clone();
        let commits_on_side: Rival = Arc::new(move || {
            let (rival, chain, tip_id) =
                (Arc::clone(&rival), chain.clone(), tip_id.clone());
            Box::pin(async move {
                let mut expected = tip_id;
                for snap in chain {
                    rival
                        .update_repo_info_v3(
                            &RepoUpdateRetryConfig::default(),
                            &commit(&snap, "side", &expected),
                        )
                        .await
                        .expect("the rival's commit");
                    expected = snap.id().clone();
                }
            })
        });
        repo.hooks.set_rival(commits_on_side, 1);
        repo.hooks.take();
        // each version the rival wrote costs one attempt
        let no_backoff = RepoUpdateRetryConfig {
            default: Some(RetriesSettings {
                max_tries: NonZeroU16::new(100),
                initial_backoff_ms: Some(0),
                max_backoff_ms: Some(0),
            }),
        };
        let after = repo
            .am
            .update_repo_info_v3(&no_backoff, &RepoEdit::Expire(Arc::new(plan)))
            .await?;
        assert_eq!(after.data.ops[&after.n].update_type, UpdateType::ExpirationRanUpdate);
        let log = repo.hooks.take();

        // the rival moved entries into the tree
        let raced = repo.rival().fetch_repo_info_v3().await?;
        assert_ne!(raced.data.snapshot_tree, tree_before);
        // and they survive the expiration, links and all
        let left = parents(&repo, &after).await?;
        let mut expected_parent = tip.id().clone();
        for snap in &side {
            assert_eq!(left.get(snap.id()), Some(&Some(expected_parent.clone())));
            expected_parent = snap.id().clone();
        }
        assert_eq!(left.len(), 17 + side.len());
        assert!(side.iter().any(|snap| !after.data.snapshots.contains_key(snap.id())));
        let (first, retry) = attempts(&log);
        assert!(!tree_pages(first).is_empty());
        assert!(!tree_pages(retry).is_empty(), "the retry wrote no page: {log:?}");
        Ok(())
    }

    /// What a GC that keeps `live` and their ancestors removes, planned on the
    /// latest version.
    async fn removal_for(
        repo: &Repo,
        live: &[&SnapshotId],
    ) -> Result<Removal, Box<dyn Error>> {
        let info = repo.latest();
        let mut entries = Entries::default();
        {
            let mut scan = pin!(all_entries(Arc::clone(&repo.am), &info.data));
            while let Some((id, entry)) = scan.try_next().await? {
                entries.push(id, &entry, false);
            }
        }
        let (graph, _) = entries.resolve()?;
        let roots: Vec<u32> =
            live.iter().map(|id| graph.row_of(id).expect("an entry")).collect();
        let removed: Vec<bool> = graph.reached(roots).iter().map(|live| !live).collect();
        let (removed, runs) = runs_of(&graph, &removed);
        Ok(Removal { scanned_at: info.n, removed, runs })
    }

    #[tokio_test]
    async fn a_gc_removes_entries_from_the_repo_info_and_from_the_tree() -> TestResult {
        let repo = repo(&small_marks()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 60, &mut clock).await?;
        repo.change(reset("main", main[9].id(), None)).await?;
        let before = repo.latest();
        assert!(
            !before.data.snapshots.contains_key(main[20].id()),
            "an entry of the tree"
        );
        assert!(
            before.data.snapshots.contains_key(main[57].id()),
            "an entry of the repo info"
        );
        let kept: Vec<&SnapshotId> =
            main[..10].iter().map(|s| s.id()).chain([repo.first.id()]).collect();
        let kept_before: BTreeMap<SnapshotId, Option<SnapshotId>> =
            parents(&repo, &before)
                .await?
                .into_iter()
                .filter(|(id, _)| kept.contains(&id))
                .collect();

        let removal = removal_for(&repo, &[main[9].id()]).await?;
        assert_eq!(removal.removed.len(), 50);
        assert_eq!(removal.runs.len(), 1);
        let (after, op) =
            changed(&repo, RepoEdit::RemoveSnapshots(Arc::new(removal))).await?;
        assert_eq!(op, UpdateType::GCRanUpdate);
        // the first snapshot and main[0..=9] stay, with the links they had
        let left = parents(&repo, &after).await?;
        assert_eq!(left.len(), 11);
        assert_eq!(left, kept_before);
        Ok(())
    }

    #[tokio_test]
    async fn a_gc_needs_its_flag() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 2, &mut clock).await?;
        let flag =
            RepoEdit::SetFeatureFlag { id: GARBAGE_COLLECTION_FLAG, value: Some(false) };
        repo.change(flag).await?;
        let removal = removal_for(&repo, &[main[1].id()]).await?;
        let kind = fails(&repo, RepoEdit::RemoveSnapshots(Arc::new(removal))).await;
        assert!(is_flag_disabled(&kind));
        Ok(())
    }

    #[tokio_test]
    async fn a_gc_plan_is_checked_against_the_changes_since_its_scan() -> TestResult {
        /// `main` with four commits, reset to the second: the plan removes the last two.
        async fn planned(
            repo: &Repo,
        ) -> Result<(Vec<Arc<SnapshotV3>>, Removal), Box<dyn Error>> {
            let mut clock = Utc::now().trunc_subsecs(3);
            let main = commits(repo, "main", &repo.first, 4, &mut clock).await?;
            repo.change(reset("main", main[1].id(), None)).await?;
            let removal = removal_for(repo, &[main[1].id()]).await?;
            assert_eq!(removal.removed, [main[2].id().clone(), main[3].id().clone()]);
            Ok((main, removal))
        }

        // it holds over a commit on a kept snapshot, and keeps the new entry, and over
        // refs onto kept snapshots
        let holds = repo(&Ic3Config::default()).await?;
        let (main, removal) = planned(&holds).await?;
        let next = child(&holds.am, &main[1]).await?;
        holds.change(commit(&next, "main", main[1].id())).await?;
        holds.change(create_tag("t", main[0].id())).await?;
        holds.change(create_branch("b", main[1].id())).await?;
        holds.change(reset("b", main[0].id(), None)).await?;
        holds.change(set_metadata("k", 1)).await?;
        let (after, op) =
            changed(&holds, RepoEdit::RemoveSnapshots(Arc::new(removal))).await?;
        assert_eq!(op, UpdateType::GCRanUpdate);
        let left = parents(&holds, &after).await?;
        assert_eq!(left.len(), 4);
        assert_eq!(left[next.id()], Some(main[1].id().clone()));
        assert_eq!(after.data.tags["t"], *main[0].id());
        assert_eq!(after.data.branches["b"], *main[0].id());

        let mut held = Vec::new();
        for row in ["branch", "tag", "reset", "child", "expiration"] {
            let repo = repo(&Ic3Config::default()).await?;
            let (main, removal) = planned(&repo).await?;
            match row {
                "branch" => {
                    repo.change(create_branch("b", main[3].id())).await?;
                }
                "tag" => {
                    repo.change(create_tag("t", main[2].id())).await?;
                }
                "reset" => {
                    repo.change(create_branch("b", main[1].id())).await?;
                    repo.change(reset("b", main[3].id(), None)).await?;
                }
                "child" => {
                    let on_removed = child(&repo.am, &main[3]).await?;
                    repo.change(detached(&on_removed, main[3].id())).await?;
                }
                // an expiration that releases nothing
                _ => {
                    let all: Vec<&SnapshotId> = main.iter().map(|s| s.id()).collect();
                    let other = plan_for(&repo, &all).await?;
                    assert!(other.removal.removed.is_empty());
                    repo.change(RepoEdit::Expire(Arc::new(other))).await?;
                }
            }
            if !is_start_over(&repo, RepoEdit::RemoveSnapshots(Arc::new(removal))).await {
                held.push(row);
            }
        }
        assert!(held.is_empty(), "the plan held over {held:?}");
        Ok(())
    }

    fn squash_on(
        snap: &SnapshotV3,
        branch: &str,
        tip: &SnapshotId,
        onto: &SnapshotId,
    ) -> RepoEdit {
        let target = SnapshotTarget::Squash {
            name: branch.to_string(),
            expected_tip: tip.clone(),
            onto: onto.clone(),
        };
        let flags = [
            CommitFlag { id: COMMIT_FLAG, noun: None },
            CommitFlag { id: SQUASH_FLAG, noun: None },
        ];
        RepoEdit::AddSnapshot(NewSnapshot::new(snap, None, target, &flags))
    }

    /// A snapshot to replace the commits after `onto`, above `tip`.
    async fn squashed(
        repo: &Repo,
        onto: &SnapshotV3,
        tip: &SnapshotV3,
    ) -> Result<Arc<SnapshotV3>, Box<dyn Error>> {
        Ok(snapshot(
            &repo.am,
            Some(onto.id()),
            tip.data.generation + 1,
            Utc::now().trunc_subsecs(6),
        )
        .await?)
    }

    /// `info` with `change` applied to the entry of `id`.
    fn with_entry(
        info: &RepoInfoV3,
        id: &SnapshotId,
        change: impl FnOnce(&mut SnapshotEntry),
    ) -> Result<RepoInfoV3, Box<dyn Error>> {
        let mut data = info.data.clone();
        change(data.snapshots.get_mut(id).ok_or("an entry")?);
        Ok(RepoInfoV3 { n: info.n, data })
    }

    async fn applied(
        repo: &Repo,
        base: &RepoInfoV3,
        edit: &RepoEdit,
    ) -> RepositoryResult<RepoInfoData> {
        apply(&repo.am, base, edit, Utc::now().trunc_subsecs(6), &mut EditMemo::default())
            .await
    }

    // ic[verify squash.result.one-commit]
    // ic[verify squash.result.parent]
    // ic[verify squash.concurrent.atomic]
    // ic[verify squash.ops-log.update]
    #[tokio_test]
    async fn a_squash_adds_one_entry_and_moves_the_branch() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 3, &mut clock).await?;
        let (m, t3) = (repo.first.id(), main[2].id());
        let before = repo.latest();
        let q = squashed(&repo, &repo.first, &main[2]).await?;

        let (after, op) = changed(&repo, squash_on(&q, "main", t3, m)).await?;
        assert_eq!(after.data.branches["main"], *q.id());
        assert_eq!(after.data.snapshots[q.id()].parent_id.as_ref(), Some(m));
        assert_eq!(after.data.snapshots.len(), before.data.snapshots.len() + 1);
        assert_eq!(
            op,
            UpdateType::CommitsSquashedUpdate {
                branch: "main".to_string(),
                previous_snap_id: t3.clone(),
                new_snap_id: q.id().clone(),
                onto_snap_id: m.clone(),
            }
        );
        Ok(())
    }

    // ic[verify squash.old.entries-kept]
    // ic[verify squash.old.refs-kept]
    #[tokio_test]
    async fn a_squash_keeps_the_other_entries_and_refs() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 3, &mut clock).await?;
        repo.change(create_tag("t", main[1].id())).await?;
        repo.change(create_branch("dev", main[0].id())).await?;
        let before = repo.latest();
        let q = squashed(&repo, &repo.first, &main[2]).await?;

        let (after, _) =
            changed(&repo, squash_on(&q, "main", main[2].id(), repo.first.id())).await?;
        for id in [repo.first.id(), main[0].id(), main[1].id(), main[2].id()] {
            assert_eq!(after.data.snapshots[id], before.data.snapshots[id]);
        }
        assert_eq!(after.data.tags, before.data.tags);
        assert_eq!(after.data.branches["dev"], *main[0].id());
        assert_eq!(after.data.tags["t"], *main[1].id());
        Ok(())
    }

    // ic[verify squash.links.merge-source]
    // ic[verify squash.links.merged-ancestors]
    // ic[verify squash.links.history-mark]
    // ic[verify squash.links.lower-generation]
    #[tokio_test]
    async fn a_squash_takes_the_merge_links_of_its_series() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 7, &mut clock).await?;
        let mut side = Vec::new();
        let mut parent = Arc::clone(&repo.first);
        for _ in 0..5 {
            let snap = child(&repo.am, &parent).await?;
            repo.change(detached(&snap, parent.id())).await?;
            side.push(Arc::clone(&snap));
            parent = snap;
        }
        // the example of the spec: X merges S3 and Y merges S5
        let (x, y, tip) = (main[3].id(), main[5].id(), main[6].id());
        let (s3, s5) = (side[2].id().clone(), side[4].id().clone());
        let base = repo.latest();
        let base = with_entry(&base, x, |e| e.merge_source = Some(s3.clone()))?;
        let base = with_entry(&base, y, |e| e.merge_source = Some(s5.clone()))?;
        let q = squashed(&repo, &repo.first, &main[6]).await?;
        let edit = squash_on(&q, "main", tip, repo.first.id());

        let next = applied(&repo, &base, &edit).await?;
        let entry = &next.snapshots[q.id()];
        assert_eq!(entry.merge_source.as_ref(), Some(&s5));
        assert_eq!(entry.merged_ancestors, std::slice::from_ref(&s3));
        assert!(!entry.history_may_be_missing);

        let marked =
            with_entry(&base, main[0].id(), |e| e.history_may_be_missing = true)?;
        let next = applied(&repo, &marked, &edit).await?;
        assert!(next.snapshots[q.id()].history_may_be_missing);

        for link in [&s3, &s5] {
            assert!(next.snapshots[link].generation < next.snapshots[q.id()].generation);
        }
        Ok(())
    }

    // ic[verify squash.series.one]
    #[tokio_test]
    async fn a_squash_of_one_commit_gives_the_entry_of_an_amend() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 2, &mut clock).await?;
        let mut side = Vec::new();
        for _ in 0..3 {
            let snap = child(&repo.am, &repo.first).await?;
            repo.change(detached(&snap, repo.first.id())).await?;
            side.push(snap.id().clone());
        }
        let (source, mut ancestors) =
            (side[0].clone(), vec![side[1].clone(), side[2].clone()]);
        ancestors.sort();
        let (onto, tip) = (&main[0], &main[1]);
        let plain = repo.latest();
        let loaded = with_entry(&plain, tip.id(), |e| {
            e.merge_source = Some(source.clone());
            e.merged_ancestors = ancestors.clone();
            e.history_may_be_missing = true;
        })?;
        let q = squashed(&repo, onto, tip).await?;

        let cases = [
            (plain.as_ref(), None, Vec::new(), false),
            (&loaded, Some(&source), ancestors.clone(), true),
        ];
        for (base, merge_source, merged_ancestors, marked) in cases {
            let amend_edit = on_branch(&q, "main", tip.id(), CommitMethod::Amend, None);
            let squash_edit = squash_on(&q, "main", tip.id(), onto.id());
            let by_amend = applied(&repo, base, &amend_edit).await?;
            let by_squash = applied(&repo, base, &squash_edit).await?;
            assert_eq!(by_amend.snapshots[q.id()], by_squash.snapshots[q.id()]);
            let entry = &by_squash.snapshots[q.id()];
            assert_eq!(entry.parent_id.as_ref(), Some(onto.id()));
            assert_eq!(entry.merge_source.as_ref(), merge_source);
            assert_eq!(entry.merged_ancestors, merged_ancestors);
            assert_eq!(entry.history_may_be_missing, marked);
        }
        Ok(())
    }

    // ic[verify squash.concurrent.tip-moved]
    #[tokio_test]
    async fn a_squash_fails_when_the_tip_moved() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 3, &mut clock).await?;
        let q = squashed(&repo, &repo.first, &main[1]).await?;

        let kind =
            fails(&repo, squash_on(&q, "main", main[1].id(), repo.first.id())).await;
        assert!(
            matches!(
                &kind,
                RepositoryErrorKind::Conflict { expected_parent, actual_parent }
                    if expected_parent.as_ref() == Some(main[1].id())
                        && actual_parent.as_ref() == Some(main[2].id())
            ),
            "{kind:?}"
        );
        Ok(())
    }

    // ic[verify squash.onto.ancestor]
    // ic[verify squash.errors.onto-invalid]
    // ic[verify squash.concurrent.onto-lost]
    #[tokio_test]
    async fn a_squash_refuses_an_onto_that_is_not_below_the_tip() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 3, &mut clock).await?;
        repo.change(create_branch("dev", repo.first.id())).await?;
        let dev = commits(&repo, "dev", &repo.first, 1, &mut clock).await?;
        let side = child(&repo.am, &repo.first).await?;
        repo.change(detached(&side, repo.first.id())).await?;
        // X merges the side snapshot, so that it is reached only through a merge source
        let base = repo.latest();
        let base = with_entry(&base, main[1].id(), |e| {
            e.merge_source = Some(side.id().clone());
        })?;
        let tip = &main[2];
        let q = squashed(&repo, &repo.first, tip).await?;

        for onto in [tip.id(), dev[0].id(), side.id()] {
            let edit = squash_on(&q, "main", tip.id(), onto);
            let kind =
                applied(&repo, &base, &edit).await.expect_err("an invalid onto").kind;
            assert!(
                matches!(
                    &kind,
                    RepositoryErrorKind::InvalidSquashOnto { branch, onto: o }
                        if branch == "main" && o == onto
                ),
                "{kind:?}"
            );
        }
        Ok(())
    }

    // ic[verify squash.errors.onto-not-found]
    #[tokio_test]
    async fn a_squash_refuses_an_onto_without_an_entry() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 2, &mut clock).await?;
        let q = squashed(&repo, &repo.first, &main[1]).await?;
        let unknown = new_snapshot_id(Utc::now())?;

        let kind = fails(&repo, squash_on(&q, "main", main[1].id(), &unknown)).await;
        assert!(is_not_found(&kind), "{kind:?}");
        Ok(())
    }

    // ic[verify squash.onto.ancestor]
    #[tokio_test]
    async fn a_squash_reads_a_series_from_the_snapshot_tree() -> TestResult {
        let repo = repo(&small_marks()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 30, &mut clock).await?;
        let before = repo.latest();
        assert!(
            !before.data.snapshots.contains_key(main[0].id()),
            "an entry of the tree"
        );
        let (onto, tip) = (&main[0], &main[29]);
        let q = squashed(&repo, onto, tip).await?;

        let (after, _) =
            changed(&repo, squash_on(&q, "main", tip.id(), onto.id())).await?;
        assert_eq!(after.data.snapshots[q.id()].parent_id.as_ref(), Some(onto.id()));
        Ok(())
    }

    // ic[verify squash.flags.checked]
    #[tokio_test]
    async fn a_squash_needs_its_flags() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 2, &mut clock).await?;
        let q = squashed(&repo, &repo.first, &main[1]).await?;
        let edit = squash_on(&q, "main", main[1].id(), repo.first.id());
        let set = |id, value| RepoEdit::SetFeatureFlag { id, value };

        for flag in [SQUASH_FLAG, COMMIT_FLAG] {
            repo.change(set(flag, Some(false))).await?;
            assert!(is_flag_disabled(&fails(&repo, edit.clone()).await), "{flag}");
            repo.change(set(flag, None)).await?;
        }
        repo.change(set(AMEND_FLAG, Some(false))).await?;
        changed(&repo, edit).await?;
        Ok(())
    }

    // ic[verify squash.concurrent.retry]
    #[tokio_test]
    async fn a_squash_holds_on_a_newer_repo_info() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 3, &mut clock).await?;
        let q = squashed(&repo, &repo.first, &main[2]).await?;
        let edit = squash_on(&q, "main", main[2].id(), repo.first.id());

        repo.hooks.set_rival(
            rival_change(repo.rival(), create_tag("theirs", repo.first.id())),
            1,
        );
        let info = repo.change(edit).await?;
        assert!(info.data.tags.contains_key("theirs"));
        assert_eq!(info.data.branches["main"], *q.id());
        Ok(())
    }

    // ic[verify squash.concurrent.onto-lost]
    #[tokio_test]
    async fn a_squash_fails_when_an_expiration_released_onto() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(&repo, "main", &repo.first, 5, &mut clock).await?;
        let (onto, tip) = (&main[0], &main[4]);
        let q = squashed(&repo, onto, tip).await?;
        let edit = squash_on(&q, "main", tip.id(), onto.id());

        let plan = plan_for(&repo, &[tip.id()]).await?;
        assert!(plan.removal.removed.contains(onto.id()));
        repo.change(RepoEdit::Expire(Arc::new(plan))).await?;
        let kind = fails(&repo, edit).await;
        assert!(is_not_found(&kind), "{kind:?}");
        assert_eq!(repo.latest().data.branches["main"], *tip.id());
        Ok(())
    }

    /// `count` commits on `main`, and a removal plan made while `main` is at the first
    /// one. `main` is at the last commit again on return; the plan removes that commit.
    async fn gc_plan_for_a_reset_tip(
        repo: &Repo,
        count: usize,
    ) -> Result<(Vec<Arc<SnapshotV3>>, Removal), Box<dyn Error>> {
        let mut clock = Utc::now().trunc_subsecs(3);
        let main = commits(repo, "main", &repo.first, count, &mut clock).await?;
        repo.change(reset("main", main[0].id(), None)).await?;
        let removal = removal_for(repo, &[main[0].id()]).await?;
        assert_eq!(removal.removed.len(), count - 1);
        repo.change(reset("main", main[count - 1].id(), None)).await?;
        Ok((main, removal))
    }

    #[tokio_test]
    async fn a_removal_starts_over_when_a_squash_replaces_a_removed_tip() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let (main, removal) = gc_plan_for_a_reset_tip(&repo, 3).await?;
        let (onto, tip) = (&repo.first, &main[2]);
        let q = squashed(&repo, onto, tip).await?;
        repo.change(squash_on(&q, "main", tip.id(), onto.id())).await?;
        assert!(is_start_over(&repo, RepoEdit::RemoveSnapshots(Arc::new(removal))).await);
        Ok(())
    }

    #[tokio_test]
    async fn a_removal_starts_over_when_an_amend_replaces_a_removed_tip() -> TestResult {
        let repo = repo(&Ic3Config::default()).await?;
        let (main, removal) = gc_plan_for_a_reset_tip(&repo, 2).await?;
        let tip = &main[1];
        let amended = squashed(&repo, &main[0], tip).await?;
        repo.change(on_branch(&amended, "main", tip.id(), CommitMethod::Amend, None))
            .await?;
        assert!(is_start_over(&repo, RepoEdit::RemoveSnapshots(Arc::new(removal))).await);
        Ok(())
    }
}
