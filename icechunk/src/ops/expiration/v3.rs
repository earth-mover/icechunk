//! Expiration on spec version 3.

use std::{
    collections::{BTreeMap, HashSet},
    pin::pin,
    sync::Arc,
};

use chrono::{DateTime, Utc};
use futures::TryStreamExt as _;
use icechunk_types::error::ICResultCtxExt as _;
use tracing::{info, instrument};

use super::{ExpireResult, ExpiredRefAction};
use crate::{
    asset_manager::AssetManager,
    config::RepoUpdateRetryConfig,
    feature_flags::{
        DELETE_BRANCH_FLAG, DELETE_TAG_FLAG, raise_if_feature_flag_disabled,
    },
    format::{
        SnapshotId,
        v3::repo_info::{RepoInfoData, SnapshotEntry},
    },
    ic3::catalog::{
        edit::{ExpirePlan, Removal, RepoEdit},
        snapshots::{SnapshotTable, all_entries},
        squash::{Entries, Squashed, squash},
    },
    ops::{GCError, GCResult, retry_on_repo_info_update},
    refs::Ref,
};

/// Scans, plans and makes the change. Starts over from the scan when a change that
/// landed in between breaks the plan.
pub(super) async fn expire(
    asset_manager: Arc<AssetManager>,
    older_than: DateTime<Utc>,
    expired_branches: ExpiredRefAction,
    expired_tags: ExpiredRefAction,
    repo_update_retries: &RepoUpdateRetryConfig,
) -> GCResult<ExpireResult> {
    retry_on_repo_info_update(repo_update_retries, "expire", async || {
        one_attempt(
            Arc::clone(&asset_manager),
            older_than,
            expired_branches,
            expired_tags,
            repo_update_retries,
        )
        .await
    })
    .await
}

#[instrument(skip(asset_manager, repo_update_retries))]
async fn one_attempt(
    asset_manager: Arc<AssetManager>,
    older_than: DateTime<Utc>,
    expired_branches: ExpiredRefAction,
    expired_tags: ExpiredRefAction,
    repo_update_retries: &RepoUpdateRetryConfig,
) -> GCResult<ExpireResult> {
    info!("Expiration started");
    let info = asset_manager.fetch_current_repo_info_v3().await?;
    let data = &info.data;
    check_delete_flags(&asset_manager, data, older_than, expired_branches, expired_tags)
        .await?;

    // the snapshots refs make seeds: main's tip always, the others unless the refs
    // on expired snapshots are deleted
    let mut seeds_by_ref: HashSet<&SnapshotId> = HashSet::new();
    seeds_by_ref.extend(data.branches.get(Ref::DEFAULT_BRANCH));
    if expired_branches == ExpiredRefAction::Ignore {
        seeds_by_ref.extend(data.branches.values());
    }
    if expired_tags == ExpiredRefAction::Ignore {
        seeds_by_ref.extend(data.tags.values());
    }
    let pointed: HashSet<&SnapshotId> =
        data.branches.values().chain(data.tags.values()).collect();

    let mut entries = Entries::default();
    let mut expired_and_pointed: HashSet<SnapshotId> = HashSet::new();
    {
        let mut scan = pin!(all_entries(Arc::clone(&asset_manager), data));
        while let Some((id, entry)) = scan.try_next().await? {
            let expired = is_expired(&entry, older_than);
            let seed = !expired || seeds_by_ref.contains(&id);
            if expired && pointed.contains(&id) {
                expired_and_pointed.insert(id.clone());
            }
            entries.push(id, &entry, seed);
        }
    }
    info!(snapshots = entries.len(), "Snapshot entries scanned");
    let (graph, seed) = entries.resolve()?;
    let Squashed { released, runs, edited, kept_as_merge_base } = squash(&graph, &seed)?;

    let delete_branches = refs_to_delete(
        &data.branches,
        expired_branches,
        &expired_and_pointed,
        Some(Ref::DEFAULT_BRANCH),
    );
    let delete_tags =
        refs_to_delete(&data.tags, expired_tags, &expired_and_pointed, None);

    let result = ExpireResult {
        released_snapshots: released.iter().cloned().collect(),
        edited_snapshots: edited.iter().map(|(id, _)| id.clone()).collect(),
        deleted_refs: delete_branches
            .keys()
            .map(|name| Ref::Branch(name.clone()))
            .chain(delete_tags.keys().map(|name| Ref::Tag(name.clone())))
            .collect(),
        kept_as_merge_base: kept_as_merge_base.into_iter().collect(),
    };
    let plan = ExpirePlan {
        removal: Removal { scanned_at: info.n, removed: released, runs },
        edited,
        delete_branches,
        delete_tags,
    };
    asset_manager
        .update_repo_info_v3(repo_update_retries, &RepoEdit::Expire(Arc::new(plan)))
        .await?;
    info!(
        released = result.released_snapshots.len(),
        edited = result.edited_snapshots.len(),
        kept_as_merge_base = result.kept_as_merge_base.len(),
        deleted_refs = result.deleted_refs.len(),
        "Expiration done"
    );
    Ok(result)
}

fn is_expired(entry: &SnapshotEntry, older_than: DateTime<Utc>) -> bool {
    entry.flushed_at < older_than && entry.parent_id.is_some()
}

/// Refuses before the scan when a ref on an expired snapshot would be deleted with
/// its flag off. Reads only the entries of the refs that need it.
async fn check_delete_flags(
    asset_manager: &Arc<AssetManager>,
    data: &RepoInfoData,
    older_than: DateTime<Utc>,
    expired_branches: ExpiredRefAction,
    expired_tags: ExpiredRefAction,
) -> GCResult<()> {
    let mut table = SnapshotTable::new(Arc::clone(asset_manager), data);
    let kinds = [
        (
            &data.branches,
            expired_branches,
            Some(Ref::DEFAULT_BRANCH),
            DELETE_BRANCH_FLAG,
            "branch delete",
        ),
        (&data.tags, expired_tags, None, DELETE_TAG_FLAG, "tag delete"),
    ];
    for (refs, action, keep, flag, description) in kinds {
        let allowed = raise_if_feature_flag_disabled(data, flag, description).inject();
        if action == ExpiredRefAction::Ignore || allowed.is_ok() {
            continue;
        }
        for (name, target) in refs {
            if Some(name.as_str()) != keep
                && is_expired(&table.expect(target).await?, older_than)
            {
                return allowed.map_err(GCError::Repository);
            }
        }
    }
    Ok(())
}

/// The refs on an expired snapshot, with their targets; none with `Ignore`, and
/// never `keep`.
fn refs_to_delete(
    refs: &BTreeMap<String, SnapshotId>,
    action: ExpiredRefAction,
    expired: &HashSet<SnapshotId>,
    keep: Option<&str>,
) -> BTreeMap<String, SnapshotId> {
    if action == ExpiredRefAction::Ignore {
        return BTreeMap::new();
    }
    refs.iter()
        .filter(|(name, target)| Some(name.as_str()) != keep && expired.contains(*target))
        .map(|(name, target)| (name.clone(), target.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        sync::{Arc, Mutex, atomic::Ordering},
        time::Duration,
    };

    use bytes::Bytes;
    use chrono::{DateTime, SubsecRound as _, Utc};
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;

    use crate::{
        Repository, Storage,
        config::Freshness,
        format::{
            IcechunkFormatErrorKind, Path, SnapshotId, format_constants::SpecVersionBin,
            repo_info::UpdateType,
        },
        ic3::{
            catalog::{
                edit::{EditMemo, RepoEdit, apply},
                store::{self, Committed},
            },
            test_utils::{put_recent, recent_bytes},
        },
        new_in_memory_storage,
        ops::{
            GCError,
            expiration::{ExpireResult, ExpiredRefAction, expire},
            testing::{fast_repo_update_retries, rival_asset_manager, rival_commits},
        },
        refs::Ref,
        repository::{MergeOptions, MergeOutcome, RepositoryErrorKind, VersionInfo},
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    async fn new_repo() -> TestResult<Repository> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        Ok(Repository::create(storage).spec_version(SpecVersionBin::V3).execute().await?)
    }

    async fn commit_group(
        repo: &Repository,
        branch: &str,
        name: &str,
    ) -> TestResult<SnapshotId> {
        let mut session = repo.writable_session(branch).await?;
        let meta = br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#;
        session
            .add_group(
                Path::try_from(format!("/{name}").as_str())?,
                Bytes::from_static(meta),
            )
            .await?;
        Ok(session.commit(name).execute().await?)
    }

    /// A time after the commits so far and before the next ones.
    async fn now_between_commits() -> DateTime<Utc> {
        tokio::time::sleep(Duration::from_millis(2)).await;
        let now = Utc::now();
        tokio::time::sleep(Duration::from_millis(2)).await;
        now
    }

    async fn messages(
        repo: &Repository,
        version: VersionInfo,
    ) -> TestResult<Vec<String>> {
        Ok(repo
            .ancestry(&version)
            .await?
            .map_ok(|info| info.message)
            .try_collect()
            .await?)
    }

    async fn run(
        repo: &Repository,
        older_than: DateTime<Utc>,
        branches: ExpiredRefAction,
        tags: ExpiredRefAction,
    ) -> TestResult<ExpireResult> {
        Ok(expire(
            Arc::clone(repo.asset_manager()),
            older_than,
            branches,
            tags,
            &Default::default(),
            100,
        )
        .await?)
    }

    fn set(ids: &[&SnapshotId]) -> HashSet<SnapshotId> {
        ids.iter().map(|id| (*id).clone()).collect()
    }

    async fn ops(repo: &Repository) -> TestResult<Vec<UpdateType>> {
        let (ops, _) = repo.ops_log().await?;
        Ok(ops.map_ok(|(_, op, _)| op).try_collect().await?)
    }

    const INITIAL: &str = "Repository initialized";

    #[tokio_test]
    async fn a_linear_history_is_cut_at_the_cutoff() -> TestResult {
        let repo = new_repo().await?;
        let a = commit_group(&repo, "main", "a").await?;
        let b = commit_group(&repo, "main", "b").await?;
        let cutoff = now_between_commits().await;
        let c = commit_group(&repo, "main", "c").await?;

        let ignore = ExpiredRefAction::Ignore;
        let result = run(&repo, cutoff, ignore, ignore).await?;
        assert_eq!(result.released_snapshots, set(&[&a, &b]));
        assert_eq!(result.edited_snapshots, set(&[&c]));
        assert!(result.deleted_refs.is_empty() && result.kept_as_merge_base.is_empty());
        let main = VersionInfo::BranchTipRef("main".to_string());
        assert_eq!(messages(&repo, main).await?, ["c", INITIAL]);
        assert!(repo.lookup_snapshot(&a).await.is_err());

        // the change is recorded, also when nothing is released
        let again = run(&repo, cutoff, ignore, ignore).await?;
        assert_eq!(again, ExpireResult::default());
        let ops = ops(&repo).await?;
        assert_eq!(
            ops[..2],
            [UpdateType::ExpirationRanUpdate, UpdateType::ExpirationRanUpdate]
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_stale_recent_doesnt_hide_newer_commits_from_expiration() -> TestResult {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let a = commit_group(&repo, "main", "a").await?;
        let b = commit_group(&repo, "main", "b").await?;
        let stale = recent_bytes(storage.as_ref()).await?;
        let c = commit_group(&repo, "main", "c").await?;
        put_recent(storage.as_ref(), stale).await?;
        let recent = Repository::open(Arc::clone(&storage))
            .freshness(Freshness::Recent)
            .execute()
            .await?;
        assert_eq!(recent.lookup_branch("main").await?, b);
        let cutoff = now_between_commits().await;

        // not through `ops::expiration`, whose checks read the current version first
        let ignore = ExpiredRefAction::Ignore;
        let am = Arc::clone(recent.asset_manager());
        let result =
            super::expire(am, cutoff, ignore, ignore, &Default::default()).await?;
        assert_eq!(result.released_snapshots, set(&[&a, &b]));
        assert_eq!(result.edited_snapshots, set(&[&c]));
        let current = Repository::open(storage).execute().await?;
        let main = VersionInfo::BranchTipRef("main".to_string());
        assert_eq!(messages(&current, main).await?, ["c", INITIAL]);
        Ok(())
    }

    #[tokio_test]
    async fn refs_on_expired_snapshots_are_kept_or_deleted() -> TestResult {
        let repo = new_repo().await?;
        let a = commit_group(&repo, "main", "a").await?;
        let b = commit_group(&repo, "main", "b").await?;
        repo.create_branch("old", &a).await?;
        repo.create_tag("old-tag", &a).await?;
        let cutoff = now_between_commits().await;
        let c = commit_group(&repo, "main", "c").await?;
        repo.create_branch("new", &c).await?;
        repo.create_tag("new-tag", &c).await?;

        // kept: the refs make their snapshot a seed
        let (ignore, delete) = (ExpiredRefAction::Ignore, ExpiredRefAction::Delete);
        let result = run(&repo, cutoff, ignore, ignore).await?;
        assert_eq!(result.released_snapshots, set(&[&b]));
        // `a` keeps its parent, the first snapshot
        assert_eq!(result.edited_snapshots, set(&[&c]));
        let main = VersionInfo::BranchTipRef("main".to_string());
        assert_eq!(messages(&repo, main.clone()).await?, ["c", "a", INITIAL]);

        // deleted: only the refs on expired snapshots, never main
        let result = run(&repo, cutoff, delete, delete).await?;
        let deleted: HashSet<Ref> =
            [Ref::Branch("old".to_string()), Ref::Tag("old-tag".to_string())].into();
        assert_eq!(result.deleted_refs, deleted);
        assert_eq!(result.released_snapshots, set(&[&a]));
        assert_eq!(messages(&repo, main).await?, ["c", INITIAL]);
        let branches: Vec<String> = repo.list_branches().await?.into_iter().collect();
        assert_eq!(branches, ["main", "new"]);
        let tags: Vec<String> = repo.list_tags().await?.into_iter().collect();
        assert_eq!(tags, ["new-tag"]);
        assert!(repo.create_tag("old-tag", &c).await.is_err());
        Ok(())
    }

    #[tokio_test]
    async fn the_tip_of_main_is_kept_when_it_expired() -> TestResult {
        let repo = new_repo().await?;
        let a = commit_group(&repo, "main", "a").await?;
        let b = commit_group(&repo, "main", "b").await?;
        repo.create_branch("same", &b).await?;
        let cutoff = now_between_commits().await;

        let delete = ExpiredRefAction::Delete;
        let result = run(&repo, cutoff, delete, delete).await?;
        assert_eq!(result.released_snapshots, set(&[&a]));
        // the branch goes, its snapshot stays: it is the tip of main
        assert_eq!(result.deleted_refs, [Ref::Branch("same".to_string())].into());
        assert_eq!(repo.lookup_branch("main").await?, b);
        let main = VersionInfo::BranchTipRef("main".to_string());
        assert_eq!(messages(&repo, main).await?, ["b", INITIAL]);
        Ok(())
    }

    #[tokio_test]
    async fn a_diverged_branch_keeps_its_merge_base() -> TestResult {
        let repo = new_repo().await?;
        let a = commit_group(&repo, "main", "a").await?;
        let b = commit_group(&repo, "main", "b").await?;
        repo.create_branch("dev", &b).await?;
        let c = commit_group(&repo, "main", "c").await?;
        let d = commit_group(&repo, "dev", "d").await?;
        let cutoff = now_between_commits().await;
        let e = commit_group(&repo, "main", "e").await?;
        let f = commit_group(&repo, "dev", "f").await?;

        let ignore = ExpiredRefAction::Ignore;
        let result = run(&repo, cutoff, ignore, ignore).await?;
        assert_eq!(result.released_snapshots, set(&[&a, &c, &d]));
        assert_eq!(result.kept_as_merge_base, set(&[&b]));
        assert_eq!(result.edited_snapshots, set(&[&b, &e, &f]));
        let tip = |name: &str| VersionInfo::BranchTipRef(name.to_string());
        assert_eq!(messages(&repo, tip("main")).await?, ["e", "b", INITIAL]);
        assert_eq!(messages(&repo, tip("dev")).await?, ["f", "b", INITIAL]);
        Ok(())
    }

    /// Publishes the next version of the repo info with the entries of `ids` marked,
    /// as the upgrade leaves them, without running an upgrade.
    async fn mark_history_missing(repo: &Repository, ids: &[&SnapshotId]) -> TestResult {
        let am = repo.asset_manager();
        let base = am.fetch_repo_info_v3().await?;
        let edit = RepoEdit::SetMetadata {
            metadata: [("marked".to_string(), true.into())].into(),
            merge: true,
        };
        let now = Utc::now().trunc_subsecs(6);
        let mut next = apply(am, &base, &edit, now, &mut EditMemo::default()).await?;
        for id in ids {
            next.snapshots
                .get_mut(*id)
                .ok_or("an entry in the repo info")?
                .history_may_be_missing = true;
        }
        let committed = store::Update::new()
            .commit(
                repo.storage().as_ref(),
                &am.storage_context(),
                am.ic3_decoded_cap(),
                3,
                &base,
                next,
            )
            .await?;
        assert!(matches!(committed, Committed::Won(_)));
        Ok(())
    }

    /// Two branches attached to the initial snapshot, `a ← b` on main and
    /// `c ← d` on dev, both expired, then `e` on main and `f` on dev.
    async fn re_attached_branches(
        mark: bool,
    ) -> TestResult<(Repository, SnapshotId, [SnapshotId; 6], DateTime<Utc>)> {
        let repo = new_repo().await?;
        let initial = repo.lookup_branch("main").await?;
        repo.create_branch("dev", &initial).await?;
        let a = commit_group(&repo, "main", "a").await?;
        let b = commit_group(&repo, "main", "b").await?;
        let c = commit_group(&repo, "dev", "c").await?;
        let d = commit_group(&repo, "dev", "d").await?;
        if mark {
            mark_history_missing(&repo, &[&a, &c]).await?;
        }
        let cutoff = now_between_commits().await;
        let e = commit_group(&repo, "main", "e").await?;
        let f = commit_group(&repo, "dev", "f").await?;
        Ok((repo, initial, [a, b, c, d, e, f], cutoff))
    }

    #[tokio_test]
    async fn the_history_mark_survives_expiration() -> TestResult {
        let ignore = ExpiredRefAction::Ignore;
        let dev = VersionInfo::BranchTipRef("dev".to_string());

        let (repo, initial, [a, b, c, d, e, f], cutoff) =
            re_attached_branches(true).await?;
        let result = run(&repo, cutoff, ignore, ignore).await?;
        assert_eq!(result.released_snapshots, set(&[&a, &b, &c, &d]));
        assert_eq!(result.edited_snapshots, set(&[&e, &f]));
        let info = repo.asset_manager().fetch_repo_info_v3().await?;
        for kept in [&e, &f] {
            let entry = info.data.snapshots.get(kept).ok_or("a kept entry")?;
            assert_eq!(entry.parent_id.as_ref(), Some(&initial), "{kept}");
            assert!(entry.history_may_be_missing, "{kept}");
        }
        let root = info.data.snapshots.get(&initial).ok_or("the initial entry")?;
        assert!(!root.history_may_be_missing);
        let err = repo
            .merge(&dev, "main", MergeOptions::default())
            .await
            .err()
            .ok_or("the merge must be refused")?;
        assert!(
            matches!(err.kind, RepositoryErrorKind::MergeHistoryMissing { .. }),
            "{err}"
        );

        // the same history without marks merges
        let (repo, _, [a, b, c, d, e, f], cutoff) = re_attached_branches(false).await?;
        let result = run(&repo, cutoff, ignore, ignore).await?;
        assert_eq!(result.released_snapshots, set(&[&a, &b, &c, &d]));
        assert_eq!(result.edited_snapshots, set(&[&e, &f]));
        assert!(matches!(
            repo.merge(&dev, "main", MergeOptions::default()).await?,
            MergeOutcome::Merged(_)
        ));
        Ok(())
    }

    /// Expiration makes its change again on top of a commit that beat it, and gives up
    /// after `max_tries` lost writes.
    #[tokio_test]
    async fn a_lost_repo_info_write_is_retried_as_configured() -> TestResult {
        for rival_wins in [1, usize::MAX] {
            let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
            let repo = Repository::create(Arc::clone(&storage))
                .spec_version(SpecVersionBin::V3)
                .execute()
                .await?;
            let a = commit_group(&repo, "main", "a").await?;
            commit_group(&repo, "main", "b").await?;
            let cutoff = now_between_commits().await;
            let made = Arc::new(Mutex::new(Vec::new()));
            let rival_repo =
                Arc::new(Repository::open(Arc::clone(&storage)).execute().await?);
            let (am, wrapper) = rival_asset_manager(
                &repo,
                &storage,
                rival_wins,
                rival_commits(rival_repo, Arc::clone(&made)),
            );
            let ignore = ExpiredRefAction::Ignore;
            let retries = fast_repo_update_retries(3);
            let res = expire(am, cutoff, ignore, ignore, &retries, 100).await;
            let writes = wrapper.repo_info_writes.load(Ordering::SeqCst);
            if rival_wins == 1 {
                assert_eq!(writes, 2);
                assert!(res?.released_snapshots.contains(&a));
                let rival_snap = made.lock().expect("poison lock")[0].clone();
                let current = Repository::open(Arc::clone(&storage)).execute().await?;
                assert_eq!(current.lookup_branch("main").await?, rival_snap);
                let main = VersionInfo::BranchTipRef("main".to_string());
                assert!(!messages(&current, main).await?.contains(&"a".to_string()));
            } else {
                assert_eq!(writes, 3);
                assert!(
                    matches!(
                        &res,
                        Err(GCError::Repository(e))
                            if matches!(e.kind, RepositoryErrorKind::RepoUpdateAttemptsLimit(3))
                    ),
                    "{res:?}"
                );
            }
        }
        Ok(())
    }

    #[tokio_test]
    async fn ref_deletes_need_their_flags() -> TestResult {
        let repo = new_repo().await?;
        let a = commit_group(&repo, "main", "a").await?;
        repo.create_tag("old-tag", &a).await?;
        let cutoff = now_between_commits().await;
        commit_group(&repo, "main", "b").await?;
        repo.set_feature_flag("delete_branch", Some(false)).await?;
        repo.set_feature_flag("delete_tag", Some(false)).await?;

        let (ignore, delete) = (ExpiredRefAction::Ignore, ExpiredRefAction::Delete);
        let refused = expire(
            Arc::clone(repo.asset_manager()),
            cutoff,
            delete,
            delete,
            &Default::default(),
            100,
        )
        .await;
        assert!(matches!(
            refused,
            Err(GCError::Repository(e)) if matches!(
                &e.kind,
                RepositoryErrorKind::FormatError(
                    IcechunkFormatErrorKind::FeatureFlagDisabled { feature_flag, .. }
                ) if feature_flag == "delete_tag"
            )
        ));
        assert!(!ops(&repo).await?.contains(&UpdateType::ExpirationRanUpdate));

        // no branch to delete: its flag doesn't matter. The tag keeps `a`
        let result = run(&repo, cutoff, delete, ignore).await?;
        assert_eq!(result, ExpireResult::default());
        assert_eq!(ops(&repo).await?[0], UpdateType::ExpirationRanUpdate);
        Ok(())
    }
}
