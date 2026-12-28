//! The paged repo info through `Repository` and `Session` calls.

use std::{error::Error, sync::Arc, time::Duration};

use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk_macros::tokio_test;

use super::store;
use crate::{
    Repository, RepositoryConfig, Storage,
    config::Ic3Config,
    format::{
        SnapshotId,
        format_constants::SpecVersionBin,
        repo_info::{MergeBase, UpdateType},
        snapshot::SnapshotInfo,
        v3::ids::catalog_root_path,
    },
    ic3::test_utils::{Fault, Recorder, Req, create_v3, recorded_storage},
    new_in_memory_storage,
    repository::{MergeOptions, MergeOutcome, RepositoryErrorKind, VersionInfo},
    session::SessionErrorKind,
    storage::{Settings, StorageContext, WriteHint},
};

type TestResult = Result<(), Box<dyn Error>>;

type Shared = Arc<dyn Storage + Send + Sync>;

fn tiny() -> Ic3Config {
    Ic3Config {
        catalog_snapshots_low_bytes: Some(300),
        catalog_snapshots_high_bytes: Some(600),
        catalog_ops_low_bytes: Some(150),
        catalog_ops_high_bytes: Some(300),
        catalog_snapshot_leaf_target_bytes: Some(300),
        catalog_ops_leaf_target_bytes: Some(300),
        catalog_internal_target_bytes: Some(300),
        catalog_root_budget_bytes: Some(200),
        scan_read_ahead: Some(4),
        ..Ic3Config::default()
    }
}

/// A V3 repository on recorded in-memory storage with `commits` commits on main; the
/// ids start with the first snapshot, so commit `i` is at `i`.
async fn repo_with(
    commits: usize,
) -> Result<(Repository, Shared, Arc<Recorder>, Vec<SnapshotId>), Box<dyn Error>> {
    let (storage, recorder) = recorded_storage().await;
    let repo = create_v3(&storage, &tiny()).await?;
    let mut ids = vec![repo.lookup_branch("main").await?];
    for i in 1..=commits {
        ids.push(commit(&repo, "main", &format!("commit {i}")).await?);
    }
    Ok((repo, storage, recorder, ids))
}

async fn commit(
    repo: &Repository,
    branch: &str,
    message: &str,
) -> Result<SnapshotId, Box<dyn Error>> {
    let mut session = repo.writable_session(branch).await?;
    Ok(session.commit(message).allow_empty(true).execute().await?)
}

/// Commits on main until there are `commits`.
async fn extend(
    repo: &Repository,
    ids: &mut Vec<SnapshotId>,
    commits: usize,
) -> Result<(), Box<dyn Error>> {
    for i in ids.len()..=commits {
        ids.push(commit(repo, "main", &format!("commit {i}")).await?);
    }
    Ok(())
}

async fn reopen(storage: &Shared) -> Result<Repository, Box<dyn Error>> {
    Ok(Repository::open(Arc::clone(storage)).execute().await?)
}

fn main_tip() -> VersionInfo {
    VersionInfo::BranchTipRef("main".to_string())
}

async fn ancestry(
    repo: &Repository,
    version: &VersionInfo,
) -> Result<Vec<SnapshotInfo>, Box<dyn Error>> {
    Ok(repo.ancestry(version).await?.try_collect().await?)
}

async fn ancestry_ids(
    repo: &Repository,
    version: &VersionInfo,
) -> Result<Vec<SnapshotId>, Box<dyn Error>> {
    Ok(ancestry(repo, version).await?.into_iter().map(|s| s.id).collect())
}

async fn ops(repo: &Repository) -> Result<Vec<UpdateType>, Box<dyn Error>> {
    let (log, _) = repo.ops_log().await?;
    Ok(log.map_ok(|(_, op, _)| op).try_collect().await?)
}

fn new_commit(id: &SnapshotId) -> UpdateType {
    UpdateType::NewCommitUpdate { branch: "main".to_string(), new_snap_id: id.clone() }
}

/// The names under `prefix` with their sizes.
/// The version number in `recent`, if it holds one.
async fn recent(storage: &Shared) -> Result<Option<u64>, Box<dyn Error>> {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    match store::fetch_recent(storage.as_ref(), &ctx, 1 << 20).await? {
        store::Recent::Found(recent) => Ok(Some(recent.n)),
        store::Recent::Missing => Ok(None),
        store::Recent::Denied(err) => Err(err.into()),
    }
}

async fn objects(
    storage: &Shared,
    prefix: &str,
) -> Result<Vec<(String, u64)>, Box<dyn Error>> {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    Ok(storage
        .list_objects(&ctx, prefix)
        .await?
        .map_ok(|info| (info.id, info.size_bytes))
        .try_collect()
        .await?)
}

/// The stored size of the latest version.
async fn latest_version_size(
    repo: &Repository,
    storage: &Shared,
) -> Result<usize, Box<dyn Error>> {
    let n = repo.asset_manager().fetch_repo_info_v3().await?.n;
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let (_, stored) = store::fetch_version(storage.as_ref(), &ctx, n, 1 << 20)
        .await?
        .ok_or("no version")?;
    Ok(stored.len())
}

/// `ids`, a history of commits on main, answered by `repo`: every lookup, the ancestry
/// of main and the ops log; history pages exist. Returns the ancestry and the ops log.
async fn check_history(
    repo: &Repository,
    storage: &Shared,
    ids: &[SnapshotId],
) -> Result<(Vec<SnapshotInfo>, Vec<UpdateType>), Box<dyn Error>> {
    for (i, id) in ids.iter().enumerate() {
        let info = repo.lookup_snapshot(id).await?;
        assert_eq!(info.id, *id);
        assert_eq!(info.parent_id.as_ref(), i.checked_sub(1).map(|p| &ids[p]), "{i}");
    }
    let walked = ancestry(repo, &main_tip()).await?;
    let newest_first: Vec<SnapshotId> = ids.iter().rev().cloned().collect();
    assert_eq!(walked.iter().map(|s| s.id.clone()).collect::<Vec<_>>(), newest_first);

    let log = ops(repo).await?;
    let mut expected: Vec<UpdateType> =
        newest_first[..ids.len() - 1].iter().map(new_commit).collect();
    expected.push(UpdateType::RepoInitializedUpdate);
    assert_eq!(log, expected);

    for dir in ["catalog/snapshots/", "catalog/ops/"] {
        assert!(!objects(storage, dir).await?.is_empty(), "nothing under {dir}");
    }
    Ok((walked, log))
}

/// Normalized: the directory of each path, with `catalog/` subdirectories.
fn shape(requests: &[(Req, String)]) -> Vec<(Req, String)> {
    requests
        .iter()
        .map(|(req, path)| {
            let mut parts = path.split('/');
            let dir = match parts.next() {
                Some("catalog") => {
                    format!("catalog/{}", parts.next().unwrap_or_default())
                }
                first => first.unwrap_or_default().to_string(),
            };
            (*req, dir)
        })
        .collect()
}

/// Whether a request wrote a tree page: flushed.
fn flushed(requests: &[(Req, String)]) -> bool {
    requests.iter().any(|(req, path)| {
        *req == Req::Put
            && (path.starts_with("catalog/snapshots/")
                || path.starts_with("catalog/ops/"))
    })
}

fn gets_under(requests: &[(Req, String)], prefix: &str) -> usize {
    requests
        .iter()
        .filter(|(req, path)| *req == Req::Get && path.starts_with(prefix))
        .count()
}

fn is_unknown(err: &dyn Error) -> bool {
    err.to_string().contains("the update may have been applied")
}

#[tokio_test]
async fn history_is_paged() -> TestResult {
    let (repo, storage, _, mut ids) = repo_with(20).await?;
    let after_20 = latest_version_size(&repo, &storage).await?;
    extend(&repo, &mut ids, 80).await?;
    check_history(&repo, &storage, &ids).await?;
    let latest = latest_version_size(&repo, &storage).await?;
    assert!(latest * 2 <= after_20 * 3, "{latest} bytes, {after_20} after commit 20");
    Ok(())
}

#[tokio_test]
async fn a_reopened_repository_reads_the_same_history() -> TestResult {
    let (repo, storage, _, ids) = repo_with(80).await?;
    let answers = check_history(&repo, &storage, &ids).await?;
    let reopened = reopen(&storage).await?;
    assert_eq!(check_history(&reopened, &storage, &ids).await?, answers);
    Ok(())
}

#[tokio_test]
async fn opening_a_ref_reads_no_history() -> TestResult {
    let (_, storage, recorder, ids) = repo_with(80).await?;
    recorder.take_requests();
    let repo = reopen(&storage).await?;
    let session = repo.readonly_session(&main_tip()).await?;
    assert_eq!(session.snapshot_id(), &ids[80]);
    let requests = recorder.take_requests();
    assert_eq!(gets_under(&requests, "catalog/snapshots/"), 0, "{requests:?}");
    assert_eq!(gets_under(&requests, "catalog/ops/"), 0, "{requests:?}");
    Ok(())
}

#[tokio_test]
async fn a_commit_costs_the_same_at_any_length() -> TestResult {
    let (repo, _, recorder, mut ids) = repo_with(2).await?;
    recorder.take_requests();
    ids.push(commit(&repo, "main", "commit 3").await?);
    let third = recorder.take_requests();
    assert!(!flushed(&third), "{third:?}");

    extend(&repo, &mut ids, 99).await?;
    for i in 100..130 {
        recorder.take_requests();
        commit(&repo, "main", &format!("commit {i}")).await?;
        let requests = recorder.take_requests();
        if !flushed(&requests) {
            assert_eq!(shape(&requests), shape(&third), "commit {i}: {requests:?}");
            return Ok(());
        }
    }
    Err("every commit from 100 on flushed".into())
}

#[tokio_test]
async fn old_branches_and_tags() -> TestResult {
    let (repo, _, _, ids) = repo_with(80).await?;
    repo.create_tag("old", &ids[2]).await?;
    repo.create_branch("old-branch", &ids[2]).await?;
    let mut branch = Vec::new();
    for i in 1..=3 {
        branch.push(commit(&repo, "old-branch", &format!("old {i}")).await?);
    }
    assert_eq!(repo.lookup_tag("old").await?, ids[2]);
    let mut expected: Vec<SnapshotId> = branch.into_iter().rev().collect();
    expected.extend(ids[..=2].iter().rev().cloned());
    let on_branch = VersionInfo::BranchTipRef("old-branch".to_string());
    assert_eq!(ancestry_ids(&repo, &on_branch).await?, expected);
    assert_eq!(repo.lookup_branch("main").await?, ids[80]);

    let at = repo.lookup_snapshot(&ids[5]).await?.flushed_at;
    let as_of = VersionInfo::AsOf { branch: "main".to_string(), at };
    assert_eq!(repo.resolve_version(&as_of).await?, ids[5]);
    Ok(())
}

/// The merge's search for its base: its requests before it writes its snapshot.
fn base_search(requests: &[(Req, String)]) -> &[(Req, String)] {
    let written = requests
        .iter()
        .position(|(req, path)| *req == Req::Create && path.starts_with("snapshots/"))
        .unwrap_or(requests.len());
    &requests[..written]
}

#[tokio_test]
async fn merges_find_their_base_in_recent_history() -> TestResult {
    // ids order by millisecond only: the newest commits get one each, so they are the
    // newest entries, which the repo info keeps
    let in_own_millisecond = async |repo: &Repository, branch: &str, message: &str| {
        tokio::time::sleep(Duration::from_millis(2)).await;
        commit(repo, branch, message).await
    };
    let (repo, storage, recorder, mut ids) = repo_with(140).await?;
    for i in 141..=150 {
        ids.push(in_own_millisecond(&repo, "main", &format!("commit {i}")).await?);
    }
    repo.create_branch("dev", &ids[147]).await?;
    let dev = in_own_millisecond(&repo, "dev", "dev").await?;
    let tip = in_own_millisecond(&repo, "main", "main").await?;

    let repo = reopen(&storage).await?;
    recorder.take_requests();
    let dev_tip = VersionInfo::BranchTipRef("dev".to_string());
    let merged = match repo.merge(&dev_tip, "main", MergeOptions::default()).await? {
        MergeOutcome::Merged(id) => id,
        MergeOutcome::NothingToMerge => return Err("nothing merged".into()),
    };
    let requests = recorder.take_requests();
    let info = repo.lookup_snapshot(&merged).await?;
    assert_eq!(info.merge_source.as_ref(), Some(&dev));
    assert_eq!(info.parent_id.as_ref(), Some(&tip));
    let search = base_search(&requests);
    let gets = gets_under(search, "catalog/snapshots/");
    // the base, ids[147], and every snapshot newer than it are entries in the repo info,
    // and the search stops at the base: it needs no page
    assert_eq!(gets, 0, "{search:?}");
    assert_eq!(repo.merge_base(&tip, &dev).await?, MergeBase::Unique(ids[147].clone()));
    Ok(())
}

#[tokio_test]
async fn merge_base_of_a_long_fork() -> TestResult {
    let (repo, _, _, ids) = repo_with(5).await?;
    repo.create_branch("fork", &ids[5]).await?;
    let (mut main, mut fork) = (ids[5].clone(), ids[5].clone());
    for i in 6..66 {
        main = commit(&repo, "main", &format!("commit {i}")).await?;
        fork = commit(&repo, "fork", &format!("fork {i}")).await?;
    }
    assert_eq!(repo.merge_base(&main, &fork).await?, MergeBase::Unique(ids[5].clone()));
    Ok(())
}

#[tokio_test]
async fn a_failed_root_create_is_sent_again() -> TestResult {
    let (repo, storage, recorder, ids) = repo_with(3).await?;
    recorder.arm(Fault { req: Req::Create, prefix: "catalog/roots/", after: None });
    let next = commit(&repo, "main", "next").await?;
    let reopened = reopen(&storage).await?;
    assert_eq!(ancestry_ids(&reopened, &main_tip()).await?[..2], [next, ids[3].clone()]);
    Ok(())
}

#[tokio_test]
async fn a_crash_before_the_version() -> TestResult {
    let (repo, storage, recorder, ids) = repo_with(3).await?;
    recorder.crash(Fault { req: Req::Create, prefix: "catalog/roots/", after: None });
    let err = commit(&repo, "main", "lost").await.expect_err("the version PUT fails");
    assert!(is_unknown(err.as_ref()), "{err}");
    recorder.disarm();
    assert_eq!(reopen(&storage).await?.lookup_branch("main").await?, ids[3]);

    let next = commit(&repo, "main", "next").await?;
    let reopened = reopen(&storage).await?;
    assert_eq!(ancestry_ids(&reopened, &main_tip()).await?[..2], [next, ids[3].clone()]);
    Ok(())
}

#[tokio_test]
async fn a_failed_recent_write_is_ignored() -> TestResult {
    let (repo, storage, recorder, ids) = repo_with(3).await?;
    let before = repo.asset_manager().last_seen_repo_info_v3()?.ok_or("no version")?.n;
    recorder.arm(Fault { req: Req::Put, prefix: "recent", after: None });
    recorder.take_requests();
    let tip = commit(&repo, "main", "unpublished").await?;
    assert!(recorder.take_requests().contains(&(Req::Put, "recent".to_string())));
    assert_eq!(recent(&storage).await?, Some(before));

    let reopened = reopen(&storage).await?;
    let latest =
        reopened.asset_manager().last_seen_repo_info_v3()?.ok_or("no version")?;
    assert_eq!(latest.n, before + 1);
    assert_eq!(ancestry_ids(&reopened, &main_tip()).await?[..2], [tip, ids[3].clone()]);
    Ok(())
}

#[tokio_test]
async fn a_crash_after_a_flush() -> TestResult {
    let (repo, storage, recorder, mut ids) = repo_with(20).await?;
    recorder.crash(Fault {
        req: Req::Create,
        prefix: "catalog/roots/",
        after: Some((Req::Put, "catalog/")),
    });
    let mut crashed = false;
    while ids.len() <= 80 {
        recorder.take_requests();
        match commit(&repo, "main", &format!("commit {}", ids.len())).await {
            Ok(id) => ids.push(id),
            Err(err) => {
                assert!(is_unknown(err.as_ref()), "{err}");
                assert!(!crashed, "a second crash");
                assert!(flushed(&recorder.take_requests()));
                recorder.disarm();
                crashed = true;
                let id = commit(&repo, "main", &format!("commit {}", ids.len())).await?;
                let requests = recorder.take_requests();
                assert!(flushed(&requests), "the retry didn't flush: {requests:?}");
                ids.push(id);
            }
        }
    }
    assert!(crashed);
    check_history(&repo, &storage, &ids).await?;
    check_history(&reopen(&storage).await?, &storage, &ids).await?;
    Ok(())
}

#[tokio_test]
async fn a_slow_writer_cannot_rewrite_history() -> TestResult {
    let (a, storage, recorder, ids) = repo_with(3).await?;
    let seen = a.asset_manager().last_seen_repo_info_v3()?.ok_or("no version")?.n;
    let b = reopen(&storage).await?;
    let mut theirs = Vec::new();
    for i in 1..=3 {
        theirs.push(commit(&b, "main", &format!("theirs {i}")).await?);
    }
    // A's search is stale: it finds nothing above what A saw when it opened
    recorder.hide_next_get(&catalog_root_path(seen + 1));
    recorder.hide_next_get(&catalog_root_path(seen + 2));
    recorder.take_requests();
    a.create_tag("slow", &ids[3]).await?;
    let requests = recorder.take_requests();
    assert!(!requests.iter().any(|(req, _)| *req == Req::List), "{requests:?}");
    let creates: Vec<_> = requests
        .iter()
        .filter(|(req, path)| *req == Req::Create && path.starts_with("catalog/roots/"))
        .map(|(_, path)| path.clone())
        .collect();
    // the lost create's search finds B's versions
    assert_eq!(creates, [seen + 1, seen + 4].map(catalog_root_path));

    let reopened = reopen(&storage).await?;
    assert_eq!(reopened.lookup_tag("slow").await?, ids[3]);
    let mut expected: Vec<SnapshotId> = theirs.iter().rev().cloned().collect();
    expected.extend(ids.iter().rev().cloned());
    assert_eq!(ancestry_ids(&reopened, &main_tip()).await?, expected);
    let log = ops(&reopened).await?;
    assert_eq!(log.len(), 1 + 3 + 3 + 1);
    assert_eq!(log[0], UpdateType::TagCreatedUpdate { name: "slow".to_string() });
    assert_eq!(log[1..4], theirs.iter().rev().map(new_commit).collect::<Vec<_>>());
    Ok(())
}

#[tokio_test]
async fn two_writers_on_one_branch() -> TestResult {
    let (a, storage, _, ids) = repo_with(1).await?;
    let b = reopen(&storage).await?;
    let mut sa = a.writable_session("main").await?;
    let mut sb = b.writable_session("main").await?;
    let (ra, rb) = futures::join!(
        sa.commit("a").allow_empty(true).execute(),
        sb.commit("b").allow_empty(true).execute(),
    );
    let (winner, err) = match (ra, rb) {
        (Ok(id), Err(err)) | (Err(err), Ok(id)) => (id, err),
        (ra, rb) => {
            return Err(format!("exactly one commit must win: {ra:?} {rb:?}").into());
        }
    };
    assert!(matches!(err.kind, SessionErrorKind::Conflict { .. }), "{err}");
    let third = reopen(&storage).await?;
    assert_eq!(
        ancestry_ids(&third, &main_tip()).await?,
        [winner, ids[1].clone(), ids[0].clone()]
    );
    Ok(())
}

#[tokio_test]
async fn a_late_creator_cannot_root_a_second_history() -> TestResult {
    let (repo, storage, recorder, mut ids) = repo_with(0).await?;
    let created = repo.asset_manager().fetch_repo_info_v3().await?.n;
    tokio::time::sleep(Duration::from_millis(3)).await;

    // a rival creator whose check for a first root came before A's reservation
    let rival = reopen(&storage).await?;
    let first = rival.asset_manager().write_initial_snapshot_v3().await?;
    recorder.hide_next_get("recent");
    recorder.hide_next_get("catalog/created");
    recorder.take_requests();
    let err = rival
        .asset_manager()
        .create_repo_info_v3(&first, None)
        .await
        .expect_err("the repository exists");
    assert!(matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated), "{err}");
    let proposed_at_most = u64::try_from(chrono::Utc::now().timestamp_millis())?;
    let requests = recorder.take_requests();
    assert!(
        requests.contains(&(Req::Create, "catalog/created".to_string())),
        "{requests:?}"
    );
    let versions: Vec<_> = requests
        .iter()
        .filter(|(req, path)| *req == Req::Create && path.starts_with("catalog/roots/"))
        .map(|(_, path)| path.clone())
        .collect();
    assert_eq!(versions, [catalog_root_path(created)]);

    let changes = usize::try_from(proposed_at_most - created)? + 1;
    extend(&repo, &mut ids, changes).await?;
    assert_eq!(objects(&storage, "catalog/roots/").await?.len(), changes + 1);
    let newest_first: Vec<SnapshotId> = ids.iter().rev().cloned().collect();
    let mut expected: Vec<UpdateType> =
        newest_first[..changes].iter().map(new_commit).collect();
    expected.push(UpdateType::RepoInitializedUpdate);
    for repo in [&repo, &reopen(&storage).await?] {
        assert_eq!(ancestry_ids(repo, &main_tip()).await?, newest_first);
        assert_eq!(ops(repo).await?, expected);
    }
    Ok(())
}

#[tokio_test]
async fn a_creation_after_a_crash_uses_the_reserved_number() -> TestResult {
    let (storage, recorder) = recorded_storage().await;
    recorder.crash(Fault { req: Req::Create, prefix: "catalog/roots/", after: None });
    let err = create_v3(&storage, &tiny()).await.expect_err("the version create fails");
    assert!(is_unknown(err.as_ref()), "{err}");
    recorder.disarm();
    let reserved: u64 = recorder
        .take_requests()
        .into_iter()
        .find_map(|(req, path)| {
            (req == Req::Create)
                .then_some(path)?
                .strip_prefix("catalog/roots/")?
                .rsplit('/')
                .next()?
                .parse()
                .ok()
        })
        .ok_or("no version create")?;
    tokio::time::sleep(Duration::from_millis(3)).await;
    let err = Repository::open(Arc::clone(&storage))
        .execute()
        .await
        .err()
        .ok_or("an unfinished creation opened")?;
    assert!(matches!(err.kind, RepositoryErrorKind::CreationUnfinished), "{err}");
    assert!(!Repository::exists(Arc::clone(&storage), None).await?);

    // the root isn't clean, but holds only the creation's leftovers
    let config = RepositoryConfig { ic3: Some(tiny()), ..RepositoryConfig::default() };
    let repo = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V3)
        .config(config)
        .execute()
        .await?;
    let cached = repo.asset_manager().last_seen_repo_info_v3()?.ok_or("no version")?;
    assert_eq!(cached.n, reserved);

    let reopened = reopen(&storage).await?;
    let latest = reopened.asset_manager().fetch_repo_info_v3().await?;
    assert_eq!(latest.n, reserved);
    assert_eq!(latest.data.ops.keys().copied().collect::<Vec<_>>(), [reserved]);
    assert_eq!(ops(&reopened).await?, [UpdateType::RepoInitializedUpdate]);
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let (stored, _) = store::fetch_version(storage.as_ref(), &ctx, reserved, 1 << 20)
        .await?
        .ok_or("no version")?;
    assert_eq!(stored, cached);
    Ok(())
}

/// A creation that crashed at its create-only writes under `prefix`, and the
/// first version number it reserved, if it got that far.
async fn crashed_creation(
    prefix: &'static str,
) -> Result<(Shared, Option<u64>), Box<dyn Error>> {
    let (storage, recorder) = recorded_storage().await;
    recorder.crash(Fault { req: Req::Create, prefix, after: None });
    let err = create_v3(&storage, &tiny()).await.expect_err("the creation crashes");
    assert!(is_unknown(err.as_ref()), "{err}");
    recorder.disarm();
    let reserved = recorder.take_requests().into_iter().find_map(|(req, path)| {
        (req == Req::Create)
            .then_some(path)?
            .strip_prefix("catalog/roots/")?
            .rsplit('/')
            .next()?
            .parse::<u64>()
            .ok()
    });
    Ok((storage, reserved))
}

#[tokio_test]
async fn create_and_open_or_create_resume_an_unfinished_creation() -> TestResult {
    // after `catalog/created`, or after only the initial snapshot
    for (prefix, reserves) in [("catalog/roots/", true), ("catalog/created", false)] {
        for or_create in [false, true] {
            let (storage, reserved) = crashed_creation(prefix).await?;
            assert_eq!(reserved.is_some(), reserves, "{prefix}");
            assert!(!Repository::exists(Arc::clone(&storage), None).await?, "{prefix}");
            tokio::time::sleep(Duration::from_millis(3)).await;
            let config =
                RepositoryConfig { ic3: Some(tiny()), ..RepositoryConfig::default() };
            let repo = if or_create {
                Repository::open_or_create(Arc::clone(&storage))
                    .spec_version(SpecVersionBin::V3)
                    .config(config)
                    .execute()
                    .await?
            } else {
                Repository::create(Arc::clone(&storage))
                    .spec_version(SpecVersionBin::V3)
                    .config(config)
                    .execute()
                    .await?
            };
            let created = repo.asset_manager().last_seen_repo_info_v3()?.ok_or("none")?;
            if let Some(reserved) = reserved {
                assert_eq!(created.n, reserved, "{prefix} {or_create}");
            }
            let reopened = reopen(&storage).await?;
            assert_eq!(reopened.asset_manager().fetch_repo_info_v3().await?.n, created.n);
            assert_eq!(ops(&reopened).await?, [UpdateType::RepoInitializedUpdate]);
        }
    }
    Ok(())
}

#[tokio_test]
async fn an_unfinished_creation_with_other_files_isnt_resumed() -> TestResult {
    let (storage, _) = crashed_creation("catalog/roots/").await?;
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    storage
        .put_object(
            &ctx,
            "other",
            Bytes::from_static(b"x"),
            None,
            vec![],
            WriteHint::Atomic,
        )
        .await?;
    let config = RepositoryConfig { ic3: Some(tiny()), ..RepositoryConfig::default() };
    let err = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V3)
        .config(config)
        .execute()
        .await
        .err()
        .ok_or("created over another file")?;
    assert!(matches!(err.kind, RepositoryErrorKind::ParentDirectoryNotClean), "{err}");
    Ok(())
}

#[tokio_test]
async fn versions_stay_and_recent_holds_the_newest() -> TestResult {
    let (repo, storage, _, ids) = repo_with(5).await?;
    repo.create_branch("b", &ids[1]).await?;
    repo.create_tag("t", &ids[2]).await?;
    repo.delete_branch("b").await?;
    repo.delete_tag("t").await?;
    commit(&repo, "main", "commit 6").await?;
    assert_eq!(objects(&storage, "catalog/roots/").await?.len(), 11);
    let latest = repo.asset_manager().last_seen_repo_info_v3()?.ok_or("no version")?;
    assert_eq!(recent(&storage).await?, Some(latest.n));
    assert!(objects(&storage, "repo.d/").await?.is_empty());
    Ok(())
}

#[tokio_test]
async fn an_alpha_repository_doesnt_open() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    storage
        .put_object(
            &ctx,
            "repo.d/1700000000000",
            Bytes::from_static(b"an alpha repo info"),
            None,
            vec![],
            WriteHint::Atomic,
        )
        .await?;
    // markers are ignored: without `recent` or `catalog/created` there is no repository
    let err = Repository::open(storage).execute().await.expect_err("an alpha repository");
    assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");
    Ok(())
}

#[tokio_test]
async fn a_read_only_storage_refuses_changes() -> TestResult {
    let (repo, storage, recorder, ids) = repo_with(1).await?;
    let mut session = repo.writable_session("main").await?;
    recorder.set_read_only(true);
    recorder.take_requests();

    let err = repo.create_tag("t", &ids[1]).await.expect_err("read-only storage");
    assert!(matches!(err.kind, RepositoryErrorKind::ReadonlyStorage(_)), "{err}");
    let err = session
        .commit("refused")
        .allow_empty(true)
        .execute()
        .await
        .expect_err("read-only storage");
    assert!(
        matches!(
            err.kind,
            SessionErrorKind::RepositoryError(RepositoryErrorKind::ReadonlyStorage(_))
        ),
        "{err}"
    );
    let requests = recorder.take_requests();
    let writes: Vec<_> = requests
        .iter()
        .filter(|(req, _)| matches!(req, Req::Put | Req::Create | Req::Delete))
        .collect();
    assert!(writes.is_empty(), "{writes:?}");
    assert_eq!(reopen(&storage).await?.lookup_branch("main").await?, ids[1]);
    Ok(())
}

/// On the filesystem storage too: its listings show the leftovers under the same keys.
#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn create_resumes_an_unfinished_creation_on_the_filesystem() -> TestResult {
    let dir = tempfile::tempdir()?;
    let storage = crate::storage::new_filesystem_storage(dir.path()).await?;
    let created = create_v3(&storage, &tiny()).await?;
    let n = created.asset_manager().last_seen_repo_info_v3()?.ok_or("none")?.n;
    // as if the creation crashed before its first root
    std::fs::remove_file(dir.path().join(catalog_root_path(n)))?;
    std::fs::remove_file(dir.path().join("recent"))?;
    assert!(!Repository::exists(Arc::clone(&storage), None).await?);

    let resumed = create_v3(&storage, &tiny()).await?;
    assert_eq!(resumed.asset_manager().last_seen_repo_info_v3()?.ok_or("none")?.n, n);
    Ok(())
}
