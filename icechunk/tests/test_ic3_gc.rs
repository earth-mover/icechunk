//! Expiration and garbage collection on spec version 3.

use std::{
    collections::HashSet,
    num::{NonZeroU16, NonZeroUsize},
    ops::Range,
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures::TryStreamExt as _;
use icechunk::{
    Repository, Storage,
    config::Ic3Config,
    format::{
        ChunkId, SnapshotId,
        manifest::{ChunkPayload, ChunkRef},
        repo_info::MergeBase,
    },
    ic3::{
        index::IndexDefinition,
        merge::batch::{MergeBatchOptions, SkipConflicting},
        query::{QueryExpr, QueryOutput, QueryResult},
    },
    new_in_memory_storage,
    ops::{
        expiration::ExpireResult,
        gc::{ExpiredRefAction, GCConfig, GCSummary, expire, garbage_collect},
    },
    refs::Ref,
    repository::{MergeOptions, MergeOutcome, RepositoryErrorKind, VersionInfo},
    session::Session,
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::test_ic3::{
    add_array, chunk_bytes, coords, create_v3, create_v3_with, group_meta, listed, path,
    write_chunk,
};
use crate::test_ic3_merge::{
    TestResult, branch, commit, merge, merged, snapshot_state, state,
};
use crate::test_ic3_merge_histories::history_config;

pub(crate) const INITIAL: &str = "Repository initialized";

/// A commit on `branch` that adds the group `/name`, with `name` as its message.
pub(crate) async fn commit_group(
    repo: &Repository,
    branch: &str,
    name: &str,
) -> TestResult<SnapshotId> {
    let mut session = repo.writable_session(branch).await?;
    session
        .add_group(path(&format!("/{name}")), group_meta(&serde_json::json!({})))
        .await?;
    Ok(session.commit(name).execute().await?)
}

/// A time after the commits so far and before the next ones.
pub(crate) async fn now_between_commits() -> DateTime<Utc> {
    tokio::time::sleep(Duration::from_millis(2)).await;
    let now = Utc::now();
    tokio::time::sleep(Duration::from_millis(2)).await;
    now
}

pub(crate) async fn messages(
    repo: &Repository,
    version: &VersionInfo,
) -> TestResult<Vec<String>> {
    Ok(repo.ancestry(version).await?.map_ok(|info| info.message).try_collect().await?)
}

pub(crate) async fn expire_before(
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

pub(crate) fn ids(ids: &[&SnapshotId]) -> HashSet<SnapshotId> {
    ids.iter().map(|id| (*id).clone()).collect()
}

const IGNORE: ExpiredRefAction = ExpiredRefAction::Ignore;
const DELETE: ExpiredRefAction = ExpiredRefAction::Delete;

/// The repository of design document 7, as `test_gc.rs` builds it. Returns the
/// cutoff and the commits by message.
///
/// ```text
/// init ← 1 ← 2 ← 4 ← 5 (tag2) ← 12 ← 13 ← 14 (main)
///            2 ← 3 (tag1) ← 6 ← 10 ← 11 (develop)
///                           6 ← 7 ← 9 (test)
///                               7 ← 8 (qa)
/// ```
/// Commits 1 to 7 are older than the cutoff.
pub(crate) async fn design_doc_repo(
    repo: &Repository,
) -> TestResult<(DateTime<Utc>, std::collections::HashMap<&'static str, SnapshotId>)> {
    let mut by_message = std::collections::HashMap::new();
    for name in ["1", "2", "4", "5"] {
        by_message.insert(name, commit_group(repo, "main", name).await?);
    }
    repo.create_tag("tag2", &by_message["5"]).await?;
    repo.create_branch("develop", &by_message["2"]).await?;
    for name in ["3", "6"] {
        by_message.insert(name, commit_group(repo, "develop", name).await?);
    }
    repo.create_tag("tag1", &by_message["3"]).await?;
    repo.create_branch("test", &by_message["6"]).await?;
    by_message.insert("7", commit_group(repo, "test", "7").await?);
    let cutoff = now_between_commits().await;
    repo.create_branch("qa", &by_message["7"]).await?;
    for (branch, name) in [
        ("qa", "8"),
        ("main", "12"),
        ("main", "13"),
        ("main", "14"),
        ("develop", "10"),
        ("develop", "11"),
        ("test", "9"),
    ] {
        by_message.insert(name, commit_group(repo, branch, name).await?);
    }
    Ok((cutoff, by_message))
}

#[tokio_test]
async fn the_design_doc_repository_keeps_its_merge_bases() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let (cutoff, c) = design_doc_repo(&repo).await?;

    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    // Icechunk 2 releases 1, 2, 4, 6 and 7. Here 2, 6 and 7 are the merge bases of
    // the four branches.
    assert_eq!(result.released_snapshots, ids(&[&c["1"], &c["4"]]));
    assert_eq!(result.kept_as_merge_base, ids(&[&c["2"], &c["6"], &c["7"]]));
    assert_eq!(result.edited_snapshots, ids(&[&c["2"], &c["5"]]));
    assert!(result.deleted_refs.is_empty());

    let on = |name: &str| VersionInfo::BranchTipRef(name.to_string());
    let tag = |name: &str| VersionInfo::TagRef(name.to_string());
    assert_eq!(
        messages(&repo, &on("main")).await?,
        ["14", "13", "12", "5", "2", INITIAL]
    );
    assert_eq!(
        messages(&repo, &on("develop")).await?,
        ["11", "10", "6", "3", "2", INITIAL]
    );
    assert_eq!(messages(&repo, &on("test")).await?, ["9", "7", "6", "3", "2", INITIAL]);
    assert_eq!(messages(&repo, &on("qa")).await?, ["8", "7", "6", "3", "2", INITIAL]);
    assert_eq!(messages(&repo, &tag("tag1")).await?, ["3", "2", INITIAL]);
    assert_eq!(messages(&repo, &tag("tag2")).await?, ["5", "2", INITIAL]);

    // every pair of branches has the merge base it had
    for (target, source, base) in [
        ("14", "11", "2"),
        ("11", "9", "6"),
        ("9", "8", "7"),
        ("14", "8", "2"),
        ("5", "3", "2"),
    ] {
        assert_eq!(
            repo.merge_base(&c[target], &c[source]).await?,
            MergeBase::Unique(c[base].clone()),
            "{target} and {source}"
        );
    }

    // without the tags, 3 and 5 go at the next expiration
    repo.delete_tag("tag1").await?;
    repo.delete_tag("tag2").await?;
    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&c["3"], &c["5"]]));
    assert_eq!(messages(&repo, &on("main")).await?, ["14", "13", "12", "2", INITIAL]);
    assert_eq!(messages(&repo, &on("develop")).await?, ["11", "10", "6", "2", INITIAL]);
    Ok(())
}

#[tokio_test]
async fn a_merged_and_deleted_branch_is_released() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = commit_group(&repo, "main", "a").await?;
    repo.create_branch("dev", &a).await?;
    let d1 = commit_group(&repo, "dev", "d1").await?;
    let d2 = commit_group(&repo, "dev", "d2").await?;
    let b = commit_group(&repo, "main", "b").await?;
    let m = merged(&repo, "dev", "main").await?;
    repo.delete_branch("dev").await?;
    let c = commit_group(&repo, "main", "c").await?;
    let before = state(&repo, "main").await?;
    let cutoff = now_between_commits().await;
    let e = commit_group(&repo, "main", "e").await?;

    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&a, &d1, &d2, &b, &m, &c]));
    assert!(result.kept_as_merge_base.is_empty());
    assert_eq!(messages(&repo, &branch("main")).await?, ["e", INITIAL]);
    // the data is the tip's, whatever happens to history
    let after = state(&repo, "main").await?;
    assert!(before.keys().all(|node| after.contains_key(node)));
    assert_eq!(repo.lookup_branch("main").await?, e);
    Ok(())
}

#[tokio_test]
async fn a_merged_branch_stays_merged() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = commit_group(&repo, "main", "a").await?;
    repo.create_branch("dev", &a).await?;
    let d1 = commit_group(&repo, "dev", "d1").await?;
    let b = commit_group(&repo, "main", "b").await?;
    let m = merged(&repo, "dev", "main").await?;
    let c = commit_group(&repo, "main", "c").await?;
    let cutoff = now_between_commits().await;

    // everything expired: main's tip and dev's tip are seeds
    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&a, &b, &m]));
    assert_eq!(result.edited_snapshots, ids(&[&c, &d1]));
    assert_eq!(messages(&repo, &branch("main")).await?, ["c", INITIAL]);
    // main reaches dev's tip through its merged ancestors
    assert_eq!(repo.merge_base(&c, &d1).await?, MergeBase::AlreadyMerged);
    assert!(matches!(merge(&repo, "dev", "main").await?, MergeOutcome::NothingToMerge));

    // an amend stands in for the commit it amends
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/amended"), group_meta(&serde_json::json!({}))).await?;
    let amended = session.commit("amended").amend().execute().await?;
    assert_eq!(messages(&repo, &branch("main")).await?, ["amended", INITIAL]);
    assert_eq!(repo.merge_base(&amended, &d1).await?, MergeBase::AlreadyMerged);
    assert!(matches!(merge(&repo, "dev", "main").await?, MergeOutcome::NothingToMerge));

    // dev goes on: the next merge starts from the old tip of dev
    let d2 = commit_group(&repo, "dev", "d2").await?;
    assert_eq!(repo.merge_base(&amended, &d2).await?, MergeBase::Unique(d1.clone()));
    merged(&repo, "dev", "main").await?;
    let main = state(&repo, "main").await?;
    for node in ["/a", "/b", "/c", "/d1", "/d2", "/amended"] {
        assert!(main.contains_key(node), "{node}");
    }
    Ok(())
}

#[tokio_test]
async fn criss_cross_merges_keep_both_bases() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = commit_group(&repo, "main", "a").await?;
    repo.create_branch("dev", &a).await?;
    let m1 = commit_group(&repo, "main", "m1").await?;
    let d1 = commit_group(&repo, "dev", "d1").await?;
    // each branch merges the other's tip from before the merges
    let options = MergeOptions::default;
    let x1 = match repo
        .merge(&VersionInfo::SnapshotId(d1.clone()), "main", options())
        .await?
    {
        MergeOutcome::Merged(id) => id,
        other => panic!("a merge commit expected, got {other:?}"),
    };
    let x2 =
        match repo.merge(&VersionInfo::SnapshotId(m1.clone()), "dev", options()).await? {
            MergeOutcome::Merged(id) => id,
            other => panic!("a merge commit expected, got {other:?}"),
        };
    let cutoff = now_between_commits().await;
    let p = commit_group(&repo, "main", "p").await?;
    let q = commit_group(&repo, "dev", "q").await?;
    let mut both = vec![m1.clone(), d1.clone()];
    both.sort();
    assert_eq!(repo.merge_base(&p, &q).await?, MergeBase::Ambiguous(both.clone()));

    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&x1, &x2]));
    // the two bases, and their own merge base
    assert_eq!(result.kept_as_merge_base, ids(&[&a, &m1, &d1]));
    // `a` keeps its parent, the first snapshot
    assert_eq!(result.edited_snapshots, ids(&[&p, &q]));
    assert_eq!(repo.merge_base(&p, &q).await?, MergeBase::Ambiguous(both));
    assert_eq!(messages(&repo, &branch("main")).await?, ["p", "m1", "a", INITIAL]);
    assert_eq!(messages(&repo, &branch("dev")).await?, ["q", "d1", "a", INITIAL]);
    Ok(())
}

#[tokio_test]
async fn deleting_an_expired_branch_releases_its_merge_base() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = commit_group(&repo, "main", "a").await?;
    repo.create_branch("dev", &a).await?;
    let b = commit_group(&repo, "main", "b").await?;
    let d = commit_group(&repo, "dev", "d").await?;
    let cutoff = now_between_commits().await;
    commit_group(&repo, "main", "c").await?;

    // dev's tip expired: with Ignore it keeps `a` as its merge base with main
    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&b]));
    assert_eq!(result.kept_as_merge_base, ids(&[&a]));
    // with Delete the branch goes, and so does what it kept
    let result = expire_before(&repo, cutoff, DELETE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&a, &d]));
    assert_eq!(messages(&repo, &branch("main")).await?, ["c", INITIAL]);
    Ok(())
}

/// Deletes every unreferenced snapshot, page and chunk created before `cutoff`.
pub(crate) async fn collect(
    repo: &Repository,
    cutoff: DateTime<Utc>,
    dry_run: bool,
) -> TestResult<GCSummary> {
    let config = GCConfig::clean_all(
        cutoff,
        cutoff,
        None,
        NonZeroU16::new(10).unwrap(),
        NonZeroUsize::new(1 << 30).unwrap(),
        NonZeroUsize::new(4 << 30).unwrap(),
        NonZeroU16::new(10).unwrap(),
        NonZeroU16::new(10).unwrap(),
        NonZeroU16::new(50).unwrap(),
        None,
        dry_run,
    );
    Ok(garbage_collect(
        Arc::clone(repo.asset_manager()),
        &config,
        &Default::default(),
        100,
    )
    .await?)
}

/// The objects in the four page directories.
async fn pages(storage: &Arc<dyn Storage + Send + Sync>) -> TestResult<usize> {
    let mut count = 0;
    for dir in ["nodes", "chunk-refs", "indexes/base", "indexes/delta"] {
        count += listed(storage, dir).await?.len();
    }
    Ok(count)
}

/// The names of the objects in the four page directories.
async fn page_names(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> TestResult<HashSet<String>> {
    let mut names = HashSet::new();
    for dir in ["nodes", "chunk-refs", "indexes/base", "indexes/delta"] {
        names.extend(listed(storage, dir).await?);
    }
    Ok(names)
}

/// Writes the chunks `range` of the array `p`, 20 to a row, each with bytes of its
/// own.
async fn fill(
    session: &mut Session,
    p: &str,
    range: Range<u32>,
    salt: usize,
) -> TestResult {
    for i in range {
        write_chunk(session, p, &[i / 20, i % 20], chunk_bytes(salt + i as usize))
            .await?;
    }
    Ok(())
}

#[tokio_test]
async fn unreachable_snapshots_are_deleted_by_age() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = commit_group(&repo, "main", "a").await?;
    let b = commit_group(&repo, "main", "b").await?;
    let between = now_between_commits().await;
    let c = commit_group(&repo, "main", "c").await?;
    repo.reset_branch("main", &a, None).await?;
    assert_eq!(listed(&storage, "snapshots").await?.len(), 4);

    // `c` is too new, and it keeps `b`, its parent: nothing is re-parented
    let summary = collect(&repo, between, false).await?;
    assert_eq!(summary.snapshots_deleted, 0);
    assert_eq!(repo.lookup_snapshot(&c).await?.parent_id, Some(b.clone()));
    assert_eq!(repo.lookup_snapshot(&b).await?.parent_id, Some(a.clone()));

    let later = now_between_commits().await;
    let dry = collect(&repo, later, true).await?;
    assert_eq!(dry.snapshots_deleted, 2);
    assert_eq!(listed(&storage, "snapshots").await?.len(), 4);
    assert!(repo.lookup_snapshot(&c).await.is_ok());

    let summary = collect(&repo, later, false).await?;
    assert_eq!(summary.snapshots_deleted, 2);
    assert_eq!(listed(&storage, "snapshots").await?.len(), 2);
    for gone in [&b, &c] {
        assert!(repo.lookup_snapshot(gone).await.is_err());
    }
    assert_eq!(messages(&repo, &branch("main")).await?, ["a", INITIAL]);
    Ok(())
}

#[tokio_test]
async fn shared_pages_survive_and_overwritten_chunks_go() -> TestResult {
    shared_pages_survive_and_overwritten_chunks_go_in(new_in_memory_storage().await?)
        .await
}

#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn shared_pages_survive_and_overwritten_chunks_go_in_filesystem() -> TestResult {
    let dir = tempfile::tempdir()?;
    let storage = icechunk::storage::new_filesystem_storage(dir.path()).await?;
    shared_pages_survive_and_overwritten_chunks_go_in(storage).await
}

async fn shared_pages_survive_and_overwritten_chunks_go_in(
    storage: Arc<dyn Storage + Send + Sync>,
) -> TestResult {
    let repo = create_v3_with(&storage, &history_config()).await?;
    let a = commit(&repo, "main", async |s| {
        add_array(s, "/a", &[60, 20]).await?;
        fill(s, "/a", 0..1_200, 0).await
    })
    .await?;
    let cutoff = now_between_commits().await;
    // rewrites one path of the chunk-refs tree; `b` shares the rest with `a`
    let b = commit(&repo, "main", async |s| fill(s, "/a", 0..1, 10_000).await).await?;
    let pages_before = pages(&storage).await?;
    assert!(pages_before > 2, "the chunk-refs tree has pages below its root");
    assert_eq!(listed(&storage, "chunks").await?.len(), 1_201);
    let want = state(&repo, "main").await?;

    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&a]));
    // expiration deletes no object
    assert_eq!(pages(&storage).await?, pages_before);
    assert_eq!(listed(&storage, "chunks").await?.len(), 1_201);

    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (1, 1));
    // the one leaf `b` rewrote
    assert_eq!(summary.pages_deleted, 1);
    assert_eq!(pages(&storage).await?, pages_before - 1);
    assert_eq!(listed(&storage, "chunks").await?.len(), 1_200);

    // with nothing in memory
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.lookup_branch("main").await?, b);
    assert_eq!(state(&reopened, "main").await?, want);
    Ok(())
}

#[tokio_test]
async fn pages_a_merge_took_from_its_source_survive_the_source() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &history_config()).await?;
    let base = commit(&repo, "main", async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        fill(s, "/a", 0..50, 0).await
    })
    .await?;
    repo.create_branch("dev", &base).await?;
    let d1 = commit(&repo, "dev", async |s| {
        add_array(s, "/new", &[20, 20]).await?;
        fill(s, "/new", 0..300, 1_000).await
    })
    .await?;
    let before_d2 = page_names(&storage).await?;
    let d2 = commit(&repo, "dev", async |s| fill(s, "/a", 50..60, 2_000).await).await?;
    let d2_pages: HashSet<_> =
        page_names(&storage).await?.difference(&before_d2).cloned().collect();
    assert!(!d2_pages.is_empty());
    // main did not move since `dev` left it: the merge commit takes the source's pages
    let m = merged(&repo, "dev", "main").await?;
    repo.delete_branch("dev").await?;
    let want = state(&repo, "main").await?;

    let result =
        expire_before(&repo, now_between_commits().await, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&base, &d1, &d2]));
    assert!(result.kept_as_merge_base.is_empty());

    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (3, 0));
    assert!(d2_pages.is_subset(&page_names(&storage).await?));
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.lookup_branch("main").await?, m);
    assert_eq!(state(&reopened, "main").await?, want);
    Ok(())
}

#[tokio_test]
async fn pages_of_merged_detached_snapshots_survive_them() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &history_config()).await?;
    let base = commit(&repo, "main", async |s| {
        Ok(s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?)
    })
    .await?;
    // each source creates its array: the batch commit keeps the source's leaves
    let before_sources = page_names(&storage).await?;
    let mut sources = Vec::new();
    for (p, salt) in [("/a", 0), ("/b", 1_000)] {
        let mut session = repo.detached_session(&base).await?;
        add_array(&mut session, p, &[20, 20]).await?;
        fill(&mut session, p, 0..300, salt).await?;
        sources.push(session.write_detached("task", None).await?);
    }
    let source_pages: HashSet<_> =
        page_names(&storage).await?.difference(&before_sources).cloned().collect();
    let options = MergeBatchOptions::default;
    let outcome =
        repo.merge_batch("main", &base, &sources, &SkipConflicting, options()).await?;
    assert_eq!(outcome.merged, sources);
    assert!(outcome.skipped.is_empty());
    let want = state(&repo, "main").await?;
    assert_eq!(listed(&storage, "snapshots").await?.len(), 5);

    // No ref reaches the detached snapshots and the batch commit doesn't link to
    // them: they go by age, without an expiration.
    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (2, 0));
    assert_eq!(listed(&storage, "snapshots").await?.len(), 3);
    assert!(!source_pages.is_disjoint(&page_names(&storage).await?));

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(state(&reopened, "main").await?, want);
    // a detached snapshot that is gone can't be merged again
    let err = reopened
        .merge_batch("main", &base, &sources[..1], &SkipConflicting, options())
        .await
        .expect_err("a deleted source");
    assert!(matches!(err.kind, RepositoryErrorKind::SnapshotNotFound { .. }), "{err}");
    Ok(())
}

#[tokio_test]
async fn gc_keeps_the_source_of_a_merge() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &history_config()).await?;
    let base = commit(&repo, "main", async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        fill(s, "/a", 0..50, 0).await
    })
    .await?;
    repo.create_branch("dev", &base).await?;
    let d1 = commit(&repo, "dev", async |s| {
        add_array(s, "/d", &[20, 20]).await?;
        fill(s, "/d", 0..300, 1_000).await
    })
    .await?;
    let d2 = commit(&repo, "dev", async |s| fill(s, "/a", 50..60, 2_000).await).await?;
    let moved =
        commit(&repo, "main", async |s| fill(s, "/a", 0..10, 3_000).await).await?;
    let m = merged(&repo, "dev", "main").await?;
    assert_eq!(repo.lookup_snapshot(&m).await?.parent_id, Some(moved));
    repo.delete_branch("dev").await?;
    let want = [snapshot_state(&repo, &d1).await?, snapshot_state(&repo, &d2).await?];

    // no expiration: dev's commits are reached through the merge commit only
    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!(
        (summary.snapshots_deleted, summary.pages_deleted, summary.chunks_deleted),
        (0, 0, 0)
    );
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    for (id, want) in [d1, d2].iter().zip(want) {
        assert_eq!(snapshot_state(&reopened, id).await?, want);
    }
    Ok(())
}

#[tokio_test]
async fn gc_keeps_merged_ancestors() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &history_config()).await?;
    let a = commit(&repo, "main", async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        fill(s, "/a", 0..50, 0).await
    })
    .await?;
    repo.create_branch("dev", &a).await?;
    let d1 = commit(&repo, "dev", async |s| {
        add_array(s, "/d", &[20, 20]).await?;
        fill(s, "/d", 0..300, 1_000).await
    })
    .await?;
    let b = commit(&repo, "main", async |s| fill(s, "/a", 0..10, 3_000).await).await?;
    let m = merged(&repo, "dev", "main").await?;
    let c = commit(&repo, "main", async |s| fill(s, "/a", 10..20, 4_000).await).await?;
    let cutoff = now_between_commits().await;
    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&a, &b, &m]));
    assert_eq!(result.edited_snapshots, ids(&[&c, &d1]));
    // after this `c` reaches `d1` through its merged ancestors only
    repo.delete_branch("dev").await?;
    let want = snapshot_state(&repo, &d1).await?;

    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!(summary.snapshots_deleted, 3);
    // `d1` keeps `a`'s chunks, `c` keeps `b`'s
    assert_eq!(summary.chunks_deleted, 0);
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(snapshot_state(&reopened, &d1).await?, want);
    assert_eq!(reopened.merge_base(&c, &d1).await?, MergeBase::AlreadyMerged);
    Ok(())
}

/// Index trees with pages below their roots, base and delta.
fn index_config() -> Ic3Config {
    Ic3Config {
        node_leaf_target_bytes: Some(1 << 10),
        index_leaf_target_bytes: Some(1 << 10),
        internal_target_bytes: Some(1 << 10),
        root_budget_bytes: Some(1 << 10),
        index_root_budget_bytes: Some(1 << 10),
        delta_root_budget_bytes: Some(1 << 10),
        ..Ic3Config::default()
    }
}

/// The paths of the groups whose `/n` is in `[lo, hi)`, sorted.
async fn numbered(
    repo: &Repository,
    lo: i64,
    hi: Option<i64>,
) -> TestResult<Vec<String>> {
    let expr = QueryExpr::Range {
        index: "n".to_string(),
        lo: Some(serde_json::json!(lo)),
        hi: hi.map(|hi| serde_json::json!(hi)),
    };
    let session = repo.readonly_session(&branch("main")).await?;
    let QueryResult::Paths(found) =
        session.query(&expr, QueryOutput::Paths, None).await?
    else {
        panic!("paths expected");
    };
    let mut found: Vec<String> = found.iter().map(ToString::to_string).collect();
    found.sort();
    Ok(found)
}

#[tokio_test]
async fn an_index_answers_after_gc() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &index_config()).await?;
    let name = |i: i64| format!("/g{i:04}");
    commit(&repo, "main", async |s| {
        for i in 0..2_000 {
            s.add_group(path(&name(i)), group_meta(&serde_json::json!({"n": i}))).await?;
        }
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| {
        let index: IndexDefinition = serde_json::from_value(serde_json::json!({
            "name": "n", "value_type": "int64", "strict": false,
            "where": {"node_type": "group"},
            "pipeline": {"selector": {"attr": "/n"}},
        }))?;
        Ok(s.create_index(index).await?)
    })
    .await?;
    // a delta on main, and one on a branch that goes
    let tip = commit(&repo, "main", async |s| {
        for i in 0..500 {
            let attrs = serde_json::json!({"n": 10_000 + i});
            s.update_group(&path(&name(i)), group_meta(&attrs)).await?;
        }
        Ok(())
    })
    .await?;
    repo.create_branch("dev", &tip).await?;
    commit(&repo, "dev", async |s| {
        for i in 500..1_000 {
            let attrs = serde_json::json!({"n": 20_000 + i});
            s.update_group(&path(&name(i)), group_meta(&attrs)).await?;
        }
        Ok(())
    })
    .await?;
    repo.delete_branch("dev").await?;
    for dir in ["indexes/base", "indexes/delta"] {
        assert!(!listed(&storage, dir).await?.is_empty(), "{dir}");
    }
    let deltas_before = listed(&storage, "indexes/delta").await?.len();

    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!(summary.snapshots_deleted, 1);
    let deltas_after = listed(&storage, "indexes/delta").await?.len();
    assert!(0 < deltas_after && deltas_after < deltas_before);

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    let updated: Vec<String> = (0..500).map(name).collect();
    assert_eq!(numbered(&reopened, 10_000, None).await?, updated);
    let unchanged: Vec<String> = (500..2_000).map(name).collect();
    assert_eq!(numbered(&reopened, 0, Some(10_000)).await?, unchanged);
    Ok(())
}

#[tokio_test]
async fn the_design_doc_repository_after_expiration_and_gc() -> TestResult {
    the_design_doc_repository_after_expiration_and_gc_in(new_in_memory_storage().await?)
        .await
}

#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn the_design_doc_repository_after_expiration_and_gc_in_filesystem() -> TestResult {
    let dir = tempfile::tempdir()?;
    let storage = icechunk::storage::new_filesystem_storage(dir.path()).await?;
    the_design_doc_repository_after_expiration_and_gc_in(storage).await
}

async fn the_design_doc_repository_after_expiration_and_gc_in(
    storage: Arc<dyn Storage + Send + Sync>,
) -> TestResult {
    let repo = create_v3(&storage).await?;
    let (cutoff, c) = design_doc_repo(&repo).await?;
    let names = ["main", "develop", "test", "qa"];
    let mut want = Vec::new();
    for name in names {
        want.push(state(&repo, name).await?);
    }
    assert_eq!(listed(&storage, "snapshots").await?.len(), 15);

    // 1 and 4 (Task 3.6); then 3 and 5, which only the deleted tags kept
    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&c["1"], &c["4"]]));
    let result = expire_before(&repo, cutoff, DELETE, DELETE).await?;
    assert_eq!(result.released_snapshots, ids(&[&c["3"], &c["5"]]));
    let tags: HashSet<Ref> =
        [Ref::Tag("tag1".to_string()), Ref::Tag("tag2".to_string())].into();
    assert_eq!(result.deleted_refs, tags);
    assert_eq!(result.kept_as_merge_base, ids(&[&c["2"], &c["6"], &c["7"]]));

    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!(summary.snapshots_deleted, 4);
    assert_eq!(listed(&storage, "snapshots").await?.len(), 11);

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    let on = |name: &str| VersionInfo::BranchTipRef(name.to_string());
    assert_eq!(messages(&reopened, &on("main")).await?, ["14", "13", "12", "2", INITIAL]);
    assert_eq!(
        messages(&reopened, &on("develop")).await?,
        ["11", "10", "6", "2", INITIAL]
    );
    assert_eq!(messages(&reopened, &on("test")).await?, ["9", "7", "6", "2", INITIAL]);
    assert_eq!(messages(&reopened, &on("qa")).await?, ["8", "7", "6", "2", INITIAL]);
    for (name, want) in names.into_iter().zip(want) {
        assert_eq!(state(&reopened, name).await?, want, "{name}");
    }
    // and the merge bases are the ones the branches had
    for (target, source, base) in [("14", "11", "2"), ("11", "9", "6"), ("9", "8", "7")] {
        assert_eq!(
            reopened.merge_base(&c[target], &c[source]).await?,
            MergeBase::Unique(c[base].clone()),
            "{target} and {source}"
        );
    }
    Ok(())
}

/// What an upgrade leaves: chunk objects at `chunks/<id>`, referenced by snapshots.
/// The snapshot that expiration releases releases the chunk only it referenced.
#[tokio_test]
async fn gc_deletes_icechunk_2_chunks_after_expiration() -> TestResult {
    let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let (old, new) = (ChunkId::random(), ChunkId::random());
    for id in [&old, &new] {
        repo.asset_manager()
            .write_chunk("/a", &[0, 0], id.clone(), chunk_bytes(0))
            .await?;
    }
    let v2_ref = |id: &ChunkId| {
        ChunkPayload::Ref(ChunkRef { id: id.clone(), offset: 0, length: 640 })
    };

    let a = commit(&repo, "main", async |s| {
        add_array(s, "/a", &[2, 2]).await?;
        s.set_chunk_ref(path("/a"), coords(&[0, 0]), Some(v2_ref(&old))).await?;
        Ok(())
    })
    .await?;
    let cutoff = now_between_commits().await;
    commit(&repo, "main", async |s| {
        s.set_chunk_ref(path("/a"), coords(&[0, 0]), Some(v2_ref(&new))).await?;
        Ok(())
    })
    .await?;
    assert_eq!(listed(&storage, "chunks").await?.len(), 2);

    // both snapshots are entries: both chunks are referenced
    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (0, 0));

    let result = expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    assert_eq!(result.released_snapshots, ids(&[&a]));
    assert_eq!(listed(&storage, "chunks").await?.len(), 2);

    let dry = collect(&repo, now_between_commits().await, true).await?;
    assert_eq!((dry.snapshots_deleted, dry.chunks_deleted), (1, 1));
    assert_eq!(listed(&storage, "chunks").await?.len(), 2);

    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (1, 1));
    assert_eq!(listed(&storage, "chunks").await?, [new.to_string()]);
    Ok(())
}
