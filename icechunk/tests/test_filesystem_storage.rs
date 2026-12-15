//! Repositories on `FilesystemStorage`, which holds only spec version 3.

use std::{
    collections::HashSet,
    error::Error,
    fs::File,
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk::{
    Repository,
    format::{
        SnapshotId,
        format_constants::SpecVersionBin,
        v3::ids::{CATALOG_ROOTS_DIR, CHUNKS_DIR, WriterId, chunk_name, fanout_path},
    },
    ic3::merge::resolver::Strict,
    migrations::v2_to_v3::{CheckScope, UpgradeOutcome, migrate_2_to_3},
    new_local_filesystem_storage,
    repository::{RepositoryErrorKind, VersionInfo},
    storage::new_filesystem_storage,
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;
use tokio::{sync::Barrier, task::JoinSet};
use uuid::Uuid;

use crate::{
    test_ic3::{
        add_array, chunk_bytes, create_v3, group_meta, listed, path, read_chunk,
        write_chunk,
    },
    test_ic3_gc::{collect, now_between_commits},
    test_upgrade::options,
};

const WRITERS: u32 = 16;
const COMMITS_PER_WRITER: u32 = 20;

fn chunk_of(writer: u32, commit: u32) -> Bytes {
    chunk_bytes((writer * COMMITS_PER_WRITER + commit) as usize)
}

/// Each writer opens its own `Repository` on its own `FilesystemStorage` of the
/// same directory, so only the create-only writes of the catalog roots
/// serialize their commits. In every round all writers start from the same tip
/// and commit at once, so all but one must rebase. Every acknowledged commit
/// lands exactly once, with one catalog root each, and no staging file is left.
#[tokio_test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_commits_from_independent_repositories() -> Result<(), Box<dyn Error>>
{
    let dir = tempfile::tempdir()?;
    let root = dir.path().to_path_buf();
    let storage = new_filesystem_storage(&root).await?;
    let created = create_v3(&storage).await?;
    let initial = created.lookup_branch("main").await?;
    let roots_before = listed(&storage, CATALOG_ROOTS_DIR).await?.len();

    let barrier = Arc::new(Barrier::new(WRITERS as usize));
    let mut set = JoinSet::new();
    for writer in 0..WRITERS {
        let root = root.clone();
        let barrier = Arc::clone(&barrier);
        set.spawn(async move { make_commits(root, writer, &barrier).await });
    }
    let mut acknowledged = HashSet::new();
    while let Some(res) = set.join_next().await {
        acknowledged.extend(res?.map_err(|e| e as Box<dyn Error>)?);
    }
    let total = (WRITERS * COMMITS_PER_WRITER) as usize;
    assert_eq!(acknowledged.len(), total);

    let repo = Repository::open(new_filesystem_storage(&root).await?).execute().await?;
    let ancestry = main_ancestry(&repo).await?;
    assert_eq!(ancestry.len(), total + 1);
    assert_eq!(ancestry.last(), Some(&initial));
    let in_ancestry: HashSet<_> = ancestry.into_iter().collect();
    let missing: Vec<_> = acknowledged.difference(&in_ancestry).collect();
    assert_eq!(missing, Vec::<&SnapshotId>::new());
    assert_eq!(listed(&storage, CATALOG_ROOTS_DIR).await?.len(), roots_before + total);

    let tip =
        repo.readonly_session(&VersionInfo::BranchTipRef("main".to_string())).await?;
    for writer in 0..WRITERS {
        let p = format!("/writer_{writer}");
        for commit in 0..COMMITS_PER_WRITER {
            let chunk = read_chunk(&tip, &p, &[commit, 0]).await?;
            assert_eq!(chunk, Some(chunk_of(writer, commit)), "{p} chunk {commit}");
        }
    }

    assert_eq!(staging_files(&root)?, Vec::<PathBuf>::new());
    Ok(())
}

async fn make_commits(
    root: PathBuf,
    writer: u32,
    barrier: &Barrier,
) -> Result<Vec<SnapshotId>, Box<dyn Error + Send + Sync>> {
    let repo = Repository::open(new_filesystem_storage(&root).await?).execute().await?;
    let p = format!("/writer_{writer}");
    let mut snapshots = Vec::new();
    for commit in 0..COMMITS_PER_WRITER {
        let mut session = repo.writable_session("main").await?;
        if commit == 0 {
            add_array(&mut session, &p, &[u64::from(COMMITS_PER_WRITER), 1])
                .await
                .map_err(|e| e.to_string())?;
        }
        write_chunk(&mut session, &p, &[commit, 0], chunk_of(writer, commit))
            .await
            .map_err(|e| e.to_string())?;
        // A failing writer returns early and the test aborts the others, so
        // no one waits here forever.
        barrier.wait().await;
        // Every failed attempt is caused by another writer's commit landing,
        // so this many attempts always suffice.
        let attempts = (WRITERS * COMMITS_PER_WRITER) as u16;
        let snapshot = session
            .commit(format!("writer {writer} commit {commit}"))
            .rebase_with_resolver(&Strict, attempts)
            .execute()
            .await?;
        snapshots.push(snapshot);
    }
    Ok(snapshots)
}

/// GC with `storage_leftovers` sweeps a staging file that a crashed write left
/// behind next to a chunk once it is older than
/// `FilesystemStorage::SWEEP_MIN_AGE`, and keeps a younger one in the root.
/// The dry run only counts. The repository still opens with the same history.
#[tokio_test]
async fn gc_sweeps_staging_leftovers() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().to_path_buf();
    let storage = new_filesystem_storage(&root).await?;
    let repo = create_v3(&storage).await?;
    for name in ["/a", "/b"] {
        let mut session = repo.writable_session("main").await?;
        session.add_group(path(name), group_meta(&serde_json::json!({}))).await?;
        session.commit(name).execute().await?;
    }
    let ancestry = main_ancestry(&repo).await?;

    let chunk = fanout_path(CHUNKS_DIR, &chunk_name(&WriterId::random(), 0));
    let old = root.join(format!("{chunk}.staging.{}", Uuid::new_v4()));
    let young = root.join(format!("recent.staging.{}", Uuid::new_v4()));
    std::fs::create_dir_all(old.parent().ok_or("no parent")?)?;
    for leftover in [&old, &young] {
        std::fs::write(leftover, b"leftover")?;
    }
    File::options().write(true).open(&old)?.set_modified(two_days_ago())?;

    let summary = collect(&repo, now_between_commits().await, true).await?;
    assert_eq!(summary.storage_leftovers_deleted, 1);
    assert!(old.try_exists()? && young.try_exists()?);

    let summary = collect(&repo, now_between_commits().await, false).await?;
    assert_eq!(summary.storage_leftovers_deleted, 1);
    assert_eq!(staging_files(&root)?, vec![young]);

    let reopened =
        Repository::open(new_filesystem_storage(&root).await?).execute().await?;
    assert_eq!(main_ancestry(&reopened).await?, ancestry);
    Ok(())
}

/// A new `FilesystemStorage` on the directory sees a commit, and so does the
/// local filesystem storage: no key is special to either.
#[tokio_test]
async fn reopening_after_a_commit_sees_it() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let repo = create_v3(&new_filesystem_storage(dir.path()).await?).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
    let committed = session.commit("on a filesystem").execute().await?;

    for storage in [
        new_filesystem_storage(dir.path()).await?,
        new_local_filesystem_storage(dir.path()).await?,
    ] {
        let repo = Repository::open(storage).execute().await?;
        assert_eq!(repo.spec_version(), SpecVersionBin::V3);
        assert_eq!(repo.lookup_branch("main").await?, committed);
        let tip =
            repo.readonly_session(&VersionInfo::BranchTipRef("main".to_string())).await?;
        tip.get_node(&path("/g")).await?;
    }
    Ok(())
}

/// Creators, each with its own `FilesystemStorage` on one directory, race to
/// create the repository: exactly one succeeds, and the repository holds its
/// initial snapshot.
#[tokio_test(flavor = "multi_thread", worker_threads = 4)]
async fn one_of_concurrent_creators_wins() -> Result<(), Box<dyn Error>> {
    const CREATORS: usize = 8;
    let dir = tempfile::tempdir()?;
    let barrier = Arc::new(Barrier::new(CREATORS));
    let mut set = JoinSet::new();
    for _ in 0..CREATORS {
        let root = dir.path().to_path_buf();
        let barrier = Arc::clone(&barrier);
        set.spawn(async move {
            let storage = new_filesystem_storage(&root).await?;
            barrier.wait().await;
            let repo = Repository::create(storage)
                .spec_version(SpecVersionBin::V3)
                .execute()
                .await?;
            Ok::<_, Box<dyn Error + Send + Sync>>(repo.lookup_branch("main").await?)
        });
    }
    let outcomes = set.join_all().await;
    let won: Vec<_> = outcomes.iter().filter_map(|res| res.as_ref().ok()).collect();
    assert_eq!(won.len(), 1, "{outcomes:?}");

    let repo =
        Repository::open(new_filesystem_storage(dir.path()).await?).execute().await?;
    assert_eq!(main_ancestry(&repo).await?, vec![won[0].clone()]);
    Ok(())
}

/// `FilesystemStorage` can't open a spec version 2 repository and names the
/// upgrade; once upgraded through the local filesystem storage, it opens.
#[tokio_test]
async fn opening_a_v2_repository_names_the_upgrade() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let local = new_local_filesystem_storage(dir.path()).await?;
    let repo = Repository::create(Arc::clone(&local))
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
    let committed = session.commit("on spec version 2").execute().await?;

    let res = Repository::open(new_filesystem_storage(dir.path()).await?).execute().await;
    assert!(
        matches!(
            &res,
            Err(err) if matches!(
                err.kind,
                RepositoryErrorKind::SpecVersionBelowStorageMinimum {
                    found: SpecVersionBin::V2,
                    minimum: SpecVersionBin::V3,
                }
            ) && err.kind.to_string().contains("local_filesystem_storage")
        ),
        "{:?}",
        res.err()
    );

    let repo = Repository::open(local).execute().await?;
    let mut upgrade = options(CheckScope::All);
    upgrade.no_other_writers = true;
    let report = migrate_2_to_3(repo, upgrade).await?;
    assert_eq!(report.outcome, UpgradeOutcome::Switched);

    let repo =
        Repository::open(new_filesystem_storage(dir.path()).await?).execute().await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V3);
    assert_eq!(repo.lookup_branch("main").await?, committed);
    Ok(())
}

fn two_days_ago() -> SystemTime {
    SystemTime::now() - Duration::from_secs(2 * 24 * 60 * 60)
}

async fn main_ancestry(repo: &Repository) -> Result<Vec<SnapshotId>, Box<dyn Error>> {
    Ok(repo
        .ancestry(&VersionInfo::BranchTipRef("main".to_string()))
        .await?
        .map_ok(|info| info.id)
        .try_collect()
        .await?)
}

/// The staging files anywhere under `root`, sorted.
fn staging_files(root: &FsPath) -> Result<Vec<PathBuf>, Box<dyn Error>> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().contains(".staging."))
            {
                found.push(path);
            }
        }
    }
    found.sort();
    Ok(found)
}
