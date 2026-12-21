//! Squash of the last commits of a branch in spec version 3 repositories (design doc 023).

use std::sync::Arc;

use icechunk::{
    Repository,
    format::{
        IcechunkFormatErrorKind, SnapshotId, format_constants::SpecVersionBin,
        repo_info::UpdateType, snapshot::SnapshotProperties, v3::page::SnapshotKind,
    },
    ic3::{compact::CompactionScope, merge::resolver::Strict},
    new_in_memory_storage,
    refs::RefErrorKind,
    repository::{MergeOutcome, RepositoryErrorKind, RepositoryResult, VersionInfo},
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::test_ic3::{
    add_array, chunk_bytes, create_v3, last_change, path, read_chunk,
    repo_with_an_index_delta, snapshot_generation, write_chunk,
};
use crate::test_ic3_gc::{collect, now_between_commits};
use crate::test_ic3_merge::{TestResult, ancestry, branch, commit, merge, ops_count};

async fn squash(
    repo: &Repository,
    branch: &str,
    onto: &SnapshotId,
    message: &str,
) -> RepositoryResult<SnapshotId> {
    repo.squash(branch, &VersionInfo::SnapshotId(onto.clone()), message, None).await
}

/// A commit on `branch` that writes chunk `[row, col]` of `/a`.
async fn commit_chunk(
    repo: &Repository,
    branch: &str,
    coords: [u32; 2],
    i: usize,
) -> TestResult<SnapshotId> {
    commit(repo, branch, async |s| {
        write_chunk(s, "/a", &coords, chunk_bytes(i)).await?;
        Ok(())
    })
    .await
}

/// `main` at `m` (an array with one chunk), then the commits `t1`, `t2` and `t3`.
struct Series {
    m: SnapshotId,
    t: [SnapshotId; 3],
}

async fn series(repo: &Repository) -> TestResult<Series> {
    let m = commit(repo, "main", async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunk(s, "/a", &[1, 1], chunk_bytes(0)).await?;
        Ok(())
    })
    .await?;
    let t = [
        commit_chunk(repo, "main", [0, 0], 1).await?,
        commit_chunk(repo, "main", [0, 1], 2).await?,
        commit_chunk(repo, "main", [1, 0], 3).await?,
    ];
    Ok(Series { m, t })
}

async fn start() -> TestResult<(Repository, Series)> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let s = series(&repo).await?;
    Ok((repo, s))
}

async fn assert_chunks(repo: &Repository, version: VersionInfo, n: usize) -> TestResult {
    let session = repo.readonly_session(&version).await?;
    for (i, c) in [[1, 1], [0, 0], [0, 1], [1, 0]].into_iter().enumerate().take(n) {
        assert_eq!(read_chunk(&session, "/a", &c).await?, Some(chunk_bytes(i)));
    }
    Ok(())
}

// ic[verify squash.result.content]
// ic[verify squash.result.parent]
// ic[verify squash.result.message]
// ic[verify squash.result.new-id]
// ic[verify squash.result.one-commit]
#[tokio_test]
async fn a_squash_joins_the_last_commits() -> TestResult {
    let (repo, Series { m, t }) = start().await?;
    let q = squash(&repo, "main", &m, "Ingest 2026-12").await?;

    assert_eq!(repo.lookup_branch("main").await?, q);
    assert!(!t.contains(&q));
    assert_eq!(ancestry(&repo, "main").await?[..2], [q.clone(), m.clone()]);
    assert_eq!(repo.lookup_snapshot(&q).await?.message, "Ingest 2026-12");
    assert_chunks(&repo, VersionInfo::SnapshotId(q.clone()), 4).await?;

    let q_data = repo.asset_manager().fetch_snapshot_v3(&q).await?.data.clone();
    let t3_data = repo.asset_manager().fetch_snapshot_v3(&t[2]).await?.data.clone();
    assert_eq!(q_data.nodes, t3_data.nodes);
    assert_eq!(q_data.chunk_refs, t3_data.chunk_refs);
    assert_eq!(q_data.indexes, t3_data.indexes);
    assert_eq!(q_data.kind, SnapshotKind::Commit);
    Ok(())
}

#[tokio_test]
async fn a_squash_of_a_compaction_tip_gives_a_commit() -> TestResult {
    let (repo, granule) = repo_with_an_index_delta().await?;
    let onto = repo.lookup_snapshot(&granule).await?.parent_id;
    let onto = onto.expect("the commit of the indexes");
    let tip =
        repo.compact_indexes("main", CompactionScope::All, None).await?.expect("a delta");
    let am = repo.asset_manager();
    assert_eq!(am.fetch_snapshot_v3(&tip).await?.data.kind, SnapshotKind::Maintenance);

    let q = squash(&repo, "main", &onto, "q").await?;
    assert_eq!(am.fetch_snapshot_v3(&q).await?.data.kind, SnapshotKind::Commit);
    Ok(())
}

// ic[verify squash.result.timestamp]
// ic[verify squash.result.generation]
#[tokio_test]
async fn a_squash_stamps_the_new_commit_after_the_old_tip() -> TestResult {
    let (repo, Series { m, t }) = start().await?;
    let q = squash(&repo, "main", &m, "q").await?;
    let flushed_at = async |id: &SnapshotId| {
        Ok::<_, Box<dyn std::error::Error>>(
            repo.asset_manager().fetch_snapshot_v3(id).await?.data.flushed_at,
        )
    };
    assert!(flushed_at(&q).await? > flushed_at(&t[2]).await?);
    assert_eq!(
        snapshot_generation(&repo, &q).await?,
        snapshot_generation(&repo, &t[2]).await? + 1
    );
    Ok(())
}

// ic[verify squash.result.message]
#[tokio_test]
async fn the_given_metadata_goes_over_the_default_metadata() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let mut repo = create_v3(&storage).await?;
    let Series { m, .. } = series(&repo).await?;
    repo.set_default_commit_metadata(SnapshotProperties::from([
        ("team".to_string(), serde_json::json!("a")),
        ("run".to_string(), serde_json::json!(1)),
    ]));
    let given = SnapshotProperties::from([("run".to_string(), serde_json::json!(2))]);
    let q = repo
        .squash("main", &VersionInfo::SnapshotId(m.clone()), "q", Some(given))
        .await?;
    assert_eq!(
        repo.lookup_snapshot(&q).await?.metadata,
        SnapshotProperties::from([
            ("team".to_string(), serde_json::json!("a")),
            ("run".to_string(), serde_json::json!(2)),
        ])
    );
    let empty = squash(&repo, "main", &m, "").await?;
    assert_eq!(repo.lookup_snapshot(&empty).await?.message, "");
    Ok(())
}

// ic[verify squash.old.entries-kept]
// ic[verify squash.old.refs-kept]
#[tokio_test]
async fn the_old_commits_stay_readable() -> TestResult {
    let (repo, Series { m, t }) = start().await?;
    repo.create_tag("release", &t[1]).await?;
    repo.create_branch("dev", &t[0]).await?;
    let dev_before = ancestry(&repo, "dev").await?;
    squash(&repo, "main", &m, "q").await?;

    assert_chunks(&repo, VersionInfo::SnapshotId(t[2].clone()), 4).await?;
    assert_eq!(repo.lookup_tag("release").await?, t[1]);
    assert_eq!(repo.lookup_branch("dev").await?, t[0]);
    assert_eq!(ancestry(&repo, "dev").await?, dev_before);
    Ok(())
}

// ic[verify squash.links.merge-source]
#[tokio_test]
async fn a_merge_after_a_squash_does_not_import_again() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = commit(&repo, "main", async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunk(s, "/a", &[1, 1], chunk_bytes(0)).await?;
        Ok(())
    })
    .await?;
    repo.create_branch("feature", &m).await?;
    commit_chunk(&repo, "feature", [0, 0], 1).await?;
    let MergeOutcome::Merged(_) = merge(&repo, "feature", "main").await? else {
        panic!("a merge commit expected");
    };
    commit_chunk(&repo, "main", [0, 1], 2).await?;
    squash(&repo, "main", &m, "q").await?;

    assert_eq!(merge(&repo, "feature", "main").await?, MergeOutcome::NothingToMerge);
    commit_chunk(&repo, "feature", [1, 0], 3).await?;
    let MergeOutcome::Merged(_) = merge(&repo, "feature", "main").await? else {
        panic!("a merge commit expected");
    };
    let session = repo.readonly_session(&branch("main")).await?;
    for (c, i) in [([1, 1], 0), ([0, 0], 1), ([0, 1], 2), ([1, 0], 3)] {
        assert_eq!(read_chunk(&session, "/a", &c).await?, Some(chunk_bytes(i)));
    }
    Ok(())
}

// ic[verify squash.onto.ancestor]
#[tokio_test]
async fn a_squash_onto_the_initial_snapshot_joins_the_full_history() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let initial = repo.lookup_branch("main").await?;
    series(&repo).await?;
    let q = squash(&repo, "main", &initial, "q").await?;
    assert_eq!(ancestry(&repo, "main").await?, [q, initial]);
    Ok(())
}

// ic[verify squash.errors.onto-invalid]
#[tokio_test]
async fn a_squash_onto_the_branch_itself_fails_and_writes_nothing() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    series(&repo).await?;
    let ops = ops_count(&repo).await?;
    let snapshots = crate::test_ic3::listed(&storage, "snapshots").await?.len();

    let err = repo.squash("main", &branch("main"), "m", None).await.expect_err("onto");
    assert!(matches!(err.kind, RepositoryErrorKind::InvalidSquashOnto { .. }), "{err}");
    assert_eq!(ops_count(&repo).await?, ops);
    assert_eq!(crate::test_ic3::listed(&storage, "snapshots").await?.len(), snapshots);
    Ok(())
}

// ic[verify squash.series.one]
#[tokio_test]
async fn a_second_squash_onto_the_same_commit_works() -> TestResult {
    let (repo, Series { m, .. }) = start().await?;
    let q1 = squash(&repo, "main", &m, "q1").await?;
    let q2 = squash(&repo, "main", &m, "q2").await?;
    assert_eq!(ancestry(&repo, "main").await?[..2], [q2.clone(), m.clone()]);
    let UpdateType::CommitsSquashedUpdate { previous_snap_id, new_snap_id, .. } =
        last_change(&repo).await?
    else {
        panic!("a squash expected");
    };
    assert_eq!((previous_snap_id, new_snap_id), (q1, q2));
    Ok(())
}

// ic[verify squash.errors.onto-not-found]
// ic[verify squash.errors.onto-invalid]
// ic[verify squash.onto.ancestor]
#[tokio_test]
async fn a_squash_refuses_a_bad_onto() -> TestResult {
    let (repo, Series { m, .. }) = start().await?;
    repo.create_branch("dev", &m).await?;
    let d = commit_chunk(&repo, "dev", [3, 3], 9).await?;

    let err = repo.squash("main", &branch("nope"), "q", None).await.expect_err("name");
    assert!(
        matches!(&err.kind, RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(n)) if n == "nope"),
        "{err}"
    );
    let err = squash(&repo, "main", &SnapshotId::random(), "q").await.expect_err("id");
    assert!(
        matches!(
            err.kind,
            RepositoryErrorKind::FormatError(
                IcechunkFormatErrorKind::SnapshotIdNotFound { .. }
            )
        ),
        "{err}"
    );
    let err = squash(&repo, "main", &d, "q").await.expect_err("other branch");
    assert!(matches!(err.kind, RepositoryErrorKind::InvalidSquashOnto { .. }), "{err}");
    Ok(())
}

// ic[verify squash.version.v3-only]
#[tokio_test]
async fn a_squash_needs_spec_version_3() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let id = repo.lookup_branch("main").await?;
    let err = squash(&repo, "main", &id, "q").await.expect_err("spec version 2");
    assert!(
        matches!(&err.kind, RepositoryErrorKind::RequiresSpecVersion3 { operation, .. } if operation == "squash"),
        "{err}"
    );
    Ok(())
}

// ic[verify squash.flags.checked]
#[tokio_test]
async fn a_squash_needs_its_flags() -> TestResult {
    let (repo, Series { m, .. }) = start().await?;
    for flag in ["squash", "commit"] {
        repo.set_feature_flag(flag, Some(false)).await?;
        let err = squash(&repo, "main", &m, "q").await.expect_err("flag off");
        assert!(
            matches!(
                &err.kind,
                RepositoryErrorKind::FormatError(
                    IcechunkFormatErrorKind::FeatureFlagDisabled { feature_flag, .. }
                ) if feature_flag == flag
            ),
            "{err:?}"
        );
        repo.set_feature_flag(flag, None).await?;
    }
    for flag in ["amend", "update_chunks", "create_new_nodes"] {
        repo.set_feature_flag(flag, Some(false)).await?;
    }
    squash(&repo, "main", &m, "q").await?;
    Ok(())
}

#[tokio_test]
async fn a_gc_removes_the_old_commits_that_nothing_reaches() -> TestResult {
    let (repo, Series { m, t }) = start().await?;
    let q = squash(&repo, "main", &m, "q").await?;
    let cutoff = now_between_commits().await;
    assert_eq!(collect(&repo, cutoff, false).await?.snapshots_deleted, 3);
    for gone in &t {
        assert!(repo.lookup_snapshot(gone).await.is_err());
    }
    assert_chunks(&repo, VersionInfo::SnapshotId(q), 4).await?;

    let (repo, Series { m, t }) = start().await?;
    repo.create_tag("release", &t[1]).await?;
    let q = squash(&repo, "main", &m, "q").await?;
    let cutoff = now_between_commits().await;
    assert_eq!(collect(&repo, cutoff, false).await?.snapshots_deleted, 1);
    assert!(repo.lookup_snapshot(&t[0]).await.is_ok());
    assert!(repo.lookup_snapshot(&t[1]).await.is_ok());
    assert!(repo.lookup_snapshot(&t[2]).await.is_err());
    assert_chunks(&repo, VersionInfo::SnapshotId(q), 4).await?;
    Ok(())
}

// ic[verify squash.flags.checked]
#[tokio_test]
async fn a_squash_with_default_metadata_needs_that_flag() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let mut repo = create_v3(&storage).await?;
    let Series { m, .. } = series(&repo).await?;
    repo.set_feature_flag("set_default_commit_metadata", Some(false)).await?;
    // the flag matters only when default commit metadata is set
    squash(&repo, "main", &m, "without defaults").await?;

    repo.set_default_commit_metadata(SnapshotProperties::from([(
        "team".to_string(),
        serde_json::json!("a"),
    )]));
    let err = squash(&repo, "main", &m, "q").await.expect_err("flag off");
    assert!(
        matches!(
            &err.kind,
            RepositoryErrorKind::FormatError(
                IcechunkFormatErrorKind::FeatureFlagDisabled { feature_flag, .. }
            ) if feature_flag == "set_default_commit_metadata"
        ),
        "{err:?}"
    );
    Ok(())
}

// ic[verify squash.ops-log.update]
#[tokio_test]
async fn the_ops_log_records_the_squash() -> TestResult {
    let (repo, Series { m, t }) = start().await?;
    let q = squash(&repo, "main", &m, "q").await?;
    assert_eq!(
        last_change(&repo).await?,
        UpdateType::CommitsSquashedUpdate {
            branch: "main".to_string(),
            previous_snap_id: t[2].clone(),
            new_snap_id: q,
            onto_snap_id: m,
        }
    );
    Ok(())
}

#[tokio_test]
async fn a_session_on_the_old_tip_commits_with_a_rebase() -> TestResult {
    let (repo, Series { m, .. }) = start().await?;
    let mut session = repo.writable_session("main").await?;
    let q = squash(&repo, "main", &m, "q").await?;
    write_chunk(&mut session, "/a", &[1, 1], chunk_bytes(9)).await?;

    let id = session.commit("mine").rebase_with_resolver(&Strict, 3).execute().await?;
    assert_eq!(ancestry(&repo, "main").await?[..3], [id.clone(), q, m]);
    let reader = repo.readonly_session(&branch("main")).await?;
    assert_eq!(read_chunk(&reader, "/a", &[1, 1]).await?, Some(chunk_bytes(9)));
    assert_eq!(read_chunk(&reader, "/a", &[1, 0]).await?, Some(chunk_bytes(3)));
    Ok(())
}

#[tokio_test]
async fn a_merge_brings_back_an_array_that_the_squashed_series_deleted() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = commit(&repo, "main", async |s| add_array(s, "/a", &[4, 4]).await).await?;
    commit(&repo, "main", async |s| add_array(s, "/bad", &[4, 4]).await).await?;
    let t2 = commit_chunk(&repo, "main", [0, 0], 1).await?;
    commit(&repo, "main", async |s| Ok(s.delete_array(path("/bad")).await?)).await?;
    repo.create_branch("dev", &t2).await?;
    commit_chunk(&repo, "dev", [0, 1], 2).await?;
    squash(&repo, "main", &m, "q").await?;

    // Known limit (design doc 023): the merge base is `m`, so the deletion is not seen.
    let MergeOutcome::Merged(_) = merge(&repo, "dev", "main").await? else {
        panic!("a merge commit expected");
    };
    let reader = repo.readonly_session(&branch("main")).await?;
    assert!(reader.get_node(&path("/bad")).await.is_ok());
    Ok(())
}
