//! Batched merges of detached snapshots.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use bytes::Bytes;
use icechunk::{
    Repository,
    format::{Path, SnapshotId, format_constants::SpecVersionBin, repo_info::UpdateType},
    ic3::{
        index::IndexDefinition,
        merge::{
            batch::{AbortOnConflict, MergeBatchOptions, SkipConflicting},
            resolver::{
                BasicMergeConflictResolver, ChunksConflict, ChunksResolution,
                MergeConflictResolver, Side, SolverContext, SolverResult,
            },
        },
        query::{QueryExpr, QueryOutput, QueryResult},
    },
    new_in_memory_storage,
    repository::RepositoryErrorKind,
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::{
    test_ic3::{
        add_array, coords, create_v3, group_meta, last_change, main_session, path,
        write_chunk,
    },
    test_ic3_merge::{TestResult, ancestry, commit, state},
};

/// main = initial → B0, where B0 has `/a` with 16 chunks along one dimension.
async fn setup(repo: &Repository) -> TestResult<SnapshotId> {
    commit(repo, "main", async |s| {
        add_array(s, "/a", &[16]).await?;
        Ok(())
    })
    .await
}

/// A detached snapshot on `base` writing `chunks` of `/a` with `byte`.
async fn task(
    repo: &Repository,
    base: &SnapshotId,
    chunks: &[u32],
    byte: u8,
) -> TestResult<SnapshotId> {
    let mut s = repo.detached_session(base).await?;
    for c in chunks {
        write_chunk(&mut s, "/a", &[*c], Bytes::from(vec![byte])).await?;
    }
    Ok(s.write_detached("task", None).await?)
}

fn opts() -> MergeBatchOptions {
    MergeBatchOptions::default()
}

/// The chunks of `/a` on main.
async fn chunks(repo: &Repository) -> TestResult<BTreeMap<Vec<u32>, Bytes>> {
    Ok(state(repo, "main").await?.remove("/a").expect("/a on main").1)
}

fn expected(chunks: &[(u32, u8)]) -> BTreeMap<Vec<u32>, Bytes> {
    chunks.iter().map(|(c, b)| (vec![*c], Bytes::from(vec![*b]))).collect()
}

#[tokio_test]
async fn batch_is_one_commit() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let initial = repo.lookup_branch("main").await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0, 1], 1).await?;
    let s2 = task(&repo, &b0, &[2, 3], 2).await?;
    let s3 = task(&repo, &b0, &[4], 3).await?;

    let sources = [s1, s2, s3];
    let outcome =
        repo.merge_batch("main", &b0, &sources, &SkipConflicting, opts()).await?;
    assert_eq!(outcome.merged, sources);
    assert!(outcome.skipped.is_empty());
    let tip = outcome.tip.expect("a batch commit");
    assert_eq!(repo.lookup_branch("main").await?, tip);
    assert_eq!(ancestry(&repo, "main").await?, [tip.clone(), b0.clone(), initial]);
    let info = repo.lookup_snapshot(&tip).await?;
    assert_eq!(info.parent_id, Some(b0.clone()));
    assert_eq!(info.merge_source, None);
    assert_eq!(info.message, "Merge 3 snapshots into main");
    let snap = repo.asset_manager().fetch_snapshot_v3(&tip).await?;
    assert_eq!(snap.data.parent_id, Some(b0));
    assert_eq!(chunks(&repo).await?, expected(&[(0, 1), (1, 1), (2, 2), (3, 2), (4, 3)]));
    assert_eq!(
        last_change(&repo).await?,
        UpdateType::NewCommitUpdate { branch: "main".to_string(), new_snap_id: tip }
    );
    Ok(())
}

#[tokio_test]
async fn target_moved_since_base() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let t = commit(&repo, "main", async |s| {
        write_chunk(s, "/a", &[9], Bytes::from_static(&[9])).await?;
        Ok(())
    })
    .await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[1], 2).await?;

    let outcome =
        repo.merge_batch("main", &b0, &[s1, s2], &SkipConflicting, opts()).await?;
    let tip = outcome.tip.expect("a batch commit");
    assert_eq!(repo.lookup_snapshot(&tip).await?.parent_id, Some(t.clone()));
    assert_eq!(
        repo.asset_manager().fetch_snapshot_v3(&tip).await?.data.parent_id,
        Some(t)
    );
    assert_eq!(chunks(&repo).await?, expected(&[(0, 1), (1, 2), (9, 9)]));
    Ok(())
}

#[tokio_test]
async fn conflicting_source_is_skipped() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[0], 2).await?;

    let outcome = repo
        .merge_batch("main", &b0, &[s1.clone(), s2.clone()], &SkipConflicting, opts())
        .await?;
    assert_eq!(outcome.merged, [s1]);
    assert_eq!(outcome.skipped.len(), 1);
    assert_eq!(outcome.skipped[0].0, s2);
    assert!(!outcome.skipped[0].1.is_empty());
    assert_eq!(repo.lookup_branch("main").await?, outcome.tip.expect("a batch commit"));
    assert_eq!(chunks(&repo).await?, expected(&[(0, 1)]));
    Ok(())
}

#[tokio_test]
async fn abort_publishes_nothing() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[0], 2).await?;

    let err = repo
        .merge_batch("main", &b0, &[s1, s2.clone()], &AbortOnConflict, opts())
        .await
        .expect_err("an aborted batch");
    let RepositoryErrorKind::MergeBatchAborted { source_snapshot, conflicts } = &err.kind
    else {
        panic!("MergeBatchAborted expected, got {err}");
    };
    assert_eq!(source_snapshot, &s2);
    assert!(!conflicts.is_empty());
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

#[tokio_test]
async fn all_skipped_is_no_commit() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let t = commit(&repo, "main", async |s| {
        write_chunk(s, "/a", &[0], Bytes::from_static(&[9])).await?;
        Ok(())
    })
    .await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;

    let outcome = repo
        .merge_batch("main", &b0, std::slice::from_ref(&s1), &SkipConflicting, opts())
        .await?;
    assert_eq!(outcome.tip, None);
    assert!(outcome.merged.is_empty());
    assert_eq!(outcome.skipped.len(), 1);
    assert_eq!(outcome.skipped[0].0, s1);
    assert_eq!(repo.lookup_branch("main").await?, t);
    Ok(())
}

#[tokio_test]
async fn wrong_base_is_refused() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let initial = repo.lookup_branch("main").await?;
    let b0 = setup(&repo).await?;
    let mut s = repo.detached_session(&initial).await?;
    add_array(&mut s, "/b", &[4]).await?;
    let wrong = s.write_detached("task on initial", None).await?;
    let right = task(&repo, &b0, &[0], 1).await?;

    let err = repo
        .merge_batch("main", &b0, &[right, wrong.clone()], &SkipConflicting, opts())
        .await
        .expect_err("a source on another base");
    let RepositoryErrorKind::MergeBatchWrongBase { source_snapshot, base, parent } =
        &err.kind
    else {
        panic!("MergeBatchWrongBase expected, got {err}");
    };
    assert_eq!((source_snapshot, base, parent), (&wrong, &b0, &Some(initial)));
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

#[tokio_test]
async fn base_must_be_in_the_branch() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let initial = repo.lookup_branch("main").await?;
    let b0 = setup(&repo).await?;
    repo.create_branch("dev", &initial).await?;
    let d = commit(&repo, "dev", async |s| {
        add_array(s, "/a", &[16]).await?;
        Ok(())
    })
    .await?;
    let s1 = task(&repo, &d, &[0], 1).await?;

    let err = repo
        .merge_batch("main", &d, &[s1], &SkipConflicting, opts())
        .await
        .expect_err("a base off the branch");
    let RepositoryErrorKind::MergeBatchBaseNotInBranch { base, branch } = &err.kind
    else {
        panic!("MergeBatchBaseNotInBranch expected, got {err}");
    };
    assert_eq!((base, branch.as_str()), (&d, "main"));
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

#[tokio_test]
async fn duplicate_source_is_refused() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[1], 2).await?;

    let err = repo
        .merge_batch("main", &b0, &[s1.clone(), s2, s1.clone()], &SkipConflicting, opts())
        .await
        .expect_err("a source listed twice");
    let RepositoryErrorKind::MergeBatchDuplicateSource { source_snapshot } = &err.kind
    else {
        panic!("MergeBatchDuplicateSource expected, got {err}");
    };
    assert_eq!(source_snapshot, &s1);
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

#[tokio_test]
async fn empty_batch_is_no_commit() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let changes = last_change(&repo).await?;

    let outcome = repo.merge_batch("main", &b0, &[], &SkipConflicting, opts()).await?;
    assert_eq!(outcome.tip, None);
    assert!(outcome.merged.is_empty());
    assert!(outcome.skipped.is_empty());
    assert_eq!(repo.lookup_branch("main").await?, b0);
    assert_eq!(last_change(&repo).await?, changes);
    Ok(())
}

#[tokio_test]
async fn merge_batch_needs_spec_version_3() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let tip = repo.lookup_branch("main").await?;
    let err = repo
        .merge_batch("main", &tip, &[], &SkipConflicting, opts())
        .await
        .expect_err("spec version 2");
    assert!(matches!(err.kind, RepositoryErrorKind::Unsupported(_)), "{err}");
    assert!(err.to_string().contains("spec version 2"), "{err}");
    Ok(())
}

#[tokio_test]
async fn resolver_runs_before_the_policy() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[0], 2).await?;
    let resolver = BasicMergeConflictResolver {
        merge_attributes: false,
        on_chunk_conflict: Some(Side::Source),
    };
    let options = MergeBatchOptions {
        resolver: Some(Arc::new(resolver)),
        ..MergeBatchOptions::default()
    };

    let outcome = repo
        .merge_batch("main", &b0, &[s1.clone(), s2.clone()], &AbortOnConflict, options)
        .await?;
    assert_eq!(outcome.merged, [s1, s2]);
    assert_eq!(chunks(&repo).await?, expected(&[(0, 2)]));
    Ok(())
}

/// Commits chunk 15 of `/a` on main through its own repository handle on its first
/// call (the branch moves during the batch), then takes the source's chunks.
struct CommitsOnMain {
    repo: Repository,
    calls: Mutex<usize>,
}

#[async_trait]
impl MergeConflictResolver for CommitsOnMain {
    async fn resolve_chunks(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        let call = {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            *calls
        };
        if call == 1 {
            let mut s = self.repo.writable_session("main").await?;
            let (p, c) = (path("/a"), coords(&[15]));
            let payload = s.get_chunk_writer(&p, &c)?(Bytes::from_static(&[15])).await?;
            s.set_chunk_ref(p, c, Some(payload)).await?;
            s.commit("chunk 15").execute().await?;
        }
        Ok(ChunksResolution::TakeSource)
    }
}

#[tokio_test]
async fn branch_moving_during_the_batch_retries() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[0], 2).await?;
    let resolver = Arc::new(CommitsOnMain {
        repo: Repository::open(Arc::clone(&storage)).execute().await?,
        calls: Mutex::new(0),
    });
    let options = MergeBatchOptions {
        resolver: Some(Arc::<CommitsOnMain>::clone(&resolver)),
        ..MergeBatchOptions::default()
    };

    let outcome = repo
        .merge_batch("main", &b0, &[s1.clone(), s2.clone()], &AbortOnConflict, options)
        .await?;
    assert_eq!(*resolver.calls.lock().unwrap(), 2);
    assert_eq!(outcome.merged, [s1, s2]);
    let tip = outcome.tip.expect("a batch commit");
    let ancestry = ancestry(&repo, "main").await?;
    assert_eq!(ancestry[0], tip);
    let moved = ancestry[1].clone();
    assert_ne!(moved, b0);
    assert_eq!(repo.lookup_snapshot(&moved).await?.message, "chunk 15");
    assert_eq!(repo.lookup_snapshot(&tip).await?.parent_id, Some(moved));
    assert_eq!(chunks(&repo).await?, expected(&[(0, 2), (15, 15)]));
    Ok(())
}

/// A string index on the attribute `/kind` of every group.
fn kind_index() -> IndexDefinition {
    serde_json::from_value(serde_json::json!({
        "name": "kind", "value_type": "string", "strict": false,
        "where": {"node_type": "group"},
        "pipeline": {"selector": {"attr": "/kind"}},
    }))
    .expect("index definition")
}

#[tokio_test]
async fn indexes_stay_current() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = commit(&repo, "main", async |s| {
        s.create_index(kind_index()).await?;
        s.add_group(path("/t"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    let mut sources = Vec::new();
    for n in 0..3 {
        let mut s = repo.detached_session(&b0).await?;
        let attrs = serde_json::json!({"kind": "task"});
        s.add_group(path(&format!("/t/{n}")), group_meta(&attrs)).await?;
        sources.push(s.write_detached("task", None).await?);
    }

    let outcome =
        repo.merge_batch("main", &b0, &sources, &AbortOnConflict, opts()).await?;
    assert_eq!(outcome.merged, sources);
    let expr =
        QueryExpr::Eq { index: "kind".to_string(), value: serde_json::json!("task") };
    let QueryResult::Paths(found) =
        main_session(&repo).await?.query(&expr, QueryOutput::Paths, None).await?
    else {
        panic!("paths expected");
    };
    let want: Vec<Path> = ["/t/0", "/t/1", "/t/2"].iter().map(|p| path(p)).collect();
    assert_eq!(found, want);
    Ok(())
}
