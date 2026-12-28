//! Batched merges of detached snapshots.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt as _, stream};
use icechunk::{
    Repository,
    format::{
        Path, SnapshotId,
        format_constants::SpecVersionBin,
        repo_info::UpdateType,
        snapshot::SnapshotProperties,
        v3::page::{LeafEntries, LeafOrInternal, TreeRootData},
    },
    ic3::{
        index::IndexDefinition,
        merge::{
            batch::{AbortOnConflict, MergeBatchOptions, SkipConflicting},
            resolver::{
                BasicMergeConflictResolver, Cause, ChunksConflict, ChunksResolution,
                MergeConflictResolver, Side, SolverContext, SolverError, SolverResult,
            },
        },
        pages::PageDir,
        query::{QueryExpr, QueryOutput, QueryResult},
    },
    new_in_memory_storage,
    repository::{RepositoryError, RepositoryErrorKind},
    session::{SessionError, SessionErrorKind},
    storage::{Settings, StorageContext, StorageErrorKind},
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::{
    test_ic3::{
        add_array, chunk_bytes, chunk_refs_entries, coords, create_v3, create_v3_with,
        group_meta, last_change, listed, main_session, path, small_tree_config,
        write_chunk,
    },
    test_ic3_merge::{TestResult, ancestry, branch, commit, state},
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

/// Compile-only: a future awaiting `merge_batch` can be spawned. A future that holds
/// borrowed state across an await can fail the `Send` check for every lifetime
/// (rust-lang/rust#64552).
#[expect(dead_code)]
fn merge_batch_future_is_send(
    repo: Repository,
    base: SnapshotId,
    sources: Vec<SnapshotId>,
) {
    drop(tokio::spawn(async move {
        repo.merge_batch("main", &base, &sources, &SkipConflicting, opts()).await
    }));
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
    let RepositoryErrorKind::MergeBatchAborted { source_snapshot, conflicts, .. } =
        &err.kind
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
    assert!(
        matches!(err.kind, RepositoryErrorKind::RequiresSpecVersion3 { version: 2, .. }),
        "{err}"
    );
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

/// Commits chunk 15 of `/a` on `branch` through its own repository handle on its
/// first call (the branch moves during the batch), then takes the source's chunks.
struct CommitsOnBranch {
    repo: Repository,
    branch: &'static str,
    calls: Mutex<usize>,
}

#[async_trait]
impl MergeConflictResolver for CommitsOnBranch {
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
            let mut s = self.repo.writable_session(self.branch).await?;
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
    let resolver = Arc::new(CommitsOnBranch {
        repo: Repository::open(Arc::clone(&storage)).execute().await?,
        branch: "main",
        calls: Mutex::new(0),
    });
    let options = MergeBatchOptions {
        resolver: Some(Arc::<CommitsOnBranch>::clone(&resolver)),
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

/// Sources merged together retry from the new tip when the branch moves during the
/// batch, with the one-at-a-time result.
#[tokio_test]
async fn grouped_batch_retries_when_the_branch_moves() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let b0 = setup(&repo).await?;
    let t = commit(&repo, "main", async |s| {
        write_chunk(s, "/a", &[0], Bytes::from_static(&[9])).await?;
        Ok(())
    })
    .await?;
    repo.create_branch("seq", &t).await?;
    // chunk 0 collides with t's: merged alone, after the others, through the resolver
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = own_arrays(&repo, &b0, "/own2", 2, 100).await?;
    let s3 = own_arrays(&repo, &b0, "/own3", 2, 100).await?;
    let sources = [s1, s2, s3];
    let resolver = async |branch| -> TestResult<Arc<CommitsOnBranch>> {
        Ok(Arc::new(CommitsOnBranch {
            repo: Repository::open(Arc::clone(&storage)).execute().await?,
            branch,
            calls: Mutex::new(0),
        }))
    };
    let options = |resolver: &Arc<CommitsOnBranch>| MergeBatchOptions {
        resolver: Some(Arc::<CommitsOnBranch>::clone(resolver)),
        ..MergeBatchOptions::default()
    };

    let on_main = resolver("main").await?;
    let grouped = repo
        .merge_batch("main", &b0, &sources, &AbortOnConflict, options(&on_main))
        .await?;
    let on_seq = resolver("seq").await?;
    let one = repo
        .merge_batch_one_at_a_time(
            "seq",
            &b0,
            &sources,
            &AbortOnConflict,
            options(&on_seq),
        )
        .await?;
    assert_eq!(*on_main.calls.lock().unwrap(), 2);
    assert_eq!(*on_seq.calls.lock().unwrap(), 2);
    assert_eq!(grouped.merged, sources);
    assert_eq!(grouped.merged, one.merged);
    let ancestry = ancestry(&repo, "main").await?;
    assert_eq!(ancestry[0], grouped.tip.expect("a batch commit"));
    assert_eq!(repo.lookup_snapshot(&ancestry[1]).await?.message, "chunk 15");
    assert_eq!(ancestry[2], t);
    assert_eq!(state(&repo, "main").await?, state(&repo, "seq").await?);
    assert_eq!(chunks(&repo).await?, expected(&[(0, 1), (15, 15)]));
    // one generation for s2 and s3 together, one for s1: three one at a time
    let generation = async |id: &SnapshotId| -> TestResult<u64> {
        Ok(repo.asset_manager().fetch_snapshot_v3(id).await?.data.generation)
    };
    let mut top = generation(&ancestry[1]).await?;
    for id in &sources {
        top = top.max(generation(id).await?);
    }
    assert_eq!(generation(&ancestry[0]).await?, top + 2);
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

#[tokio_test]
async fn message_and_properties_are_used() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let properties: SnapshotProperties =
        [("task".to_string(), serde_json::json!(42))].into_iter().collect();
    let options = MergeBatchOptions {
        message: Some("ingest batch 7".to_string()),
        properties: Some(properties.clone()),
        ..MergeBatchOptions::default()
    };

    let outcome = repo.merge_batch("main", &b0, &[s1], &SkipConflicting, options).await?;
    let info = repo.lookup_snapshot(&outcome.tip.expect("a batch commit")).await?;
    assert_eq!(info.message, "ingest batch 7");
    assert_eq!(info.metadata, properties);
    Ok(())
}

#[tokio_test]
async fn skipped_source_in_the_middle() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[0, 1], 2).await?;
    let s3 = task(&repo, &b0, &[2], 3).await?;

    let outcome = repo
        .merge_batch(
            "main",
            &b0,
            &[s1.clone(), s2.clone(), s3.clone()],
            &SkipConflicting,
            opts(),
        )
        .await?;
    assert_eq!(outcome.merged, [s1, s3]);
    assert_eq!(outcome.skipped.len(), 1);
    assert_eq!(outcome.skipped[0].0, s2);
    assert_eq!(repo.lookup_branch("main").await?, outcome.tip.expect("a batch commit"));
    assert_eq!(chunks(&repo).await?, expected(&[(0, 1), (2, 3)]));
    Ok(())
}

#[tokio_test]
async fn source_without_parent_is_refused() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let initial = repo.lookup_branch("main").await?;
    let b0 = setup(&repo).await?;

    let err = repo
        .merge_batch(
            "main",
            &b0,
            std::slice::from_ref(&initial),
            &SkipConflicting,
            opts(),
        )
        .await
        .expect_err("a source without a parent");
    let RepositoryErrorKind::MergeBatchWrongBase { source_snapshot, base, parent } =
        &err.kind
    else {
        panic!("MergeBatchWrongBase expected, got {err}");
    };
    assert_eq!((source_snapshot, base, parent), (&initial, &b0, &None));
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

#[tokio_test]
async fn missing_source_is_not_found() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let missing = SnapshotId::random();

    let err = repo
        .merge_batch("main", &b0, &[s1, missing.clone()], &SkipConflicting, opts())
        .await
        .expect_err("a missing source");
    let RepositoryErrorKind::SnapshotNotFound { id } = &err.kind else {
        panic!("SnapshotNotFound expected, got {err}");
    };
    assert_eq!(id, &missing);
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

#[tokio_test]
async fn missing_base_is_not_found() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let missing = SnapshotId::random();

    let err = repo
        .merge_batch("main", &missing, &[s1], &SkipConflicting, opts())
        .await
        .expect_err("a missing base");
    let RepositoryErrorKind::SnapshotNotFound { id } = &err.kind else {
        panic!("SnapshotNotFound expected, got {err}");
    };
    assert_eq!(id, &missing);
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

struct FailingResolver;

#[async_trait]
impl MergeConflictResolver for FailingResolver {
    async fn resolve_chunks(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        Err("resolver exploded".into())
    }
}

#[tokio_test]
async fn failing_source_is_named() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[0], 2).await?;
    let options = MergeBatchOptions {
        resolver: Some(Arc::new(FailingResolver)),
        ..MergeBatchOptions::default()
    };

    let err = repo
        .merge_batch("main", &b0, &[s1, s2.clone()], &SkipConflicting, options)
        .await
        .expect_err("a failing resolver");
    let RepositoryErrorKind::MergeBatchSourceFailed { source_snapshot, kind } = &err.kind
    else {
        panic!("MergeBatchSourceFailed expected, got {err}");
    };
    assert_eq!(source_snapshot, &s2);
    assert!(matches!(**kind, RepositoryErrorKind::MergeResolverError(_)), "{err}");
    assert!(err.to_string().contains(&s2.to_string()), "{err}");
    assert!(err.to_string().contains("resolver exploded"), "{err}");
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

fn throttled() -> StorageErrorKind {
    StorageErrorKind::Throttled {
        code: "SlowDown".to_string(),
        message: "slow".to_string(),
    }
}

/// Fails `resolve_chunks` with the error `error` makes.
struct ErrorResolver {
    error: fn() -> SolverError,
}

#[async_trait]
impl MergeConflictResolver for ErrorResolver {
    async fn resolve_chunks(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        Err((self.error)())
    }
}

#[tokio_test]
async fn resolver_errors_keep_their_repository_kind() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let s2 = task(&repo, &b0, &[0], 2).await?;
    let run = async |error: fn() -> SolverError| {
        let options = MergeBatchOptions {
            resolver: Some(Arc::new(ErrorResolver { error })),
            ..MergeBatchOptions::default()
        };
        repo.merge_batch(
            "main",
            &b0,
            &[s1.clone(), s2.clone()],
            &SkipConflicting,
            options,
        )
        .await
        .expect_err("a failing resolver")
    };

    // transient errors the resolver passes on come back raw, for a retry
    let transient: [fn() -> SolverError; 2] = [
        || {
            Box::new(RepositoryError::capture(RepositoryErrorKind::StorageError(
                throttled(),
            )))
        },
        || Box::new(SessionError::capture(SessionErrorKind::StorageError(throttled()))),
    ];
    for error in transient {
        let err = run(error).await;
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::StorageError(StorageErrorKind::Throttled { .. })
            ),
            "{err}"
        );
        assert_eq!(repo.lookup_branch("main").await?, b0);
    }

    // the resolver's own errors name the source
    let err = run(|| Box::new(std::io::Error::other("resolver io"))).await;
    let RepositoryErrorKind::MergeBatchSourceFailed { source_snapshot, kind } = &err.kind
    else {
        panic!("MergeBatchSourceFailed expected, got {err}");
    };
    assert_eq!(source_snapshot, &s2);
    assert!(matches!(**kind, RepositoryErrorKind::MergeResolverError(_)), "{err}");
    assert!(err.to_string().contains("resolver io"), "{err}");
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

#[tokio_test]
async fn merging_a_source_again() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    let first = repo
        .merge_batch("main", &b0, std::slice::from_ref(&s1), &SkipConflicting, opts())
        .await?;
    let t = first.tip.expect("a batch commit");
    let before = state(&repo, "main").await?;

    // the same changes on both sides don't conflict: a commit that changes nothing
    let again = repo
        .merge_batch("main", &b0, std::slice::from_ref(&s1), &SkipConflicting, opts())
        .await?;
    assert_eq!(again.merged, [s1]);
    assert!(again.skipped.is_empty());
    let t2 = again.tip.expect("a batch commit");
    assert_ne!(t2, t);
    assert_eq!(repo.lookup_snapshot(&t2).await?.parent_id, Some(t));
    assert_eq!(state(&repo, "main").await?, before);
    assert_eq!(chunks(&repo).await?, expected(&[(0, 1)]));
    Ok(())
}

/// Sources that create their own arrays merge into one snapshot per batch: the
/// batch writes one snapshot, and main reads every chunk.
#[tokio_test]
async fn disjoint_sources_merge_in_one_pass() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let b0 = setup(&repo).await?;
    let mut sources = Vec::new();
    let mut want = BTreeMap::new();
    for i in 0..8 {
        let mut s = repo.detached_session(&b0).await?;
        let g = format!("/own{i}");
        s.add_group(path(&g), group_meta(&serde_json::json!({}))).await?;
        for a in 0..3 {
            let p = format!("{g}/a{a}");
            add_array(&mut s, &p, &[40]).await?;
            let mut chunks = BTreeMap::new();
            for c in 0..40 {
                let bytes = chunk_bytes(i * 1000 + a * 100 + c as usize);
                write_chunk(&mut s, &p, &[c], bytes.clone()).await?;
                chunks.insert(vec![c], bytes);
            }
            want.insert(p, chunks);
        }
        sources.push(s.write_detached("task", None).await?);
    }
    let before = listed(&storage, "snapshots").await?.len();

    let outcome =
        repo.merge_batch("main", &b0, &sources, &AbortOnConflict, opts()).await?;
    assert_eq!(outcome.merged, sources);
    assert_eq!(listed(&storage, "snapshots").await?.len(), before + 1);
    let tip = outcome.tip.expect("a batch commit");
    // the refs are in the tree
    assert_eq!(chunk_refs_entries(&repo, &tip).await?, 8 * 3 * 40);
    let arrays: BTreeMap<String, BTreeMap<Vec<u32>, Bytes>> = state(&repo, "main")
        .await?
        .into_iter()
        .filter(|(p, _)| p.starts_with("/own") && p[1..].contains('/'))
        .map(|(p, (_, chunks))| (p, chunks))
        .collect();
    assert_eq!(arrays, want);
    Ok(())
}

/// A source overlapping an earlier one is merged after it, with today's result.
#[tokio_test]
async fn overlapping_sources_split_the_batch() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let s1 = task(&repo, &b0, &[0, 1], 1).await?;
    let mut s = repo.detached_session(&b0).await?;
    add_array(&mut s, "/own2", &[4]).await?;
    write_chunk(&mut s, "/own2", &[0], Bytes::from_static(&[7])).await?;
    let s2 = s.write_detached("task", None).await?;
    // chunk 1 collides with s1's
    let s3 = task(&repo, &b0, &[1, 2], 3).await?;

    let outcome = repo
        .merge_batch(
            "main",
            &b0,
            &[s1.clone(), s2.clone(), s3.clone()],
            &SkipConflicting,
            opts(),
        )
        .await?;
    assert_eq!(outcome.merged, [s1, s2]);
    let skipped: Vec<(SnapshotId, Vec<(Path, Cause)>)> = outcome
        .skipped
        .iter()
        .map(|(id, conflicts)| {
            (id.clone(), conflicts.iter().map(|c| (c.path.clone(), c.cause)).collect())
        })
        .collect();
    assert_eq!(skipped, [(s3, vec![(path("/a"), Cause::SameChunks)])]);
    assert_eq!(chunks(&repo).await?, expected(&[(0, 1), (1, 1)]));
    let own2 = state(&repo, "main").await?.remove("/own2").expect("/own2 on main").1;
    assert_eq!(own2, BTreeMap::from([(vec![0], Bytes::from_static(&[7]))]));
    Ok(())
}

/// A string index on the attribute `/site` of every group.
fn site_index() -> IndexDefinition {
    serde_json::from_value(serde_json::json!({
        "name": "site", "value_type": "string", "strict": false,
        "where": {"node_type": "group"},
        "pipeline": {"selector": {"attr": "/site"}},
    }))
    .expect("index definition")
}

/// A detached snapshot on `base` adding the group `p` with the attribute `site`;
/// `index` is created first.
async fn site_task(
    repo: &Repository,
    base: &SnapshotId,
    p: &str,
    site: &str,
    index: Option<IndexDefinition>,
) -> TestResult<SnapshotId> {
    let mut s = repo.detached_session(base).await?;
    if let Some(index) = index {
        s.create_index(index).await?;
    }
    s.add_group(path(p), group_meta(&serde_json::json!({ "site": site }))).await?;
    Ok(s.write_detached("task", None).await?)
}

/// The nodes of the branch `name` whose site is `site`.
async fn site_count(
    repo: &Repository,
    name: &str,
    site: &str,
) -> TestResult<QueryResult> {
    let expr =
        QueryExpr::Eq { index: "site".to_string(), value: serde_json::json!(site) };
    let session = repo.readonly_session(&branch(name)).await?;
    Ok(session.query(&expr, QueryOutput::Count, None).await?)
}

/// Indexed attributes of nodes merged in one pass are found by a query.
#[tokio_test]
async fn grouped_sources_update_indexes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = commit(&repo, "main", async |s| {
        s.create_index(site_index()).await?;
        Ok(())
    })
    .await?;
    let mut sources = Vec::new();
    for n in 0..6 {
        sources.push(site_task(&repo, &b0, &format!("/s{n}"), "x", None).await?);
    }

    let outcome =
        repo.merge_batch("main", &b0, &sources, &AbortOnConflict, opts()).await?;
    assert_eq!(outcome.merged, sources);
    assert_eq!(site_count(&repo, "main", "x").await?, QueryResult::Count(6));
    Ok(())
}

/// A source that creates an index is merged alone, with the one-at-a-time result.
#[tokio_test]
async fn a_source_that_creates_an_index_is_merged_alone() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    repo.create_branch("seq", &b0).await?;
    let s1 = site_task(&repo, &b0, "/own1", "x", None).await?;
    let s2 = site_task(&repo, &b0, "/own2", "y", Some(site_index())).await?;
    let s3 = site_task(&repo, &b0, "/own3", "x", None).await?;
    let sources = [s1, s2, s3];
    let before = listed(&storage, "snapshots").await?.len();

    let grouped =
        repo.merge_batch("main", &b0, &sources, &AbortOnConflict, opts()).await?;
    // three groups of one: with s1 and s3 together, there would be two snapshots
    assert_eq!(listed(&storage, "snapshots").await?.len(), before + 3);
    let one = repo
        .merge_batch_one_at_a_time("seq", &b0, &sources, &AbortOnConflict, opts())
        .await?;
    assert_eq!(grouped.merged, sources);
    assert_eq!(grouped.merged, one.merged);
    assert_eq!(state(&repo, "main").await?, state(&repo, "seq").await?);
    assert_eq!(site_count(&repo, "main", "x").await?, QueryResult::Count(2));
    assert_eq!(site_count(&repo, "seq", "x").await?, QueryResult::Count(2));
    Ok(())
}

/// A detached snapshot on `base` adding the group `g` with `arrays` arrays of `n`
/// chunks each.
async fn own_arrays(
    repo: &Repository,
    base: &SnapshotId,
    g: &str,
    arrays: usize,
    n: u32,
) -> TestResult<SnapshotId> {
    let mut s = repo.detached_session(base).await?;
    s.add_group(path(g), group_meta(&serde_json::json!({}))).await?;
    for a in 0..arrays {
        let p = format!("{g}/a{a}");
        add_array(&mut s, &p, &[2 * u64::from(n)]).await?;
        for c in 0..n {
            write_chunk(&mut s, &p, &[c], chunk_bytes(a * 1000 + c as usize)).await?;
        }
    }
    Ok(s.write_detached("task", None).await?)
}

/// The chunk-refs tree of `snap`.
async fn chunk_refs_root(
    repo: &Repository,
    snap: &SnapshotId,
) -> TestResult<TreeRootData> {
    Ok(repo.asset_manager().fetch_snapshot_v3(snap).await?.data.chunk_refs.clone())
}

fn first_key(root: &TreeRootData) -> Vec<u8> {
    match &root.root {
        LeafOrInternal::Leaf(LeafEntries::ChunkRefs(entries)) => entries[0].0.clone(),
        LeafOrInternal::Internal { children, .. } => children[0].first_key.clone(),
        other => panic!("a chunk-refs root expected, got {other:?}"),
    }
}

/// A chunk-refs leaf of a source that the merge reads only when it packs the leaf
/// with the small part beside it is missing: the batch names that source.
#[tokio_test]
async fn a_source_missing_a_chunk_refs_leaf_is_named() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let config = small_tree_config();
    // a leaf storing at least 2/5 of the leaf target is referenced by id
    let reused_from =
        (2 * config.chunk_refs_leaf_target_bytes.ok_or("a leaf target")?).div_ceil(5);
    let repo = create_v3_with(&storage, &config).await?;
    let b0 = setup(&repo).await?;
    // leaves referenced by id, the first of them not read by the walk
    let big = own_arrays(&repo, &b0, "/big", 4, 150).await?;
    let big_root = chunk_refs_root(&repo, &big).await?;
    let LeafOrInternal::Internal { level: 1, children } = &big_root.root else {
        panic!("a chunk-refs tree of height 1 expected, got {big_root:?}");
    };
    assert!(children.len() >= 2, "{children:?}");
    assert!(children[0].stored_bytes >= reused_from, "{children:?}");
    // an embedded tree whose entries sort below the big source's: packed alone, they
    // make a part too small to stand beside the big source's first leaf
    let mut small = None;
    for n in 0..64 {
        let id = own_arrays(&repo, &b0, &format!("/small{n}"), 1, 60).await?;
        let root = chunk_refs_root(&repo, &id).await?;
        assert!(root.height == 0 && root.entry_count > 0, "{root:?}");
        if first_key(&root) < first_key(&big_root) {
            small = Some(id);
            break;
        }
    }
    let small = small.expect("a small source sorting first");

    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let leaf = PageDir::ChunkRefs.path(&children[0].id);
    let deleted =
        storage.delete_objects(&ctx, "", stream::iter([(leaf, 0)]).boxed()).await?;
    assert_eq!(deleted.deleted_objects, 1);
    // a handle without cached pages
    let repo = Repository::open(Arc::clone(&storage)).execute().await?;

    let err = repo
        .merge_batch("main", &b0, &[small, big.clone()], &AbortOnConflict, opts())
        .await
        .expect_err("a missing leaf");
    let RepositoryErrorKind::MergeBatchSourceFailed { source_snapshot, kind } = &err.kind
    else {
        panic!("MergeBatchSourceFailed expected, got {err}");
    };
    assert_eq!(source_snapshot, &big);
    assert!(
        matches!(
            **kind,
            RepositoryErrorKind::StorageError(StorageErrorKind::ObjectNotFound)
        ),
        "{err}"
    );
    assert_eq!(repo.lookup_branch("main").await?, b0);
    Ok(())
}

/// A source that fails before its group is merged doesn't hide an earlier source's
/// abort: the batch fails as one at a time.
#[tokio_test]
async fn an_earlier_abort_wins_over_a_later_failure() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let b0 = setup(&repo).await?;
    commit(&repo, "main", async |s| {
        write_chunk(s, "/a", &[0], Bytes::from_static(&[9])).await?;
        Ok(())
    })
    .await?;
    let s1 = task(&repo, &b0, &[0], 1).await?;
    // a node tree with pages of its own
    let mut s = repo.detached_session(&b0).await?;
    for n in 0..40 {
        s.add_group(path(&format!("/many{n}")), group_meta(&serde_json::json!({})))
            .await?;
    }
    let s2 = s.write_detached("task", None).await?;
    let nodes = repo.asset_manager().fetch_snapshot_v3(&s2).await?.data.nodes.clone();
    let LeafOrInternal::Internal { children, .. } = &nodes.root else {
        panic!("a node tree with pages expected, got {nodes:?}");
    };
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let page = PageDir::Nodes.path(&children[0].id);
    let deleted =
        storage.delete_objects(&ctx, "", stream::iter([(page, 0)]).boxed()).await?;
    assert_eq!(deleted.deleted_objects, 1);
    let repo = Repository::open(Arc::clone(&storage)).execute().await?;

    let err = repo
        .merge_batch("main", &b0, &[s1.clone(), s2], &AbortOnConflict, opts())
        .await
        .expect_err("an aborted batch");
    let RepositoryErrorKind::MergeBatchAborted { source_snapshot, .. } = &err.kind else {
        panic!("MergeBatchAborted expected, got {err}");
    };
    assert_eq!(source_snapshot, &s1);
    Ok(())
}
