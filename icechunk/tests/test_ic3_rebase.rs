//! Rebasing commits in spec version 3 repositories (design doc 021, "Rebase").

use std::sync::{
    Arc,
    atomic::{AtomicU16, Ordering},
};

use async_trait::async_trait;
use futures::TryStreamExt as _;
use icechunk::{
    Repository,
    conflicts::detector::ConflictDetector,
    format::{IcechunkFormatErrorKind, SnapshotId, repo_info::UpdateType},
    ic3::merge::resolver::{
        BasicMergeConflictResolver, Cause, MergeConflictResolver, MetadataConflict,
        MetadataResolution, Side, SolverContext, SolverResult, Strict,
        UnresolvedConflict,
    },
    new_in_memory_storage,
    session::{RebaseHook, Session, SessionErrorKind},
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::{
    test_ic3::{
        add_array, array_meta, chunk_bytes, create_v3, dims, group_meta, last_change,
        main_session, path, read_chunk, shape, write_chunk,
    },
    test_ic3_merge::{TestResult, branch, commit, state},
    test_ic3_moves::{assert_chunks, fixture, move_all, moved, view},
};

/// `main` with array `/a` (2x2 chunks, all written) and group `/g`.
async fn start() -> TestResult<(Repository, SnapshotId)> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let base = commit(&repo, "main", async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({"x": 0, "y": 0}))).await?;
        add_array(s, "/a", &[2, 2]).await?;
        for (i, c) in [[0, 0], [0, 1], [1, 0], [1, 1]].iter().enumerate() {
            write_chunk(s, "/a", c, chunk_bytes(i)).await?;
        }
        Ok(())
    })
    .await?;
    Ok((repo, base))
}

/// A session opened at the tip, then the tip moved by `change`.
async fn behind(
    repo: &Repository,
    change: impl AsyncFnOnce(&mut Session) -> TestResult,
) -> TestResult<(Session, SnapshotId)> {
    let session = repo.writable_session("main").await?;
    let tip = commit(repo, "main", change).await?;
    Ok((session, tip))
}

async fn write(s: &mut Session, c: &[u32], i: usize) -> TestResult {
    write_chunk(s, "/a", c, chunk_bytes(i)).await?;
    Ok(())
}

async fn parent_of(repo: &Repository, id: &SnapshotId) -> TestResult<Option<SnapshotId>> {
    let infos: Vec<_> = repo.ancestry(&branch("main")).await?.try_collect().await?;
    let info = infos.iter().find(|i| &i.id == id).expect("in main's ancestry");
    Ok(info.parent_id.clone())
}

#[tokio_test]
async fn disjoint_changes_rebase_onto_the_tip() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, tip) = behind(&repo, async |s| write(s, &[0, 0], 10).await).await?;
    write(&mut session, &[1, 1], 11).await?;
    let id = session.commit("mine").rebase_with_resolver(&Strict, 3).execute().await?;

    assert_eq!(repo.lookup_branch("main").await?, id);
    assert_eq!(parent_of(&repo, &id).await?, Some(tip));
    let infos: Vec<_> = repo.ancestry(&branch("main")).await?.try_collect().await?;
    assert_eq!(infos[0].merge_source, None);
    let reader = repo.readonly_session(&branch("main")).await?;
    assert_eq!(read_chunk(&reader, "/a", &[0, 0]).await?, Some(chunk_bytes(10)));
    assert_eq!(read_chunk(&reader, "/a", &[1, 1]).await?, Some(chunk_bytes(11)));
    assert_eq!(infos[0].metadata["__icechunk"]["rebase_attempts"], 1);
    // the session's own snapshot never enters the repo info
    assert_eq!(
        last_change(&repo).await?,
        UpdateType::NewCommitUpdate { branch: "main".to_string(), new_snap_id: id }
    );
    Ok(())
}

#[tokio_test]
async fn unresolved_conflicts_leave_the_session_untouched() -> TestResult {
    let (repo, base) = start().await?;
    let (mut session, tip) = behind(&repo, async |s| write(s, &[0, 0], 10).await).await?;
    write(&mut session, &[0, 0], 20).await?;

    let err = session
        .commit("mine")
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("same chunk on both sides");
    let SessionErrorKind::RebaseConflicts { snapshot, conflicts } = &err.kind else {
        panic!("{err}");
    };
    assert_eq!(snapshot, &tip);
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].path, path("/a"));
    assert_eq!(conflicts[0].cause, Cause::SameChunks);
    assert_eq!(repo.lookup_branch("main").await?, tip);
    assert_eq!(session.snapshot_id(), &base);
    assert!(!session.read_only());
    assert!(session.has_uncommitted_changes());
    assert_eq!(read_chunk(&session, "/a", &[0, 0]).await?, Some(chunk_bytes(20)));

    let source_wins = BasicMergeConflictResolver {
        on_chunk_conflict: Some(Side::Source),
        ..Default::default()
    };
    let id =
        session.commit("mine").rebase_with_resolver(&source_wins, 3).execute().await?;
    assert_eq!(parent_of(&repo, &id).await?, Some(tip));
    let reader = repo.readonly_session(&branch("main")).await?;
    assert_eq!(read_chunk(&reader, "/a", &[0, 0]).await?, Some(chunk_bytes(20)));
    Ok(())
}

#[tokio_test]
async fn target_side_wins() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, _) = behind(&repo, async |s| write(s, &[0, 0], 10).await).await?;
    write(&mut session, &[0, 0], 20).await?;
    write(&mut session, &[1, 1], 21).await?;
    let tip_wins = BasicMergeConflictResolver {
        on_chunk_conflict: Some(Side::Target),
        ..Default::default()
    };
    session.commit("mine").rebase_with_resolver(&tip_wins, 3).execute().await?;
    let reader = repo.readonly_session(&branch("main")).await?;
    assert_eq!(read_chunk(&reader, "/a", &[0, 0]).await?, Some(chunk_bytes(10)));
    assert_eq!(read_chunk(&reader, "/a", &[1, 1]).await?, Some(chunk_bytes(21)));
    Ok(())
}

#[tokio_test]
async fn metadata_conflicts_use_the_metadata_layer() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, _) = behind(&repo, async |s| {
        s.update_group(&path("/g"), group_meta(&serde_json::json!({"x": 1, "y": 0})))
            .await?;
        Ok(())
    })
    .await?;
    session
        .update_group(&path("/g"), group_meta(&serde_json::json!({"x": 0, "y": 2})))
        .await?;
    let err = session
        .commit("mine")
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("strict");
    let SessionErrorKind::RebaseConflicts { conflicts, .. } = &err.kind else {
        panic!("{err}")
    };
    assert_eq!(conflicts[0].cause, Cause::MetadataChangedOnBoth);

    let merge_attrs =
        BasicMergeConflictResolver { merge_attributes: true, ..Default::default() };
    session.commit("mine").rebase_with_resolver(&merge_attrs, 3).execute().await?;
    let st = state(&repo, "main").await?;
    assert_eq!(st["/g"].0["attributes"], serde_json::json!({"x": 1, "y": 2}));
    Ok(())
}

/// The branch moves again while the rebase runs: it merges again against the new
/// tip, with the same session snapshot.
#[tokio_test]
async fn a_tip_that_moves_again_is_merged_again() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, _) = behind(&repo, async |s| write(s, &[0, 0], 10).await).await?;
    write(&mut session, &[1, 1], 11).await?;
    let repo = Arc::new(repo);
    let other = Arc::clone(&repo);
    let calls = Arc::new(AtomicU16::new(0));
    let seen = Arc::clone(&calls);
    let hook: RebaseHook = Box::new(move |attempt| {
        let other = Arc::clone(&other);
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            seen.store(attempt, Ordering::SeqCst);
            if attempt == 1 {
                commit(&other, "main", async |s| write(s, &[0, 1], 12).await)
                    .await
                    .expect("concurrent commit");
            }
        })
    });
    let id = session
        .commit("mine")
        .rebase_with_resolver(&Strict, 3)
        .after_rebase_hook(hook)
        .execute()
        .await?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let reader = repo.readonly_session(&branch("main")).await?;
    for (c, b) in [([0, 0], 10), ([0, 1], 12), ([1, 1], 11)] {
        assert_eq!(read_chunk(&reader, "/a", &c).await?, Some(chunk_bytes(b)));
    }
    assert_eq!(repo.lookup_branch("main").await?, id);
    Ok(())
}

#[tokio_test]
async fn zero_attempts_is_a_plain_conflict() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, _) = behind(&repo, async |s| write(s, &[0, 0], 10).await).await?;
    write(&mut session, &[1, 1], 11).await?;
    let err = session
        .commit("mine")
        .rebase_with_resolver(&Strict, 0)
        .execute()
        .await
        .expect_err("no attempts");
    assert!(matches!(err.kind, SessionErrorKind::Conflict { .. }), "{err}");
    Ok(())
}

/// The base is the session's base even when the branch was reset away from it.
#[tokio_test]
async fn a_reset_branch_gets_the_session_changes() -> TestResult {
    let (repo, base) = start().await?;
    repo.create_branch("other", &base).await?;
    let other_tip = commit(&repo, "other", async |s| write(s, &[0, 0], 30).await).await?;
    let mut session = repo.writable_session("main").await?;
    commit(&repo, "main", async |s| write(s, &[0, 1], 31).await).await?;
    repo.reset_branch("main", &other_tip, None).await?;
    write(&mut session, &[1, 1], 32).await?;
    let id = session.commit("mine").rebase_with_resolver(&Strict, 3).execute().await?;
    assert_eq!(parent_of(&repo, &id).await?, Some(other_tip));
    let reader = repo.readonly_session(&branch("main")).await?;
    assert_eq!(read_chunk(&reader, "/a", &[0, 0]).await?, Some(chunk_bytes(30)));
    assert_eq!(read_chunk(&reader, "/a", &[0, 1]).await?, Some(chunk_bytes(1)));
    assert_eq!(read_chunk(&reader, "/a", &[1, 1]).await?, Some(chunk_bytes(32)));
    Ok(())
}

#[tokio_test]
async fn the_rebase_flag_is_checked_only_when_rebasing() -> TestResult {
    let (repo, _) = start().await?;
    repo.set_feature_flag("rebase", Some(false)).await?;
    // not moved: no rebase, the flag doesn't matter
    let mut session = repo.writable_session("main").await?;
    write(&mut session, &[1, 1], 11).await?;
    session.commit("ok").rebase_with_resolver(&Strict, 3).execute().await?;
    // moved: the rebased commit is refused
    let (mut session, tip) = behind(&repo, async |s| write(s, &[0, 0], 10).await).await?;
    write(&mut session, &[1, 0], 12).await?;
    let err = session
        .commit("mine")
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("rebase flag off");
    assert!(
        matches!(
            &err.kind,
            SessionErrorKind::FormatError(IcechunkFormatErrorKind::FeatureFlagDisabled {
                feature_flag,
                feature_description,
            }) if feature_flag == "rebase" && feature_description == "commit rebase"
        ),
        "{err:?}"
    );
    assert_eq!(repo.lookup_branch("main").await?, tip);
    Ok(())
}

#[tokio_test]
async fn solver_kinds_are_checked() -> TestResult {
    let (repo, _) = start().await?;
    let mut session = repo.writable_session("main").await?;
    write(&mut session, &[1, 1], 11).await?;
    let err = session
        .commit("x")
        .rebase(&ConflictDetector, 3)
        .execute()
        .await
        .expect_err("IC2 solver in IC3");
    assert!(err.to_string().contains("rebase with a merge conflict resolver"), "{err}");
    let err = session
        .commit("x")
        .rebase(&ConflictDetector, 3)
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("both");
    assert!(err.to_string().contains("exclude each other"), "{err}");
    Ok(())
}

#[tokio_test]
async fn delete_then_recreate_rebases_over_a_sibling() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, _) = behind(&repo, async |s| {
        s.add_group(path("/h"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    session.delete_group(path("/g")).await?;
    session.add_group(path("/g"), group_meta(&serde_json::json!({"z": 1}))).await?;
    session.commit("mine").rebase_with_resolver(&Strict, 3).execute().await?;
    let st = state(&repo, "main").await?;
    assert!(st.contains_key("/h"));
    assert_eq!(st["/g"].0["attributes"], serde_json::json!({"z": 1}));
    Ok(())
}

#[tokio_test]
async fn delete_then_recreate_conflicts_with_a_metadata_update() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, _) = behind(&repo, async |s| {
        s.update_group(&path("/g"), group_meta(&serde_json::json!({"x": 1, "y": 0})))
            .await?;
        Ok(())
    })
    .await?;
    session.delete_group(path("/g")).await?;
    session.add_group(path("/g"), group_meta(&serde_json::json!({"z": 1}))).await?;
    let err = session
        .commit("mine")
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("strict");
    let SessionErrorKind::RebaseConflicts { conflicts, .. } = &err.kind else {
        panic!("{err}")
    };
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].path, path("/g"));
    assert_eq!(conflicts[0].cause, Cause::MetadataChangedOnBoth);
    Ok(())
}

#[tokio_test]
async fn deleting_an_array_the_tip_wrote_conflicts() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, _) = behind(&repo, async |s| write(s, &[0, 0], 10).await).await?;
    session.delete_array(path("/a")).await?;
    let err = session
        .commit("mine")
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("strict");
    let SessionErrorKind::RebaseConflicts { conflicts, .. } = &err.kind else {
        panic!("{err}")
    };
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].path, path("/a"));
    assert_eq!(conflicts[0].cause, Cause::DeletedVsChanged { deleted_by: Side::Source });
    Ok(())
}

/// Keeps the tip's metadata against the session's chunk writes.
struct TipMetadata;

#[async_trait]
impl MergeConflictResolver for TipMetadata {
    async fn resolve_metadata(
        &self,
        _ctx: &SolverContext<'_>,
        conflict: &MetadataConflict<'_>,
    ) -> SolverResult<MetadataResolution> {
        Ok(match conflict.cause {
            Cause::MetadataVsChunks { metadata_changed_by: Side::Target } => {
                MetadataResolution::TakeTarget
            }
            _ => MetadataResolution::Fail,
        })
    }
}

/// The tip grew the array and wrote a chunk outside the old shape; the session wrote
/// a chunk valid in both shapes.
#[tokio_test]
async fn rebase_over_a_resize() -> TestResult {
    let (repo, _) = start().await?;
    let (mut session, _) = behind(&repo, async |s| {
        s.update_array(
            &path("/a"),
            shape(&[4, 4]),
            dims(),
            array_meta(&[4, 4], &serde_json::json!({})),
        )
        .await?;
        write(s, &[3, 3], 40).await
    })
    .await?;
    write(&mut session, &[1, 0], 41).await?;
    let err = session
        .commit("mine")
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("metadata vs chunks");
    let SessionErrorKind::RebaseConflicts { conflicts, .. } = &err.kind else {
        panic!("{err}")
    };
    assert_eq!(
        conflicts[0].cause,
        Cause::MetadataVsChunks { metadata_changed_by: Side::Target }
    );

    session.commit("mine").rebase_with_resolver(&TipMetadata, 3).execute().await?;
    let reader = repo.readonly_session(&branch("main")).await?;
    assert_eq!(read_chunk(&reader, "/a", &[3, 3]).await?, Some(chunk_bytes(40)));
    assert_eq!(read_chunk(&reader, "/a", &[1, 0]).await?, Some(chunk_bytes(41)));
    assert_eq!(read_chunk(&reader, "/a", &[0, 1]).await?, Some(chunk_bytes(1)));
    Ok(())
}

/// Several commits landed after the session started: one merge brings them all.
#[tokio_test]
async fn rebase_over_several_commits() -> TestResult {
    let (repo, _) = start().await?;
    let mut session = repo.writable_session("main").await?;
    for (c, b) in [([0, 0], 10), ([0, 1], 11), ([1, 0], 12)] {
        commit(&repo, "main", async |s| write(s, &c, b).await).await?;
    }
    let tip = repo.lookup_branch("main").await?;
    write(&mut session, &[1, 1], 13).await?;
    let id = session.commit("mine").rebase_with_resolver(&Strict, 3).execute().await?;
    assert_eq!(parent_of(&repo, &id).await?, Some(tip));
    let reader = repo.readonly_session(&branch("main")).await?;
    for (c, b) in [([0, 0], 10), ([0, 1], 11), ([1, 0], 12), ([1, 1], 13)] {
        assert_eq!(read_chunk(&reader, "/a", &c).await?, Some(chunk_bytes(b)));
    }
    Ok(())
}

/// A rearrange commit whose branch moved meanwhile: the merge takes its moves.
#[tokio_test]
async fn rebase_rearrange_commit() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b")]).await?;
    commit(&f.repo, "main", async |s| {
        s.add_group(path("/n"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    let tip = f.repo.lookup_branch("main").await?;
    let mut want = moved(&f.base, "/a", "/b");
    want.insert(
        "/n".to_string(),
        view(&main_session(&f.repo).await?).await?["/n"].clone(),
    );

    let id = session.commit("move").rebase_with_resolver(&Strict, 3).execute().await?;
    assert_eq!(parent_of(&f.repo, &id).await?, Some(tip));
    let main = main_session(&f.repo).await?;
    assert_eq!(view(&main).await?, want);
    assert_chunks(&f, &main, "/b/x", "/a/x").await?;
    assert_chunks(&f, &main, "/b/g/y", "/a/g/y").await
}

/// A rearrange commit that lost the race to a chunk write under the moved group
/// fails, and the session keeps its move.
#[tokio_test]
async fn rebase_rearrange_commit_conflict() -> TestResult {
    let f = fixture().await?;
    let base = f.repo.lookup_branch("main").await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b")]).await?;
    let tip = commit(&f.repo, "main", async |s| {
        write_chunk(s, "/a/x", &[5, 5], chunk_bytes(50)).await?;
        Ok(())
    })
    .await?;

    let err = session
        .commit("move")
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("moved vs changed");
    let SessionErrorKind::RebaseConflicts { snapshot, conflicts } = &err.kind else {
        panic!("{err}");
    };
    assert_eq!(snapshot, &tip);
    let want = UnresolvedConflict {
        path: path("/a"),
        cause: Cause::MovedVsChanged { moved_by: Side::Source },
        chunks: None,
        target_moved_to: None,
        source_moved_to: Some(path("/b")),
    };
    assert_eq!(conflicts, &[want]);
    assert_eq!(f.repo.lookup_branch("main").await?, tip);
    assert_eq!(session.snapshot_id(), &base);
    assert!(!session.read_only());
    assert!(session.has_uncommitted_changes());
    assert_eq!(view(&session).await?, moved(&f.base, "/a", "/b"));
    Ok(())
}

/// A commit that wrote under a group lost the race to the group's move: it fails, and
/// the session keeps its changes.
#[tokio_test]
async fn rebase_writes_over_a_move() -> TestResult {
    let f = fixture().await?;
    let base = f.repo.lookup_branch("main").await?;
    let mut session = f.repo.writable_session("main").await?;
    write_chunk(&mut session, "/a/x", &[5, 5], chunk_bytes(50)).await?;
    let mut rearrange = f.repo.rearrange_session("main").await?;
    move_all(&mut rearrange, &[("/a", "/b")]).await?;
    let tip = rearrange.commit("move").execute().await?;

    let err = session
        .commit("write")
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("moved vs changed");
    assert!(
        err.to_string().contains(
            "/a (MovedVsChanged { moved_by: Target }: moved to /b by the target)"
        ),
        "{err}"
    );
    let SessionErrorKind::RebaseConflicts { snapshot, conflicts } = &err.kind else {
        panic!("{err}");
    };
    assert_eq!(snapshot, &tip);
    let want = UnresolvedConflict {
        path: path("/a"),
        cause: Cause::MovedVsChanged { moved_by: Side::Target },
        chunks: None,
        target_moved_to: Some(path("/b")),
        source_moved_to: None,
    };
    assert_eq!(conflicts, &[want]);
    assert_eq!(f.repo.lookup_branch("main").await?, tip);
    assert_eq!(session.snapshot_id(), &base);
    assert!(!session.read_only());
    assert_eq!(read_chunk(&session, "/a/x", &[5, 5]).await?, Some(chunk_bytes(50)));
    Ok(())
}
