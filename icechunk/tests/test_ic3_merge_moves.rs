//! Merges of branches whose source moved nodes (design doc 022, "Merge and rebase").

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use bytes::Bytes;
use icechunk::{
    Repository, RepositoryConfig, Storage,
    config::Ic3Config,
    format::{NodeId, Path, SnapshotId, snapshot::NodeData, v3::record::RecordRefs},
    ic3::merge::resolver::{
        ArrayRef, BasicMergeConflictResolver, Cause, ChunkCollision, ChunkConflicts,
        ChunkResolution, ChunksConflict, ChunksResolution, MergeConflictResolver,
        MetadataConflict, MetadataResolution, NodeConflict, NodeResolution, Side,
        SolverContext, SolverResult, UnresolvedConflict,
    },
    new_in_memory_storage,
    repository::{MergeOptions, RepositoryErrorKind, VersionInfo},
    storage::metering::{MeteringStorage, ObjectKind, OpClass},
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;
use proptest::{prelude::*, sample::Index, test_runner::TestCaseError};

use crate::{
    test_ic3::{
        add_array, array_meta, chunk_bytes, chunk_coords, coords, create_v3_with, dims,
        group_meta, json, main_session, path, read_chunk, record_at, shape,
        small_tree_config, write_chunk,
    },
    test_ic3_merge::{
        State, TestResult, branch, commit, merge, merge_conflicts, merged, state,
    },
    test_ic3_moves::{Fixture, View, assert_chunks, fixture, move_all, moved, view},
};

/// The moves fixture on `main`, and `dev` branched from it.
async fn forked() -> TestResult<Fixture> {
    let f = fixture().await?;
    let tip = f.repo.lookup_branch("main").await?;
    f.repo.create_branch("dev", &tip).await?;
    Ok(f)
}

/// Commits `moves` in a rearrange session of branch `name`.
async fn move_on(
    f: &Fixture,
    name: &str,
    moves: &[(&str, &str)],
) -> TestResult<SnapshotId> {
    let mut session = f.repo.rearrange_session(name).await?;
    move_all(&mut session, moves).await?;
    Ok(session.commit("moves").execute().await?)
}

async fn move_on_dev(f: &Fixture, moves: &[(&str, &str)]) -> TestResult<SnapshotId> {
    move_on(f, "dev", moves).await
}

/// Commits a new group `/n` on `main`.
async fn unrelated_on_main(f: &Fixture) -> TestResult<SnapshotId> {
    commit(&f.repo, "main", async |s| {
        s.add_group(path("/n"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await
}

async fn branch_view(repo: &Repository, name: &str) -> TestResult<View> {
    view(&repo.readonly_session(&branch(name)).await?).await
}

/// No two nodes of `name`'s tip, groups or arrays, share a node id.
async fn assert_unique_node_ids(repo: &Repository, name: &str) -> TestResult {
    let session = repo.readonly_session(&branch(name)).await?;
    let mut seen = HashMap::new();
    for node in session.list_nodes(&Path::root()).await? {
        let node = node?;
        if let Some(other) = seen.insert(node.id.clone(), node.path.clone()) {
            panic!("{name}: {other} and {} share the id {}", node.path, node.id);
        }
    }
    Ok(())
}

/// Branch `onto`'s nodes, ids and chunks, with `from`'s nodes at `added`.
async fn joined(
    f: &Fixture,
    onto: &str,
    from: &str,
    added: &[&str],
) -> TestResult<(View, State)> {
    let (mut want_view, mut want_state) =
        (branch_view(&f.repo, onto).await?, state(&f.repo, onto).await?);
    let (from_view, from_state) =
        (branch_view(&f.repo, from).await?, state(&f.repo, from).await?);
    for p in added {
        want_view.insert(p.to_string(), from_view[*p].clone());
        want_state.insert(p.to_string(), from_state[*p].clone());
    }
    Ok((want_view, want_state))
}

/// What merging `dev` into `main` must give when `main` only added the nodes at
/// `added`: `dev`'s nodes, ids and chunks, and those.
async fn dev_plus(f: &Fixture, added: &[&str]) -> TestResult<(View, State)> {
    joined(f, "dev", "main", added).await
}

/// What merging `dev` into `main` must give when `dev` only added the nodes at
/// `added`: `main`'s nodes, ids and chunks, and those.
async fn main_plus(f: &Fixture, added: &[&str]) -> TestResult<(View, State)> {
    joined(f, "main", "dev", added).await
}

/// Merges `dev` into `main`, which must then be `want`.
async fn assert_merged(f: &Fixture, want: (View, State)) -> TestResult<SnapshotId> {
    let id = merged(&f.repo, "dev", "main").await?;
    assert_eq!(branch_view(&f.repo, "main").await?, want.0);
    assert_eq!(state(&f.repo, "main").await?, want.1);
    assert_unique_node_ids(&f.repo, "main").await?;
    Ok(id)
}

fn moved_vs_changed(p: &str, to: &str) -> UnresolvedConflict {
    UnresolvedConflict {
        path: path(p),
        cause: Cause::MovedVsChanged { moved_by: Side::Source },
        chunks: None,
        target_moved_to: None,
        source_moved_to: Some(path(to)),
    }
}

/// Merging `dev` into `main` fails with `want`; `main` keeps no duplicate array id.
async fn assert_conflicts(f: &Fixture, want: &[UnresolvedConflict]) -> TestResult {
    assert_eq!(merge_conflicts(&f.repo).await?, want);
    assert_unique_node_ids(&f.repo, "main").await
}

#[tokio_test]
async fn source_move_untouched_target() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    unrelated_on_main(&f).await?;
    let mut want = moved(&f.base, "/a", "/b");
    want.insert("/n".to_string(), branch_view(&f.repo, "main").await?["/n"].clone());

    merged(&f.repo, "dev", "main").await?;
    assert_unique_node_ids(&f.repo, "main").await?;
    let main = main_session(&f.repo).await?;
    assert_eq!(view(&main).await?, want);
    assert_chunks(&f, &main, "/b/x", "/a/x").await?;
    assert_chunks(&f, &main, "/b/g/y", "/a/g/y").await?;
    assert_chunks(&f, &main, "/other/z", "/other/z").await
}

#[tokio_test]
async fn source_move_writes_no_refs() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    unrelated_on_main(&f).await?;
    let before = main_session(&f.repo).await?.snapshot_v3().await?;
    merged(&f.repo, "dev", "main").await?;
    let after = main_session(&f.repo).await?.snapshot_v3().await?;
    assert_eq!(after.data.chunk_refs, before.data.chunk_refs);
    assert_unique_node_ids(&f.repo, "main").await
}

#[tokio_test]
async fn source_move_then_chunks() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    commit(&f.repo, "dev", async |s| {
        write_chunk(s, "/b/x", &[5, 5], chunk_bytes(70)).await?;
        write_chunk(s, "/b/g/y", &[63, 63], chunk_bytes(71)).await?;
        Ok(())
    })
    .await?;
    unrelated_on_main(&f).await?;
    let want = dev_plus(&f, &["/n"]).await?;
    assert_merged(&f, want).await?;

    let main = main_session(&f.repo).await?;
    assert_eq!(read_chunk(&main, "/b/x", &[5, 5]).await?, Some(chunk_bytes(70)));
    assert_eq!(read_chunk(&main, "/b/g/y", &[63, 63]).await?, Some(chunk_bytes(71)));
    for (now, was) in [("/b/x", "/a/x"), ("/b/g/y", "/a/g/y")] {
        for (c, bytes) in f.chunks[was].iter().filter(|(c, _)| *c != [63, 63]) {
            assert_eq!(read_chunk(&main, now, c).await?.as_ref(), Some(bytes), "{now}");
        }
    }
    Ok(())
}

#[tokio_test]
async fn source_move_into_unmoved_target() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    let want = dev_plus(&f, &[]).await?;
    assert_eq!(want.0, moved(&f.base, "/a", "/b"));
    assert_merged(&f, want).await?;
    Ok(())
}

#[tokio_test]
async fn source_swap() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a/x", "/tmp"), ("/other/z", "/a/x"), ("/tmp", "/other/z")])
        .await?;
    unrelated_on_main(&f).await?;
    let want = dev_plus(&f, &["/n"]).await?;
    assert_merged(&f, want).await?;

    let main = main_session(&f.repo).await?;
    let ids = view(&main).await?;
    assert_eq!(ids["/a/x"], f.base["/other/z"]);
    assert_eq!(ids["/other/z"], f.base["/a/x"]);
    assert_chunks(&f, &main, "/a/x", "/other/z").await?;
    assert_chunks(&f, &main, "/other/z", "/a/x").await
}

/// Answers as `inner`, counting the nodes it is asked about.
struct Counting {
    inner: BasicMergeConflictResolver,
    nodes: AtomicUsize,
}

#[async_trait]
impl MergeConflictResolver for Counting {
    async fn resolve_node(
        &self,
        ctx: &SolverContext<'_>,
        conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        self.nodes.fetch_add(1, Ordering::SeqCst);
        self.inner.resolve_node(ctx, conflict).await
    }

    async fn resolve_metadata(
        &self,
        ctx: &SolverContext<'_>,
        conflict: &MetadataConflict<'_>,
    ) -> SolverResult<MetadataResolution> {
        self.inner.resolve_metadata(ctx, conflict).await
    }

    async fn resolve_chunks(
        &self,
        ctx: &SolverContext<'_>,
        conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        self.inner.resolve_chunks(ctx, conflict).await
    }

    async fn resolve_chunk(
        &self,
        ctx: &SolverContext<'_>,
        array: &ArrayRef<'_>,
        collision: &ChunkCollision,
    ) -> SolverResult<ChunkResolution> {
        self.inner.resolve_chunk(ctx, array, collision).await
    }
}

#[tokio_test]
async fn source_move_vs_chunks() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    commit(&f.repo, "main", async |s| {
        write_chunk(s, "/a/g/y", &[63, 63], chunk_bytes(80)).await?;
        Ok(())
    })
    .await?;
    let want = [moved_vs_changed("/a", "/b")];
    assert_conflicts(&f, &want).await?;

    let main_tip = f.repo.lookup_branch("main").await?;
    let resolver = Arc::new(Counting {
        inner: BasicMergeConflictResolver {
            on_chunk_conflict: Some(Side::Source),
            ..Default::default()
        },
        nodes: AtomicUsize::new(0),
    });
    let options = MergeOptions {
        resolver: Some(Arc::<Counting>::clone(&resolver)),
        ..MergeOptions::default()
    };
    let err = f.repo.merge(&branch("dev"), "main", options).await.expect_err("conflicts");
    assert!(
        err.to_string().contains(
            "/a (MovedVsChanged { moved_by: Source }: moved to /b by the source)"
        ),
        "{err}"
    );
    let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
        panic!("MergeFailed expected, got {err}");
    };
    assert_eq!(conflicts, want);
    assert_eq!(resolver.nodes.load(Ordering::SeqCst), 0);
    assert_eq!(f.repo.lookup_branch("main").await?, main_tip);
    Ok(())
}

/// `dev` moves `/a` to `/b` and `main` commits `change`: the merge fails with one
/// move conflict.
async fn assert_move_vs(
    change: impl AsyncFnOnce(&mut icechunk::session::Session) -> TestResult,
) -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    commit(&f.repo, "main", change).await?;
    assert_conflicts(&f, &[moved_vs_changed("/a", "/b")]).await
}

#[tokio_test]
async fn source_move_vs_metadata() -> TestResult {
    assert_move_vs(async |s| {
        let meta = array_meta(&[20, 20], &serde_json::json!({"v": 1}));
        s.update_array(&path("/a/x"), shape(&[20, 20]), dims(), meta).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn source_move_vs_delete() -> TestResult {
    assert_move_vs(async |s| {
        s.delete_array(path("/a/x")).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn source_move_vs_new_child() -> TestResult {
    assert_move_vs(async |s| {
        s.add_group(path("/a/new"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn source_move_vs_group_metadata() -> TestResult {
    assert_move_vs(async |s| {
        s.update_group(&path("/a"), group_meta(&serde_json::json!({"v": 1}))).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn source_move_destination_taken() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    commit(&f.repo, "main", async |s| {
        s.add_group(path("/b"), group_meta(&serde_json::json!({"v": 1}))).await?;
        Ok(())
    })
    .await?;
    let created = UnresolvedConflict {
        path: path("/b"),
        cause: Cause::CreatedOnBoth,
        chunks: None,
        target_moved_to: None,
        source_moved_to: None,
    };
    assert_conflicts(&f, &[moved_vs_changed("/a", "/b"), created]).await
}

#[tokio_test]
async fn source_array_move_vs_chunks() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a/x", "/a/x2")]).await?;
    commit(&f.repo, "main", async |s| {
        write_chunk(s, "/a/x", &[5, 5], chunk_bytes(81)).await?;
        Ok(())
    })
    .await?;
    assert_conflicts(&f, &[moved_vs_changed("/a/x", "/a/x2")]).await
}

#[tokio_test]
async fn later_merge_after_move() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    unrelated_on_main(&f).await?;
    let want = dev_plus(&f, &["/n"]).await?;
    assert_merged(&f, want).await?;

    commit(&f.repo, "dev", async |s| {
        write_chunk(s, "/b/x", &[6, 6], chunk_bytes(90)).await?;
        Ok(())
    })
    .await?;
    let want = dev_plus(&f, &["/n"]).await?;
    assert_merged(&f, want).await?;
    let main = main_session(&f.repo).await?;
    assert_eq!(read_chunk(&main, "/b/x", &[6, 6]).await?, Some(chunk_bytes(90)));
    Ok(())
}

/// `main` created the destination group with the moved group's metadata: both sides
/// made the same group there, and the move is taken.
#[tokio_test]
async fn source_move_destination_equal_group() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    commit(&f.repo, "main", async |s| {
        s.add_group(path("/b"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    let mut want = dev_plus(&f, &[]).await?;
    want.0.insert("/b".to_string(), branch_view(&f.repo, "main").await?["/b"].clone());
    assert_merged(&f, want).await?;
    Ok(())
}

/// `/o/p/z` has no parent record: it is a moved root of its own, taken with `/o`, and
/// reported with it when the target changed it.
#[tokio_test]
async fn source_move_with_orphan() -> TestResult {
    let f = fixture().await?;
    let tip = commit(&f.repo, "main", async |s| {
        s.add_group(path("/o"), group_meta(&serde_json::json!({}))).await?;
        add_array(s, "/o/p/z", &[2, 2]).await?;
        write_chunk(s, "/o/p/z", &[1, 0], chunk_bytes(7)).await?;
        Ok(())
    })
    .await?;
    f.repo.create_branch("dev", &tip).await?;
    f.repo.create_branch("other", &tip).await?;
    move_on_dev(&f, &[("/o", "/q")]).await?;
    unrelated_on_main(&f).await?;
    let want = dev_plus(&f, &["/n"]).await?;
    assert_merged(&f, want).await?;
    let main = main_session(&f.repo).await?;
    assert_eq!(read_chunk(&main, "/q/p/z", &[1, 0]).await?, Some(chunk_bytes(7)));

    commit(&f.repo, "other", async |s| {
        write_chunk(s, "/o/p/z", &[0, 0], chunk_bytes(8)).await?;
        Ok(())
    })
    .await?;
    let err = f
        .repo
        .merge(&branch("dev"), "other", MergeOptions::default())
        .await
        .expect_err("conflicts");
    let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
        panic!("MergeFailed expected, got {err}");
    };
    assert_eq!(
        conflicts,
        [moved_vs_changed("/o", "/q"), moved_vs_changed("/o/p/z", "/q/p/z")]
    );
    assert_unique_node_ids(&f.repo, "other").await
}

/// `dev` moves the array `/e`, without chunks, to `/m`; `main` created an array at
/// `/m` with the same metadata and no chunks. Both made the same array there: the
/// moved one is taken.
#[tokio_test]
async fn source_moves_refless_array_onto_equal_refless_array() -> TestResult {
    let f = fixture().await?;
    let tip =
        commit(&f.repo, "main", async |s| add_array(s, "/e", &[20, 20]).await).await?;
    f.repo.create_branch("dev", &tip).await?;
    let moved_id = branch_view(&f.repo, "dev").await?["/e"].clone();
    move_on_dev(&f, &[("/e", "/m")]).await?;
    commit(&f.repo, "main", async |s| add_array(s, "/m", &[20, 20]).await).await?;
    let want = dev_plus(&f, &[]).await?;
    assert_eq!(want.0["/m"], moved_id);
    assert_merged(&f, want).await?;
    Ok(())
}

/// `dev` moves `/a/x` to `/a/w`, then a writer whose records hold no refs sets one
/// of its chunks again: the same refs, now in the chunk-refs tree, which `main`
/// doesn't have for the array. The merge rewrites the refs of the put at `/a/w`.
#[tokio_test]
async fn source_move_with_refs_placed_elsewhere() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a/x", "/a/w")]).await?;
    let in_tree = RepositoryConfig {
        ic3: Some(Ic3Config {
            in_record_refs_max_bytes: Some(1),
            ..Ic3Config::default()
        }),
        ..RepositoryConfig::default()
    };
    let writer = f.repo.reopen(Some(in_tree), None).await?;
    let src = commit(&writer, "dev", async |s| {
        let c = coords(&f.chunks["/a/x"][0].0);
        let payload = s.get_chunk_ref(&path("/a/w"), &c).await?;
        s.set_chunk_ref(path("/a/w"), c, payload).await?;
        Ok(())
    })
    .await?;
    let refs = record_at(&f.repo, &src, "/a/w").await?.refs;
    assert!(matches!(refs, RecordRefs::InTree), "{refs:?}");
    unrelated_on_main(&f).await?;

    let want = dev_plus(&f, &["/n"]).await?;
    assert_merged(&f, want).await?;
    assert_chunks(&f, &main_session(&f.repo).await?, "/a/w", "/a/x").await
}

/// Answers `TakeSource` to every node conflict, and records where it was asked.
#[derive(Default)]
struct TakeSource {
    asked: Mutex<Vec<Path>>,
}

#[async_trait]
impl MergeConflictResolver for TakeSource {
    async fn resolve_node(
        &self,
        _ctx: &SolverContext<'_>,
        conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        self.asked.lock().expect("poisoned lock").push(conflict.path.clone());
        Ok(NodeResolution::TakeSource)
    }
}

/// Merging `dev` into `main` with `resolver` fails: its conflicts. `main` keeps no
/// duplicate array id.
async fn conflicts_with(
    f: &Fixture,
    resolver: Arc<dyn MergeConflictResolver>,
) -> TestResult<Vec<UnresolvedConflict>> {
    let main_tip = f.repo.lookup_branch("main").await?;
    let options = MergeOptions { resolver: Some(resolver), ..MergeOptions::default() };
    let err = f.repo.merge(&branch("dev"), "main", options).await.expect_err("conflicts");
    let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
        panic!("MergeFailed expected, got {err}");
    };
    assert_eq!(f.repo.lookup_branch("main").await?, main_tip);
    assert_unique_node_ids(&f.repo, "main").await?;
    Ok(conflicts)
}

fn moved_by_target(p: &str, to: &str) -> UnresolvedConflict {
    UnresolvedConflict {
        path: path(p),
        cause: Cause::MovedVsChanged { moved_by: Side::Target },
        chunks: None,
        target_moved_to: Some(path(to)),
        source_moved_to: None,
    }
}

async fn move_on_main(f: &Fixture, moves: &[(&str, &str)]) -> TestResult<SnapshotId> {
    move_on(f, "main", moves).await
}

/// Commits a new group `/n` on `dev`.
async fn unrelated_on_dev(f: &Fixture) -> TestResult<SnapshotId> {
    commit(&f.repo, "dev", async |s| {
        s.add_group(path("/n"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn target_move_untouched_source() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    unrelated_on_dev(&f).await?;
    let want = main_plus(&f, &["/n"]).await?;
    let mut moved_view = moved(&f.base, "/a", "/b");
    moved_view.insert("/n".to_string(), want.0["/n"].clone());
    assert_eq!(want.0, moved_view);
    assert_merged(&f, want).await?;

    let main = main_session(&f.repo).await?;
    assert_chunks(&f, &main, "/b/x", "/a/x").await?;
    assert_chunks(&f, &main, "/b/g/y", "/a/g/y").await?;
    assert_chunks(&f, &main, "/other/z", "/other/z").await
}

fn node_page_reads(storage: &MeteringStorage) -> u64 {
    storage.counters().get(&(ObjectKind::Nodes, OpClass::Get)).map_or(0, |t| t.requests)
}

/// Reading the target's moves diffs the base's and the target's node trees. A merge
/// whose source changes can't meet a move of the target doesn't: it reads far fewer
/// node pages than the target's move rewrote, while a merge that has to look at the
/// move reads them all.
#[tokio_test]
async fn target_move_reads_nothing_extra() -> TestResult {
    let metered = Arc::new(MeteringStorage::new(new_in_memory_storage().await?));
    let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(&metered) as _;
    let ic3 = Ic3Config { node_leaf_target_bytes: Some(1 << 10), ..small_tree_config() };
    let repo = create_v3_with(&storage, &ic3).await?;
    let fork = commit(&repo, "main", async |s| {
        for g in ["/", "/a"] {
            s.add_group(path(g), group_meta(&serde_json::json!({}))).await?;
        }
        // attributes that don't compress, so the node pages stay small
        let mut noise = 0x9E37_79B9_7F4A_7C15u64;
        for i in 0..600 {
            let r: String = (0..4)
                .map(|_| {
                    noise = noise.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                    format!("{noise:016x}")
                })
                .collect();
            let g = format!("/a/g{i:03}");
            s.add_group(path(&g), group_meta(&serde_json::json!({ "r": r }))).await?;
        }
        Ok(())
    })
    .await?;
    repo.create_branch("dev", &fork).await?;
    repo.create_branch("dev2", &fork).await?;
    let mut session = repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b")]).await?;
    let moved = session.commit("move").execute().await?;
    commit(&repo, "dev", async |s| {
        s.add_group(path("/n"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "dev2", async |s| {
        s.add_group(path("/a/new"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    let pages =
        repo.asset_manager().fetch_snapshot_v3(&moved).await?.data.nodes.object_count;
    assert!(pages >= 40, "the target has {pages} node pages");

    // cold caches
    let repo = Repository::open(Arc::clone(&storage)).execute().await?;
    metered.reset();
    merged(&repo, "dev", "main").await?;
    let reads = node_page_reads(&metered);
    assert!(reads * 4 < pages, "{reads} node pages read, the target has {pages}");
    let main = repo.readonly_session(&branch("main")).await?;
    main.get_node(&path("/b/g599")).await?;
    main.get_node(&path("/n")).await?;

    let repo = Repository::open(Arc::clone(&storage)).execute().await?;
    metered.reset();
    let err = repo
        .merge(&branch("dev2"), "main", MergeOptions::default())
        .await
        .expect_err("moved vs changed");
    assert!(matches!(err.kind, RepositoryErrorKind::MergeFailed { .. }), "{err}");
    let reads = node_page_reads(&metered);
    assert!(reads >= pages, "{reads} node pages read, the target has {pages}");
    Ok(())
}

/// `main` moves `/a` to `/b` and `dev` commits `change`: the merge fails with one
/// move conflict.
async fn assert_target_move_vs(
    change: impl AsyncFnOnce(&mut icechunk::session::Session) -> TestResult,
) -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    commit(&f.repo, "dev", change).await?;
    assert_conflicts(&f, &[moved_by_target("/a", "/b")]).await
}

#[tokio_test]
async fn target_move_vs_chunks() -> TestResult {
    assert_target_move_vs(async |s| {
        write_chunk(s, "/a/g/y", &[63, 63], chunk_bytes(80)).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn target_move_vs_metadata() -> TestResult {
    assert_target_move_vs(async |s| {
        let meta = array_meta(&[20, 20], &serde_json::json!({"v": 1}));
        s.update_array(&path("/a/x"), shape(&[20, 20]), dims(), meta).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn target_move_vs_delete() -> TestResult {
    assert_target_move_vs(async |s| {
        s.delete_array(path("/a/x")).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn target_move_vs_new_child() -> TestResult {
    assert_target_move_vs(async |s| {
        s.add_group(path("/a/new"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn target_move_take_source_cannot_duplicate() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    commit(&f.repo, "dev", async |s| {
        write_chunk(s, "/a/g/y", &[63, 63], chunk_bytes(80)).await?;
        Ok(())
    })
    .await?;
    let resolver = Arc::new(TakeSource::default());
    let conflicts = conflicts_with(&f, Arc::<TakeSource>::clone(&resolver) as _).await?;
    assert_eq!(conflicts, [moved_by_target("/a", "/b")]);
    let asked = resolver.asked.lock().expect("poisoned lock").clone();
    assert!(!asked.contains(&path("/a")), "asked about {asked:?}");
    Ok(())
}

#[tokio_test]
async fn same_move_on_both() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    let want = main_plus(&f, &[]).await?;
    assert_eq!(want.0, moved(&f.base, "/a", "/b"));
    assert_merged(&f, want).await?;
    Ok(())
}

#[tokio_test]
async fn same_move_on_both_with_chunks() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    commit(&f.repo, "dev", async |s| {
        write_chunk(s, "/b/x", &[5, 5], chunk_bytes(70)).await?;
        Ok(())
    })
    .await?;
    commit(&f.repo, "main", async |s| {
        write_chunk(s, "/b/g/y", &[63, 63], chunk_bytes(71)).await?;
        Ok(())
    })
    .await?;
    let (view, mut state) = main_plus(&f, &[]).await?;
    let x = state.get_mut("/b/x").ok_or("no /b/x")?;
    x.1.insert(vec![5, 5], chunk_bytes(70));
    assert_merged(&f, (view, state)).await?;

    let main = main_session(&f.repo).await?;
    assert_eq!(read_chunk(&main, "/b/x", &[5, 5]).await?, Some(chunk_bytes(70)));
    assert_eq!(read_chunk(&main, "/b/g/y", &[63, 63]).await?, Some(chunk_bytes(71)));
    Ok(())
}

#[tokio_test]
async fn same_move_on_both_same_chunk() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    for (name, i) in [("dev", 70), ("main", 71)] {
        commit(&f.repo, name, async |s| {
            write_chunk(s, "/b/x", &[5, 5], chunk_bytes(i)).await?;
            Ok(())
        })
        .await?;
    }
    let same = UnresolvedConflict {
        path: path("/b/x"),
        cause: Cause::SameChunks,
        chunks: Some(ChunkConflicts { count: 1, first: vec![coords(&[5, 5])] }),
        target_moved_to: None,
        source_moved_to: None,
    };
    assert_conflicts(&f, &[same]).await?;

    let resolver = BasicMergeConflictResolver {
        on_chunk_conflict: Some(Side::Source),
        ..Default::default()
    };
    let options =
        MergeOptions { resolver: Some(Arc::new(resolver)), ..MergeOptions::default() };
    f.repo.merge(&branch("dev"), "main", options).await?;
    assert_unique_node_ids(&f.repo, "main").await?;
    let main = main_session(&f.repo).await?;
    assert_eq!(view(&main).await?, moved(&f.base, "/a", "/b"));
    assert_eq!(read_chunk(&main, "/b/x", &[5, 5]).await?, Some(chunk_bytes(70)));
    Ok(())
}

#[tokio_test]
async fn moved_on_both() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    move_on_dev(&f, &[("/a", "/c")]).await?;
    let want = UnresolvedConflict {
        path: path("/a"),
        cause: Cause::MovedOnBoth,
        chunks: None,
        target_moved_to: Some(path("/b")),
        source_moved_to: Some(path("/c")),
    };
    assert_conflicts(&f, &[want]).await?;
    let err = merge(&f.repo, "dev", "main").await.expect_err("moved on both");
    assert!(
        err.to_string().contains(
            "/a (MovedOnBoth: moved to /b by the target and to /c by the source)"
        ),
        "{err}"
    );
    Ok(())
}

/// `dev` deletes `/other`; `main` changes it and moves `/a/x` into it. A `TakeSource`
/// at `/other` would drop the moved array.
#[tokio_test]
async fn move_under_regular_conflict() -> TestResult {
    let f = forked().await?;
    commit(&f.repo, "dev", async |s| {
        s.delete_group(path("/other")).await?;
        Ok(())
    })
    .await?;
    commit(&f.repo, "main", async |s| {
        s.update_group(&path("/other"), group_meta(&serde_json::json!({"v": 1}))).await?;
        Ok(())
    })
    .await?;
    move_on_main(&f, &[("/a/x", "/other/x")]).await?;
    let conflicts = conflicts_with(&f, Arc::new(TakeSource::default())).await?;
    assert_eq!(conflicts, [moved_by_target("/a/x", "/other/x")]);
    Ok(())
}

/// The base has the array `/p/x` and no group `/p`. `main` moves the array away and
/// creates an array at `/p`; `dev` creates a group `/p`. A `TakeSource` at `/p` would
/// put the source's `/p/x` back while `main` has it at `/other/x`.
#[tokio_test]
async fn orphan_resurrection_guard() -> TestResult {
    let f = fixture().await?;
    let tip =
        commit(&f.repo, "main", async |s| add_array(s, "/p/x", &[20, 20]).await).await?;
    f.repo.create_branch("dev", &tip).await?;
    move_on_main(&f, &[("/p/x", "/other/x")]).await?;
    commit(&f.repo, "main", async |s| add_array(s, "/p", &[20, 20]).await).await?;
    commit(&f.repo, "dev", async |s| {
        s.add_group(path("/p"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    let conflicts = conflicts_with(&f, Arc::new(TakeSource::default())).await?;
    assert_eq!(conflicts, [moved_by_target("/p/x", "/other/x")]);
    Ok(())
}

/// `main` moves the empty group `/e` to `/f` and creates another `/e`, with the same
/// attributes; `dev` moves `/e` to `/g`. Taking the source's move would leave `/f`
/// and `/g` with one node id.
#[tokio_test]
async fn group_moved_and_recreated_on_target() -> TestResult {
    let f = fixture().await?;
    let empty = || group_meta(&serde_json::json!({}));
    let tip = commit(&f.repo, "main", async |s| {
        s.add_group(path("/e"), empty()).await?;
        Ok(())
    })
    .await?;
    f.repo.create_branch("dev", &tip).await?;
    move_on_main(&f, &[("/e", "/f")]).await?;
    commit(&f.repo, "main", async |s| {
        s.add_group(path("/e"), empty()).await?;
        Ok(())
    })
    .await?;
    move_on_dev(&f, &[("/e", "/g")]).await?;
    let want = UnresolvedConflict {
        path: path("/e"),
        cause: Cause::MovedOnBoth,
        chunks: None,
        target_moved_to: Some(path("/f")),
        source_moved_to: Some(path("/g")),
    };
    assert_eq!(conflicts_with(&f, Arc::new(TakeSource::default())).await?, [want]);
    let main = branch_view(&f.repo, "main").await?;
    let ids: HashSet<&NodeId> = main.values().collect();
    assert_eq!(ids.len(), main.len(), "{main:?}");
    Ok(())
}

/// `main` moves `/other` and `dev` moves `/a`: each side's move is taken or left alone.
#[tokio_test]
async fn moves_on_both_sides_apart() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/other", "/o2")]).await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    merged(&f.repo, "dev", "main").await?;
    assert_unique_node_ids(&f.repo, "main").await?;
    let main = main_session(&f.repo).await?;
    assert_eq!(view(&main).await?, moved(&moved(&f.base, "/a", "/b"), "/other", "/o2"));
    assert_chunks(&f, &main, "/b/x", "/a/x").await?;
    assert_chunks(&f, &main, "/b/g/y", "/a/g/y").await?;
    assert_chunks(&f, &main, "/o2/z", "/other/z").await
}

/// `main` moves the empty group `/a/e` to `/f` and creates another `/a/e`; `dev` moves
/// `/a` to `/b`. Taking the move would leave `/f` and `/b/e` with one node id: both
/// sides moved the node `/a/e`.
#[tokio_test]
async fn child_group_moved_and_recreated_on_target() -> TestResult {
    let f = fixture().await?;
    let empty = || group_meta(&serde_json::json!({}));
    let tip = commit(&f.repo, "main", async |s| {
        s.add_group(path("/a/e"), empty()).await?;
        Ok(())
    })
    .await?;
    f.repo.create_branch("dev", &tip).await?;
    move_on_main(&f, &[("/a/e", "/f")]).await?;
    commit(&f.repo, "main", async |s| {
        s.add_group(path("/a/e"), empty()).await?;
        Ok(())
    })
    .await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    assert_conflicts(&f, &[moved_both_ways("/a/e", "/f", "/b/e")]).await
}

/// Inspects every node conflict and takes the source's metadata.
struct SourceMetadata;

#[async_trait]
impl MergeConflictResolver for SourceMetadata {
    async fn resolve_metadata(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: &MetadataConflict<'_>,
    ) -> SolverResult<MetadataResolution> {
        Ok(MetadataResolution::TakeSource)
    }
}

/// Merges `dev` into `main` with `resolver`, which must succeed; `main` keeps no
/// duplicate array id.
async fn merged_with(
    f: &Fixture,
    resolver: Arc<dyn MergeConflictResolver>,
) -> TestResult {
    let options = MergeOptions { resolver: Some(resolver), ..MergeOptions::default() };
    f.repo.merge(&branch("dev"), "main", options).await?;
    assert_unique_node_ids(&f.repo, "main").await
}

async fn set_attrs(
    f: &Fixture,
    name: &str,
    p: &str,
    lens: &[u64],
    attrs: serde_json::Value,
) -> TestResult<SnapshotId> {
    commit(&f.repo, name, async |s| {
        s.update_array(&path(p), shape(lens), dims(), array_meta(lens, &attrs)).await?;
        Ok(())
    })
    .await
}

/// The attributes of the node at `p` on `main`.
async fn main_attrs(f: &Fixture, p: &str) -> TestResult<serde_json::Value> {
    Ok(state(&f.repo, "main").await?[p].0["attributes"].clone())
}

/// Both sides move `/a` to `/b`; then each changes another attribute of `/b/x`.
async fn same_move_then_attrs() -> TestResult<Fixture> {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    set_attrs(&f, "dev", "/b/x", &[20, 20], serde_json::json!({"s": 1})).await?;
    set_attrs(&f, "main", "/b/x", &[20, 20], serde_json::json!({"t": 1})).await?;
    Ok(f)
}

#[tokio_test]
async fn same_move_on_both_metadata_conflict() -> TestResult {
    let f = same_move_then_attrs().await?;
    let both = UnresolvedConflict {
        path: path("/b/x"),
        cause: Cause::MetadataChangedOnBoth,
        chunks: None,
        target_moved_to: None,
        source_moved_to: None,
    };
    assert_conflicts(&f, &[both]).await?;

    let merging =
        BasicMergeConflictResolver { merge_attributes: true, ..Default::default() };
    merged_with(&f, Arc::new(merging)).await?;
    assert_eq!(main_attrs(&f, "/b/x").await?, serde_json::json!({"s": 1, "t": 1}));
    assert_chunks(&f, &main_session(&f.repo).await?, "/b/x", "/a/x").await?;

    let f = same_move_then_attrs().await?;
    merged_with(&f, Arc::new(TakeSource::default())).await?;
    assert_eq!(main_attrs(&f, "/b/x").await?, serde_json::json!({"s": 1}));
    let main = main_session(&f.repo).await?;
    assert_eq!(view(&main).await?, moved(&f.base, "/a", "/b"));
    assert_chunks(&f, &main, "/b/x", "/a/x").await
}

#[tokio_test]
async fn same_move_on_both_metadata_vs_chunks() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    set_attrs(&f, "dev", "/b/g/y", &[64, 64], serde_json::json!({"s": 1})).await?;
    commit(&f.repo, "main", async |s| {
        write_chunk(s, "/b/g/y", &[63, 63], chunk_bytes(72)).await?;
        Ok(())
    })
    .await?;
    let vs = UnresolvedConflict {
        path: path("/b/g/y"),
        cause: Cause::MetadataVsChunks { metadata_changed_by: Side::Source },
        chunks: None,
        target_moved_to: None,
        source_moved_to: None,
    };
    assert_conflicts(&f, &[vs]).await?;

    merged_with(&f, Arc::new(SourceMetadata)).await?;
    assert_eq!(main_attrs(&f, "/b/g/y").await?, serde_json::json!({"s": 1}));
    let main = main_session(&f.repo).await?;
    assert_eq!(view(&main).await?, moved(&f.base, "/a", "/b"));
    assert_eq!(read_chunk(&main, "/b/g/y", &[63, 63]).await?, Some(chunk_bytes(72)));
    for (c, bytes) in f.chunks["/a/g/y"].iter().filter(|(c, _)| *c != [63, 63]) {
        assert_eq!(read_chunk(&main, "/b/g/y", c).await?.as_ref(), Some(bytes), "{c:?}");
    }
    Ok(())
}

#[tokio_test]
async fn same_move_on_both_three_way_chunks() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    for (name, c, i) in [("dev", [62, 63], 73), ("main", [63, 62], 74)] {
        commit(&f.repo, name, async |s| {
            write_chunk(s, "/b/g/y", &c, chunk_bytes(i)).await?;
            Ok(())
        })
        .await?;
    }
    let mut want: BTreeMap<Vec<u32>, Bytes> =
        f.chunks["/a/g/y"].iter().cloned().collect();
    want.insert(vec![62, 63], chunk_bytes(73));
    want.insert(vec![63, 62], chunk_bytes(74));

    merged(&f.repo, "dev", "main").await?;
    assert_unique_node_ids(&f.repo, "main").await?;
    let main_state = state(&f.repo, "main").await?;
    assert_eq!(main_state["/b/g/y"].1, want);
    assert_eq!(view(&main_session(&f.repo).await?).await?, moved(&f.base, "/a", "/b"));
    Ok(())
}

/// `main` moves the array `/m` to `/p`; `dev` creates `/p/q` without a group `/p`. The
/// only regular conflict is the one that keeps `/p/q` from being under an array, and
/// a `TakeSource` there would delete the moved array.
#[tokio_test]
async fn under_array_conflict_triggers_discovery() -> TestResult {
    let f = fixture().await?;
    let tip = commit(&f.repo, "main", async |s| {
        add_array(s, "/m", &[20, 20]).await?;
        write_chunk(s, "/m", &[1, 1], chunk_bytes(75)).await?;
        Ok(())
    })
    .await?;
    f.repo.create_branch("dev", &tip).await?;
    let moved_id = branch_view(&f.repo, "main").await?["/m"].clone();
    move_on_main(&f, &[("/m", "/p")]).await?;
    commit(&f.repo, "dev", async |s| {
        s.add_group(path("/p/q"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;

    let created = UnresolvedConflict {
        path: path("/p"),
        cause: Cause::CreatedOnBoth,
        chunks: None,
        target_moved_to: None,
        source_moved_to: None,
    };
    assert_conflicts(&f, &[moved_by_target("/m", "/p"), created]).await?;
    let conflicts = conflicts_with(&f, Arc::new(TakeSource::default())).await?;
    assert_eq!(conflicts, [moved_by_target("/m", "/p")]);
    let main = main_session(&f.repo).await?;
    assert_eq!(main.get_node(&path("/p")).await?.id, moved_id);
    assert_eq!(read_chunk(&main, "/p", &[1, 1]).await?, Some(chunk_bytes(75)));
    Ok(())
}

/// Sets `{"k": 1}` on `main`'s `/a` and `{"k": 2}` on its `/b` in one commit: both
/// changes are kept, which a group id shared by the two paths would prevent.
async fn assert_groups_keep_their_attrs(f: &Fixture) -> TestResult {
    commit(&f.repo, "main", async |s| {
        s.update_group(&path("/a"), group_meta(&serde_json::json!({"k": 1}))).await?;
        s.update_group(&path("/b"), group_meta(&serde_json::json!({"k": 2}))).await?;
        Ok(())
    })
    .await?;
    assert_eq!(main_attrs(f, "/a").await?, serde_json::json!({"k": 1}));
    assert_eq!(main_attrs(f, "/b").await?, serde_json::json!({"k": 2}));
    Ok(())
}

async fn new_group_on(f: &Fixture, name: &str, p: &str) -> TestResult<SnapshotId> {
    new_group_in(&f.repo, name, p).await
}

async fn new_group_in(repo: &Repository, name: &str, p: &str) -> TestResult<SnapshotId> {
    commit(repo, name, async |s| {
        s.add_group(path(p), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn source_moves_group_and_recreates_it() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    new_group_on(&f, "dev", "/a").await?;
    unrelated_on_main(&f).await?;
    let want = dev_plus(&f, &["/n"]).await?;
    assert_merged(&f, want).await?;
    assert_groups_keep_their_attrs(&f).await
}

#[tokio_test]
async fn target_moves_group_and_recreates_it() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    new_group_on(&f, "main", "/a").await?;
    unrelated_on_dev(&f).await?;
    let want = main_plus(&f, &["/n"]).await?;
    assert_merged(&f, want).await?;
    assert_groups_keep_their_attrs(&f).await
}

/// `main` moves `/a` to `/b` and creates another group `/a`; `dev` changes the
/// attributes of `/a`, the group `main` moved.
#[tokio_test]
async fn target_moves_group_and_recreates_it_source_changes_it() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    new_group_on(&f, "main", "/a").await?;
    commit(&f.repo, "dev", async |s| {
        s.update_group(&path("/a"), group_meta(&serde_json::json!({"k": 1}))).await?;
        Ok(())
    })
    .await?;
    assert_conflicts(&f, &[moved_by_target("/a", "/b")]).await
}

/// Both sides rename `/a/x` to `/a/y`; then `name` creates another array at `/a/x`,
/// with a chunk.
async fn same_move_then_recreate(name: &str) -> TestResult<Fixture> {
    let f = forked().await?;
    move_on_main(&f, &[("/a/x", "/a/y")]).await?;
    move_on_dev(&f, &[("/a/x", "/a/y")]).await?;
    commit(&f.repo, name, async |s| {
        add_array(s, "/a/x", &[20, 20]).await?;
        write_chunk(s, "/a/x", &[4, 4], chunk_bytes(76)).await?;
        Ok(())
    })
    .await?;
    Ok(f)
}

/// Nobody deleted the node at the vacated `/a/x`: the new array is merged as a
/// creation, without a conflict, strictly or with a resolver that is never asked.
async fn assert_same_move_then_recreate(name: &str, added: &[&str]) -> TestResult {
    let f = same_move_then_recreate(name).await?;
    let want = main_plus(&f, added).await?;
    assert_merged(&f, want).await?;
    let main = main_session(&f.repo).await?;
    assert_eq!(read_chunk(&main, "/a/x", &[4, 4]).await?, Some(chunk_bytes(76)));
    assert_chunks(&f, &main, "/a/y", "/a/x").await?;

    let f = same_move_then_recreate(name).await?;
    let want = main_plus(&f, added).await?;
    let resolver = Arc::new(Counting {
        inner: BasicMergeConflictResolver::default(),
        nodes: AtomicUsize::new(0),
    });
    merged_with(&f, Arc::<Counting>::clone(&resolver) as _).await?;
    assert_eq!(resolver.nodes.load(Ordering::SeqCst), 0);
    assert_eq!(branch_view(&f.repo, "main").await?, want.0);
    assert_eq!(state(&f.repo, "main").await?, want.1);
    Ok(())
}

#[tokio_test]
async fn same_move_then_target_recreates_old_path() -> TestResult {
    assert_same_move_then_recreate("main", &[]).await
}

#[tokio_test]
async fn same_move_then_source_recreates_old_path() -> TestResult {
    assert_same_move_then_recreate("dev", &["/a/x"]).await
}

/// Both branches create the group `/c`, `dev` with an array `/c/k` that has a chunk,
/// and `dev` is merged into `main`, which keeps its own `/c`: the branches have
/// different ids for `/c` from then on.
async fn created_on_both() -> TestResult<Fixture> {
    let f = forked().await?;
    new_group_on(&f, "main", "/c").await?;
    commit(&f.repo, "dev", async |s| {
        s.add_group(path("/c"), group_meta(&serde_json::json!({}))).await?;
        add_array(s, "/c/k", &[20, 20]).await?;
        write_chunk(s, "/c/k", &[1, 1], chunk_bytes(77)).await?;
        Ok(())
    })
    .await?;
    merged(&f.repo, "dev", "main").await?;
    let (main, dev) =
        (branch_view(&f.repo, "main").await?, branch_view(&f.repo, "dev").await?);
    assert_ne!(main["/c"], dev["/c"]);
    assert_eq!(main["/c/k"], dev["/c/k"]);
    Ok(f)
}

/// Merges `source` into `into`, which must then be as it was, ids included.
async fn assert_merged_unchanged(f: &Fixture, source: &str, into: &str) -> TestResult {
    let before = (branch_view(&f.repo, into).await?, state(&f.repo, into).await?);
    merged(&f.repo, source, into).await?;
    assert_unique_node_ids(&f.repo, into).await?;
    assert_eq!((branch_view(&f.repo, into).await?, state(&f.repo, into).await?), before);
    Ok(())
}

#[tokio_test]
async fn group_created_on_both_then_moved() -> TestResult {
    let f = created_on_both().await?;
    move_on_dev(&f, &[("/c", "/d")]).await?;
    let want = dev_plus(&f, &[]).await?;
    assert_merged(&f, want).await?;
    let main = main_session(&f.repo).await?;
    assert_eq!(read_chunk(&main, "/d/k", &[1, 1]).await?, Some(chunk_bytes(77)));

    let f = created_on_both().await?;
    move_on_dev(&f, &[("/c", "/d")]).await?;
    assert_merged_unchanged(&f, "main", "dev").await
}

#[tokio_test]
async fn group_created_on_both_same_move() -> TestResult {
    for (source, into) in [("dev", "main"), ("main", "dev")] {
        let f = created_on_both().await?;
        move_on_main(&f, &[("/c", "/d")]).await?;
        move_on_dev(&f, &[("/c", "/d")]).await?;
        assert_merged_unchanged(&f, source, into).await?;
        let session = f.repo.readonly_session(&branch(into)).await?;
        assert_eq!(read_chunk(&session, "/d/k", &[1, 1]).await?, Some(chunk_bytes(77)));
    }
    Ok(())
}

#[tokio_test]
async fn source_renames_array_target_deletes_it() -> TestResult {
    let f = forked().await?;
    move_on_dev(&f, &[("/a/x", "/a/w")]).await?;
    commit(&f.repo, "main", async |s| {
        s.delete_array(path("/a/x")).await?;
        Ok(())
    })
    .await?;
    assert_conflicts(&f, &[moved_vs_changed("/a/x", "/a/w")]).await
}

#[tokio_test]
async fn target_renames_array_source_deletes_it() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a/x", "/a/w")]).await?;
    commit(&f.repo, "dev", async |s| {
        s.delete_array(path("/a/x")).await?;
        Ok(())
    })
    .await?;
    assert_conflicts(&f, &[moved_by_target("/a/x", "/a/w")]).await
}

fn moved_both_ways(p: &str, target_to: &str, source_to: &str) -> UnresolvedConflict {
    UnresolvedConflict {
        path: path(p),
        cause: Cause::MovedOnBoth,
        chunks: None,
        target_moved_to: Some(path(target_to)),
        source_moved_to: Some(path(source_to)),
    }
}

/// The paths of a `MovedOnBoth` name where each side put the node at its `path`.
#[tokio_test]
async fn moved_on_both_names_the_node_destinations() -> TestResult {
    let f = forked().await?;
    move_on_main(&f, &[("/a", "/b")]).await?;
    move_on_dev(&f, &[("/a/x", "/c")]).await?;
    let want = [moved_by_target("/a", "/b"), moved_both_ways("/a/x", "/b/x", "/c")];
    assert_conflicts(&f, &want).await?;

    let f = forked().await?;
    move_on_main(&f, &[("/a/x", "/c")]).await?;
    move_on_dev(&f, &[("/a", "/b")]).await?;
    let want = [moved_vs_changed("/a", "/b"), moved_both_ways("/a/x", "/c", "/b/x")];
    assert_conflicts(&f, &want).await
}

// Merges of random histories with moves (property test).

/// Names of the generated nodes; paths are at most three deep.
const NAMES: [&str; 3] = ["a", "b", "c"];

/// One commit of a generated history; an `Index` picks among the valid nodes, and the
/// commit is skipped when there is none.
#[derive(Clone, Debug)]
enum Op {
    /// A group (`false`) or an array with a chunk (`true`) named `NAMES[_]` under a
    /// group.
    Create(Index, usize, bool, u8),
    WriteChunk(Index, (u32, u32), u8),
    SetAttr(Index, u8),
    Delete(Index),
    /// A node to a new name under a group, in a rearrange session.
    Move(Index, Index, usize),
    /// A group or an array with a chunk at a path this branch moved a node away from.
    Recreate(Index, bool, u8),
}

fn history_op() -> impl Strategy<Value = Op> {
    let at = any::<Index>();
    prop_oneof![
        3 => (at.clone(), 0..NAMES.len(), any::<bool>(), any::<u8>())
            .prop_map(|(i, n, a, v)| Op::Create(i, n, a, v)),
        2 => (at.clone(), (0u32..2, 0u32..2), any::<u8>())
            .prop_map(|(i, c, v)| Op::WriteChunk(i, c, v)),
        1 => (at.clone(), any::<u8>()).prop_map(|(i, v)| Op::SetAttr(i, v)),
        1 => at.clone().prop_map(Op::Delete),
        4 => (at.clone(), at.clone(), 0..NAMES.len())
            .prop_map(|(i, j, n)| Op::Move(i, j, n)),
        2 => (at, any::<bool>(), any::<u8>()).prop_map(|(i, a, v)| Op::Recreate(i, a, v)),
    ]
}

fn base_op() -> impl Strategy<Value = Op> {
    (any::<Index>(), 0..NAMES.len(), any::<bool>(), any::<u8>())
        .prop_map(|(i, n, a, v)| Op::Create(i, n, a, v))
}

/// A node of a branch tip, by node id.
#[derive(Clone, Debug, PartialEq)]
struct Found {
    path: String,
    array: bool,
    attrs: serde_json::Value,
    chunks: BTreeMap<Vec<u32>, Bytes>,
}

type Nodes = HashMap<NodeId, Found>;

/// The nodes of `version`; an error if two of them share an id.
async fn nodes_at(repo: &Repository, version: &VersionInfo) -> TestResult<Nodes> {
    let session = repo.readonly_session(version).await?;
    let listed: Vec<_> =
        session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    let mut out = Nodes::new();
    for node in listed {
        let p = node.path.to_string();
        let array = matches!(node.node_data, NodeData::Array { .. });
        let mut chunks = BTreeMap::new();
        if array {
            for c in chunk_coords(&session, &p).await? {
                chunks.insert(
                    c.clone(),
                    read_chunk(&session, &p, &c).await?.ok_or("chunk")?,
                );
            }
        }
        let attrs = json(&node.user_data)["attributes"].clone();
        let found = Found { path: p, array, attrs, chunks };
        if let Some(other) = out.insert(node.id.clone(), found) {
            return Err(format!(
                "{} and {} share the id {}",
                other.path, node.path, node.id
            )
            .into());
        }
    }
    Ok(out)
}

fn depth(p: &str) -> usize {
    p.matches('/').count()
}

fn at_or_under(q: &str, p: &str) -> bool {
    q == p || q.strip_prefix(p).is_some_and(|rest| p == "/" || rest.starts_with('/'))
}

/// Commits `op` on `name` if it applies; `moved_away` collects the paths this branch
/// moved nodes away from.
async fn apply_op(
    repo: &Repository,
    name: &str,
    op: &Op,
    moved_away: &mut Vec<String>,
) -> TestResult {
    let nodes = nodes_at(repo, &branch(name)).await?;
    let mut paths: Vec<(String, bool)> =
        nodes.values().map(|n| (n.path.clone(), n.array)).collect();
    paths.sort();
    let owned = |keep: fn(&str, bool) -> bool| -> Vec<String> {
        paths.iter().filter(|(p, a)| keep(p, *a)).map(|(p, _)| p.clone()).collect()
    };
    let groups = owned(|_, array| !array);
    let arrays = owned(|_, array| array);
    let others = owned(|p, _| p != "/");
    let free = |p: &str| !paths.iter().any(|(q, _)| at_or_under(q, p));
    let child =
        |parent: &str, n: usize| format!("{}/{}", parent.trim_end_matches('/'), NAMES[n]);
    let create = async |p: String, array: bool, v: u8| {
        commit(repo, name, async |s| {
            if array {
                add_array(s, &p, &[4, 4]).await?;
                write_chunk(s, &p, &[v as u32 % 2, 1], Bytes::from(vec![v])).await?;
            } else {
                s.add_group(path(&p), group_meta(&serde_json::json!({"v": v}))).await?;
            }
            Ok(())
        })
        .await
        .map(|_| ())
    };
    match op {
        Op::Create(i, n, array, v) => {
            let parents: Vec<&String> = groups.iter().filter(|g| depth(g) < 3).collect();
            if parents.is_empty() {
                return Ok(());
            }
            let p = child(i.get(&parents), *n);
            if free(&p) && (depth(&p) < 3 || *array) {
                create(p, *array, *v).await?;
            }
        }
        Op::WriteChunk(i, c, v) => {
            if !arrays.is_empty() {
                let p = i.get(&arrays).clone();
                commit(repo, name, async |s| {
                    write_chunk(s, &p, &[c.0, c.1], Bytes::from(vec![*v])).await?;
                    Ok(())
                })
                .await?;
            }
        }
        Op::SetAttr(i, v) => {
            if !others.is_empty() {
                let p = i.get(&others).clone();
                let attrs = serde_json::json!({"v": v});
                let array = arrays.contains(&p);
                commit(repo, name, async |s| {
                    if array {
                        let meta = array_meta(&[4, 4], &attrs);
                        s.update_array(&path(&p), shape(&[4, 4]), dims(), meta).await?;
                    } else {
                        s.update_group(&path(&p), group_meta(&attrs)).await?;
                    }
                    Ok(())
                })
                .await?;
            }
        }
        Op::Delete(i) => {
            if !others.is_empty() {
                let p = i.get(&others).clone();
                let array = arrays.contains(&p);
                commit(repo, name, async |s| {
                    if array {
                        s.delete_array(path(&p)).await?;
                    } else {
                        s.delete_group(path(&p)).await?;
                    }
                    Ok(())
                })
                .await?;
            }
        }
        Op::Move(i, j, n) => {
            if others.is_empty() {
                return Ok(());
            }
            let from = i.get(&others).clone();
            let to = child(j.get(&groups), *n);
            let below = depth(&to)
                + paths
                    .iter()
                    .filter(|(q, _)| at_or_under(q, &from))
                    .map(|(q, _)| depth(q) - depth(&from))
                    .max()
                    .unwrap_or(0);
            if !at_or_under(&to, &from) && free(&to) && below <= 3 {
                let mut session = repo.rearrange_session(name).await?;
                session.move_node(path(&from), path(&to)).await?;
                session.commit("move").execute().await?;
                moved_away.push(from);
            }
        }
        Op::Recreate(i, array, v) => {
            let parent_is_group = |p: &str| {
                path(p).parent().is_some_and(|g| groups.contains(&g.to_string()))
            };
            let candidates: Vec<&String> = moved_away
                .iter()
                .filter(|p| free(p) && parent_is_group(p) && (depth(p) < 3 || *array))
                .collect();
            if !candidates.is_empty() {
                create((*i.get(&candidates)).clone(), *array, *v).await?;
            }
        }
    }
    Ok(())
}

/// Answers `answer` to every node conflict, and records where it was asked.
struct Recording {
    answer: NodeResolution,
    asked: Mutex<Vec<String>>,
}

#[async_trait]
impl MergeConflictResolver for Recording {
    async fn resolve_node(
        &self,
        _ctx: &SolverContext<'_>,
        conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        self.asked.lock().expect("poisoned lock").push(conflict.path.to_string());
        Ok(self.answer)
    }
}

/// Merges `dev` into a copy of `main` named `into`, with `resolver`; checks the
/// invariants that hold whatever the outcome.
async fn check_merge(
    repo: &Repository,
    into: &str,
    resolver: Option<Arc<Recording>>,
    before: (&Nodes, &Nodes, &Nodes),
) -> TestResult {
    let (base, main, dev) = before;
    let main_tip = repo.lookup_branch("main").await?;
    repo.create_branch(into, &main_tip).await?;
    let options = MergeOptions {
        resolver: resolver.clone().map(|r| r as Arc<dyn MergeConflictResolver>),
        ..MergeOptions::default()
    };
    let outcome = repo.merge(&branch("dev"), into, options).await;
    // 1: no two nodes share an id
    let merged = nodes_at(repo, &branch(into)).await?;
    let ok = match outcome {
        Ok(_) => true,
        Err(e) if matches!(e.kind, RepositoryErrorKind::MergeFailed { .. }) => false,
        Err(e) => return Err(e.into()),
    };
    if !ok {
        // 2: a failing merge changes nothing
        assert_eq!(repo.lookup_branch(into).await?, main_tip, "{into}");
        assert_eq!(&merged, main, "{into}");
        return Ok(());
    }
    match resolver {
        None => {
            // 3: arrays of both sides keep every chunk; new arrays of dev's are taken
            for (id, m) in main.iter().filter(|(_, n)| n.array) {
                let Some(d) = dev.get(id) else { continue };
                let r =
                    merged.get(id).ok_or_else(|| format!("{into}: lost {}", m.path))?;
                for (c, bytes) in m.chunks.iter().chain(&d.chunks) {
                    let got = r.chunks.get(c);
                    assert!(
                        got == m.chunks.get(c) || got == d.chunks.get(c),
                        "{into}: {} chunk {c:?} is {got:?}, was {bytes:?}",
                        r.path
                    );
                    assert!(got.is_some(), "{into}: {} lost chunk {c:?}", r.path);
                }
            }
            for (id, d) in dev.iter().filter(|(_, n)| n.array) {
                if main.contains_key(id) || base.contains_key(id) {
                    continue;
                }
                let r =
                    merged.get(id).ok_or_else(|| format!("{into}: lost {}", d.path))?;
                assert_eq!((&r.path, &r.chunks), (&d.path, &d.chunks), "{into}");
            }
        }
        Some(resolver) => {
            // 4: an array of main's that dev still has is lost only under a conflict
            let asked = resolver.asked.lock().expect("poisoned lock").clone();
            for (id, m) in main.iter().filter(|(_, n)| n.array) {
                let Some(d) = dev.get(id) else { continue };
                if merged.contains_key(id) {
                    continue;
                }
                let covered = asked
                    .iter()
                    .any(|c| at_or_under(&m.path, c) || at_or_under(&d.path, c));
                assert!(
                    covered,
                    "{into}: lost {} (dev: {}), asked {asked:?}",
                    m.path, d.path
                );
            }
        }
    }
    Ok(())
}

async fn run_histories(base: &[Op], on_main: &[Op], on_dev: &[Op]) -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    new_group_in(&repo, "main", "/").await?;
    let mut moved_away = Vec::new();
    for op in base {
        apply_op(&repo, "main", op, &mut moved_away).await?;
    }
    let fork = repo.lookup_branch("main").await?;
    repo.create_branch("dev", &fork).await?;
    for (name, ops) in [("main", on_main), ("dev", on_dev)] {
        let mut moved_away = Vec::new();
        for op in ops {
            apply_op(&repo, name, op, &mut moved_away).await?;
        }
    }
    let base = nodes_at(&repo, &VersionInfo::SnapshotId(fork)).await?;
    let main = nodes_at(&repo, &branch("main")).await?;
    let dev = nodes_at(&repo, &branch("dev")).await?;
    let before = (&base, &main, &dev);
    check_merge(&repo, "strict", None, before).await?;
    for (into, answer) in
        [("sources", NodeResolution::TakeSource), ("targets", NodeResolution::TakeTarget)]
    {
        let resolver = Arc::new(Recording { answer, asked: Mutex::new(Vec::new()) });
        check_merge(&repo, into, Some(resolver), before).await?;
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

    #[test]
    fn merges_with_moves_keep_invariants(
        base in prop::collection::vec(base_op(), 1..=6),
        on_main in prop::collection::vec(history_op(), 1..=4),
        on_dev in prop::collection::vec(history_op(), 1..=4),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        rt.block_on(run_histories(&base, &on_main, &on_dev))
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
    }
}
