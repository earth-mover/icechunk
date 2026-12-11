//! `Repository::diff` on spec version 3: the net change between any two snapshots.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use futures::TryStreamExt as _;
use icechunk::{
    Repository, Storage,
    config::Ic3Config,
    diff::Diff,
    format::{
        ChunkIndices, Move, Path, SnapshotId, format_constants::SpecVersionBin,
        snapshot::NodeType, v3::record::RecordRefs,
    },
    ic3::diff::LazyDiff,
    new_in_memory_storage,
    repository::{RepositoryErrorKind, VersionInfo},
    session::{Session, SessionErrorKind},
    storage::metering::MeteringStorage,
};
use icechunk_macros::tokio_test;
use itertools::Itertools as _;
use pretty_assertions::assert_eq;

use crate::{
    test_ic3::{
        add_array, array_meta, chunk_bytes, coords, create_v3, create_v3_with, dims,
        group_meta, path, random_coords, record_at, shape, small_tree_config,
        write_chunk,
    },
    test_ic3_merge::{TestResult, commit},
};

fn version(id: &SnapshotId) -> VersionInfo {
    VersionInfo::SnapshotId(id.clone())
}

/// The diff from `from` to `to`, checking that the lazy diff agrees with it.
async fn diff(repo: &Repository, from: &SnapshotId, to: &SnapshotId) -> TestResult<Diff> {
    let eager = repo.diff(&version(from), &version(to)).await?;
    let lazy = repo.diff_lazy(&version(from), &version(to)).await?;
    check_lazy(&lazy, &eager).await?;
    Ok(eager)
}

/// `lazy` lists the nodes of `eager`, and its chunks per array are those of `eager`,
/// in key order. Its arrays with updated chunks may include some without any.
async fn check_lazy(lazy: &LazyDiff, eager: &Diff) -> TestResult {
    assert_eq!(lazy.new_groups, eager.new_groups);
    assert_eq!(lazy.new_arrays, eager.new_arrays);
    assert_eq!(lazy.deleted_groups, eager.deleted_groups);
    assert_eq!(lazy.deleted_arrays, eager.deleted_arrays);
    assert_eq!(lazy.updated_groups, eager.updated_groups);
    assert_eq!(lazy.updated_arrays, eager.updated_arrays);
    assert_eq!(lazy.moved_nodes, eager.moved_nodes);
    let arrays: BTreeSet<&Path> = lazy.arrays_with_updated_chunks().collect();
    assert!(eager.updated_chunks.keys().all(|p| arrays.contains(p)));
    for p in arrays {
        let found: Vec<ChunkIndices> = lazy.updated_chunks_of(p).try_collect().await?;
        assert!(found.windows(2).all(|w| w[0] < w[1]), "{p}: {found:?}");
        let expected = eager.updated_chunks.get(p).cloned().unwrap_or_default();
        assert_eq!(found.into_iter().collect::<BTreeSet<_>>(), expected, "{p}");
    }
    Ok(())
}

async fn lazy_arrays(
    repo: &Repository,
    from: &SnapshotId,
    to: &SnapshotId,
) -> TestResult<BTreeSet<Path>> {
    let lazy = repo.diff_lazy(&version(from), &version(to)).await?;
    Ok(lazy.arrays_with_updated_chunks().cloned().collect())
}

fn paths<const N: usize>(ps: [&str; N]) -> BTreeSet<Path> {
    ps.map(path).into()
}

fn chunks(cs: &[&[u32]]) -> BTreeSet<ChunkIndices> {
    cs.iter().map(|c| coords(c)).collect()
}

async fn group(s: &mut Session, p: &str, attrs: serde_json::Value) -> TestResult {
    Ok(s.add_group(path(p), group_meta(&attrs)).await?)
}

/// `/`, `/a`, `/a/x` (4×4, chunks [0,0] and [1,1]), `/a/y` (no chunks).
async fn populated(repo: &Repository) -> TestResult<SnapshotId> {
    commit(repo, "main", async |s| {
        group(s, "/", serde_json::json!({})).await?;
        group(s, "/a", serde_json::json!({"n": 1})).await?;
        add_array(s, "/a/x", &[4, 4]).await?;
        add_array(s, "/a/y", &[4, 4]).await?;
        write_chunk(s, "/a/x", &[0, 0], chunk_bytes(0)).await?;
        write_chunk(s, "/a/x", &[1, 1], chunk_bytes(1)).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn created_and_deleted_nodes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let initial = repo.lookup_branch("main").await?;
    let a = populated(&repo).await?;

    let created = Diff {
        new_groups: paths(["/", "/a"]),
        new_arrays: paths(["/a/x", "/a/y"]),
        updated_chunks: BTreeMap::from([(path("/a/x"), chunks(&[&[0, 0], &[1, 1]]))]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &initial, &a).await?, created);
    // any two snapshots: the reverse direction too
    let deleted = Diff {
        deleted_groups: paths(["/", "/a"]),
        deleted_arrays: paths(["/a/x", "/a/y"]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &a, &initial).await?, deleted);
    assert_eq!(diff(&repo, &a, &a).await?, Diff::default());
    Ok(())
}

#[tokio_test]
async fn metadata_and_chunk_updates() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = populated(&repo).await?;
    let b = commit(&repo, "main", async |s| {
        s.update_group(&path("/a"), group_meta(&serde_json::json!({"n": 2}))).await?;
        let meta = array_meta(&[4, 4], &serde_json::json!({"new": true}));
        s.update_array(&path("/a/y"), shape(&[4, 4]), dims(), meta).await?;
        write_chunk(s, "/a/x", &[2, 2], chunk_bytes(2)).await?;
        s.set_chunk_ref(path("/a/x"), coords(&[0, 0]), None).await?;
        Ok(())
    })
    .await?;

    let expected = Diff {
        updated_groups: paths(["/a"]),
        updated_arrays: paths(["/a/y"]),
        updated_chunks: BTreeMap::from([(path("/a/x"), chunks(&[&[0, 0], &[2, 2]]))]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &a, &b).await?, expected);
    Ok(())
}

/// Refs in the chunk-refs tree: only the changed coordinates.
#[tokio_test]
async fn in_tree_chunk_updates() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let written = random_coords(300, 100, 100).into_iter().collect_vec();
    let a = commit(&repo, "main", async |s| {
        group(s, "/", serde_json::json!({})).await?;
        add_array(s, "/t", &[100, 100]).await?;
        for (i, c) in written.iter().enumerate() {
            write_chunk(s, "/t", c, chunk_bytes(i)).await?;
        }
        Ok(())
    })
    .await?;
    assert!(matches!(record_at(&repo, &a, "/t").await?.refs, RecordRefs::InTree));

    let rewritten = written.iter().step_by(60).cloned().collect_vec();
    let removed = written.iter().skip(1).step_by(100).cloned().collect_vec();
    let fresh = random_coords(320, 100, 100)
        .into_iter()
        .filter(|c| !written.contains(c))
        .take(2)
        .collect_vec();
    let b = commit(&repo, "main", async |s| {
        for (i, c) in rewritten.iter().chain(&fresh).enumerate() {
            write_chunk(s, "/t", c, chunk_bytes(1_000 + i)).await?;
        }
        for c in &removed {
            s.set_chunk_ref(path("/t"), coords(c), None).await?;
        }
        Ok(())
    })
    .await?;

    let changed: BTreeSet<ChunkIndices> =
        rewritten.iter().chain(&removed).chain(&fresh).map(|c| coords(c)).collect();
    let expected = Diff {
        updated_chunks: BTreeMap::from([(path("/t"), changed)]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &a, &b).await?, expected);
    Ok(())
}

#[tokio_test]
async fn replaced_nodes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = commit(&repo, "main", async |s| {
        group(s, "/", serde_json::json!({})).await?;
        group(s, "/same", serde_json::json!({"k": 1})).await?;
        group(s, "/other", serde_json::json!({"k": 1})).await?;
        group(s, "/t", serde_json::json!({})).await?;
        add_array(s, "/x", &[4, 4]).await?;
        write_chunk(s, "/x", &[0, 0], chunk_bytes(0)).await?;
        Ok(())
    })
    .await?;
    let b = commit(&repo, "main", async |s| {
        s.delete_group(path("/same")).await?;
        group(s, "/same", serde_json::json!({"k": 1})).await?;
        s.delete_group(path("/other")).await?;
        group(s, "/other", serde_json::json!({"k": 2})).await?;
        s.delete_group(path("/t")).await?;
        add_array(s, "/t", &[4, 4]).await?;
        s.delete_array(path("/x")).await?;
        add_array(s, "/x", &[4, 4]).await?;
        write_chunk(s, "/x", &[1, 1], chunk_bytes(1)).await?;
        Ok(())
    })
    .await?;

    let expected = Diff {
        // a group is its path
        updated_groups: paths(["/other"]),
        // group to array; array of another id
        deleted_groups: paths(["/t"]),
        deleted_arrays: paths(["/x"]),
        new_arrays: paths(["/t", "/x"]),
        updated_chunks: BTreeMap::from([(path("/x"), chunks(&[&[1, 1]]))]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &a, &b).await?, expected);
    Ok(())
}

/// Snapshots on two branches, neither an ancestor of the other.
#[tokio_test]
async fn unrelated_snapshots() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let base = commit(&repo, "main", async |s| {
        group(s, "/", serde_json::json!({})).await?;
        group(s, "/a", serde_json::json!({})).await
    })
    .await?;
    repo.create_branch("dev", &base).await?;
    let dev = commit(&repo, "dev", async |s| {
        add_array(s, "/a/x", &[4, 4]).await?;
        write_chunk(s, "/a/x", &[0, 0], chunk_bytes(0)).await?;
        Ok(())
    })
    .await?;
    let main =
        commit(&repo, "main", async |s| group(s, "/b", serde_json::json!({})).await)
            .await?;

    let dev_to_main = Diff {
        new_groups: paths(["/b"]),
        deleted_arrays: paths(["/a/x"]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &dev, &main).await?, dev_to_main);
    let main_to_dev = Diff {
        deleted_groups: paths(["/b"]),
        new_arrays: paths(["/a/x"]),
        updated_chunks: BTreeMap::from([(path("/a/x"), chunks(&[&[0, 0]]))]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &main, &dev).await?, main_to_dev);
    Ok(())
}

/// The net change: an edit reverted later is not reported.
#[tokio_test]
async fn reverted_changes_are_not_reported() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = populated(&repo).await?;
    let set_n = |n: u32| {
        let repo = &repo;
        async move {
            commit(repo, "main", async |s| {
                Ok(s.update_group(&path("/a"), group_meta(&serde_json::json!({"n": n})))
                    .await?)
            })
            .await
        }
    };
    let b = set_n(2).await?;
    let c = set_n(1).await?;
    assert_eq!(diff(&repo, &a, &b).await?.updated_groups, paths(["/a"]));
    assert_eq!(diff(&repo, &a, &c).await?, Diff::default());
    Ok(())
}

/// A shrink drops the refs outside the new grid: they are changed chunks.
#[tokio_test]
async fn shrunk_array() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = populated(&repo).await?;
    let b = commit(&repo, "main", async |s| {
        let meta = array_meta(&[1, 1], &serde_json::json!({}));
        Ok(s.update_array(&path("/a/x"), shape(&[1, 1]), dims(), meta).await?)
    })
    .await?;
    let expected = Diff {
        updated_arrays: paths(["/a/x"]),
        updated_chunks: BTreeMap::from([(path("/a/x"), chunks(&[&[1, 1]]))]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &a, &b).await?, expected);
    Ok(())
}

async fn chunk_refs_height(repo: &Repository, snap: &SnapshotId) -> TestResult<u8> {
    Ok(repo.asset_manager().fetch_snapshot_v3(snap).await?.data.chunk_refs.height)
}

/// In-tree refs in a chunk-refs tree whose root is embedded in the snapshot.
#[tokio_test]
async fn in_tree_updates_embedded_root() -> TestResult {
    let config = Ic3Config { root_budget_bytes: Some(1 << 20), ..small_tree_config() };
    check_in_tree_updates(&config, true).await
}

/// In-tree refs in a chunk-refs tree of pages.
#[tokio_test]
async fn in_tree_updates_paged_tree() -> TestResult {
    check_in_tree_updates(&small_tree_config(), false).await
}

/// A metadata-only change keeps the refs stamp and reports no chunks; a shrink and a
/// chunk write renew it and report the chunks they changed.
async fn check_in_tree_updates(config: &Ic3Config, embedded: bool) -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, config).await?;
    let written = random_coords(300, 100, 100).into_iter().collect_vec();
    let a = commit(&repo, "main", async |s| {
        group(s, "/", serde_json::json!({})).await?;
        add_array(s, "/t", &[100, 100]).await?;
        for (i, c) in written.iter().enumerate() {
            write_chunk(s, "/t", c, chunk_bytes(i)).await?;
        }
        Ok(())
    })
    .await?;
    let b = commit(&repo, "main", async |s| {
        let meta = array_meta(&[100, 100], &serde_json::json!({"new": true}));
        Ok(s.update_array(&path("/t"), shape(&[100, 100]), dims(), meta).await?)
    })
    .await?;
    assert_eq!(chunk_refs_height(&repo, &a).await? == 0, embedded);
    let (ra, rb) = (record_at(&repo, &a, "/t").await?, record_at(&repo, &b, "/t").await?);
    assert!(matches!(ra.refs, RecordRefs::InTree));
    assert!(matches!(rb.refs, RecordRefs::InTree));
    // the shortcut is taken
    assert!(ra.refs_stamp.is_some());
    assert_eq!(ra.refs_stamp, rb.refs_stamp);
    assert_eq!(
        diff(&repo, &a, &b).await?,
        Diff { updated_arrays: paths(["/t"]), ..Diff::default() }
    );

    let c = commit(&repo, "main", async |s| {
        let meta = array_meta(&[50, 50], &serde_json::json!({}));
        Ok(s.update_array(&path("/t"), shape(&[50, 50]), dims(), meta).await?)
    })
    .await?;
    assert_eq!(chunk_refs_height(&repo, &c).await? == 0, embedded);
    let rc = record_at(&repo, &c, "/t").await?;
    assert!(matches!(rc.refs, RecordRefs::InTree));
    assert!(rc.refs_stamp.is_some());
    assert_ne!(rc.refs_stamp, rb.refs_stamp);
    let dropped: BTreeSet<ChunkIndices> =
        written.iter().filter(|c| c[0] >= 50 || c[1] >= 50).map(|c| coords(c)).collect();
    assert!(!dropped.is_empty());
    let expected = Diff {
        updated_arrays: paths(["/t"]),
        updated_chunks: BTreeMap::from([(path("/t"), dropped)]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &b, &c).await?, expected);

    let d = commit(&repo, "main", async |s| {
        write_chunk(s, "/t", &[0, 0], chunk_bytes(1_000)).await?;
        Ok(())
    })
    .await?;
    let rd = record_at(&repo, &d, "/t").await?;
    assert!(matches!(rd.refs, RecordRefs::InTree));
    assert!(rd.refs_stamp.is_some());
    assert_ne!(rd.refs_stamp, rc.refs_stamp);
    let expected = Diff {
        updated_chunks: BTreeMap::from([(path("/t"), BTreeSet::from([coords(&[0, 0])]))]),
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &c, &d).await?, expected);
    Ok(())
}

/// `/`, `/a` (`{"n": 1}`) with `/a/x` (refs in its record), `/a/g` and `/a/g/y` (refs
/// in the chunk-refs tree), and `/other`.
async fn movable() -> TestResult<(Repository, SnapshotId)> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let snap = commit(&repo, "main", async |s| {
        group(s, "/", serde_json::json!({})).await?;
        group(s, "/a", serde_json::json!({"n": 1})).await?;
        add_array(s, "/a/x", &[20, 20]).await?;
        write_chunk(s, "/a/x", &[0, 1], chunk_bytes(0)).await?;
        write_chunk(s, "/a/x", &[3, 2], chunk_bytes(1)).await?;
        group(s, "/a/g", serde_json::json!({})).await?;
        add_array(s, "/a/g/y", &[64, 64]).await?;
        for (i, c) in random_coords(100, 64, 64).iter().enumerate() {
            write_chunk(s, "/a/g/y", c, chunk_bytes(100 + i)).await?;
        }
        group(s, "/other", serde_json::json!({})).await
    })
    .await?;
    assert!(!matches!(record_at(&repo, &snap, "/a/x").await?.refs, RecordRefs::InTree));
    assert!(matches!(record_at(&repo, &snap, "/a/g/y").await?.refs, RecordRefs::InTree));
    Ok((repo, snap))
}

/// Commits `moves` in a rearrange session of `main`.
async fn commit_moves(
    repo: &Repository,
    moves: &[(&str, &str)],
) -> TestResult<SnapshotId> {
    let mut session = repo.rearrange_session("main").await?;
    for (from, to) in moves {
        session.move_node(path(from), path(to)).await?;
    }
    Ok(session.commit("moves").execute().await?)
}

/// The move to `to` of the node at `from` in `snap`.
async fn moved(
    repo: &Repository,
    snap: &SnapshotId,
    from: &str,
    to: &str,
) -> TestResult<Move> {
    let session = repo.readonly_session(&VersionInfo::SnapshotId(snap.clone())).await?;
    let node = session.get_node(&path(from)).await?;
    let node_type = node.node_type();
    Ok(Move { from: path(from), to: path(to), node_id: node.id, node_type })
}

fn moves(moved_nodes: Vec<Move>) -> Diff {
    Diff { moved_nodes, ..Diff::default() }
}

#[tokio_test]
async fn diff_group_move() -> TestResult {
    let (repo, s0) = movable().await?;
    let s1 = commit_moves(&repo, &[("/a", "/b")]).await?;
    let expected = moves(vec![moved(&repo, &s0, "/a", "/b").await?]);
    assert_eq!(expected.moved_nodes[0].node_type, NodeType::Group);
    assert_eq!(diff(&repo, &s0, &s1).await?, expected);
    Ok(())
}

#[tokio_test]
async fn diff_array_move_in_tree() -> TestResult {
    let (repo, s0) = movable().await?;
    let s1 = commit_moves(&repo, &[("/a/g/y", "/a/g/w")]).await?;
    let expected = moves(vec![moved(&repo, &s0, "/a/g/y", "/a/g/w").await?]);
    assert_eq!(expected.moved_nodes[0].node_type, NodeType::Array);
    assert_eq!(diff(&repo, &s0, &s1).await?, expected);
    Ok(())
}

/// Changes to moved nodes are listed under their new paths.
#[tokio_test]
async fn diff_move_then_changes() -> TestResult {
    let (repo, s0) = movable().await?;
    commit_moves(&repo, &[("/a", "/b")]).await?;
    let s2 = commit(&repo, "main", async |s| {
        let meta = array_meta(&[20, 20], &serde_json::json!({"new": true}));
        s.update_array(&path("/b/x"), shape(&[20, 20]), dims(), meta).await?;
        write_chunk(s, "/b/g/y", &[63, 63], chunk_bytes(9_999)).await?;
        Ok(())
    })
    .await?;
    let expected = Diff {
        updated_arrays: paths(["/b/x"]),
        updated_chunks: BTreeMap::from([(path("/b/g/y"), chunks(&[&[63, 63]]))]),
        moved_nodes: vec![moved(&repo, &s0, "/a", "/b").await?],
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &s0, &s2).await?, expected);
    Ok(())
}

/// The net change: moves across commits compose.
#[tokio_test]
async fn diff_chain_and_back() -> TestResult {
    let (repo, s0) = movable().await?;
    commit_moves(&repo, &[("/a", "/b")]).await?;
    let s2 = commit_moves(&repo, &[("/b", "/c")]).await?;
    let expected = moves(vec![moved(&repo, &s0, "/a", "/c").await?]);
    assert_eq!(diff(&repo, &s0, &s2).await?, expected);

    let (repo, s0) = movable().await?;
    commit_moves(&repo, &[("/a", "/b")]).await?;
    let s2 = commit_moves(&repo, &[("/b", "/a")]).await?;
    assert_eq!(diff(&repo, &s0, &s2).await?, Diff::default());
    Ok(())
}

#[tokio_test]
async fn diff_nested_out() -> TestResult {
    let (repo, s0) = movable().await?;
    let s1 = commit_moves(&repo, &[("/a", "/b"), ("/b/x", "/other/x")]).await?;
    let expected = moves(vec![
        moved(&repo, &s0, "/a", "/b").await?,
        moved(&repo, &s0, "/a/x", "/other/x").await?,
    ]);
    assert_eq!(diff(&repo, &s0, &s1).await?, expected);
    Ok(())
}

/// Moved roots are in path order, not in node-key order (`/a/x` before `/a/g/y`).
#[tokio_test]
async fn diff_moves_sorted_by_path() -> TestResult {
    let (repo, s0) = movable().await?;
    let s1 = commit_moves(&repo, &[("/a/x", "/other/x"), ("/a/g/y", "/other/y")]).await?;
    let expected = moves(vec![
        moved(&repo, &s0, "/a/g/y", "/other/y").await?,
        moved(&repo, &s0, "/a/x", "/other/x").await?,
    ]);
    assert_eq!(diff(&repo, &s0, &s1).await?, expected);
    Ok(())
}

#[tokio_test]
async fn diff_swap() -> TestResult {
    let (repo, _) = movable().await?;
    let s1 = commit(&repo, "main", async |s| {
        add_array(s, "/p", &[4, 4]).await?;
        write_chunk(s, "/p", &[0, 0], chunk_bytes(0)).await?;
        let meta = array_meta(&[8, 8], &serde_json::json!({"q": true}));
        s.add_array(path("/q"), shape(&[8, 8]), dims(), meta).await?;
        write_chunk(s, "/q", &[1, 1], chunk_bytes(1)).await?;
        Ok(())
    })
    .await?;
    let s2 = commit_moves(&repo, &[("/p", "/t"), ("/q", "/p"), ("/t", "/q")]).await?;
    let expected = moves(vec![
        moved(&repo, &s1, "/p", "/q").await?,
        moved(&repo, &s1, "/q", "/p").await?,
    ]);
    assert_eq!(diff(&repo, &s1, &s2).await?, expected);
    Ok(())
}

/// A group at the same path on both sides is the same group: the new `/a` stands for the
/// moved one, whose children moved on their own, and `/b` is new.
#[tokio_test]
async fn diff_move_and_recreate() -> TestResult {
    let (repo, s0) = movable().await?;
    commit_moves(&repo, &[("/a", "/b")]).await?;
    let s2 = commit(&repo, "main", async |s| {
        group(s, "/a", serde_json::json!({"n": 1})).await
    })
    .await?;
    let expected = Diff {
        new_groups: paths(["/b"]),
        moved_nodes: vec![
            moved(&repo, &s0, "/a/g", "/b/g").await?,
            moved(&repo, &s0, "/a/x", "/b/x").await?,
        ],
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &s0, &s2).await?, expected);
    Ok(())
}

#[tokio_test]
async fn diff_reverse() -> TestResult {
    let (repo, s0) = movable().await?;
    let s1 = commit_moves(&repo, &[("/a", "/b")]).await?;
    let expected = moves(vec![moved(&repo, &s1, "/b", "/a").await?]);
    assert_eq!(diff(&repo, &s1, &s0).await?, expected);
    Ok(())
}

/// At `/a/x` the old record moved away and a new array took its place.
#[tokio_test]
async fn diff_move_then_create_at_old_path() -> TestResult {
    let (repo, s0) = movable().await?;
    commit_moves(&repo, &[("/a/x", "/other/x")]).await?;
    let s2 = commit(&repo, "main", async |s| {
        add_array(s, "/a/x", &[4, 4]).await?;
        write_chunk(s, "/a/x", &[2, 3], chunk_bytes(7)).await?;
        Ok(())
    })
    .await?;
    let expected = Diff {
        new_arrays: paths(["/a/x"]),
        updated_chunks: BTreeMap::from([(path("/a/x"), chunks(&[&[2, 3]]))]),
        moved_nodes: vec![moved(&repo, &s0, "/a/x", "/other/x").await?],
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &s0, &s2).await?, expected);
    Ok(())
}

/// At `/other/z` the old array was deleted and another node moved in.
#[tokio_test]
async fn diff_delete_then_move_onto_path() -> TestResult {
    let (repo, _) = movable().await?;
    let s1 = commit(&repo, "main", async |s| {
        add_array(s, "/other/z", &[4, 4]).await?;
        write_chunk(s, "/other/z", &[1, 1], chunk_bytes(5)).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| Ok(s.delete_array(path("/other/z")).await?)).await?;
    let s3 = commit_moves(&repo, &[("/a/x", "/other/z")]).await?;
    let expected = Diff {
        deleted_arrays: paths(["/other/z"]),
        moved_nodes: vec![moved(&repo, &s1, "/a/x", "/other/z").await?],
        ..Diff::default()
    };
    assert_eq!(diff(&repo, &s1, &s3).await?, expected);
    Ok(())
}

/// Refs held in node records are compared when the diff is made: an array whose
/// metadata alone changed has no updated chunks.
#[tokio_test]
async fn lazy_in_record_metadata_change() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let a = populated(&repo).await?;
    assert!(!matches!(record_at(&repo, &a, "/a/x").await?.refs, RecordRefs::InTree));
    let b = commit(&repo, "main", async |s| {
        let meta = array_meta(&[4, 4], &serde_json::json!({"new": true}));
        Ok(s.update_array(&path("/a/x"), shape(&[4, 4]), dims(), meta).await?)
    })
    .await?;
    assert_eq!(
        diff(&repo, &a, &b).await?,
        Diff { updated_arrays: paths(["/a/x"]), ..Diff::default() }
    );
    assert_eq!(lazy_arrays(&repo, &a, &b).await?, BTreeSet::new());
    Ok(())
}

/// Refs in the chunk-refs tree are not read to make the diff: deleting a chunk that
/// doesn't exist lists the array, with no changed chunks.
#[tokio_test]
async fn lazy_in_tree_delete_of_absent_chunk() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let config = Ic3Config { in_record_refs_max_bytes: Some(0), ..Ic3Config::default() };
    let repo = create_v3_with(&storage, &config).await?;
    let a = populated(&repo).await?;
    assert!(matches!(record_at(&repo, &a, "/a/x").await?.refs, RecordRefs::InTree));
    let b = commit(&repo, "main", async |s| {
        Ok(s.set_chunk_ref(path("/a/x"), coords(&[3, 3]), None).await?)
    })
    .await?;
    assert_eq!(diff(&repo, &a, &b).await?, Diff::default());
    assert_eq!(lazy_arrays(&repo, &a, &b).await?, paths(["/a/x"]));
    Ok(())
}

/// Making a lazy diff reads no chunk refs, reading an array's chunks does.
#[tokio_test]
async fn lazy_diff_reads_no_chunk_refs() -> TestResult {
    let inner = new_in_memory_storage().await?;
    let metered = Arc::new(MeteringStorage::new(Arc::clone(&inner)));
    let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(&metered) as _;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let written = random_coords(300, 100, 100).into_iter().collect_vec();
    let a = commit(&repo, "main", async |s| {
        group(s, "/", serde_json::json!({})).await?;
        add_array(s, "/t", &[100, 100]).await?;
        for (i, c) in written.iter().enumerate() {
            write_chunk(s, "/t", c, chunk_bytes(i)).await?;
        }
        Ok(())
    })
    .await?;
    let b = commit(&repo, "main", async |s| {
        write_chunk(s, "/t", &written[0], chunk_bytes(1_000)).await?;
        Ok(())
    })
    .await?;
    assert!(chunk_refs_height(&repo, &b).await? > 0);

    let gets =
        || metered.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests);
    let cold = Repository::open(Arc::clone(&storage)).execute().await?;
    let start = gets();
    let lazy = cold.diff_lazy(&version(&a), &version(&b)).await?;
    // the two snapshots; the node trees are embedded
    assert_eq!(gets() - start, 2);
    assert_eq!(lazy.arrays_with_updated_chunks().collect_vec(), vec![&path("/t")]);
    let found: Vec<ChunkIndices> =
        lazy.updated_chunks_of(&path("/t")).try_collect().await?;
    assert_eq!(found, vec![coords(&written[0])]);
    assert!(gets() - start > 2);
    Ok(())
}

#[tokio_test]
async fn lazy_diff_needs_v3() -> TestResult {
    let repo = Repository::create(new_in_memory_storage().await?)
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let main = repo.lookup_branch("main").await?;
    let err = repo.diff_lazy(&version(&main), &version(&main)).await.unwrap_err();
    assert!(
        matches!(
            err.kind,
            SessionErrorKind::RepositoryError(
                RepositoryErrorKind::RequiresSpecVersion3 { version: 2, .. }
            )
        ),
        "{err}"
    );
    Ok(())
}
