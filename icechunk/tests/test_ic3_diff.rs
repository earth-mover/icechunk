//! `Repository::diff` on spec version 3: the net change between any two snapshots.

use std::collections::{BTreeMap, BTreeSet};

use icechunk::{
    Repository,
    config::Ic3Config,
    diff::Diff,
    format::{ChunkIndices, Path, SnapshotId, v3::record::RecordRefs},
    new_in_memory_storage,
    repository::VersionInfo,
    session::Session,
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

async fn diff(repo: &Repository, from: &SnapshotId, to: &SnapshotId) -> TestResult<Diff> {
    let v = |id: &SnapshotId| VersionInfo::SnapshotId(id.clone());
    Ok(repo.diff(&v(from), &v(to)).await?)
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
    let repo = create_v3_with(&storage, small_tree_config()).await?;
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
    check_in_tree_updates(config, true).await
}

/// In-tree refs in a chunk-refs tree of pages.
#[tokio_test]
async fn in_tree_updates_paged_tree() -> TestResult {
    check_in_tree_updates(small_tree_config(), false).await
}

/// A metadata-only change keeps the refs stamp and reports no chunks; a shrink and a
/// chunk write renew it and report the chunks they changed.
async fn check_in_tree_updates(config: Ic3Config, embedded: bool) -> TestResult {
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
