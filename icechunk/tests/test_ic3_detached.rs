//! Detached sessions: snapshots written outside the repo info.

use std::sync::Arc;

use bytes::Bytes;
use icechunk::{
    Repository,
    format::{
        SnapshotId, format_constants::SpecVersionBin, snapshot::SnapshotProperties,
    },
    new_in_memory_storage,
    repository::RepositoryErrorKind,
    session::{SessionError, SessionErrorKind},
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::test_ic3::{add_array, create_v3, read_chunk, write_chunk};
use crate::test_ic3_merge::{TestResult, ancestry, commit};

async fn setup(repo: &Repository) -> TestResult<SnapshotId> {
    commit(repo, "main", async |s| {
        add_array(s, "/a", &[8]).await?;
        Ok(())
    })
    .await
}

#[tokio_test]
async fn write_detached_leaves_the_repo_info_alone() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let ancestry_before = ancestry(&repo, "main").await?;

    let mut s = repo.detached_session(&b0).await?;
    write_chunk(&mut s, "/a", &[0], Bytes::from_static(b"x")).await?;
    let d = s.write_detached("task 1", None).await?;

    assert_eq!(repo.lookup_branch("main").await?, b0);
    assert_eq!(ancestry(&repo, "main").await?, ancestry_before);
    assert!(repo.lookup_snapshot(&d).await.is_err());
    let snap = repo.asset_manager().fetch_snapshot_v3(&d).await?;
    assert_eq!(snap.data.parent_id, Some(b0));
    assert_eq!(snap.data.message, "task 1");

    let reader = repo.detached_session(&d).await?;
    assert_eq!(read_chunk(&reader, "/a", &[0]).await?, Some(Bytes::from_static(b"x")));
    Ok(())
}

#[tokio_test]
async fn write_detached_makes_the_session_read_only() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;

    let mut s = repo.detached_session(&b0).await?;
    write_chunk(&mut s, "/a", &[0], Bytes::from_static(b"x")).await?;
    s.write_detached("task 1", None).await?;

    let err = write_chunk(&mut s, "/a", &[1], Bytes::from_static(b"y"))
        .await
        .expect_err("a read-only session");
    let err = err.downcast::<SessionError>()?;
    assert!(matches!(err.kind, SessionErrorKind::ReadOnlySession), "{err}");
    Ok(())
}

#[tokio_test]
async fn write_detached_needs_a_detached_session() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    setup(&repo).await?;

    let mut s = repo.writable_session("main").await?;
    write_chunk(&mut s, "/a", &[0], Bytes::from_static(b"x")).await?;
    let err = s.write_detached("task 1", None).await.expect_err("a branch session");
    assert!(matches!(err.kind, SessionErrorKind::NotADetachedSession), "{err}");
    Ok(())
}

#[tokio_test]
async fn detached_session_of_an_unknown_snapshot_fails() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    setup(&repo).await?;

    let unknown = SnapshotId::random();
    let err = repo.detached_session(&unknown).await.expect_err("an unknown snapshot");
    assert!(
        matches!(&err.kind, RepositoryErrorKind::SnapshotNotFound { id } if *id == unknown),
        "{err}"
    );
    Ok(())
}

#[tokio_test]
async fn detached_sessions_need_spec_version_3() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let tip = repo.lookup_branch("main").await?;
    let err = repo.detached_session(&tip).await.expect_err("spec version 2");
    assert!(
        matches!(err.kind, RepositoryErrorKind::RequiresSpecVersion3 { version: 2, .. }),
        "{err}"
    );
    assert!(err.to_string().contains("spec version 2"), "{err}");
    Ok(())
}

#[tokio_test]
async fn detached_snapshots_chain() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;

    let mut s = repo.detached_session(&b0).await?;
    write_chunk(&mut s, "/a", &[0], Bytes::from_static(b"x")).await?;
    let d1 = s.write_detached("task 1", None).await?;

    let mut s = repo.detached_session(&d1).await?;
    write_chunk(&mut s, "/a", &[1], Bytes::from_static(b"y")).await?;
    let d2 = s.write_detached("task 2", None).await?;

    let snap = repo.asset_manager().fetch_snapshot_v3(&d2).await?;
    assert_eq!(snap.data.parent_id, Some(d1));
    let reader = repo.detached_session(&d2).await?;
    assert_eq!(read_chunk(&reader, "/a", &[0]).await?, Some(Bytes::from_static(b"x")));
    assert_eq!(read_chunk(&reader, "/a", &[1]).await?, Some(Bytes::from_static(b"y")));
    Ok(())
}

#[tokio_test]
async fn empty_write_detached_succeeds() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;

    let mut s = repo.detached_session(&b0).await?;
    let properties = SnapshotProperties::from([("task".to_string(), json!(7))]);
    let d = s.write_detached("nothing", Some(properties)).await?;

    assert_ne!(d, b0);
    assert_eq!(repo.lookup_branch("main").await?, b0);
    let snap = repo.asset_manager().fetch_snapshot_v3(&d).await?;
    assert_eq!(snap.data.parent_id, Some(b0));
    assert!(
        snap.data.metadata.contains(&("task".to_string(), b"7".to_vec())),
        "{:?}",
        snap.data.metadata
    );
    Ok(())
}

#[tokio_test]
async fn write_detached_refuses_a_fork() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    setup(&repo).await?;

    let mut base = repo.writable_session("main").await?;
    let mut fork = base.fork().await?;
    write_chunk(&mut fork, "/a", &[0], Bytes::from_static(b"x")).await?;
    let err = fork.write_detached("task 1", None).await.expect_err("a fork");
    assert!(matches!(err.kind, SessionErrorKind::NotADetachedSession), "{err}");
    Ok(())
}

#[tokio_test]
async fn a_fork_of_a_detached_session_is_not_detached() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;

    let mut s = repo.detached_session(&b0).await?;
    let mut fork = s.fork().await?;
    write_chunk(&mut fork, "/a", &[0], Bytes::from_static(b"x")).await?;
    let err = fork.write_detached("task 1", None).await.expect_err("a fork");
    assert!(matches!(err.kind, SessionErrorKind::NotADetachedSession), "{err}");
    Ok(())
}

#[tokio_test]
async fn second_write_detached_is_read_only() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;

    let mut s = repo.detached_session(&b0).await?;
    write_chunk(&mut s, "/a", &[0], Bytes::from_static(b"x")).await?;
    s.write_detached("task 1", None).await?;
    let err = s.write_detached("task 1 again", None).await.expect_err("read-only");
    assert!(matches!(err.kind, SessionErrorKind::ReadOnlySession), "{err}");
    Ok(())
}

/// msgpack writes a session as an array of its fields; `detached` only when set, so
/// other sessions serialize as before it existed.
#[tokio_test]
async fn only_detached_sessions_serialize_the_flag() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;
    let attached = repo.writable_session("main").await?.as_bytes()?;
    let detached = repo.detached_session(&b0).await?.as_bytes()?;
    assert_eq!((attached[0], detached[0]), (0x90 | 10, 0x90 | 11));

    let mut s = icechunk::session::Session::from_bytes(&attached)?;
    let err = s.write_detached("task", None).await.expect_err("not detached");
    assert!(matches!(err.kind, SessionErrorKind::NotADetachedSession), "{err}");
    Ok(())
}

#[cfg(feature = "object-store-fs")]
#[tokio_test]
async fn a_serialized_detached_session_stays_detached() -> TestResult {
    // in-memory storage doesn't survive serialization
    let dir = tempfile::tempdir()?;
    let storage = icechunk::new_local_filesystem_storage(dir.path()).await?;
    let repo = create_v3(&storage).await?;
    let b0 = setup(&repo).await?;

    let s = repo.detached_session(&b0).await?;
    let mut s = icechunk::session::Session::from_bytes(&s.as_bytes()?)?;
    write_chunk(&mut s, "/a", &[0], Bytes::from_static(b"x")).await?;
    let d = s.write_detached("task 1", None).await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&d).await?;
    assert_eq!(snap.data.parent_id, Some(b0));
    Ok(())
}
