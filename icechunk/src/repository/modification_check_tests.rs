//! The checks before every modification, through real repositories on in-memory
//! storage.
//!
//! Compiled only for tests.

use std::{
    num::{NonZeroU16, NonZeroUsize},
    sync::Arc,
};

use bytes::Bytes;
use chrono::Utc;
use icechunk_macros::tokio_test;

use crate::{
    Repository, Storage,
    format::{
        Path, SnapshotId,
        format_constants::SpecVersionBin,
        repo_info::{RepoAvailability, RepoStatus},
        snapshot::{Snapshot, SnapshotProperties},
    },
    ops::{
        GCError,
        gc::{ExpiredRefAction, GCConfig, expire, garbage_collect},
    },
    repository::RepositoryErrorKind,
    session::{Session, SessionErrorKind},
    storage::new_in_memory_storage,
};

type TestResult<A = ()> = Result<A, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Commit,
    Amend,
    CreateBranch,
    ResetBranch,
    DeleteBranch,
    CreateTag,
    DeleteTag,
    SetMetadata,
    SaveConfig,
    SetFeatureFlag,
    GarbageCollect,
    Expire,
    WritableSession,
    SetStatus,
}

/// In an order where each succeeds when every check passes.
const OPS: [Op; 14] = [
    Op::Commit,
    Op::Amend,
    Op::CreateBranch,
    Op::ResetBranch,
    Op::DeleteBranch,
    Op::CreateTag,
    Op::DeleteTag,
    Op::SetMetadata,
    Op::SaveConfig,
    Op::SetFeatureFlag,
    Op::GarbageCollect,
    Op::Expire,
    Op::WritableSession,
    Op::SetStatus,
];

/// A repository with a commit on `main`, a `dev` branch, a `t1` tag, and
/// writable sessions with changes on `main` and `dev`.
struct Fixture {
    repo: Repository,
    commit_session: Session,
    amend_session: Session,
    first: SnapshotId,
}

async fn fixture(storage: Arc<dyn Storage + Send + Sync>) -> TestResult<Fixture> {
    // FIXME(ic3): pinned to spec version 2: the ops table runs the spec 2 operations
    let repo =
        Repository::create(storage).spec_version(SpecVersionBin::V2).execute().await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), Bytes::from_static(b"{}")).await?;
    let first = session.commit("first").execute().await?;
    repo.create_branch("dev", &first).await?;
    repo.create_tag("t1", &first).await?;
    let mut commit_session = repo.writable_session("main").await?;
    commit_session.add_group(Path::from_trusted("/a"), Bytes::from_static(b"{}")).await?;
    let mut amend_session = repo.writable_session("dev").await?;
    amend_session.add_group(Path::from_trusted("/b"), Bytes::from_static(b"{}")).await?;
    Ok(Fixture { repo, commit_session, amend_session, first })
}

fn gc_config() -> GCConfig {
    let now = Utc::now();
    GCConfig::clean_all(
        now,
        now,
        None,
        NonZeroU16::MIN.saturating_add(9),
        NonZeroUsize::MIN.saturating_add(1 << 30),
        NonZeroUsize::MIN.saturating_add(1 << 30),
        NonZeroU16::MIN.saturating_add(9),
        NonZeroU16::MIN.saturating_add(9),
        NonZeroU16::MIN.saturating_add(9),
        None,
        false,
    )
}

fn gc_kind(err: GCError) -> RepositoryErrorKind {
    match err {
        GCError::Repository(err) => err.kind,
        err => RepositoryErrorKind::Other(err.to_string()),
    }
}

/// Runs every op of [`OPS`] and returns how each ended: `None` when it
/// succeeded, the repository error kind otherwise.
async fn run_every_op(fixture: &mut Fixture) -> Vec<(Op, Option<RepositoryErrorKind>)> {
    let Fixture { repo, commit_session, amend_session, first } = fixture;
    let mut outcomes = Vec::new();
    for op in OPS {
        let res: Result<(), RepositoryErrorKind> = match op {
            Op::Commit => {
                commit_session.commit("second").execute().await.map(|_| ()).map_err(
                    |err| match err.kind {
                        SessionErrorKind::RepositoryError(kind) => kind,
                        kind => RepositoryErrorKind::Other(kind.to_string()),
                    },
                )
            }
            Op::Amend => amend_session
                .commit("amended")
                .amend()
                .execute()
                .await
                .map(|_| ())
                .map_err(|err| match err.kind {
                    SessionErrorKind::RepositoryError(kind) => kind,
                    kind => RepositoryErrorKind::Other(kind.to_string()),
                }),
            Op::CreateBranch => {
                repo.create_branch("other", first).await.map_err(|e| e.kind)
            }
            Op::DeleteBranch => repo.delete_branch("dev").await.map_err(|e| e.kind),
            Op::ResetBranch => repo
                .reset_branch("dev", &Snapshot::INITIAL_SNAPSHOT_ID, None)
                .await
                .map_err(|e| e.kind),
            Op::CreateTag => repo.create_tag("t2", first).await.map_err(|e| e.kind),
            Op::DeleteTag => repo.delete_tag("t1").await.map_err(|e| e.kind),
            Op::SetMetadata => repo
                .set_metadata(&SnapshotProperties::from_iter([(
                    "k".to_string(),
                    serde_json::Value::from(1),
                )]))
                .await
                .map_err(|e| e.kind),
            Op::SaveConfig => repo.save_config().await.map(|_| ()).map_err(|e| e.kind),
            Op::SetFeatureFlag => {
                repo.set_feature_flag("move_node", Some(false)).await.map_err(|e| e.kind)
            }
            Op::SetStatus => repo
                .set_status(&RepoStatus {
                    availability: RepoAvailability::ReadOnly,
                    set_at: Utc::now(),
                    limited_availability_reason: None,
                })
                .await
                .map_err(|e| e.kind),
            Op::GarbageCollect => garbage_collect(
                Arc::clone(repo.asset_manager()),
                &gc_config(),
                &Default::default(),
                100,
            )
            .await
            .map(|_| ())
            .map_err(gc_kind),
            Op::Expire => expire(
                Arc::clone(repo.asset_manager()),
                Utc::now(),
                ExpiredRefAction::Ignore,
                ExpiredRefAction::Ignore,
                &Default::default(),
                100,
            )
            .await
            .map(|_| ())
            .map_err(gc_kind),
            Op::WritableSession => {
                repo.writable_session("main").await.map(|_| ()).map_err(|e| e.kind)
            }
        };
        outcomes.push((op, res.err()));
    }
    outcomes
}

/// On an `Online` repository every op of the table succeeds.
#[tokio_test]
async fn every_op_succeeds_when_the_checks_pass() -> TestResult {
    let outcomes =
        run_every_op(&mut fixture(new_in_memory_storage().await?).await?).await;
    let failed: Vec<_> = outcomes.iter().filter(|(_, err)| err.is_some()).collect();
    assert!(failed.is_empty(), "{failed:?}");
    Ok(())
}

#[tokio_test]
async fn read_only_status_can_be_set_again() -> TestResult {
    let repo = Repository::create(new_in_memory_storage().await?).execute().await?;
    for reason in ["first", "second"] {
        repo.set_status(&RepoStatus {
            availability: RepoAvailability::ReadOnly,
            set_at: Utc::now(),
            limited_availability_reason: Some(reason.to_string()),
        })
        .await?;
        let status = repo.get_status().await?;
        assert_eq!(status.availability, RepoAvailability::ReadOnly);
        assert_eq!(status.limited_availability_reason.as_deref(), Some(reason));
    }
    Ok(())
}
