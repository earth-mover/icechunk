//! Refusing to work when the local clock is far from the storage's.

use std::sync::atomic::{AtomicBool, Ordering};

use chrono::{DateTime, TimeDelta, Utc};
use tracing::warn;

use crate::storage::{Storage, StorageContext, StorageResult};

/// The most the local clock may differ from the storage's.
pub const MAX_CLOCK_DRIFT: TimeDelta = TimeDelta::seconds(600);

/// The local clock and the storage's, read around the same time, more than
/// [`MAX_CLOCK_DRIFT`] apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockDrift {
    pub local: DateTime<Utc>,
    pub storage: DateTime<Utc>,
}

/// Reads the storage's clock with a HEAD of `path`: `Some` if it is more than
/// [`MAX_CLOCK_DRIFT`] from the local clock. A storage that reports no time is not
/// checked.
pub async fn check_clock_drift(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    path: &str,
) -> StorageResult<Option<ClockDrift>> {
    let before = Utc::now();
    let server = storage.server_time(ctx, path).await?;
    let after = Utc::now();
    match server {
        Some(server) => Ok(drift(before, after, server)),
        None => {
            // once: a storage without a clock, like the local filesystem, never has one
            static WARNED: AtomicBool = AtomicBool::new(false);
            if !WARNED.swap(true, Ordering::Relaxed) {
                warn!("The storage reports no time, clock drift not checked");
            }
            Ok(None)
        }
    }
}

/// `server` is the storage's time at some instant in `[before, after]` of the local
/// clock, truncated to whole seconds as `Date` headers are.
fn drift(
    before: DateTime<Utc>,
    after: DateTime<Utc>,
    server: DateTime<Utc>,
) -> Option<ClockDrift> {
    let local_ahead = before - (server + TimeDelta::seconds(1));
    let local_behind = server - after;
    (local_ahead > MAX_CLOCK_DRIFT || local_behind > MAX_CLOCK_DRIFT)
        .then_some(ClockDrift { local: after, storage: server })
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone as _;

    use super::*;

    fn at(secs: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000 + secs, 0).unwrap()
    }

    #[test]
    fn clocks_within_the_limit_pass() {
        assert_eq!(drift(at(0), at(2), at(1)), None);
        assert_eq!(drift(at(0), at(2), at(600)), None);
        assert_eq!(drift(at(0), at(2), at(-599)), None);
    }

    #[test]
    fn a_local_clock_behind_is_refused() {
        assert_eq!(
            drift(at(0), at(2), at(603)),
            Some(ClockDrift { local: at(2), storage: at(603) })
        );
    }

    #[test]
    fn a_local_clock_ahead_is_refused() {
        assert_eq!(
            drift(at(0), at(2), at(-602)),
            Some(ClockDrift { local: at(2), storage: at(-602) })
        );
    }

    #[test]
    fn the_whole_seconds_of_date_count_for_the_local_clock() {
        // the server may have read 600.999 s behind `before` and dropped the fraction
        assert_eq!(drift(at(0), at(0), at(-601)), None);
    }
}

#[cfg(test)]
mod repository_tests {
    use std::{
        num::{NonZeroU16, NonZeroUsize},
        sync::{Arc, Mutex},
    };

    use bytes::Bytes;
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;

    use super::*;
    use crate::{
        Repository,
        config::Ic3Config,
        format::{Path, SnapshotId, v3::ids::CATALOG_CREATED},
        ic3::test_utils::create_v3,
        new_in_memory_storage,
        ops::{
            GCError,
            gc::{GCConfig, garbage_collect},
        },
        repository::{MergeOptions, RepositoryError, RepositoryErrorKind, VersionInfo},
        session::{Session, SessionError, SessionErrorKind},
        storage::{
            Settings,
            intercepting::{Intercept, InterceptingStorage},
        },
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// The storage's clock: the local clock plus an offset, or none. Records the
    /// paths it was asked to HEAD.
    #[derive(Debug, Default)]
    struct FakeClock {
        offset: Mutex<Option<TimeDelta>>,
        paths: Mutex<Vec<String>>,
    }

    impl FakeClock {
        fn set(&self, offset: Option<TimeDelta>) {
            *self.offset.lock().expect("poison lock") = offset;
        }

        fn paths(&self) -> Vec<String> {
            self.paths.lock().expect("poison lock").clone()
        }
    }

    #[async_trait::async_trait]
    impl Intercept for FakeClock {
        async fn server_time(
            &self,
            _backend: &(dyn Storage + Send + Sync),
            _ctx: &StorageContext<'_>,
            path: &str,
        ) -> StorageResult<Option<DateTime<Utc>>> {
            self.paths.lock().expect("poison lock").push(path.to_string());
            let offset = *self.offset.lock().expect("poison lock");
            Ok(offset.map(|offset| Utc::now() + offset))
        }
    }

    struct Fixture {
        storage: Arc<dyn Storage + Send + Sync>,
        repo: Repository,
        clock: Arc<FakeClock>,
    }

    async fn fixture() -> TestResult<Fixture> {
        let clock = Arc::new(FakeClock::default());
        let storage: Arc<dyn Storage + Send + Sync> = InterceptingStorage::new(
            new_in_memory_storage().await?,
            Arc::clone(&clock) as Arc<dyn Intercept>,
        );
        let repo = create_v3(&storage, &Ic3Config::default()).await?;
        Ok(Fixture { storage, repo, clock })
    }

    async fn add_group(
        repo: &Repository,
        branch: &str,
        name: &str,
    ) -> TestResult<Session> {
        let mut session = repo.writable_session(branch).await?;
        let group = Bytes::from_static(br#"{"zarr_format": 3, "node_type": "group"}"#);
        session.add_group(Path::new(&format!("/{name}"))?, group).await?;
        Ok(session)
    }

    async fn commit_group(
        repo: &Repository,
        branch: &str,
        name: &str,
    ) -> TestResult<Result<SnapshotId, SessionError>> {
        let mut session = add_group(repo, branch, name).await?;
        Ok(session.commit(name).execute().await)
    }

    async fn object_count(storage: &(dyn Storage + Send + Sync)) -> TestResult<usize> {
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        Ok(storage.list_objects(&ctx, "").await?.try_collect::<Vec<_>>().await?.len())
    }

    fn is_drift(kind: &RepositoryErrorKind) -> bool {
        matches!(kind, RepositoryErrorKind::ClockDrift { .. })
    }

    fn gc_everything() -> GCConfig {
        let later = Utc::now() + TimeDelta::hours(2);
        let ten = NonZeroU16::new(10).expect("nonzero");
        GCConfig::clean_all(
            later,
            later,
            None,
            ten,
            NonZeroUsize::new(1 << 30).expect("nonzero"),
            NonZeroUsize::new(1 << 30).expect("nonzero"),
            ten,
            ten,
            ten,
            None,
            false,
        )
    }

    const DRIFTS: [TimeDelta; 2] = [TimeDelta::hours(1), TimeDelta::hours(-1)];

    #[tokio_test]
    async fn a_commit_is_refused_when_the_clocks_drifted() -> TestResult {
        for offset in DRIFTS {
            let f = fixture().await?;
            let tip = f.repo.lookup_branch("main").await?;
            f.clock.set(Some(offset));
            let err = commit_group(&f.repo, "main", "g").await?.expect_err("drift");
            assert!(
                matches!(&err.kind, SessionErrorKind::RepositoryError(kind) if is_drift(kind)),
                "{offset}: {err}"
            );
            assert_eq!(f.repo.lookup_branch("main").await?, tip);
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_merge_is_refused_when_the_clocks_drifted() -> TestResult {
        for offset in DRIFTS {
            let f = fixture().await?;
            let first = f.repo.lookup_branch("main").await?;
            f.repo.create_branch("dev", &first).await?;
            commit_group(&f.repo, "dev", "d").await??;
            commit_group(&f.repo, "main", "m").await??;
            let tip = f.repo.lookup_branch("main").await?;
            f.clock.set(Some(offset));
            let source = VersionInfo::BranchTipRef("dev".to_string());
            let err: RepositoryError = f
                .repo
                .merge(&source, "main", MergeOptions::default())
                .await
                .expect_err("drift");
            assert!(is_drift(&err.kind), "{offset}: {err}");
            assert_eq!(f.repo.lookup_branch("main").await?, tip);
        }
        Ok(())
    }

    #[tokio_test]
    async fn gc_is_refused_when_the_clocks_drifted() -> TestResult {
        for offset in DRIFTS {
            let f = fixture().await?;
            let first = f.repo.lookup_branch("main").await?;
            f.repo.create_branch("gone", &first).await?;
            commit_group(&f.repo, "gone", "g").await??;
            f.repo.delete_branch("gone").await?;
            let before = object_count(f.storage.as_ref()).await?;
            f.clock.set(Some(offset));
            let am = Arc::clone(f.repo.asset_manager());
            let err = garbage_collect(am, &gc_everything(), &Default::default(), 100)
                .await
                .expect_err("drift");
            assert!(
                matches!(&err, GCError::Repository(e) if is_drift(&e.kind)),
                "{offset}: {err}"
            );
            assert_eq!(object_count(f.storage.as_ref()).await?, before);
        }
        Ok(())
    }

    /// Within the limit, or with a storage that reports no time, everything works.
    #[tokio_test]
    async fn small_drifts_and_storages_without_a_clock_pass() -> TestResult {
        for offset in [Some(TimeDelta::minutes(5)), Some(TimeDelta::minutes(-5)), None] {
            let f = fixture().await?;
            f.clock.set(offset);
            let first = f.repo.lookup_branch("main").await?;
            f.repo.create_branch("gone", &first).await?;
            commit_group(&f.repo, "gone", "g").await??;
            f.repo.delete_branch("gone").await?;
            commit_group(&f.repo, "main", "m").await??;
            let am = Arc::clone(f.repo.asset_manager());
            let summary =
                garbage_collect(am, &gc_everything(), &Default::default(), 100).await?;
            assert!(summary.snapshots_deleted > 0, "{offset:?}");
            // two commits and a GC, each with an object every IC3 repository has
            assert_eq!(f.clock.paths(), vec![CATALOG_CREATED; 3]);
        }
        Ok(())
    }
}
