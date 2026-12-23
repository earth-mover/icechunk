#![cfg(all(unix, feature = "fault-injection"))]
#![expect(clippy::unwrap_used, clippy::expect_used)]

use std::{
    path::Path,
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

use chrono::Utc;
use futures::TryStreamExt as _;
use icechunk_fs::{
    FilesystemStorage,
    fault_injection::{Point, ProtocolHooks, Sabotage},
};
use icechunk_macros::tokio_test;
use icechunk_storage::{
    Confirmer, PutCondition, Settings, Storage as _, StorageContext,
    VersionedUpdateResult, WriteHint,
};

/// Records every point; blocks the first write reaching `gate`'s point until the
/// test resumes it.
#[derive(Debug, Default)]
struct TestHooks {
    sabotage: Option<Sabotage>,
    applied: Mutex<u64>,
    seen: Mutex<Vec<(Point, String)>>,
    gate: Mutex<Option<Gate>>,
}

#[derive(Debug)]
struct Gate {
    point: Point,
    reached: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}

impl ProtocolHooks for TestHooks {
    fn at(&self, point: Point, key: &str) {
        self.seen.lock().unwrap().push((point, key.to_owned()));
        let gate = {
            let mut gate = self.gate.lock().unwrap();
            if gate.as_ref().is_some_and(|gate| gate.point == point) {
                gate.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            gate.reached.send(()).unwrap();
            gate.resume.recv().unwrap();
        }
    }

    fn sabotage(&self) -> Option<Sabotage> {
        self.sabotage
    }

    fn applied(&self, sabotage: Sabotage) {
        assert_eq!(Some(sabotage), self.sabotage);
        *self.applied.lock().unwrap() += 1;
    }
}

impl TestHooks {
    fn sabotaging(sabotage: Option<Sabotage>) -> Arc<Self> {
        Arc::new(Self { sabotage, ..Self::default() })
    }

    /// Arms the gate at `point`: returns when a write reached it, and the sender
    /// that resumes it.
    fn gate(&self, point: Point) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (reached_tx, reached) = mpsc::channel();
        let (resume, resume_rx) = mpsc::channel();
        *self.gate.lock().unwrap() =
            Some(Gate { point, reached: reached_tx, resume: resume_rx });
        (reached, resume)
    }

    fn take_applied(&self) -> u64 {
        std::mem::take(&mut *self.applied.lock().unwrap())
    }

    fn take_seen(&self) -> Vec<(Point, String)> {
        std::mem::take(&mut *self.seen.lock().unwrap())
    }
}

fn storage(dir: &Path, hooks: &Arc<TestHooks>) -> Arc<FilesystemStorage> {
    Arc::new(
        FilesystemStorage::new(dir)
            .unwrap()
            .with_protocol_hooks(Arc::clone(hooks) as Arc<dyn ProtocolHooks>),
    )
}

async fn create(st: &FilesystemStorage, key: &str, bytes: &[u8]) -> bool {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let result = st
        .put_object_conditional(
            &ctx,
            key,
            bytes.to_vec().into(),
            None,
            Vec::new(),
            PutCondition::Create,
        )
        .await
        .unwrap();
    matches!(result, VersionedUpdateResult::Updated { .. })
}

async fn put(st: &FilesystemStorage, key: &str, bytes: &[u8], hint: WriteHint) {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    st.put_object(&ctx, key, bytes.to_vec().into(), None, Vec::new(), hint)
        .await
        .unwrap();
}

async fn list(st: &FilesystemStorage) -> Vec<String> {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let mut ids: Vec<String> = st
        .list_objects(&ctx, "")
        .await
        .unwrap()
        .map_ok(|info| info.id)
        .try_collect()
        .await
        .unwrap();
    ids.sort();
    ids
}

/// Fails instead of hanging if no write reaches the gate.
async fn reached_in_time(reached: mpsc::Receiver<()>) {
    tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .expect("no write reached the gate");
}

/// Two writers create `k`, one after the other: whether each was told it created it,
/// and what `k` holds.
async fn race(sabotage: Option<Sabotage>) -> (bool, bool, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let hooks = TestHooks::sabotaging(sabotage);
    let first = storage(dir.path(), &hooks);
    let second = storage(dir.path(), &hooks);
    let first_won = create(&first, "a/k", b"first").await;
    let second_won = create(&second, "a/k", b"second").await;
    (first_won, second_won, std::fs::read(dir.path().join("a/k")).unwrap())
}

#[tokio_test]
async fn without_sabotage_the_first_writer_wins() {
    assert_eq!(race(None).await, (true, false, b"first".to_vec()));
}

#[tokio_test]
async fn create_overwrites_makes_both_writers_win_and_loses_the_first() {
    assert_eq!(
        race(Some(Sabotage::CreateOverwrites)).await,
        (true, true, b"second".to_vec())
    );
}

#[tokio_test]
async fn create_ignores_existing_acknowledges_the_loser() {
    assert_eq!(
        race(Some(Sabotage::CreateIgnoresExisting)).await,
        (true, true, b"first".to_vec())
    );
}

#[tokio_test]
async fn create_reports_exists_refuses_the_winner() {
    assert_eq!(
        race(Some(Sabotage::CreateReportsExists)).await,
        (false, false, b"first".to_vec())
    );
}

/// A write paused after staging, while the sweep runs with a cutoff of now: only the
/// sabotaged sweep deletes its staging file, which fails the write.
async fn sweep_during_a_write(sabotage: Option<Sabotage>) -> (u64, bool) {
    let dir = tempfile::tempdir().unwrap();
    let hooks = TestHooks::sabotaging(sabotage);
    let st = storage(dir.path(), &hooks);
    let (reached, resume) = hooks.gate(Point::Staged);
    let writer = tokio::spawn({
        let st = Arc::clone(&st);
        async move {
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            st.put_object_conditional(
                &ctx,
                "a/k",
                b"bytes".to_vec().into(),
                None,
                Vec::new(),
                PutCondition::Create,
            )
            .await
        }
    });
    reached_in_time(reached).await;
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let swept = st.sweep_leftovers(&ctx, Utc::now(), false).await.unwrap();
    resume.send(()).unwrap();
    let written = writer.await.unwrap();
    (swept.deleted_objects, written.is_ok())
}

#[tokio_test(flavor = "multi_thread")]
async fn sweep_ignores_cutoff_deletes_the_staging_file_of_a_write_in_flight() {
    assert_eq!(sweep_during_a_write(None).await, (0, true));
    assert_eq!(
        sweep_during_a_write(Some(Sabotage::SweepIgnoresCutoff)).await,
        (1, false)
    );
}

/// What a listing shows while a write is paused after staging.
async fn list_during_a_write(sabotage: Option<Sabotage>) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let hooks = TestHooks::sabotaging(sabotage);
    let st = storage(dir.path(), &hooks);
    put(&st, "a/old", b"old", WriteHint::NewObject).await;
    let (reached, resume) = hooks.gate(Point::Staged);
    let writer = tokio::spawn({
        let st = Arc::clone(&st);
        async move { put(&st, "a/k", b"bytes", WriteHint::Atomic).await }
    });
    reached_in_time(reached).await;
    let listed = list(&st).await;
    resume.send(()).unwrap();
    writer.await.unwrap();
    listed
}

#[tokio_test(flavor = "multi_thread")]
async fn listing_shows_staging_lists_the_staging_file_of_a_write_in_flight() {
    assert_eq!(list_during_a_write(None).await, ["a/old"]);
    let listed = list_during_a_write(Some(Sabotage::ListingShowsStaging)).await;
    assert!(
        matches!(&listed[..], [staging, old]
            if old == "a/old" && staging.starts_with("a/k.staging.")),
        "{listed:?}"
    );
}

#[tokio_test]
async fn every_write_and_writer_confirm_reach_their_points_in_order() {
    use Point::{Confirmed, NamesSynced, Placed, Staged};
    let dir = tempfile::tempdir().unwrap();
    let hooks = TestHooks::sabotaging(None);
    let st = storage(dir.path(), &hooks);
    let at = |points: &[Point], key: &str| -> Vec<(Point, String)> {
        points.iter().map(|point| (*point, key.to_owned())).collect()
    };

    assert!(create(&st, "a/b/created", b"x").await);
    assert_eq!(hooks.take_seen(), at(&[Staged, Placed, NamesSynced], "a/b/created"));
    // refused: nothing is placed
    assert!(!create(&st, "a/b/created", b"y").await);
    assert_eq!(hooks.take_seen(), at(&[Staged], "a/b/created"));
    put(&st, "recent", b"x", WriteHint::Atomic).await;
    assert_eq!(hooks.take_seen(), at(&[Staged, Placed, NamesSynced], "recent"));
    put(&st, "c/new", b"x", WriteHint::NewObject).await;
    assert_eq!(hooks.take_seen(), at(&[Placed, NamesSynced], "c/new"));
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    st.confirm(&ctx, "a/b/created", Confirmer::Writer, false).await.unwrap();
    assert_eq!(hooks.take_seen(), at(&[Confirmed], "a/b/created"));
    // only a writer's confirm that finds the object reaches it
    st.confirm(&ctx, "a/b/missing", Confirmer::Writer, false).await.unwrap();
    assert_eq!(hooks.take_seen(), []);
    st.confirm(&ctx, "a/b/created", Confirmer::Reader, false).await.unwrap();
    assert_eq!(hooks.take_seen(), []);
}

/// A sabotage counts as applied only when it changed what the storage did.
#[tokio_test]
async fn sabotages_count_as_applied_only_when_they_change_the_outcome() {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let fresh = |sabotage, fsync| {
        let dir = tempfile::tempdir().unwrap();
        let hooks = TestHooks::sabotaging(Some(sabotage));
        let st = FilesystemStorage::new(dir.path())
            .unwrap()
            .with_fsync(fsync)
            .with_protocol_hooks(Arc::clone(&hooks) as Arc<dyn ProtocolHooks>);
        (dir, hooks, st)
    };

    let (_dir, hooks, st) = fresh(Sabotage::CreateOverwrites, true);
    assert!(create(&st, "a/k", b"first").await);
    assert_eq!(hooks.take_applied(), 0, "nothing to overwrite");
    assert!(create(&st, "a/k", b"second").await);
    assert_eq!(hooks.take_applied(), 1);

    let (_dir, hooks, st) = fresh(Sabotage::CreateIgnoresExisting, true);
    assert!(create(&st, "a/k", b"first").await);
    assert!(create(&st, "a/k", b"first").await);
    assert_eq!(hooks.take_applied(), 0, "identical bytes are created anyway");
    assert!(create(&st, "a/k", b"second").await);
    assert_eq!(hooks.take_applied(), 1);

    let (_dir, hooks, st) = fresh(Sabotage::CreateReportsExists, true);
    assert!(!create(&st, "a/k", b"first").await);
    assert_eq!(hooks.take_applied(), 1);
    assert!(!create(&st, "a/k", b"second").await);
    assert_eq!(hooks.take_applied(), 0, "refused anyway");

    let (dir, hooks, st) = fresh(Sabotage::ListingShowsStaging, true);
    put(&st, "a/k", b"bytes", WriteHint::Atomic).await;
    assert_eq!(list(&st).await, ["a/k"]);
    assert_eq!(hooks.take_applied(), 0, "no staging file to show");
    let staging = format!("a/k.staging.{}", uuid::Uuid::new_v4());
    std::fs::write(dir.path().join(&staging), b"t").unwrap();
    assert_eq!(list(&st).await.len(), 2);
    assert_eq!(hooks.take_applied(), 1);

    let (dir, hooks, st) = fresh(Sabotage::SweepIgnoresCutoff, true);
    put(&st, "a/k", b"bytes", WriteHint::Atomic).await;
    st.sweep_leftovers(&ctx, Utc::now(), false).await.unwrap();
    assert_eq!(hooks.take_applied(), 0, "no staging file to sweep");
    std::fs::write(dir.path().join(&staging), b"t").unwrap();
    let swept = st.sweep_leftovers(&ctx, Utc::now(), false).await.unwrap();
    assert_eq!(swept.deleted_objects, 1);
    assert_eq!(hooks.take_applied(), 1);

    for fsync in [false, true] {
        let (_dir, hooks, st) = fresh(Sabotage::SkipSettle, fsync);
        put(&st, "a/k", b"bytes", WriteHint::Atomic).await;
        assert_eq!(hooks.take_applied(), u64::from(fsync), "fsync {fsync}");
        st.confirm(&ctx, "a/k", Confirmer::Reader, false).await.unwrap();
        assert_eq!(hooks.take_applied(), u64::from(fsync), "fsync {fsync}");
    }
    for sabotage in [Sabotage::SkipSecondRead, Sabotage::SkipListCheck] {
        for fsync in [false, true] {
            let (_dir, hooks, st) = fresh(sabotage, fsync);
            put(&st, "a/k", b"bytes", WriteHint::Atomic).await;
            assert_eq!(hooks.take_applied(), 0, "{sabotage:?} writes");
            st.confirm(&ctx, "a/k", Confirmer::Reader, false).await.unwrap();
            assert_eq!(hooks.take_applied(), u64::from(fsync), "{sabotage:?} {fsync}");
            st.confirm(&ctx, "a/missing", Confirmer::Reader, false).await.unwrap();
            assert_eq!(hooks.take_applied(), 0, "{sabotage:?}: nothing read");
        }
    }
}
