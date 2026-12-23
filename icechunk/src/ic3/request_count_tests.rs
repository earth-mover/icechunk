//! Requests of spec version 3 operations: repo-info round trips (format design
//! §10.1) and the leaf fetches a scan keeps in flight (§9.1).

use std::{
    pin::pin,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk_macros::tokio_test;

use crate::{
    Repository, RepositoryConfig,
    config::Ic3Config,
    format::{
        ChunkIndices, Path,
        format_constants::SpecVersionBin,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, DimensionName},
    },
    ic3::{
        snapshot::TreeSel,
        test_utils::{Req, create_v3, put_recent, recent_bytes, recorded_storage},
        tree::TreeReader,
    },
    repository::{MergeOptions, VersionInfo},
    storage,
};

fn path(p: &str) -> Path {
    Path::new(p).expect("valid path")
}

fn main_tip() -> VersionInfo {
    VersionInfo::BranchTipRef("main".to_string())
}

fn group_meta() -> Bytes {
    Bytes::from_static(br#"{"zarr_format": 3, "node_type": "group", "attributes": {}}"#)
}

/// Open and a read-only session: the open GETs `recent` alongside `catalog/created`,
/// then the two roots above `recent`; the session GETs the two roots above the version
/// the open found. No LIST.
#[tokio_test]
async fn open_and_readonly_session_round_trips() -> Result<(), Box<dyn std::error::Error>>
{
    let (storage, recorder) = recorded_storage().await;
    create_v3(&storage, &Ic3Config::default()).await?;
    recorder.take();
    recorder.take_requests();

    let repo = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(recorder.take(), ["GET recent", "GET", "GET"]);
    let requests = recorder.take_requests();
    let recent = (Req::Get, "recent".to_string());
    let at = requests.iter().position(|r| *r == recent).ok_or("no GET of recent")?;
    assert_eq!(requests[at + 1], (Req::Get, "catalog/created".to_string()));
    repo.readonly_session(&main_tip()).await?;
    assert_eq!(recorder.take(), ["GET", "GET"]);
    let requests = recorder.take_requests();
    assert!(!requests.iter().any(|(req, _)| *req == Req::List), "{requests:?}");
    Ok(())
}

/// A writable session GETs the two roots above its version; a commit GETs them for its
/// base, creates the next root, then writes `recent`. Nothing runs after the commit
/// returns.
#[tokio_test]
async fn writable_session_and_commit_round_trips()
-> Result<(), Box<dyn std::error::Error>> {
    let (storage, recorder) = recorded_storage().await;
    create_v3(&storage, &Ic3Config::default()).await?;
    let repo = Repository::open(Arc::clone(&storage)).execute().await?;
    recorder.take();
    recorder.take_requests();

    for group in ["/", "/g"] {
        let mut session = repo.writable_session("main").await?;
        assert_eq!(recorder.take(), ["GET", "GET"]);
        session.add_group(path(group), group_meta()).await?;
        session.commit(group).execute().await?;
        assert_eq!(recorder.take(), ["GET", "GET", "PUT", "PUT recent"]);
    }
    let requests = recorder.take_requests();
    assert!(!requests.iter().any(|(req, _)| *req == Req::List), "{requests:?}");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(recorder.take().is_empty());
    Ok(())
}

/// Without the create-only condition a root can be replaced, so a commit reads its base
/// again and, since a 200 doesn't prove the root is this writer's, its root back.
#[tokio_test]
async fn a_commit_without_conditional_creates_reads_its_roots_again()
-> Result<(), Box<dyn std::error::Error>> {
    let (storage, recorder) = recorded_storage().await;
    let settings = storage::Settings {
        unsafe_use_conditional_create: Some(false),
        ..storage::Settings::default()
    };
    let config = RepositoryConfig {
        ic3: Some(Ic3Config::default()),
        storage: Some(settings),
        ..RepositoryConfig::default()
    };
    let repo = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V3)
        .config(config)
        .execute()
        .await?;
    let mut session = repo.writable_session("main").await?;
    recorder.take();
    session.add_group(Path::root(), group_meta()).await?;
    session.commit("root").execute().await?;
    assert_eq!(
        recorder.take(),
        ["GET", "GET", "GET confirm", "PUT", "GET confirm", "PUT recent"]
    );
    Ok(())
}

/// An open whose `recent` lags finds the newer root in its probes and uses it without
/// reading it again: on an object store the probe's read is the confirm.
#[tokio_test]
async fn an_open_past_a_lagging_recent_doesnt_read_the_newest_root_again()
-> Result<(), Box<dyn std::error::Error>> {
    let (storage, recorder) = recorded_storage().await;
    let repo = create_v3(&storage, &Ic3Config::default()).await?;
    let lagging = recent_bytes(storage.as_ref()).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta()).await?;
    let snap = session.commit("root").execute().await?;
    put_recent(storage.as_ref(), lagging).await?;
    recorder.take();

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(recorder.take(), ["GET recent", "GET", "GET"]);
    assert_eq!(reopened.lookup_branch("main").await?, snap);
    Ok(())
}

fn array_meta(rows: u32) -> Bytes {
    serde_json::to_vec(&serde_json::json!({
        "zarr_format": 3, "node_type": "array", "shape": [rows, 1], "data_type": "int32",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, 1]}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
        "dimension_names": ["t", null],
    }))
    .expect("JSON")
    .into()
}

/// Listing the chunks of an array over many chunk-refs leaves keeps
/// `scan_read_ahead` leaf reads in flight, and lists every chunk.
#[tokio_test]
async fn scans_keep_their_window_of_leaf_reads_in_flight()
-> Result<(), Box<dyn std::error::Error>> {
    const ROWS: u32 = 8_000;
    for (scan_read_ahead, window) in [(None, 16), (Some(4), 4)] {
        let (storage, recorder) = recorded_storage().await;
        let ic3 = Ic3Config {
            in_record_refs_max_bytes: Some(256),
            chunk_refs_leaf_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(8 << 10),
            scan_read_ahead,
            ..Ic3Config::default()
        };
        let repo = create_v3(&storage, &ic3).await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group_meta()).await?;
        let shape = ArrayShape::new([(u64::from(ROWS), ROWS), (1, 1)]).expect("shape");
        let dims =
            Some(vec![DimensionName::Name("t".to_string()), DimensionName::NotSpecified]);
        session.add_array(path("/a"), shape, dims, array_meta(ROWS)).await?;
        for i in 0..ROWS {
            let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
            session
                .set_chunk_ref(path("/a"), ChunkIndices(vec![i, 0]), Some(payload))
                .await?;
        }
        let snap = session.commit("refs").execute().await?;
        let tree =
            repo.asset_manager().fetch_snapshot_v3(&snap).await?.data.chunk_refs.clone();
        // only leaves to fetch, enough to fill the window a few times
        assert_eq!(tree.height, 1);
        assert!(tree.object_count >= 3 * window as u64, "{}", tree.object_count);

        // a new repository instance reads through cold caches
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        let session = repo.readonly_session(&main_tip()).await?;
        session.get_node(&path("/a")).await?;
        recorder.read_delay_ms.store(20, Ordering::SeqCst);
        recorder.reset_reads();
        let mut listed: Vec<ChunkIndices> =
            session.chunk_coordinates(&path("/a")).await?.try_collect().await?;
        listed.sort();
        let all: Vec<_> = (0..ROWS).map(|i| ChunkIndices(vec![i, 0])).collect();
        assert_eq!(listed, all);
        assert_eq!(recorder.reads.load(Ordering::SeqCst) as u64, tree.object_count);
        assert_eq!(recorder.max_in_flight.load(Ordering::SeqCst), window);

        // the window refills while the reader holds a leaf without polling
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        let snap = repo.readonly_session(&main_tip()).await?.snapshot_v3().await?;
        recorder.reset_reads();
        let reader = TreeReader::new(Arc::clone(repo.asset_manager()), &snap);
        let mut leaves = pin!(reader.scan(TreeSel::ChunkRefs, Vec::new(), None));
        leaves.try_next().await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(recorder.reads.load(Ordering::SeqCst), window + 1);
    }
    Ok(())
}

/// A merge of arrays the source created puts its well-filled chunk-refs leaves in the
/// target by id: it writes far fewer chunk-refs pages than the source's tree has.
#[tokio_test]
async fn merges_reuse_the_leaves_of_new_arrays() -> Result<(), Box<dyn std::error::Error>>
{
    const ROWS: u32 = 4_000;
    let (storage, recorder) = recorded_storage().await;
    let ic3 = Ic3Config {
        chunk_refs_leaf_target_bytes: Some(1 << 10),
        root_budget_bytes: Some(1 << 10),
        ..Ic3Config::default()
    };
    let repo = create_v3(&storage, &ic3).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta()).await?;
    let base = session.commit("base").execute().await?;
    repo.create_branch("dev", &base).await?;

    let shape = || ArrayShape::new([(u64::from(ROWS), ROWS), (1, 1)]).expect("shape");
    let dims =
        || Some(vec![DimensionName::Name("t".to_string()), DimensionName::NotSpecified]);
    let payload = |a: u32, i: u32| {
        ChunkPayload::Inline(Bytes::from([a, i].map(u32::to_be_bytes).concat()))
    };
    let arrays = ["/x", "/y", "/z"];
    let mut session = repo.writable_session("dev").await?;
    for (a, p) in (0..).zip(arrays) {
        session.add_array(path(p), shape(), dims(), array_meta(ROWS)).await?;
        for i in 0..ROWS {
            session
                .set_chunk_ref(path(p), ChunkIndices(vec![i, 0]), Some(payload(a, i)))
                .await?;
        }
    }
    let dev = session.commit("dev").execute().await?;
    let leaves =
        repo.asset_manager().fetch_snapshot_v3(&dev).await?.data.chunk_refs.object_count;

    let mut session = repo.writable_session("main").await?;
    session.add_array(path("/w"), shape(), dims(), array_meta(ROWS)).await?;
    session
        .set_chunk_ref(path("/w"), ChunkIndices(vec![0, 0]), Some(payload(9, 0)))
        .await?;
    session.commit("main").execute().await?;

    recorder.chunk_refs_puts.store(0, Ordering::SeqCst);
    let dev_tip = VersionInfo::BranchTipRef("dev".to_string());
    repo.merge(&dev_tip, "main", MergeOptions::default()).await?;
    let puts = recorder.chunk_refs_puts.load(Ordering::SeqCst) as u64;
    assert!(puts * 4 < leaves, "{puts} chunk-refs puts for {leaves} source pages");

    let session = repo.readonly_session(&main_tip()).await?;
    for (a, p) in (0..).zip(arrays) {
        for i in 0..ROWS {
            let found =
                session.get_chunk_ref(&path(p), &ChunkIndices(vec![i, 0])).await?;
            assert_eq!(found, Some(payload(a, i)), "{p} {i}");
        }
    }
    Ok(())
}

/// A source whose arrays come from two commits, merged into a target that created an
/// array between them in id order: the runs of the source's arrays leave the
/// target's refs alone, and the merge has every array's chunks.
#[tokio_test]
async fn merges_of_arrays_from_two_source_commits_around_a_target_array()
-> Result<(), Box<dyn std::error::Error>> {
    const ROWS: u32 = 300;
    let shape = || ArrayShape::new([(u64::from(ROWS), ROWS), (1, 1)]).expect("shape");
    let dims =
        || Some(vec![DimensionName::Name("t".to_string()), DimensionName::NotSpecified]);
    let write = async |repo: &Repository, branch: &str, p: &str| {
        let mut session = repo.writable_session(branch).await?;
        session.add_array(path(p), shape(), dims(), array_meta(ROWS)).await?;
        for i in 0..ROWS {
            let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
            session
                .set_chunk_ref(path(p), ChunkIndices(vec![i, 0]), Some(payload))
                .await?;
        }
        session.commit(p).execute().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    // which of two stamps of one generation sorts first is random: retried until the
    // target's id falls between the source's, which each attempt does with odds 1/2
    const ATTEMPTS: usize = 64;
    for _ in 0..ATTEMPTS {
        let (storage, _) = recorded_storage().await;
        let repo = create_v3(&storage, &Ic3Config::default()).await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group_meta()).await?;
        let base = session.commit("base").execute().await?;
        repo.create_branch("dev", &base).await?;
        write(&repo, "main", "/t").await?;
        write(&repo, "dev", "/a").await?;
        write(&repo, "dev", "/b").await?;
        let id = async |branch: &str, p: &str| {
            let session = repo
                .readonly_session(&VersionInfo::BranchTipRef(branch.to_string()))
                .await?;
            Ok::<_, Box<dyn std::error::Error>>(session.get_node(&path(p)).await?.id)
        };
        let (a, b, t) =
            (id("dev", "/a").await?, id("dev", "/b").await?, id("main", "/t").await?);
        if !(a < t && t < b) {
            continue;
        }
        let dev_tip = VersionInfo::BranchTipRef("dev".to_string());
        repo.merge(&dev_tip, "main", MergeOptions::default()).await?;
        let session = repo.readonly_session(&main_tip()).await?;
        for p in ["/t", "/a", "/b"] {
            for i in 0..ROWS {
                let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
                let found =
                    session.get_chunk_ref(&path(p), &ChunkIndices(vec![i, 0])).await?;
                assert_eq!(found, Some(payload), "{p} {i}");
            }
        }
        return Ok(());
    }
    panic!("no attempt of {ATTEMPTS} put the target's array between the source's");
}

/// A table read over many disjoint ranges is one scan: it reads each leaf once and
/// keeps `scan_read_ahead` leaf reads in flight, also with many ranges in one leaf.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_reads_scan_all_ranges_at_once() -> Result<(), Box<dyn std::error::Error>> {
    use crate::ic3::query::{FilterMode, QueryExpr};
    const ROWS: i64 = 8_000;
    const WINDOW: usize = 16;

    let (storage, recorder) = recorded_storage().await;
    let ic3 = Ic3Config {
        index_leaf_target_bytes: Some(1 << 10),
        root_budget_bytes: Some(8 << 10),
        ..Ic3Config::default()
    };
    let repo = create_v3(&storage, &ic3).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta()).await?;
    for i in 0..ROWS {
        let meta = format!(
            r#"{{"zarr_format": 3, "node_type": "group", "attributes": {{"n": {i}}}}}"#
        );
        session.add_group(path(&format!("/g{i:05}")), Bytes::from(meta)).await?;
    }
    session.commit("groups").execute().await?;
    let mut session = repo.writable_session("main").await?;
    session
        .create_index(serde_json::from_value(serde_json::json!({
            "name": "n", "value_type": "int64",
            "pipeline": {"selector": {"attr": "/n"}},
        }))?)
        .await?;
    let snap = session.commit("index").execute().await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&snap).await?;
    let tree = snap.btree(0).expect("a btree index").tree.clone();
    // only leaves to fetch, enough to fill the window
    assert_eq!(tree.height, 1);
    assert!(tree.object_count > WINDOW as u64, "{}", tree.object_count);

    // (ranges, storage reads): many ranges in each leaf, then fewer ranges than leaves
    let leaves = tree.object_count as usize;
    for (step, reads) in [(10, leaves), (2_000, 4)] {
        // a new repository instance reads through cold caches
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        let session = repo.readonly_session(&main_tip()).await?;
        let values: Vec<i64> = (0..ROWS).step_by(step).collect();
        let expr = QueryExpr::Or(
            values
                .iter()
                .map(|v| QueryExpr::Eq { index: "n".into(), value: (*v).into() })
                .collect(),
        );
        let source =
            session.index_table_source("n", Some(&expr), &[], FilterMode::Exact).await?;
        recorder.read_delay_ms.store(20, Ordering::SeqCst);
        recorder.reset_reads();
        let batches: Vec<_> = source.stream().try_collect().await?;
        recorder.read_delay_ms.store(0, Ordering::SeqCst);
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, values.len(), "{step}");
        assert_eq!(recorder.reads.load(Ordering::SeqCst), reads, "{step}");
        assert_eq!(
            recorder.max_in_flight.load(Ordering::SeqCst),
            reads.min(WINDOW),
            "{step}"
        );
    }
    Ok(())
}
