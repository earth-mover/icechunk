//! Indexes this client doesn't understand: data reads keep working, queries over
//! them and every write on their branch are refused.

use std::sync::Arc;

use bytes::Bytes;
use chrono::{SubsecRound as _, Utc};
use icechunk_macros::tokio_test;
use serde_json::{Value, json};

use crate::{
    Repository,
    feature_flags::{COMMIT_FLAG, CommitFlag},
    format::{
        ChunkIndices, Path, SnapshotId,
        format_constants::SpecVersionBin,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, NodeSnapshot},
        v3::page::{IndexData, SnapshotData, SnapshotKind},
    },
    ic3::{
        compact::CompactionScope,
        index::{IndexDefinition, IndexListing},
        mark::{MarkLimits, mark},
        merge::{
            batch::{BatchOutcome, MergeBatchOptions, SkipConflicting},
            resolver::Strict,
        },
        query::{QueryExpr, QueryOutput, QueryResult},
        snapshot::SnapshotV3,
    },
    new_in_memory_storage,
    repository::{
        MergeOptions, RepositoryError, RepositoryErrorKind, RepositoryResult, VersionInfo,
    },
    session::{
        CommitMethod, Session, SessionError, SessionErrorKind, SessionResult,
        do_commit_v3,
    },
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const DOCTORS: [Doctor; 3] = [Doctor::Kind, Doctor::Version, Doctor::Definition];

fn path(p: &str) -> Path {
    Path::new(p).expect("valid path")
}

fn tip(branch: &str) -> VersionInfo {
    VersionInfo::BranchTipRef(branch.to_string())
}

fn group(attrs: &Value) -> Bytes {
    serde_json::to_vec(
        &json!({"zarr_format": 3, "node_type": "group", "attributes": attrs}),
    )
    .expect("JSON")
    .into()
}

fn array_meta() -> Bytes {
    serde_json::to_vec(&json!({
        "zarr_format": 3, "node_type": "array", "shape": [4], "data_type": "int32",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
    }))
    .expect("JSON")
    .into()
}

fn int_index(name: &str) -> IndexDefinition {
    serde_json::from_value(json!({
        "name": name, "value_type": "int64",
        "pipeline": {"selector": {"attr": format!("/{name}")}},
    }))
    .expect("index definition")
}

fn chunk() -> ChunkPayload {
    ChunkPayload::Inline(Bytes::from_static(b"chunk"))
}

async fn add_groups(session: &mut Session, range: std::ops::Range<u32>) -> TestResult {
    for i in range {
        session
            .add_group(path(&format!("/g{i}")), group(&json!({"a": i, "b": i % 2})))
            .await?;
    }
    Ok(())
}

/// A repository whose `main` has groups /g0../g9 with attributes {"a": i, "b": i % 2},
/// one array /arr with a written chunk, btree indexes "a" and "b", and at least one
/// delta per index; plus a branch `other` forked before the last commit, with a commit
/// of its own.
async fn repo() -> TestResult<Repository> {
    let repo = Repository::create(new_in_memory_storage().await?)
        .spec_version(SpecVersionBin::V3)
        .execute()
        .await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group(&json!({}))).await?;
    add_groups(&mut session, 0..5).await?;
    let shape = ArrayShape::new([(4, 4)]).expect("shape");
    session.add_array(path("/arr"), shape, None, array_meta()).await?;
    session.set_chunk_ref(path("/arr"), ChunkIndices(vec![1]), Some(chunk())).await?;
    session.commit("nodes").execute().await?;

    let mut session = repo.writable_session("main").await?;
    session.create_index(int_index("a")).await?;
    session.create_index(int_index("b")).await?;
    let fork = session.commit("indexes").execute().await?;

    repo.create_branch("other", &fork).await?;
    let mut session = repo.writable_session("other").await?;
    session.add_group(path("/o"), group(&json!({"a": 100, "b": 0}))).await?;
    session.commit("on other").execute().await?;

    let mut session = repo.writable_session("main").await?;
    add_groups(&mut session, 5..10).await?;
    let last = session.commit("more groups").execute().await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&last).await?;
    for name in ["a", "b"] {
        assert!(!btree_of(&snap, name).deltas.is_empty(), "no delta in {name:?}");
    }
    Ok(repo)
}

fn btree_of<'a>(
    snap: &'a SnapshotV3,
    name: &str,
) -> &'a crate::format::v3::page::BTreeIndexData {
    let (pos, _) = snap.index_by_name(name).expect("the index");
    snap.btree(pos).expect("a decoded btree")
}

#[derive(Clone, Copy, Debug)]
enum Doctor {
    /// `kind = "ivf_rq"`
    Kind,
    /// `kind_version = 2`
    Version,
    /// `definition` gets a transform `{"frobnicate": 1}`
    Definition,
}

impl Doctor {
    fn kind(self) -> (&'static str, u8) {
        match self {
            Doctor::Kind => ("ivf_rq", 1),
            Doctor::Version => ("btree", 2),
            Doctor::Definition => ("btree", 1),
        }
    }
}

/// `snap`'s data under a new id, with index "a" rewritten as `how` says.
fn doctored_data(snap: &SnapshotV3, how: Doctor) -> TestResult<SnapshotData> {
    let mut data: SnapshotData = snap.data.clone();
    let (pos, _) = snap.index_by_name("a").expect("index a");
    let def = &mut data.indexes[pos].def;
    match how {
        Doctor::Kind | Doctor::Version => {
            (def.kind, def.kind_version) = (how.kind().0.to_string(), how.kind().1);
        }
        Doctor::Definition => {
            let mut doc: Value = serde_json::from_slice(&def.definition)?;
            let pipeline = doc["pipeline"].as_object_mut().expect("a pipeline");
            let transforms = pipeline.entry("transforms").or_insert_with(|| json!([]));
            transforms.as_array_mut().expect("transforms").push(json!({"frobnicate": 1}));
            def.definition = serde_json::to_vec(&doc)?;
        }
    }
    data.id = SnapshotId::random();
    data.flushed_at = Utc::now().trunc_subsecs(6);
    Ok(data)
}

/// Rewrites index "a" of the tip of `branch` as `how` says and commits the result as the
/// new tip, the way `Repository::compact_indexes` records its snapshot.
async fn doctor(repo: &Repository, branch: &str, how: Doctor) -> TestResult<SnapshotId> {
    let am = repo.asset_manager();
    let tip_id = repo.lookup_branch(branch).await?;
    let mut data = doctored_data(&*am.fetch_snapshot_v3(&tip_id).await?, how)?;
    data.generation += 1;
    data.parent_id = Some(tip_id.clone());
    data.kind = SnapshotKind::Commit;
    let snapshot = am.write_snapshot_v3(&data).await?;
    do_commit_v3(
        Arc::clone(am),
        branch,
        &tip_id,
        &snapshot,
        None,
        CommitMethod::NewCommit,
        &[CommitFlag { id: COMMIT_FLAG, noun: None }],
        repo.config().repo_update_retries(),
        None,
    )
    .await?;
    Ok(snapshot.id().clone())
}

/// `repo` opened again: after [`doctor`], the writer's cache holds the doctored snapshot
/// as written, not as decoded.
async fn reopen(repo: &Repository) -> TestResult<Repository> {
    Ok(Repository::open(Arc::clone(repo.storage())).execute().await?)
}

/// [`repo`] with `main` doctored, reopened.
async fn doctored(how: Doctor) -> TestResult<Repository> {
    let repo = repo().await?;
    doctor(&repo, "main", how).await?;
    reopen(&repo).await
}

fn unsupported_session(e: &SessionError) -> bool {
    matches!(e.kind(), SessionErrorKind::UnsupportedIndex { name, .. } if name == "a")
}

fn unsupported_repo(e: &RepositoryError) -> bool {
    matches!(e.kind(), RepositoryErrorKind::UnsupportedIndex { name, .. } if name == "a")
}

/// `/g3`, the root's children and `/arr`'s chunk 1 on `main`.
async fn reads(
    repo: &Repository,
) -> TestResult<(NodeSnapshot, Vec<NodeSnapshot>, Option<ChunkPayload>)> {
    let session = repo.readonly_session(&tip("main")).await?;
    let node = session.get_node(&path("/g3")).await?;
    let children = session.list_children(&Path::root()).await?;
    let chunk = session.get_chunk_ref(&path("/arr"), &ChunkIndices(vec![1])).await?;
    Ok((node, children, chunk))
}

#[tokio_test]
async fn data_reads_work() -> TestResult {
    for how in DOCTORS {
        let repo = repo().await?;
        let before = reads(&repo).await?;
        doctor(&repo, "main", how).await?;
        let after = reads(&reopen(&repo).await?).await?;
        assert_eq!(after, before, "{how:?}");
        assert_eq!(after.1.len(), 11, "{how:?}");
        assert_eq!(after.2, Some(chunk()), "{how:?}");
    }
    Ok(())
}

#[tokio_test]
async fn decoded_data() -> TestResult {
    for how in DOCTORS {
        let repo = doctored(how).await?;
        let tip = repo.lookup_branch("main").await?;
        let snap = repo.asset_manager().fetch_snapshot_v3(&tip).await?;
        let data =
            |name| &snap.data.indexes[snap.index_by_name(name).expect("index").0].data;
        match how {
            Doctor::Kind | Doctor::Version => {
                assert_eq!(*data("a"), IndexData::Unsupported, "{how:?}");
            }
            Doctor::Definition => assert!(matches!(data("a"), IndexData::BTree(_))),
        }
        assert!(matches!(data("b"), IndexData::BTree(_)), "{how:?}");
    }
    Ok(())
}

#[tokio_test]
async fn list_indexes_reports_it() -> TestResult {
    for how in DOCTORS {
        let repo = doctored(how).await?;
        let session = repo.readonly_session(&tip("main")).await?;
        let listed = session.list_indexes().await?;
        assert_eq!(listed.len(), 2, "{how:?}");
        let by_name = |name| {
            listed.iter().map(|(_, l)| l).find(|l| l.name() == name).expect("listed")
        };
        let (kind, version) = how.kind();
        match by_name("a") {
            IndexListing::Unsupported {
                kind: k,
                kind_version,
                reason,
                definition,
                ..
            } => {
                assert_eq!((k.as_str(), *kind_version), (kind, version), "{how:?}");
                assert!(!reason.is_empty(), "{how:?}");
                assert!(!definition.is_empty(), "{how:?}");
            }
            l @ IndexListing::Supported(_) => panic!("{how:?}: {l:?}"),
        }
        assert_eq!(
            *by_name("b"),
            IndexListing::Supported(Box::new(int_index("b"))),
            "{how:?}"
        );
    }
    Ok(())
}

#[tokio_test]
async fn queries() -> TestResult {
    for how in DOCTORS {
        let repo = doctored(how).await?;
        let session = repo.readonly_session(&tip("main")).await?;
        let eq = |index: &str, value| QueryExpr::Eq { index: index.into(), value };
        let err = session.query(&eq("a", json!(3)), QueryOutput::Count, None).await;
        assert!(err.as_ref().is_err_and(unsupported_session), "{how:?}: {err:?}");
        let count = session.query(&eq("b", json!(1)), QueryOutput::Count, None).await?;
        assert_eq!(count, QueryResult::Count(5), "{how:?}");
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Attempt {
    AddGroup,
    WriteChunk,
    CreateIndex,
    DropA,
    DropB,
    RenameA,
    Amend,
    EmptyCommit,
    Flush,
}

/// The index operations are refused when recorded already, the others at commit.
async fn attempt(session: &mut Session, write: Attempt) -> SessionResult<()> {
    match write {
        Attempt::AddGroup => {
            session.add_group(path("/new"), group(&json!({"a": 1}))).await?;
        }
        Attempt::WriteChunk => {
            session
                .set_chunk_ref(path("/arr"), ChunkIndices(vec![2]), Some(chunk()))
                .await?;
        }
        Attempt::CreateIndex => session.create_index(int_index("c")).await?,
        Attempt::DropA => session.drop_index("a").await?,
        Attempt::DropB => session.drop_index("b").await?,
        Attempt::RenameA => session.rename_index("a", "z").await?,
        Attempt::Amend | Attempt::EmptyCommit | Attempt::Flush => {}
    }
    let commit = session.commit("refused");
    let commit = match write {
        Attempt::Amend => commit.amend().allow_empty(true),
        Attempt::EmptyCommit => commit.allow_empty(true),
        Attempt::Flush => commit.anonymous().allow_empty(true),
        _ => commit,
    };
    commit.execute().await.map(|_| ())
}

#[tokio_test]
async fn commits_are_refused() -> TestResult {
    use Attempt::*;
    for how in DOCTORS {
        let repo = doctored(how).await?;
        let before = repo.lookup_branch("main").await?;
        for write in [
            AddGroup,
            WriteChunk,
            CreateIndex,
            DropA,
            DropB,
            RenameA,
            Amend,
            EmptyCommit,
            Flush,
        ] {
            let mut session = repo.writable_session("main").await?;
            let res = attempt(&mut session, write).await;
            assert!(
                res.as_ref().is_err_and(unsupported_session),
                "{how:?} {write:?}: {res:?}"
            );
            assert_eq!(repo.lookup_branch("main").await?, before, "{how:?} {write:?}");
        }
    }
    Ok(())
}

#[tokio_test]
async fn compaction_is_refused() -> TestResult {
    for how in DOCTORS {
        let repo = doctored(how).await?;
        let res = repo.compact_indexes("main", CompactionScope::All, None).await;
        assert!(res.as_ref().is_err_and(unsupported_repo), "{how:?}: {res:?}");
    }
    Ok(())
}

#[tokio_test]
async fn merges_are_refused() -> TestResult {
    for how in DOCTORS {
        let repo = doctored(how).await?;
        let tips = || async {
            Ok::<_, RepositoryError>((
                repo.lookup_branch("main").await?,
                repo.lookup_branch("other").await?,
            ))
        };
        let before = tips().await?;
        for (source, into) in [("other", "main"), ("main", "other")] {
            let res = repo.merge(&tip(source), into, MergeOptions::default()).await;
            assert!(
                res.as_ref().is_err_and(unsupported_repo),
                "{how:?} {source} -> {into}: {res:?}"
            );
            assert_eq!(tips().await?, before, "{how:?} {source} -> {into}");
        }
    }
    Ok(())
}

#[tokio_test]
async fn squashes_are_refused() -> TestResult {
    for how in DOCTORS {
        let repo = repo().await?;
        let onto = VersionInfo::SnapshotId(repo.lookup_branch("main").await?);
        doctor(&repo, "main", how).await?;
        let repo = reopen(&repo).await?;
        let before = repo.lookup_branch("main").await?;
        let res = repo.squash("main", &onto, "squashed", None).await;
        assert!(res.as_ref().is_err_and(unsupported_repo), "{how:?}: {res:?}");
        assert_eq!(repo.lookup_branch("main").await?, before, "{how:?}");
    }
    Ok(())
}

#[tokio_test]
async fn rebases_onto_it_are_refused() -> TestResult {
    for how in DOCTORS {
        let repo = repo().await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(path("/new"), group(&json!({"a": 1}))).await?;
        // another writer, so this session's cache doesn't hold the doctored tip
        let writer = reopen(&repo).await?;
        let doctored_tip = doctor(&writer, "main", how).await?;
        let res =
            session.commit("rebased").rebase_with_resolver(&Strict, 1).execute().await;
        assert!(res.as_ref().is_err_and(unsupported_session), "{how:?}: {res:?}");
        assert_eq!(writer.lookup_branch("main").await?, doctored_tip, "{how:?}");
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Batch {
    Grouped,
    OneAtATime,
}

const BATCHES: [Batch; 2] = [Batch::Grouped, Batch::OneAtATime];

async fn merge_batch(
    repo: &Repository,
    batch: Batch,
    base: &SnapshotId,
    sources: &[SnapshotId],
) -> RepositoryResult<BatchOutcome> {
    let opts = MergeBatchOptions::default();
    match batch {
        Batch::Grouped => {
            repo.merge_batch("main", base, sources, &SkipConflicting, opts).await
        }
        Batch::OneAtATime => {
            repo.merge_batch_one_at_a_time("main", base, sources, &SkipConflicting, opts)
                .await
        }
    }
}

/// Detached snapshots on `base`, one per name, each adding the group `/<name>`.
async fn detached(
    repo: &Repository,
    base: &SnapshotId,
    names: &[&str],
) -> TestResult<Vec<SnapshotId>> {
    let mut ids = Vec::new();
    for name in names {
        let mut session = repo.detached_session(base).await?;
        session.add_group(path(&format!("/{name}")), group(&json!({}))).await?;
        ids.push(session.write_detached(name, None).await?);
    }
    Ok(ids)
}

#[tokio_test]
async fn batch_merges_into_it_are_refused() -> TestResult {
    for how in DOCTORS {
        for batch in BATCHES {
            let repo = repo().await?;
            let base = repo.lookup_branch("main").await?;
            let sources = detached(&repo, &base, &["s0", "s1", "s2"]).await?;
            doctor(&repo, "main", how).await?;
            let repo = reopen(&repo).await?;
            let before = repo.lookup_branch("main").await?;
            let res = merge_batch(&repo, batch, &base, &sources).await;
            assert!(
                res.as_ref().is_err_and(unsupported_repo),
                "{how:?} {batch:?}: {res:?}"
            );
            assert_eq!(repo.lookup_branch("main").await?, before, "{how:?} {batch:?}");
        }
    }
    Ok(())
}

#[tokio_test]
async fn batch_sources_with_it_are_named() -> TestResult {
    for how in DOCTORS {
        for batch in BATCHES {
            let repo = repo().await?;
            let base = repo.lookup_branch("main").await?;
            let mut sources = detached(&repo, &base, &["s0", "d", "s1"]).await?;
            let am = repo.asset_manager();
            let data = doctored_data(&*am.fetch_snapshot_v3(&sources[1]).await?, how)?;
            let doctored = am.write_snapshot_v3(&data).await?.id().clone();
            sources[1] = doctored.clone();
            let repo = reopen(&repo).await?;
            let res = merge_batch(&repo, batch, &base, &sources).await;
            let err = res.as_ref().expect_err("refused");
            match err.kind() {
                RepositoryErrorKind::MergeBatchSourceFailed { source_snapshot, kind } => {
                    assert_eq!(*source_snapshot, doctored, "{how:?} {batch:?}");
                    assert!(
                        matches!(
                            &**kind,
                            RepositoryErrorKind::UnsupportedIndex { name, .. } if name == "a"
                        ),
                        "{how:?} {batch:?}: {err:?}"
                    );
                }
                _ => panic!("{how:?} {batch:?}: {err:?}"),
            }
            assert_eq!(repo.lookup_branch("main").await?, base, "{how:?} {batch:?}");
        }
    }
    Ok(())
}

/// A snapshot whose index data this client didn't decode hides its pages: the mark
/// of garbage collection fails instead of letting the sweep delete them.
#[tokio_test]
async fn marks_are_refused_when_the_data_is_not_decoded() -> TestResult {
    let mut seen_undecoded = false;
    for how in DOCTORS {
        let repo = doctored(how).await?;
        let tip = repo.lookup_branch("main").await?;
        let snap = repo.asset_manager().fetch_snapshot_v3(&tip).await?;
        let undecoded =
            snap.data.indexes.iter().any(|i| matches!(i.data, IndexData::Unsupported));
        seen_undecoded |= undecoded;
        let limits = MarkLimits { pages_in_flight: 4, snapshots_in_flight: 2 };
        match mark(repo.asset_manager(), vec![tip], true, limits).await {
            Err(e) => assert!(undecoded && unsupported_repo(&e), "{how:?}: {e}"),
            Ok(_) => assert!(!undecoded, "{how:?}"),
        }
    }
    assert!(seen_undecoded);
    Ok(())
}
