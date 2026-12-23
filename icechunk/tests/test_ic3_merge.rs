//! Branch merges in spec version 3 repositories (design doc 021).

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk::{
    Repository, Storage,
    format::{
        IcechunkFormatErrorKind, NodeId, Path, SnapshotId,
        format_constants::SpecVersionBin,
        repo_info::{MergeBase, UpdateType},
        snapshot::{NodeData, NodeType, SnapshotProperties},
        v3::{page::SnapshotData, record::RecordRefs},
    },
    ic3::{
        index::IndexDefinition,
        merge::{
            MergeRequest, MergeResult, merge_snapshots,
            resolver::{
                ArrayRef, BasicMergeConflictResolver, Cause, ChunkCollision,
                ChunkConflicts, ChunkResolution, ChunksConflict, ChunksResolution,
                MergeConflictResolver, MetadataConflict, MetadataResolution,
                NodeConflict, NodeMetadata, NodeResolution, Side, SolverContext,
                SolverResult, UnresolvedConflict,
            },
        },
        query::{QueryExpr, QueryOutput, QueryResult},
    },
    new_in_memory_storage,
    refs::RefErrorKind,
    repository::{
        MergeOptions, MergeOutcome, RepositoryErrorKind, RepositoryResult, VersionInfo,
    },
    session::Session,
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::test_ic3::{
    add_array, array_meta, chunk_bytes, chunk_coords, chunk_refs_entries, coords,
    create_v3, create_v3_with, dims, group_meta, json, last_change, main_session, path,
    random_coords, read_chunk, record_at, shape, small_tree_config, snapshot_generation,
    write_chunk,
};

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Commits on `branch` what `change` does in a writable session.
pub(crate) async fn commit(
    repo: &Repository,
    branch: &str,
    change: impl AsyncFnOnce(&mut Session) -> TestResult,
) -> TestResult<SnapshotId> {
    let mut session = repo.writable_session(branch).await?;
    change(&mut session).await?;
    Ok(session.commit("change").execute().await?)
}

pub(crate) fn branch(name: &str) -> VersionInfo {
    VersionInfo::BranchTipRef(name.to_string())
}

pub(crate) async fn merge(
    repo: &Repository,
    source: &str,
    into: &str,
) -> RepositoryResult<MergeOutcome> {
    repo.merge(&branch(source), into, MergeOptions::default()).await
}

/// Every node's `zarr.json` and, for arrays, every chunk's bytes, by path.
pub(crate) type State = BTreeMap<String, (serde_json::Value, BTreeMap<Vec<u32>, Bytes>)>;

pub(crate) async fn state_at(
    repo: &Repository,
    version: &VersionInfo,
) -> TestResult<State> {
    let session = repo.readonly_session(version).await?;
    let nodes: Vec<_> =
        session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    let mut out = State::new();
    for node in nodes {
        let p = node.path.to_string();
        let mut chunks = BTreeMap::new();
        if matches!(node.node_data, NodeData::Array { .. }) {
            for c in chunk_coords(&session, &p).await? {
                let bytes = read_chunk(&session, &p, &c).await?.expect("a listed chunk");
                chunks.insert(c, bytes);
            }
        }
        out.insert(p, (json(&node.user_data), chunks));
    }
    Ok(out)
}

pub(crate) async fn state(repo: &Repository, name: &str) -> TestResult<State> {
    state_at(repo, &branch(name)).await
}

pub(crate) async fn ancestry(
    repo: &Repository,
    name: &str,
) -> TestResult<Vec<SnapshotId>> {
    Ok(repo.ancestry(&branch(name)).await?.map_ok(|info| info.id).try_collect().await?)
}

pub(crate) async fn ops_count(repo: &Repository) -> TestResult<usize> {
    let (ops, _) = repo.ops_log().await?;
    Ok(ops.try_collect::<Vec<_>>().await?.len())
}

/// `main` at `m`; `dev` branched at `m` with three commits.
struct Diverged {
    initial: SnapshotId,
    m: SnapshotId,
    s2: SnapshotId,
    s3: SnapshotId,
}

async fn diverged(repo: &Repository) -> TestResult<Diverged> {
    let initial = repo.lookup_branch("main").await?;
    let m = commit(repo, "main", async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({"v": 1}))).await?;
        add_array(s, "/a", &[2, 2]).await?;
        write_chunk(s, "/a", &[0, 0], chunk_bytes(0)).await?;
        write_chunk(s, "/a", &[1, 1], chunk_bytes(1)).await?;
        Ok(())
    })
    .await?;
    repo.create_branch("dev", &m).await?;
    commit(repo, "dev", async |s| {
        add_array(s, "/b", &[2, 2]).await?;
        write_chunk(s, "/b", &[0, 1], chunk_bytes(2)).await?;
        write_chunk(s, "/b", &[1, 0], chunk_bytes(3)).await?;
        Ok(())
    })
    .await?;
    let s2 = commit(repo, "dev", async |s| {
        s.update_group(&path("/g"), group_meta(&serde_json::json!({"v": 2}))).await?;
        Ok(())
    })
    .await?;
    let s3 = commit(repo, "dev", async |s| {
        write_chunk(s, "/a", &[0, 0], chunk_bytes(10)).await?;
        Ok(())
    })
    .await?;
    Ok(Diverged { initial, m, s2, s3 })
}

/// The base is the target tip: the merge commit has the source's content.
#[tokio_test]
async fn first_merge_into_unmoved_target() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let Diverged { initial, m, s3, .. } = diverged(&repo).await?;
    let before = state(&repo, "dev").await?;

    let MergeOutcome::Merged(x) = merge(&repo, "dev", "main").await? else {
        panic!("a merge commit expected");
    };
    assert_eq!(repo.lookup_branch("main").await?, x);
    assert_eq!(state(&repo, "main").await?, before);
    assert_eq!(state(&repo, "dev").await?, before);
    assert!(before.contains_key("/b"));
    assert_eq!(ancestry(&repo, "main").await?, [x.clone(), m.clone(), initial]);
    let info = repo.lookup_snapshot(&x).await?;
    assert_eq!(info.parent_id, Some(m));
    assert_eq!(info.merge_source, Some(s3.clone()));
    assert_eq!(info.message, "Merge dev into main");
    assert_eq!(
        snapshot_generation(&repo, &x).await?,
        snapshot_generation(&repo, &s3).await? + 1
    );
    assert_eq!(
        last_change(&repo).await?,
        UpdateType::BranchMergedUpdate {
            branch: "main".to_string(),
            new_snap_id: x,
            source_snap_id: s3.clone(),
        }
    );
    assert_eq!(repo.lookup_branch("dev").await?, s3);
    Ok(())
}

/// A source already behind the target creates no commit.
#[tokio_test]
async fn merging_again_is_a_no_op() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    diverged(&repo).await?;
    let MergeOutcome::Merged(x) = merge(&repo, "dev", "main").await? else {
        panic!("a merge commit expected");
    };
    let ops = ops_count(&repo).await?;

    assert_eq!(merge(&repo, "dev", "main").await?, MergeOutcome::NothingToMerge);
    assert_eq!(repo.lookup_branch("main").await?, x);
    assert_eq!(ops_count(&repo).await?, ops);
    Ok(())
}

#[tokio_test]
async fn tag_and_snapshot_id_sources() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let Diverged { m, s2, s3, .. } = diverged(&repo).await?;
    repo.create_tag("v1", &s3).await?;
    repo.create_branch("other", &m).await?;

    let tag = VersionInfo::TagRef("v1".to_string());
    let MergeOutcome::Merged(x) =
        repo.merge(&tag, "main", MergeOptions::default()).await?
    else {
        panic!("a merge commit expected");
    };
    let info = repo.lookup_snapshot(&x).await?;
    assert_eq!(info.merge_source, Some(s3));
    assert_eq!(info.message, "Merge v1 into main");
    assert_eq!(state(&repo, "main").await?, state_at(&repo, &tag).await?);

    let id = VersionInfo::SnapshotId(s2.clone());
    let MergeOutcome::Merged(y) =
        repo.merge(&id, "other", MergeOptions::default()).await?
    else {
        panic!("a merge commit expected");
    };
    let info = repo.lookup_snapshot(&y).await?;
    assert_eq!(info.merge_source, Some(s2.clone()));
    assert_eq!(info.message, format!("Merge {s2} into other"));
    assert_eq!(state(&repo, "other").await?, state_at(&repo, &id).await?);
    Ok(())
}

#[tokio_test]
async fn merge_needs_spec_version_3() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let err = merge(&repo, "main", "main").await.expect_err("spec version 2");
    assert!(
        matches!(err.kind, RepositoryErrorKind::RequiresSpecVersion3 { version: 2, .. }),
        "{err}"
    );
    assert!(err.to_string().contains("spec version 2"), "{err}");
    Ok(())
}

#[tokio_test]
async fn unknown_branch_or_source() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let Diverged { m, .. } = diverged(&repo).await?;
    let ops = ops_count(&repo).await?;

    let err = merge(&repo, "dev", "nope").await.expect_err("no target branch");
    assert!(
        matches!(&err.kind, RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(b)) if b == "nope"),
        "{err}"
    );
    let err = merge(&repo, "nope", "main").await.expect_err("no source branch");
    assert!(
        matches!(&err.kind, RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(b)) if b == "nope"),
        "{err}"
    );
    let missing = SnapshotId::random();
    let err = repo
        .merge(&VersionInfo::SnapshotId(missing.clone()), "main", MergeOptions::default())
        .await
        .expect_err("no source snapshot");
    assert!(
        matches!(
            &err.kind,
            RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::SnapshotIdNotFound {
                snapshot_id
            }) if *snapshot_id == missing
        ),
        "{err}"
    );
    assert_eq!(repo.lookup_branch("main").await?, m);
    assert_eq!(ops_count(&repo).await?, ops);
    Ok(())
}

#[tokio_test]
async fn version_named_is_a_branch_then_a_tag_then_a_snapshot_id() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let Diverged { m, s3, .. } = diverged(&repo).await?;
    repo.create_tag("dev", &m).await?;
    repo.create_tag("v1", &s3).await?;

    assert_eq!(repo.version_named("dev").await?, branch("dev"));
    assert_eq!(repo.version_named("v1").await?, VersionInfo::TagRef("v1".to_string()));
    assert_eq!(repo.version_named(&s3.to_string()).await?, VersionInfo::SnapshotId(s3));
    let err = repo.version_named("nope").await.expect_err("an unknown name");
    assert!(
        matches!(&err.kind, RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(n)) if n == "nope"),
        "{err}"
    );
    Ok(())
}

#[tokio_test]
async fn message_and_properties() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    diverged(&repo).await?;
    let properties =
        SnapshotProperties::from([("reviewed".to_string(), serde_json::json!(true))]);
    let options = MergeOptions {
        message: Some("bring dev in".to_string()),
        properties: Some(properties.clone()),
        ..MergeOptions::default()
    };
    let MergeOutcome::Merged(x) = repo.merge(&branch("dev"), "main", options).await?
    else {
        panic!("a merge commit expected");
    };
    let info = repo.lookup_snapshot(&x).await?;
    assert_eq!(info.message, "bring dev in");
    assert_eq!(info.metadata, properties);
    Ok(())
}

/// The repository's default commit metadata, overridden by the merge's properties.
#[tokio_test]
async fn default_commit_metadata() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let mut repo = create_v3(&storage).await?;
    let Diverged { m, .. } = diverged(&repo).await?;
    repo.create_branch("other", &m).await?;
    let defaults = SnapshotProperties::from([
        ("author".to_string(), serde_json::json!("ci")),
        ("team".to_string(), serde_json::json!("a")),
    ]);
    repo.set_default_commit_metadata(defaults.clone());

    let MergeOutcome::Merged(x) = merge(&repo, "dev", "main").await? else {
        panic!("a merge commit expected");
    };
    assert_eq!(repo.lookup_snapshot(&x).await?.metadata, defaults);

    let options = MergeOptions {
        properties: Some(SnapshotProperties::from([
            ("team".to_string(), serde_json::json!("b")),
            ("reviewed".to_string(), serde_json::json!(true)),
        ])),
        ..MergeOptions::default()
    };
    let MergeOutcome::Merged(y) = repo.merge(&branch("dev"), "other", options).await?
    else {
        panic!("a merge commit expected");
    };
    let want = SnapshotProperties::from([
        ("author".to_string(), serde_json::json!("ci")),
        ("team".to_string(), serde_json::json!("b")),
        ("reviewed".to_string(), serde_json::json!(true)),
    ]);
    assert_eq!(repo.lookup_snapshot(&y).await?.metadata, want);
    Ok(())
}

/// An amended merge commit stays a merge commit, so the next merge brings only the
/// source's new changes.
#[tokio_test]
async fn amend_keeps_the_merge_edge() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let Diverged { m, s3, .. } = diverged(&repo).await?;
    let MergeOutcome::Merged(x) = merge(&repo, "dev", "main").await? else {
        panic!("a merge commit expected");
    };

    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/h"), group_meta(&serde_json::json!({}))).await?;
    let amended = session.commit("amended").amend().execute().await?;
    assert_ne!(amended, x);
    let info = repo.lookup_snapshot(&amended).await?;
    assert_eq!(info.parent_id, Some(m));
    assert_eq!(info.merge_source, Some(s3.clone()));

    let s4 = commit(&repo, "dev", async |s| {
        write_chunk(s, "/b", &[0, 0], chunk_bytes(20)).await?;
        Ok(())
    })
    .await?;
    assert_eq!(repo.merge_base(&amended, &s4).await?, MergeBase::Unique(s3));
    let mut want = state(&repo, "dev").await?;
    want.insert("/h".to_string(), state(&repo, "main").await?["/h"].clone());
    let MergeOutcome::Merged(y) = merge(&repo, "dev", "main").await? else {
        panic!("a merge commit expected");
    };
    assert_eq!(state(&repo, "main").await?, want);
    assert_eq!(repo.lookup_snapshot(&y).await?.merge_source, Some(s4));
    Ok(())
}

pub(crate) async fn merged(
    repo: &Repository,
    source: &str,
    into: &str,
) -> TestResult<SnapshotId> {
    match merge(repo, source, into).await? {
        MergeOutcome::Merged(id) => Ok(id),
        other => panic!("a merge commit expected, got {other:?}"),
    }
}

/// Commits `change` on `main` as `M`, then branches `dev` from it.
pub(crate) async fn fork(
    repo: &Repository,
    change: impl AsyncFnOnce(&mut Session) -> TestResult,
) -> TestResult<SnapshotId> {
    let m = commit(repo, "main", change).await?;
    repo.create_branch("dev", &m).await?;
    Ok(m)
}

pub(crate) async fn snapshot_state(
    repo: &Repository,
    id: &SnapshotId,
) -> TestResult<State> {
    state_at(repo, &VersionInfo::SnapshotId(id.clone())).await
}

/// The node-by-node three-way merge of states without conflicts: a node the source
/// didn't change is the target's; one it changed must be unchanged on the target or
/// changed the same way, or have the same metadata on both sides and chunks that
/// merge chunk by chunk.
fn merged_state(base: &State, target: &State, source: &State) -> State {
    let paths: BTreeSet<&String> =
        base.keys().chain(target.keys()).chain(source.keys()).collect();
    let mut out = State::new();
    for p in paths {
        let (b, t, s) = (base.get(p), target.get(p), source.get(p));
        let node = if s == b || s == t {
            t.cloned()
        } else if t == b {
            s.cloned()
        } else {
            let (t, s) = t.zip(s).unwrap_or_else(|| panic!("{p} changed on both sides"));
            assert_eq!(t.0, s.0, "{p} metadata changed on both sides");
            let no_chunks = BTreeMap::new();
            let bc = b.map_or(&no_chunks, |b| &b.1);
            let mut chunks = t.1.clone();
            for c in bc.keys().chain(s.1.keys()) {
                let (bb, tt, ss) = (bc.get(c), t.1.get(c), s.1.get(c));
                if ss == bb || ss == tt {
                    continue;
                }
                assert_eq!(tt, bb, "{p}: chunk {c:?} changed on both sides");
                match ss {
                    Some(bytes) => chunks.insert(c.clone(), bytes.clone()),
                    None => chunks.remove(c),
                };
            }
            Some((t.0.clone(), chunks))
        };
        if let Some(node) = node {
            out.insert(p.clone(), node);
        }
    }
    out
}

/// The state that merging branch `source` into branch `target` from `base` must give,
/// read before the merge.
async fn expected(
    repo: &Repository,
    base: &SnapshotId,
    target: &str,
    source: &str,
) -> TestResult<State> {
    Ok(merged_state(
        &snapshot_state(repo, base).await?,
        &state(repo, target).await?,
        &state(repo, source).await?,
    ))
}

async fn node_id(repo: &Repository, on: &str, p: &str) -> TestResult<NodeId> {
    let session = repo.readonly_session(&branch(on)).await?;
    Ok(session.get_node(&path(p)).await?.id)
}

async fn unrelated_group(repo: &Repository, on: &str, p: &str) -> TestResult<SnapshotId> {
    commit(repo, on, async |s| {
        s.add_group(path(p), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await
}

/// Writes `chunk_bytes(first + i)` at the `i`th coordinates.
async fn write_chunks(
    s: &mut Session,
    p: &str,
    cs: impl IntoIterator<Item = Vec<u32>>,
    first: usize,
) -> TestResult {
    for (i, c) in cs.into_iter().enumerate() {
        write_chunk(s, p, &c, chunk_bytes(first + i)).await?;
    }
    Ok(())
}

/// New subtrees on both sides; the source's array has its refs in the tree.
#[tokio_test]
async fn disjoint_nodes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let m = fork(&repo, async |s| {
        s.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    for (on, root, n) in [("main", "/t", 2), ("dev", "/s", 100)] {
        commit(&repo, on, async |s| {
            s.add_group(path(root), group_meta(&serde_json::json!({}))).await?;
            let a = format!("{root}/a");
            add_array(s, &a, &[20, 20]).await?;
            write_chunks(s, &a, random_coords(n, 20, 20), 0).await
        })
        .await?;
    }
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got.keys().collect::<Vec<_>>(), ["/", "/s", "/s/a", "/t", "/t/a"]);
    assert_eq!(got["/t/a"].1.len(), 2);
    assert_eq!(got["/s/a"].1.len(), 100);
    assert!(matches!(record_at(&repo, &x, "/s/a").await?.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 100);
    Ok(())
}

#[tokio_test]
async fn source_writes_chunks_in_record() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[2, 2]).await?;
        write_chunk(s, "/a", &[0, 0], chunk_bytes(0)).await?;
        Ok(())
    })
    .await?;
    let s1 = commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", [vec![0, 1], vec![1, 1]], 1).await
    })
    .await?;
    let t = unrelated_group(&repo, "main", "/u").await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"].1.len(), 3);
    let meta = record_at(&repo, &x, "/a").await?;
    assert!(
        matches!(&meta.refs, RecordRefs::Sparse(refs) if refs.len() == 3),
        "{meta:?}"
    );
    assert_source_refs(&repo, &x, &t, &s1, "/a").await
}

#[tokio_test]
async fn source_writes_chunks_in_tree() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let before: Vec<Vec<u32>> = random_coords(100, 64, 64).into_iter().collect();
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[64, 64]).await?;
        write_chunks(s, "/a", before.clone(), 0).await
    })
    .await?;
    assert!(matches!(record_at(&repo, &m, "/a").await?.refs, RecordRefs::InTree));
    commit(&repo, "dev", async |s| {
        let new = random_coords(500, 64, 64).into_iter().filter(|c| !before.contains(c));
        write_chunks(s, "/a", new.take(300), 1000).await?;
        s.delete_chunks(&path("/a"), before.iter().take(20).map(|c| coords(c))).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| {
        add_array(s, "/n", &[20, 20]).await?;
        write_chunks(s, "/n", random_coords(100, 20, 20), 5000).await
    })
    .await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"].1.len(), 380);
    assert_eq!(got["/n"].1.len(), 100);
    assert!(matches!(record_at(&repo, &x, "/a").await?.refs, RecordRefs::InTree));
    assert!(matches!(record_at(&repo, &x, "/n").await?.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 480);
    Ok(())
}

/// In-record refs that the source's changes outgrow: `/a` by placement of the
/// changed refs, `/c` with more changes than a record can hold (256 bytes).
#[tokio_test]
async fn source_moves_refs_to_the_tree() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let all: Vec<Vec<u32>> = random_coords(302, 20, 20).into_iter().collect();
    let m = fork(&repo, async |s| {
        for a in ["/a", "/c"] {
            add_array(s, a, &[20, 20]).await?;
            write_chunks(s, a, all[..2].to_vec(), 0).await?;
        }
        Ok(())
    })
    .await?;
    for a in ["/a", "/c"] {
        assert!(matches!(record_at(&repo, &m, a).await?.refs, RecordRefs::Sparse(_)));
    }
    commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", all[2..102].to_vec(), 2).await?;
        write_chunks(s, "/c", all[2..].to_vec(), 2).await?;
        s.delete_chunks(&path("/c"), [coords(&all[0])].into_iter()).await?;
        Ok(())
    })
    .await?;
    unrelated_group(&repo, "main", "/u").await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    for a in ["/a", "/c"] {
        assert!(matches!(record_at(&repo, &x, a).await?.refs, RecordRefs::InTree), "{a}");
    }
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 102 + 301);
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/a").await?, all[..102].to_vec());
    assert_eq!(chunk_coords(&reader, "/c").await?, all[1..].to_vec());
    Ok(())
}

/// A grid the source grows without changing refs: the target's dense refs are placed
/// again for the new grid.
#[tokio_test]
async fn source_grows_a_dense_array() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[2, 2]).await?;
        write_chunks(s, "/a", [vec![0, 0], vec![0, 1], vec![1, 0], vec![1, 1]], 0).await
    })
    .await?;
    assert!(matches!(record_at(&repo, &m, "/a").await?.refs, RecordRefs::Dense(_)));
    commit(&repo, "dev", async |s| {
        let meta = array_meta(&[3, 3], &serde_json::json!({}));
        s.update_array(&path("/a"), shape(&[3, 3]), dims(), meta).await?;
        Ok(())
    })
    .await?;
    let t = unrelated_group(&repo, "main", "/u").await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    let meta = record_at(&repo, &x, "/a").await?;
    assert!(
        matches!(&meta.refs, RecordRefs::Sparse(refs) if refs.len() == 4),
        "{meta:?}"
    );
    // the same refs as the target's, placed again: its stamp stays
    assert_eq!(meta.refs_stamp, record_at(&repo, &t, "/a").await?.refs_stamp);
    Ok(())
}

#[tokio_test]
async fn metadata_on_one_side() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({"v": 1}))).await?;
        add_array(s, "/a", &[2, 2]).await?;
        add_array(s, "/b", &[2, 2]).await?;
        write_chunk(s, "/a", &[0, 0], chunk_bytes(0)).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "dev", async |s| {
        s.update_group(&path("/g"), group_meta(&serde_json::json!({"v": 2}))).await?;
        let meta = array_meta(&[2, 2], &serde_json::json!({"units": "m"}));
        s.update_array(&path("/a"), shape(&[2, 2]), dims(), meta).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| {
        write_chunks(s, "/b", [vec![0, 0], vec![1, 1]], 1).await
    })
    .await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/g"].0["attributes"], serde_json::json!({"v": 2}));
    assert_eq!(got["/a"].0["attributes"], serde_json::json!({"units": "m"}));
    assert_eq!(got["/a"].1.len(), 1);
    assert_eq!(got["/b"].1.len(), 2);
    Ok(())
}

#[tokio_test]
async fn source_deletes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", random_coords(50, 20, 20), 0).await?;
        add_array(s, "/keep", &[20, 20]).await?;
        write_chunks(s, "/keep", random_coords(40, 20, 20), 100).await?;
        for g in ["/g", "/g/c", "/g/c/d"] {
            s.add_group(path(g), group_meta(&serde_json::json!({}))).await?;
        }
        add_array(s, "/g/c/e", &[2, 2]).await?;
        write_chunk(s, "/g/c/e", &[0, 0], chunk_bytes(200)).await?;
        Ok(())
    })
    .await?;
    assert_eq!(chunk_refs_entries(&repo, &m).await?, 90);
    commit(&repo, "dev", async |s| {
        s.delete_array(path("/a")).await?;
        s.delete_group(path("/g")).await?;
        Ok(())
    })
    .await?;
    let t = unrelated_group(&repo, "main", "/u").await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got.keys().collect::<Vec<_>>(), ["/keep", "/u"]);
    assert_eq!(
        chunk_refs_entries(&repo, &x).await?,
        chunk_refs_entries(&repo, &t).await? - 50
    );
    Ok(())
}

#[tokio_test]
async fn source_replaces_a_node() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", random_coords(50, 20, 20), 0).await
    })
    .await?;
    commit(&repo, "dev", async |s| {
        s.delete_array(path("/a")).await?;
        let meta = array_meta(&[16, 16], &serde_json::json!({"new": true}));
        s.add_array(path("/a"), shape(&[16, 16]), dims(), meta).await?;
        write_chunks(s, "/a", random_coords(100, 16, 16), 100).await
    })
    .await?;
    unrelated_group(&repo, "main", "/u").await?;
    let new_id = node_id(&repo, "dev", "/a").await?;
    assert_ne!(node_id(&repo, "main", "/a").await?, new_id);
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"].1.len(), 100);
    assert_eq!(node_id(&repo, "main", "/a").await?, new_id);
    assert!(matches!(record_at(&repo, &x, "/a").await?.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 100);
    Ok(())
}

#[tokio_test]
async fn same_change_on_both_sides() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({"v": 1}))).await?;
        Ok(())
    })
    .await?;
    for on in ["main", "dev"] {
        commit(&repo, on, async |s| {
            s.update_group(&path("/g"), group_meta(&serde_json::json!({"v": 2}))).await?;
            s.add_group(path("/new"), group_meta(&serde_json::json!({"n": 1}))).await?;
            Ok(())
        })
        .await?;
    }
    let target_id = node_id(&repo, "main", "/new").await?;
    assert_ne!(target_id, node_id(&repo, "dev", "/new").await?);
    let want = expected(&repo, &m, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    assert_eq!(node_id(&repo, "main", "/new").await?, target_id);
    Ok(())
}

#[tokio_test]
async fn source_shrinks_an_array() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let written: Vec<Vec<u32>> = random_coords(60, 10, 10).into_iter().collect();
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[10, 10]).await?;
        write_chunks(s, "/a", written.clone(), 0).await?;
        add_array(s, "/r", &[4, 1]).await?;
        write_chunks(s, "/r", (0..4).map(|i| vec![i, 0]), 100).await
    })
    .await?;
    assert!(matches!(record_at(&repo, &m, "/a").await?.refs, RecordRefs::InTree));
    assert!(matches!(record_at(&repo, &m, "/r").await?.refs, RecordRefs::Dense(_)));
    commit(&repo, "dev", async |s| {
        for (p, lens) in [("/a", [5, 10]), ("/r", [2, 1])] {
            let meta = array_meta(&lens, &serde_json::json!({}));
            s.update_array(&path(p), shape(&lens), dims(), meta).await?;
        }
        Ok(())
    })
    .await?;
    unrelated_group(&repo, "main", "/u").await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    let inside: Vec<Vec<u32>> = written.iter().filter(|c| c[0] < 5).cloned().collect();
    assert!(!inside.is_empty() && inside.len() < written.len());
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/a").await?, inside);
    assert_eq!(chunk_refs_entries(&repo, &x).await?, inside.len() as u64);
    assert_eq!(chunk_coords(&reader, "/r").await?, [[0, 0], [1, 0]]);
    let meta = record_at(&repo, &x, "/r").await?;
    assert!(matches!(&meta.refs, RecordRefs::Dense(refs) if refs.len() == 2), "{meta:?}");
    Ok(())
}

/// The second merge has the first one's source as base: it brings the source's new
/// commits and keeps what the target changed since, also on nodes the first merge
/// brought.
#[tokio_test]
async fn later_merge() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let Diverged { s3, .. } = diverged(&repo).await?;
    unrelated_group(&repo, "main", "/t1").await?;
    merged(&repo, "dev", "main").await?;

    commit(&repo, "dev", async |s| {
        write_chunk(s, "/b", &[1, 1], chunk_bytes(30)).await?;
        Ok(())
    })
    .await?;
    let s5 = unrelated_group(&repo, "dev", "/s5").await?;
    commit(&repo, "main", async |s| {
        write_chunk(s, "/a", &[1, 0], chunk_bytes(31)).await?;
        s.update_group(&path("/g"), group_meta(&serde_json::json!({"v": 3}))).await?;
        Ok(())
    })
    .await?;
    let want = expected(&repo, &s3, "main", "dev").await?;
    let y = merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/g"].0["attributes"], serde_json::json!({"v": 3}));
    assert_eq!(got["/a"].1.len(), 3);
    assert_eq!(got["/b"].1.len(), 3);
    assert!(got.contains_key("/t1") && got.contains_key("/s5"));
    assert_eq!(repo.lookup_snapshot(&y).await?.merge_source, Some(s5));
    Ok(())
}

#[tokio_test]
async fn opposite_direction() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let Diverged { s3, .. } = diverged(&repo).await?;
    commit(&repo, "main", async |s| {
        add_array(s, "/t", &[2, 2]).await?;
        write_chunk(s, "/t", &[0, 0], chunk_bytes(40)).await?;
        Ok(())
    })
    .await?;
    merged(&repo, "dev", "main").await?;
    let t2 = commit(&repo, "main", async |s| {
        write_chunk(s, "/b", &[0, 0], chunk_bytes(41)).await?;
        Ok(())
    })
    .await?;
    unrelated_group(&repo, "dev", "/s4").await?;

    let want = expected(&repo, &s3, "dev", "main").await?;
    let z = merged(&repo, "main", "dev").await?;
    let got = state(&repo, "dev").await?;
    assert_eq!(got, want);
    assert!(got.contains_key("/t") && got.contains_key("/s4"));
    assert_eq!(got["/b"].1.len(), 3);
    assert_eq!(repo.lookup_snapshot(&z).await?.merge_source, Some(t2));
    Ok(())
}

#[tokio_test]
async fn index_stays_current() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let def: IndexDefinition = serde_json::from_value(serde_json::json!({
        "name": "kind", "value_type": "string", "strict": false,
        "where": {"node_type": "group"},
        "pipeline": {"selector": {"attr": "/kind"}},
    }))?;
    let kind = |k: &str| group_meta(&serde_json::json!({"kind": k}));
    fork(&repo, async |s| {
        s.add_group(path("/m"), kind("x")).await?;
        s.create_index(def).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "dev", async |s| {
        for i in 0..20 {
            s.add_group(path(&format!("/d{i:02}")), kind("x")).await?;
        }
        s.update_group(&path("/m"), kind("y")).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| {
        s.add_group(path("/t"), kind("x")).await?;
        Ok(())
    })
    .await?;
    merged(&repo, "dev", "main").await?;

    let session = main_session(&repo).await?;
    let query = |v: &str| QueryExpr::Eq {
        index: "kind".to_string(),
        value: serde_json::json!(v),
    };
    let mut want: Vec<Path> = (0..20).map(|i| path(&format!("/d{i:02}"))).collect();
    want.push(path("/t"));
    assert_eq!(
        session.query(&query("x"), QueryOutput::Paths, None).await?,
        QueryResult::Paths(want)
    );
    assert_eq!(
        session.query(&query("y"), QueryOutput::Paths, None).await?,
        QueryResult::Paths(vec![path("/m")])
    );
    Ok(())
}

#[tokio_test]
async fn criss_cross_is_refused() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    fork(&repo, async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    let t1 = unrelated_group(&repo, "main", "/t1").await?;
    let s1 = unrelated_group(&repo, "dev", "/s1").await?;
    let at = |id: &SnapshotId| VersionInfo::SnapshotId(id.clone());
    repo.merge(&at(&s1), "main", MergeOptions::default()).await?;
    repo.merge(&at(&t1), "dev", MergeOptions::default()).await?;
    let (main_tip, ops) = (repo.lookup_branch("main").await?, ops_count(&repo).await?);

    let err = merge(&repo, "dev", "main").await.expect_err("criss-cross");
    let RepositoryErrorKind::MergeBaseAmbiguous { mut candidates } = err.kind else {
        panic!("MergeBaseAmbiguous expected, got {err}");
    };
    candidates.sort();
    let mut want = vec![t1, s1];
    want.sort();
    assert_eq!(candidates, want);
    assert_eq!(repo.lookup_branch("main").await?, main_tip);
    assert_eq!(ops_count(&repo).await?, ops);
    Ok(())
}

#[tokio_test]
async fn concurrent_merges_both_land() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = unrelated_group(&repo, "main", "/g").await?;
    for name in ["one", "two"] {
        repo.create_branch(name, &m).await?;
        commit(&repo, name, async |s| {
            let a = format!("/{name}");
            add_array(s, &a, &[2, 2]).await?;
            write_chunk(s, &a, &[0, 1], chunk_bytes(1)).await?;
            Ok(())
        })
        .await?;
    }
    let (one, two) =
        tokio::join!(merge(&repo, "one", "main"), merge(&repo, "two", "main"));
    let (MergeOutcome::Merged(one), MergeOutcome::Merged(two)) = (one?, two?) else {
        panic!("two merge commits expected");
    };
    let got = state(&repo, "main").await?;
    assert_eq!(got.keys().collect::<Vec<_>>(), ["/g", "/one", "/two"]);
    assert_eq!(got["/one"].1.len(), 1);
    assert_eq!(got["/two"].1.len(), 1);
    let ancestry = ancestry(&repo, "main").await?;
    assert!(ancestry[..2].contains(&one) && ancestry[..2].contains(&two), "{ancestry:?}");
    Ok(())
}

/// Commits a new group to `main` through its own repository handle when called, then
/// takes the source's side.
struct MovesTarget {
    repo: Repository,
    /// Moves `main` on every call, not only on the first.
    every_call: bool,
    /// The concurrent commits, in order.
    moved: Mutex<Vec<SnapshotId>>,
    calls: Mutex<usize>,
}

impl MovesTarget {
    async fn new(
        storage: &Arc<dyn Storage + Send + Sync>,
        every_call: bool,
    ) -> TestResult<Self> {
        let repo = Repository::open(Arc::clone(storage)).execute().await?;
        Ok(Self { repo, every_call, moved: Mutex::new(Vec::new()), calls: Mutex::new(0) })
    }

    fn calls(&self) -> usize {
        *self.calls.lock().unwrap()
    }

    fn moved(&self) -> Vec<SnapshotId> {
        self.moved.lock().unwrap().clone()
    }
}

#[async_trait]
impl MergeConflictResolver for MovesTarget {
    async fn resolve_node(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        let call = {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            *calls
        };
        if call == 1 || self.every_call {
            let mut s = self.repo.writable_session("main").await?;
            let meta = group_meta(&serde_json::json!({}));
            s.add_group(path(&format!("/concurrent{call}")), meta).await?;
            let id = s.commit("concurrent").execute().await?;
            self.moved.lock().unwrap().push(id);
        }
        Ok(NodeResolution::TakeSource)
    }
}

fn tries(resolver: &Arc<MovesTarget>, tries: u16) -> MergeOptions {
    MergeOptions {
        resolver: Some(Arc::<MovesTarget>::clone(resolver)),
        tries: NonZeroU16::new(tries).expect("positive tries"),
        ..MergeOptions::default()
    }
}

/// The target moving during an attempt starts the merge over on the new tip.
#[tokio_test]
async fn moved_target_is_merged_again() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    metadata_on_both(&repo).await?;
    let dev = state(&repo, "dev").await?;
    let resolver = Arc::new(MovesTarget::new(&storage, false).await?);
    let MergeOutcome::Merged(x) =
        repo.merge(&branch("dev"), "main", tries(&resolver, 3)).await?
    else {
        panic!("a merge commit expected");
    };
    assert_eq!(resolver.calls(), 2);
    let [moved] = resolver.moved().try_into().expect("one concurrent commit");
    assert_eq!(repo.lookup_branch("main").await?, x);
    assert_eq!(repo.lookup_snapshot(&x).await?.parent_id, Some(moved));
    let got = state(&repo, "main").await?;
    assert!(got.contains_key("/concurrent1"), "{got:?}");
    assert_eq!(got["/a"], dev["/a"]);
    Ok(())
}

/// A target that moves during every attempt fails the merge without a commit.
#[tokio_test]
async fn merge_attempts_run_out() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    metadata_on_both(&repo).await?;
    let resolver = Arc::new(MovesTarget::new(&storage, true).await?);
    let err = repo
        .merge(&branch("dev"), "main", tries(&resolver, 2))
        .await
        .expect_err("attempts exhausted");
    assert!(
        matches!(err.kind, RepositoryErrorKind::MergeAttemptsExhausted { attempts } if attempts.get() == 2),
        "{err}"
    );
    assert_eq!(resolver.calls(), 2);
    let moved = resolver.moved();
    assert_eq!(moved.len(), 2);
    assert_eq!(repo.lookup_branch("main").await?, moved[1]);
    assert_eq!(repo.lookup_snapshot(&moved[1]).await?.parent_id, Some(moved[0].clone()));
    Ok(())
}

/// A change to a branch in [`conflicts_are_reported`].
#[derive(Clone, Copy, Debug)]
enum Op {
    ArrayAttrs(&'static str, i64),
    AddGroup(&'static str),
    AddGroupWith(&'static str, i64),
    AddArray(&'static str),
    DeleteArray(&'static str),
    DeleteGroup(&'static str),
    Resize(&'static str, [u64; 2]),
    WriteChunk(&'static str, [u32; 2]),
    /// `n` chunks in row-major order of an 8-column grid, `chunk_bytes(salt + i)`.
    WriteMany(&'static str, usize),
}

/// Applies `ops` to arrays of `lens`; chunks are written with `chunk_bytes(salt)`.
async fn apply_ops(s: &mut Session, ops: &[Op], salt: usize, lens: &[u64]) -> TestResult {
    for op in ops {
        match *op {
            Op::ArrayAttrs(p, v) => {
                let meta = array_meta(lens, &serde_json::json!({"v": v}));
                s.update_array(&path(p), shape(lens), dims(), meta).await?;
            }
            Op::AddGroup(p) => {
                s.add_group(path(p), group_meta(&serde_json::json!({}))).await?;
            }
            Op::AddGroupWith(p, v) => {
                s.add_group(path(p), group_meta(&serde_json::json!({"v": v}))).await?;
            }
            Op::AddArray(p) => add_array(s, p, lens).await?,
            Op::DeleteArray(p) => s.delete_array(path(p)).await?,
            Op::DeleteGroup(p) => s.delete_group(path(p)).await?,
            Op::Resize(p, lens) => {
                let meta = array_meta(&lens, &serde_json::json!({}));
                s.update_array(&path(p), shape(&lens), dims(), meta).await?;
            }
            Op::WriteChunk(p, c) => {
                write_chunk(s, p, &c, chunk_bytes(salt)).await?;
            }
            Op::WriteMany(p, n) => {
                let cs = (0..n).map(|i| vec![(i / 8) as u32, (i % 8) as u32]);
                write_chunks(s, p, cs, salt).await?;
            }
        }
    }
    Ok(())
}

/// A name, the changes on `main`, the changes on `dev`, and the conflicts.
type ConflictCase = (&'static str, Vec<Op>, Vec<Op>, Vec<(&'static str, Cause)>);

/// Every conflict fails the merge and leaves both branches as they were.
#[tokio_test]
async fn conflicts_are_reported() -> TestResult {
    use Cause::{
        CreatedOnBoth, DeletedVsChanged, MetadataChangedOnBoth, MetadataVsChunks,
    };
    use Op::*;
    let (source, target) = (Side::Source, Side::Target);
    let cases: Vec<ConflictCase> = vec![
        (
            "metadata on both",
            vec![ArrayAttrs("/a", 1)],
            vec![ArrayAttrs("/a", 2)],
            vec![("/a", MetadataChangedOnBoth)],
        ),
        (
            "arrays created on both, one with a chunk",
            vec![AddArray("/n"), WriteChunk("/n", [0, 0])],
            vec![AddArray("/n")],
            vec![("/n", CreatedOnBoth)],
        ),
        (
            "arrays created on both with other metadata",
            vec![AddArray("/n")],
            vec![AddArray("/n"), ArrayAttrs("/n", 1)],
            vec![("/n", CreatedOnBoth)],
        ),
        (
            "a group and an array created on both",
            vec![AddArray("/n")],
            vec![AddGroup("/n"), AddGroup("/n/c")],
            vec![("/n", CreatedOnBoth)],
        ),
        (
            "the target replaces a group by an array, the source adds to it",
            vec![DeleteGroup("/g"), AddArray("/g")],
            vec![AddGroup("/g/new")],
            vec![("/g", DeletedVsChanged { deleted_by: target })],
        ),
        (
            "the source replaces a group by an array, the target adds to it",
            vec![AddGroup("/g/new")],
            vec![DeleteGroup("/g"), AddArray("/g")],
            vec![("/g", DeletedVsChanged { deleted_by: source })],
        ),
        (
            "the source replaces a changed array by a group",
            vec![ArrayAttrs("/a", 1)],
            vec![DeleteArray("/a"), AddGroup("/a"), AddGroup("/a/c")],
            vec![("/a", DeletedVsChanged { deleted_by: source })],
        ),
        (
            "the source deletes a changed array",
            vec![ArrayAttrs("/a", 1)],
            vec![DeleteArray("/a")],
            vec![("/a", DeletedVsChanged { deleted_by: source })],
        ),
        (
            "the target deletes a changed array",
            vec![DeleteArray("/a")],
            vec![ArrayAttrs("/a", 1)],
            vec![("/a", DeletedVsChanged { deleted_by: target })],
        ),
        (
            "the target deletes an array the source replaces by a group",
            vec![DeleteArray("/a")],
            vec![DeleteArray("/a"), AddGroup("/a"), AddGroup("/a/c")],
            vec![("/a", DeletedVsChanged { deleted_by: target })],
        ),
        (
            "the source deletes a group the target changed under",
            vec![AddGroup("/g/new"), WriteChunk("/g/x", [1, 1])],
            vec![DeleteGroup("/g")],
            vec![("/g", DeletedVsChanged { deleted_by: source })],
        ),
        (
            "the target deletes a group the source added to",
            vec![DeleteGroup("/g")],
            vec![AddGroup("/g/new"), AddArray("/g/new/b")],
            vec![("/g", DeletedVsChanged { deleted_by: target })],
        ),
        (
            "the source resizes, the target writes chunks",
            vec![WriteChunk("/a", [2, 2])],
            vec![Resize("/a", [2, 2])],
            vec![("/a", MetadataVsChunks { metadata_changed_by: source })],
        ),
        (
            "the target resizes, the source writes chunks",
            vec![Resize("/a", [2, 2])],
            vec![WriteChunk("/a", [2, 2])],
            vec![("/a", MetadataVsChunks { metadata_changed_by: target })],
        ),
        (
            "every conflict is listed",
            vec![ArrayAttrs("/a", 1), AddGroup("/n"), DeleteGroup("/g")],
            vec![ArrayAttrs("/a", 2), AddArray("/n"), WriteChunk("/g/x", [0, 0])],
            vec![
                ("/a", MetadataChangedOnBoth),
                ("/g", DeletedVsChanged { deleted_by: target }),
                ("/n", CreatedOnBoth),
            ],
        ),
    ];
    for (name, on_main, on_dev, want) in cases {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| {
            add_array(s, "/a", &[4, 4]).await?;
            write_chunk(s, "/a", &[0, 0], chunk_bytes(0)).await?;
            s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
            add_array(s, "/g/x", &[4, 4]).await?;
            Ok(())
        })
        .await?;
        let main_tip =
            commit(&repo, "main", async |s| apply_ops(s, &on_main, 1, &[4, 4]).await)
                .await?;
        let dev_tip =
            commit(&repo, "dev", async |s| apply_ops(s, &on_dev, 2, &[4, 4]).await)
                .await?;

        let err = merge(&repo, "dev", "main").await.expect_err(name);
        let RepositoryErrorKind::MergeFailed {
            source_snapshot,
            target_snapshot,
            conflicts,
        } = err.kind
        else {
            panic!("{name}: MergeFailed expected, got {err}");
        };
        assert_eq!((&source_snapshot, &target_snapshot), (&dev_tip, &main_tip), "{name}");
        let got: Vec<(String, Cause)> = conflicts
            .into_iter()
            .map(|c| {
                assert_eq!(c.chunks, None, "{name}");
                (c.path.to_string(), c.cause)
            })
            .collect();
        let want: Vec<(String, Cause)> =
            want.into_iter().map(|(p, c)| (p.to_string(), c)).collect();
        assert_eq!(got, want, "{name}");
        assert_eq!(repo.lookup_branch("main").await?, main_tip, "{name}");
        assert_eq!(repo.lookup_branch("dev").await?, dev_tip, "{name}");
    }
    Ok(())
}

/// The message of a failed merge shows the first 10 conflicts.
#[test]
fn merge_failed_message_is_capped() {
    let conflicts: Vec<_> = (0..12)
        .map(|i| UnresolvedConflict {
            path: path(&format!("/n{i}")),
            cause: Cause::CreatedOnBoth,
            chunks: None,
            target_moved_to: None,
            source_moved_to: None,
        })
        .collect();
    let err = RepositoryErrorKind::MergeFailed {
        source_snapshot: SnapshotId::random(),
        target_snapshot: SnapshotId::random(),
        conflicts,
    };
    let msg = err.to_string();
    assert!(
        msg.contains("left 12 conflict(s) unresolved: /n0 (CreatedOnBoth), "),
        "{msg}"
    );
    assert!(msg.contains("/n9 (CreatedOnBoth), ... and 2 more"), "{msg}");
    assert!(!msg.contains("/n10"), "{msg}");
}

/// Deletions under a group the source deleted agree with it: the target deleting the
/// same group, part of it, or an ancestor.
#[tokio_test]
async fn deletions_under_a_deleted_group_agree() -> TestResult {
    let cases: [(&str, &[&str], &[&str]); 3] = [
        ("the same group", &["/g"], &["/g"]),
        ("part of the group", &["/g/x"], &["/g"]),
        ("an ancestor", &["/g"], &["/g/h"]),
    ];
    for (name, on_main, on_dev) in cases {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        let m = fork(&repo, async |s| {
            for g in ["/g", "/g/h"] {
                s.add_group(path(g), group_meta(&serde_json::json!({}))).await?;
            }
            for a in ["/g/x", "/g/h/y"] {
                add_array(s, a, &[2, 2]).await?;
                write_chunk(s, a, &[0, 0], chunk_bytes(0)).await?;
            }
            Ok(())
        })
        .await?;
        for (on, deleted) in [("main", on_main), ("dev", on_dev)] {
            commit(&repo, on, async |s| {
                for p in deleted {
                    match *p {
                        "/g/x" => s.delete_array(path(p)).await?,
                        _ => s.delete_group(path(p)).await?,
                    }
                }
                Ok(())
            })
            .await?;
        }
        let want = expected(&repo, &m, "main", "dev").await?;
        merged(&repo, "dev", "main").await.map_err(|e| format!("{name}: {e}"))?;
        assert_eq!(state(&repo, "main").await?, want, "{name}");
        assert!(!state(&repo, "main").await?.contains_key("/g/h/y"), "{name}");
    }
    Ok(())
}

/// Groups created on both sides with equal metadata merge as one group, whose later
/// changes merge in either direction.
#[tokio_test]
async fn groups_are_identified_by_path() -> TestResult {
    for reverse in [false, true] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        unrelated_group(&repo, "main", "/m").await?;
        let m = repo.lookup_branch("main").await?;
        repo.create_branch("dev", &m).await?;
        for on in ["main", "dev"] {
            commit(&repo, on, async |s| {
                s.add_group(path("/new"), group_meta(&serde_json::json!({"n": 1})))
                    .await?;
                Ok(())
            })
            .await?;
        }
        unrelated_group(&repo, "main", "/t").await?;
        let s1 = repo.lookup_branch("dev").await?;
        merged(&repo, "dev", "main").await?;
        assert_ne!(
            node_id(&repo, "main", "/new").await?,
            node_id(&repo, "dev", "/new").await?
        );

        commit(&repo, "dev", async |s| {
            s.update_group(&path("/new"), group_meta(&serde_json::json!({"n": 2})))
                .await?;
            Ok(())
        })
        .await?;
        let (source, target) = if reverse { ("main", "dev") } else { ("dev", "main") };
        let want = expected(&repo, &s1, target, source).await?;
        merged(&repo, source, target).await?;
        let got = state(&repo, target).await?;
        assert_eq!(got, want, "reverse: {reverse}");
        assert_eq!(got["/new"].0["attributes"], serde_json::json!({"n": 2}));
        assert!(got.contains_key("/t"));
    }
    Ok(())
}

/// A group deleted and created again with the same metadata on both sides.
#[tokio_test]
async fn group_recreated_on_both_sides() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({"v": 1}))).await?;
        add_array(s, "/g/x", &[2, 2]).await?;
        Ok(())
    })
    .await?;
    for on in ["main", "dev"] {
        commit(&repo, on, async |s| {
            s.delete_group(path("/g")).await?;
            s.add_group(path("/g"), group_meta(&serde_json::json!({"v": 1}))).await?;
            Ok(())
        })
        .await?;
    }
    let want = expected(&repo, &m, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got.keys().collect::<Vec<_>>(), ["/g"]);
    Ok(())
}

/// Refs that are exactly the source's keep its placement: a later merge of a
/// metadata change only finds equal refs.
#[tokio_test]
async fn source_placement_is_kept() -> TestResult {
    for reverse in [false, true] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3_with(&storage, &small_tree_config()).await?;
        let all: Vec<Vec<u32>> = random_coords(61, 20, 20).into_iter().collect();
        let m = fork(&repo, async |s| {
            add_array(s, "/a", &[20, 20]).await?;
            write_chunks(s, "/a", all[..2].to_vec(), 0).await
        })
        .await?;
        assert!(matches!(record_at(&repo, &m, "/a").await?.refs, RecordRefs::Sparse(_)));
        let s1 = commit(&repo, "dev", async |s| {
            write_chunks(s, "/a", all[2..].to_vec(), 2).await
        })
        .await?;
        assert!(matches!(record_at(&repo, &s1, "/a").await?.refs, RecordRefs::InTree));
        let s2 = commit(&repo, "dev", async |s| {
            s.delete_chunks(&path("/a"), all[3..].iter().map(|c| coords(c))).await?;
            Ok(())
        })
        .await?;
        let in_s2 = record_at(&repo, &s2, "/a").await?;
        assert!(matches!(in_s2.refs, RecordRefs::InTree));
        let t = unrelated_group(&repo, "main", "/u").await?;
        let x = merged(&repo, "dev", "main").await?;
        let in_x = record_at(&repo, &x, "/a").await?;
        assert!(matches!(in_x.refs, RecordRefs::InTree));
        assert_source_refs(&repo, &x, &t, &s2, "/a").await?;

        // only /a's attributes change, on one side; the base is S2 both ways
        let (changes, other) = if reverse { ("main", "dev") } else { ("dev", "main") };
        commit(&repo, changes, async |s| {
            let meta = array_meta(&[20, 20], &serde_json::json!({"units": "m"}));
            s.update_array(&path("/a"), shape(&[20, 20]), dims(), meta).await?;
            Ok(())
        })
        .await?;
        unrelated_group(&repo, other, "/o").await?;
        let want = expected(&repo, &s2, other, changes).await?;
        merged(&repo, changes, other).await?;
        let got = state(&repo, other).await?;
        assert_eq!(got, want, "reverse: {reverse}");
        assert_eq!(got["/a"].0["attributes"], serde_json::json!({"units": "m"}));
        assert_eq!(got["/a"].1.len(), 3);
    }
    Ok(())
}

/// Arrays created on both sides with equal metadata and no chunks merge as the
/// source's array, which takes the source's later chunks.
#[tokio_test]
async fn empty_arrays_created_on_both_sides() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    for on in ["main", "dev"] {
        commit(&repo, on, async |s| add_array(s, "/a", &[4, 4]).await).await?;
    }
    let source_id = node_id(&repo, "dev", "/a").await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    assert_eq!(node_id(&repo, "main", "/a").await?, source_id);

    let s1 = repo.lookup_branch("dev").await?;
    commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", [vec![0, 0], vec![3, 3]], 0).await
    })
    .await?;
    let want = expected(&repo, &s1, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"].1.len(), 2);
    Ok(())
}

/// The same with an in-tree array whose chunks were all deleted.
#[tokio_test]
async fn emptied_in_tree_array_created_on_both_sides() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let m = unrelated_group(&repo, "main", "/g").await?;
    repo.create_branch("dev", &m).await?;
    commit(&repo, "main", async |s| add_array(s, "/a", &[20, 20]).await).await?;
    let written: Vec<Vec<u32>> = random_coords(100, 20, 20).into_iter().collect();
    commit(&repo, "dev", async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", written.clone(), 0).await
    })
    .await?;
    let s2 = commit(&repo, "dev", async |s| {
        s.delete_chunks(&path("/a"), written.iter().map(|c| coords(c))).await?;
        Ok(())
    })
    .await?;
    assert!(matches!(record_at(&repo, &s2, "/a").await?.refs, RecordRefs::InTree));
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    assert_eq!(node_id(&repo, "main", "/a").await?, node_id(&repo, "dev", "/a").await?);
    assert!(matches!(record_at(&repo, &x, "/a").await?.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 0);
    Ok(())
}

/// The merge commit `x` changed the target's refs of `p`: they carry the merge's
/// fresh `refs_stamp`, neither the target's nor the source's.
async fn assert_refs_written(
    repo: &Repository,
    x: &SnapshotId,
    target: &SnapshotId,
    source: &SnapshotId,
    p: &str,
) -> TestResult {
    let stamp = record_at(repo, x, p).await?.refs_stamp;
    assert!(stamp.is_some(), "{p}");
    assert_ne!(stamp, record_at(repo, target, p).await?.refs_stamp, "{p}");
    assert_ne!(stamp, record_at(repo, source, p).await?.refs_stamp, "{p}");
    Ok(())
}

/// The merge commit `x` gave `p` exactly the source's refs over other refs of the
/// target's: they carry the source's `refs_stamp` (M7).
async fn assert_source_refs(
    repo: &Repository,
    x: &SnapshotId,
    target: &SnapshotId,
    source: &SnapshotId,
    p: &str,
) -> TestResult {
    let stamp = record_at(repo, x, p).await?.refs_stamp;
    assert!(stamp.is_some(), "{p}");
    assert_ne!(stamp, record_at(repo, target, p).await?.refs_stamp, "{p}");
    assert_eq!(stamp, record_at(repo, source, p).await?.refs_stamp, "{p}");
    Ok(())
}

/// The conflicts of merging `dev` into `main`, which must fail and leave both
/// branches as they were.
pub(crate) async fn merge_conflicts(
    repo: &Repository,
) -> TestResult<Vec<UnresolvedConflict>> {
    let (main_tip, dev_tip) =
        (repo.lookup_branch("main").await?, repo.lookup_branch("dev").await?);
    let err = merge(repo, "dev", "main").await.expect_err("conflicts");
    let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
        panic!("MergeFailed expected, got {err}");
    };
    assert_eq!(repo.lookup_branch("main").await?, main_tip);
    assert_eq!(repo.lookup_branch("dev").await?, dev_tip);
    Ok(conflicts)
}

fn same_chunks(p: &str, count: u64, first: &[Vec<u32>]) -> UnresolvedConflict {
    UnresolvedConflict {
        path: path(p),
        cause: Cause::SameChunks,
        chunks: Some(ChunkConflicts {
            count,
            first: first.iter().map(|c| coords(c)).collect(),
        }),
        target_moved_to: None,
        source_moved_to: None,
    }
}

/// Small enough to be stored inline: the same bytes give the same ref.
fn inline_bytes(i: u8) -> Bytes {
    Bytes::from(vec![i; 4])
}

/// Both sides write and delete different chunks; the blended refs still fit the
/// record.
#[tokio_test]
async fn disjoint_chunks_in_record() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunks(s, "/a", [vec![0, 0], vec![1, 1]], 0).await
    })
    .await?;
    let t = commit(&repo, "main", async |s| {
        write_chunks(s, "/a", [vec![0, 1]], 10).await?;
        s.delete_chunks(&path("/a"), [coords(&[0, 0])].into_iter()).await?;
        Ok(())
    })
    .await?;
    let src = commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", [vec![1, 1], vec![2, 2]], 20).await
    })
    .await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/a").await?, [vec![0, 1], vec![1, 1], vec![2, 2]]);
    let meta = record_at(&repo, &x, "/a").await?;
    assert!(matches!(&meta.refs, RecordRefs::Sparse(r) if r.len() == 3), "{meta:?}");
    assert_refs_written(&repo, &x, &t, &src, "/a").await
}

#[tokio_test]
async fn disjoint_chunks_in_tree() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let all: Vec<Vec<u32>> = random_coords(160, 20, 20).into_iter().collect();
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", all[..100].to_vec(), 0).await
    })
    .await?;
    assert!(matches!(record_at(&repo, &m, "/a").await?.refs, RecordRefs::InTree));
    let t = commit(&repo, "main", async |s| {
        write_chunks(s, "/a", all[100..130].to_vec(), 1000).await?;
        s.delete_chunks(&path("/a"), all[..5].iter().map(|c| coords(c))).await?;
        Ok(())
    })
    .await?;
    let src = commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", all[130..].to_vec(), 2000).await?;
        write_chunks(s, "/a", all[10..15].to_vec(), 3000).await?;
        s.delete_chunks(&path("/a"), all[5..10].iter().map(|c| coords(c))).await?;
        Ok(())
    })
    .await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"].1.len(), 150);
    assert!(matches!(record_at(&repo, &x, "/a").await?.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 150);
    assert_refs_written(&repo, &x, &t, &src, "/a").await
}

/// The target's refs are in the record, the source's in the tree: the blended refs
/// go to the tree, `/a` by placement and `/c` with more changes than a record can
/// hold (256 bytes).
#[tokio_test]
async fn target_in_record_source_in_tree() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let all: Vec<Vec<u32>> = random_coords(304, 20, 20).into_iter().collect();
    let m = fork(&repo, async |s| {
        for a in ["/a", "/c"] {
            add_array(s, a, &[20, 20]).await?;
            write_chunks(s, a, all[..2].to_vec(), 0).await?;
        }
        Ok(())
    })
    .await?;
    let t = commit(&repo, "main", async |s| {
        for a in ["/a", "/c"] {
            write_chunks(s, a, all[2..4].to_vec(), 10).await?;
        }
        Ok(())
    })
    .await?;
    let src = commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", all[4..104].to_vec(), 100).await?;
        write_chunks(s, "/c", all[4..].to_vec(), 100).await
    })
    .await?;
    for a in ["/a", "/c"] {
        assert!(matches!(record_at(&repo, &t, a).await?.refs, RecordRefs::Sparse(_)));
        assert!(matches!(record_at(&repo, &src, a).await?.refs, RecordRefs::InTree));
    }
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    for a in ["/a", "/c"] {
        assert!(matches!(record_at(&repo, &x, a).await?.refs, RecordRefs::InTree), "{a}");
        assert_refs_written(&repo, &x, &t, &src, a).await?;
    }
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 104 + 304);
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/a").await?, all[..104].to_vec());
    assert_eq!(chunk_coords(&reader, "/c").await?, all);
    Ok(())
}

/// The target's refs are in the tree, the source's in the record: the result stays
/// in the tree.
#[tokio_test]
async fn target_in_tree_source_in_record() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let all: Vec<Vec<u32>> = random_coords(104, 20, 20).into_iter().collect();
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", all[..2].to_vec(), 0).await
    })
    .await?;
    let t = commit(&repo, "main", async |s| {
        write_chunks(s, "/a", all[2..102].to_vec(), 100).await
    })
    .await?;
    let src = commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", all[102..].to_vec(), 1000).await?;
        s.delete_chunks(&path("/a"), [coords(&all[0])].into_iter()).await?;
        Ok(())
    })
    .await?;
    assert!(matches!(record_at(&repo, &t, "/a").await?.refs, RecordRefs::InTree));
    assert!(matches!(record_at(&repo, &src, "/a").await?.refs, RecordRefs::Sparse(_)));
    let want = expected(&repo, &m, "main", "dev").await?;
    let x = merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    assert!(matches!(record_at(&repo, &x, "/a").await?.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 103);
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/a").await?, all[1..].to_vec());
    assert_refs_written(&repo, &x, &t, &src, "/a").await
}

#[tokio_test]
async fn same_chunk_same_bytes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunks(s, "/a", [vec![0, 0]], 0).await
    })
    .await?;
    for (on, other) in [("main", [2, 2]), ("dev", [3, 3])] {
        commit(&repo, on, async |s| {
            write_chunk(s, "/a", &[1, 1], inline_bytes(7)).await?;
            write_chunks(s, "/a", [other.to_vec()], 10).await
        })
        .await?;
    }
    let want = expected(&repo, &m, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"].1.get(&vec![1, 1]), Some(&inline_bytes(7)));
    assert_eq!(got["/a"].1.len(), 4);
    Ok(())
}

#[tokio_test]
async fn both_delete_the_same_chunk() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunks(s, "/a", [vec![0, 0], vec![1, 1]], 0).await
    })
    .await?;
    for on in ["main", "dev"] {
        commit(&repo, on, async |s| {
            s.delete_chunks(&path("/a"), [coords(&[0, 0])].into_iter()).await?;
            Ok(())
        })
        .await?;
    }
    let want = expected(&repo, &m, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/a").await?, [vec![1, 1]]);
    Ok(())
}

#[tokio_test]
async fn same_chunk_different_bytes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    fork(&repo, async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunks(s, "/a", [vec![0, 0]], 0).await
    })
    .await?;
    for (on, first) in [("main", 1), ("dev", 2)] {
        commit(&repo, on, async |s| write_chunks(s, "/a", [vec![1, 1]], first).await)
            .await?;
    }
    assert_eq!(merge_conflicts(&repo).await?, [same_chunks("/a", 1, &[vec![1, 1]])]);
    Ok(())
}

#[tokio_test]
async fn delete_against_write() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    fork(&repo, async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunks(s, "/a", [vec![0, 0], vec![1, 1]], 0).await
    })
    .await?;
    commit(&repo, "main", async |s| {
        s.delete_chunks(&path("/a"), [coords(&[0, 0])].into_iter()).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "dev", async |s| write_chunks(s, "/a", [vec![0, 0]], 10).await).await?;
    assert_eq!(merge_conflicts(&repo).await?, [same_chunks("/a", 1, &[vec![0, 0]])]);
    Ok(())
}

#[tokio_test]
async fn many_collisions() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let colliding: Vec<Vec<u32>> = random_coords(25, 20, 20).into_iter().collect();
    let others: Vec<Vec<u32>> = random_coords(60, 20, 20)
        .into_iter()
        .filter(|c| !colliding.contains(c))
        .collect();
    fork(&repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", others.clone(), 0).await
    })
    .await?;
    for (on, first) in [("main", 1000), ("dev", 2000)] {
        commit(&repo, on, async |s| {
            write_chunks(s, "/a", colliding.clone(), first).await
        })
        .await?;
    }
    assert_eq!(
        merge_conflicts(&repo).await?,
        [same_chunks("/a", 25, &colliding[..ChunkConflicts::MAX_FIRST])]
    );
    Ok(())
}

/// Collisions are found also when the merge already has node conflicts.
#[tokio_test]
async fn collisions_with_node_conflicts() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    fork(&repo, async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        s.add_group(path("/g"), group_meta(&serde_json::json!({"v": 1}))).await?;
        Ok(())
    })
    .await?;
    for (on, v) in [("main", 1), ("dev", 2)] {
        commit(&repo, on, async |s| {
            write_chunks(s, "/a", [vec![1, 1]], v).await?;
            s.update_group(&path("/g"), group_meta(&serde_json::json!({"v": v + 1})))
                .await?;
            Ok(())
        })
        .await?;
    }
    let metadata = UnresolvedConflict {
        path: path("/g"),
        cause: Cause::MetadataChangedOnBoth,
        chunks: None,
        target_moved_to: None,
        source_moved_to: None,
    };
    assert_eq!(
        merge_conflicts(&repo).await?,
        [same_chunks("/a", 1, &[vec![1, 1]]), metadata]
    );
    Ok(())
}

#[tokio_test]
async fn chunks_and_unrelated_metadata() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunks(s, "/a", [vec![0, 0]], 0).await?;
        s.add_group(path("/g"), group_meta(&serde_json::json!({"v": 1}))).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| write_chunks(s, "/a", [vec![1, 1]], 1).await).await?;
    commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", [vec![2, 2]], 2).await?;
        s.update_group(&path("/g"), group_meta(&serde_json::json!({"v": 2}))).await?;
        Ok(())
    })
    .await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"].1.len(), 3);
    assert_eq!(got["/g"].0["attributes"], serde_json::json!({"v": 2}));
    Ok(())
}

/// Rule 8 with rule 5's clean cases: both sides replaced array `/a` by the same
/// group, and either side may add a child to it.
#[tokio_test]
async fn both_replace_an_array_by_equal_groups() -> TestResult {
    for adds_child in [None, Some("dev"), Some("main")] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        let m = fork(&repo, async |s| {
            add_array(s, "/a", &[4, 4]).await?;
            write_chunks(s, "/a", [vec![0, 0]], 0).await
        })
        .await?;
        for on in ["main", "dev"] {
            commit(&repo, on, async |s| {
                s.delete_array(path("/a")).await?;
                s.add_group(path("/a"), group_meta(&serde_json::json!({"k": 1}))).await?;
                if adds_child == Some(on) {
                    s.add_group(path("/a/x"), group_meta(&serde_json::json!({}))).await?;
                }
                Ok(())
            })
            .await?;
        }
        let want = expected(&repo, &m, "main", "dev").await?;
        merged(&repo, "dev", "main").await.map_err(|e| format!("{adds_child:?}: {e}"))?;
        let got = state(&repo, "main").await?;
        assert_eq!(got, want, "{adds_child:?}");
        assert_eq!(got["/a"].0["node_type"], "group");
        assert_eq!(got.contains_key("/a/x"), adds_child.is_some(), "{adds_child:?}");
    }
    Ok(())
}

/// Rule 8 with rule 5's clean cases: both sides replaced group `/g` by an equal
/// array without chunks; the source's array is taken.
#[tokio_test]
async fn both_replace_a_group_by_equal_refless_arrays() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    for on in ["main", "dev"] {
        commit(&repo, on, async |s| {
            s.delete_group(path("/g")).await?;
            add_array(s, "/g", &[4, 4]).await
        })
        .await?;
    }
    let source_id = node_id(&repo, "dev", "/g").await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);
    assert_eq!(node_id(&repo, "main", "/g").await?, source_id);
    Ok(())
}

/// Refs of a `ThreeWay` merge that are exactly the source's keep its placement: a
/// later merge of a metadata change of the source is clean.
#[tokio_test]
async fn three_way_refs_equal_to_the_source() -> TestResult {
    for in_tree in [true, false] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3_with(&storage, &small_tree_config()).await?;
        let (lens, written): ([u64; 2], Vec<Vec<u32>>) = if in_tree {
            ([20, 20], random_coords(100, 20, 20).into_iter().collect())
        } else {
            ([4, 4], vec![vec![0, 0], vec![1, 1], vec![2, 2]])
        };
        let m = fork(&repo, async |s| {
            add_array(s, "/a", &lens).await?;
            write_chunks(s, "/a", written.clone(), 0).await
        })
        .await?;
        let placed = record_at(&repo, &m, "/a").await?.refs;
        assert_eq!(matches!(placed, RecordRefs::InTree), in_tree);
        let t = commit(&repo, "main", async |s| {
            s.delete_chunks(&path("/a"), [coords(&written[0])].into_iter()).await?;
            Ok(())
        })
        .await?;
        let s1 = commit(&repo, "dev", async |s| {
            s.delete_chunks(&path("/a"), written[..2].iter().map(|c| coords(c))).await?;
            Ok(())
        })
        .await?;
        let x = merged(&repo, "dev", "main").await?;
        let (in_x, in_s1) =
            (record_at(&repo, &x, "/a").await?, record_at(&repo, &s1, "/a").await?);
        if in_tree {
            // the source's placement either way: not walked again for its stamp
            assert_refs_written(&repo, &x, &t, &s1, "/a").await?;
            assert!(matches!(in_x.refs, RecordRefs::InTree));
        } else {
            assert_source_refs(&repo, &x, &t, &s1, "/a").await?;
            assert_eq!(in_x.refs, in_s1.refs);
        }
        let reader = main_session(&repo).await?;
        assert_eq!(chunk_coords(&reader, "/a").await?, written[2..].to_vec());

        commit(&repo, "dev", async |s| {
            let meta = array_meta(&lens, &serde_json::json!({"units": "m"}));
            s.update_array(&path("/a"), shape(&lens), dims(), meta).await?;
            Ok(())
        })
        .await?;
        let want = expected(&repo, &s1, "main", "dev").await?;
        merged(&repo, "dev", "main")
            .await
            .map_err(|e| format!("in tree: {in_tree}: {e}"))?;
        let got = state(&repo, "main").await?;
        assert_eq!(got, want, "in tree: {in_tree}");
        assert_eq!(got["/a"].0["attributes"], serde_json::json!({"units": "m"}));
    }
    Ok(())
}

/// What the side without the cancelling chunk ops does to `/a`.
#[derive(Clone, Copy, Debug)]
enum OtherChange {
    Attributes,
    Delete,
}

/// Chunk ops that cancel out in one commit on an in-tree array (a chunk written and
/// deleted, or written again with its own bytes) renew its stamp, so the node diff
/// sees it, but don't change its refs: the other side's attribute change or delete
/// of the array merges cleanly, both ways.
#[tokio_test]
async fn cancelling_chunk_ops_change_no_refs() -> TestResult {
    for rewrite in [false, true] {
        for other in [OtherChange::Attributes, OtherChange::Delete] {
            for cancels_on in ["dev", "main"] {
                let case =
                    format!("rewrite {rewrite}, {other:?}, cancels on {cancels_on}");
                let storage = new_in_memory_storage().await?;
                let repo = create_v3_with(&storage, &small_tree_config()).await?;
                let all: Vec<Vec<u32>> = random_coords(41, 20, 20).into_iter().collect();
                let m = fork(&repo, async |s| {
                    add_array(s, "/a", &[20, 20]).await?;
                    for (i, c) in all[..40].iter().enumerate() {
                        write_chunk(s, "/a", c, inline_bytes(i as u8)).await?;
                    }
                    Ok(())
                })
                .await?;
                let in_m = record_at(&repo, &m, "/a").await?;
                assert!(matches!(in_m.refs, RecordRefs::InTree));
                let c = commit(&repo, cancels_on, async |s| {
                    if rewrite {
                        write_chunk(s, "/a", &all[0], inline_bytes(0)).await?;
                    } else {
                        write_chunk(s, "/a", &all[40], inline_bytes(100)).await?;
                        s.delete_chunks(&path("/a"), [coords(&all[40])].into_iter())
                            .await?;
                    }
                    s.add_group(path("/u"), group_meta(&serde_json::json!({}))).await?;
                    Ok(())
                })
                .await?;
                let in_c = record_at(&repo, &c, "/a").await?;
                assert_ne!(in_c.refs_stamp, in_m.refs_stamp, "{case}");
                let other_side = if cancels_on == "dev" { "main" } else { "dev" };
                commit(&repo, other_side, async |s| match other {
                    OtherChange::Attributes => {
                        let meta = array_meta(&[20, 20], &serde_json::json!({"k": 1}));
                        s.update_array(&path("/a"), shape(&[20, 20]), dims(), meta)
                            .await?;
                        Ok(())
                    }
                    OtherChange::Delete => {
                        s.delete_array(path("/a")).await?;
                        Ok(())
                    }
                })
                .await?;
                let want = expected(&repo, &m, "main", "dev").await?;
                merged(&repo, "dev", "main").await.map_err(|e| format!("{case}: {e}"))?;
                let got = state(&repo, "main").await?;
                assert_eq!(got, want, "{case}");
                match other {
                    OtherChange::Attributes => {
                        assert_eq!(
                            got["/a"].0["attributes"],
                            serde_json::json!({"k": 1})
                        );
                        assert_eq!(got["/a"].1.len(), 40, "{case}");
                    }
                    OtherChange::Delete => assert!(!got.contains_key("/a"), "{case}"),
                }
            }
        }
    }
    Ok(())
}

/// Small enough to be stored inline, distinct per `i`.
fn small_bytes(i: usize) -> Bytes {
    Bytes::from(format!("{i:07}"))
}

/// More source changes than one lookup of the target's refs (4096 coordinates), with
/// the target's change past the first lookup: a collision, or the same change.
#[tokio_test]
async fn changes_past_the_first_lookup() -> TestResult {
    let at = |i: usize| vec![(i / 100) as u32, (i % 100) as u32];
    for collide in [true, false] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        let m = fork(&repo, async |s| {
            add_array(s, "/a", &[100, 100]).await?;
            write_chunk(s, "/a", &[99, 99], small_bytes(9999)).await?;
            Ok(())
        })
        .await?;
        commit(&repo, "dev", async |s| {
            for i in 0..5000 {
                write_chunk(s, "/a", &at(i), small_bytes(i)).await?;
            }
            Ok(())
        })
        .await?;
        commit(&repo, "main", async |s| {
            let bytes = if collide { small_bytes(100_000) } else { small_bytes(4500) };
            write_chunk(s, "/a", &at(4500), bytes).await?;
            write_chunk(s, "/a", &[99, 98], small_bytes(9998)).await?;
            Ok(())
        })
        .await?;
        if collide {
            assert_eq!(
                merge_conflicts(&repo).await?,
                [same_chunks("/a", 1, &[at(4500)])]
            );
        } else {
            let want = expected(&repo, &m, "main", "dev").await?;
            merged(&repo, "dev", "main").await?;
            let got = state(&repo, "main").await?;
            assert_eq!(got, want);
            assert_eq!(got["/a"].1.len(), 5002);
        }
    }
    Ok(())
}

/// Both sides resize `/a` the same way and write different chunks in the new grid.
#[tokio_test]
async fn both_resize_equally_and_write_chunks() -> TestResult {
    type Case = ([u64; 2], [u32; 2], [u32; 2], &'static [[u32; 2]]);
    let cases: [Case; 2] = [
        ([2, 2], [0, 1], [1, 0], &[[0, 0], [0, 1], [1, 0]]),
        ([6, 6], [5, 5], [4, 4], &[[0, 0], [3, 3], [4, 4], [5, 5]]),
    ];
    for (lens, on_main, on_dev, want_coords) in cases {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        let m = fork(&repo, async |s| {
            add_array(s, "/a", &[4, 4]).await?;
            write_chunks(s, "/a", [vec![0, 0], vec![3, 3]], 0).await
        })
        .await?;
        for (on, c, first) in [("main", on_main, 10), ("dev", on_dev, 20)] {
            commit(&repo, on, async |s| {
                let meta = array_meta(&lens, &serde_json::json!({}));
                s.update_array(&path("/a"), shape(&lens), dims(), meta).await?;
                write_chunks(s, "/a", [c.to_vec()], first).await
            })
            .await?;
        }
        let want = expected(&repo, &m, "main", "dev").await?;
        merged(&repo, "dev", "main").await?;
        assert_eq!(state(&repo, "main").await?, want, "{lens:?}");
        let reader = main_session(&repo).await?;
        let want_coords: Vec<Vec<u32>> = want_coords.iter().map(|c| c.to_vec()).collect();
        assert_eq!(chunk_coords(&reader, "/a").await?, want_coords, "{lens:?}");
    }
    Ok(())
}

// Conflict resolutions

#[derive(Clone, Debug, PartialEq)]
enum Call {
    Node(String, Cause),
    Metadata(String, Cause),
    Chunks(String),
    Chunk(String, Vec<u32>),
}

type NodeAnswer =
    Box<dyn Fn(&NodeConflict<'_>) -> SolverResult<NodeResolution> + Send + Sync>;
type MetadataAnswer =
    Box<dyn Fn(&MetadataConflict<'_>) -> SolverResult<MetadataResolution> + Send + Sync>;
/// The answer to the `i`th `resolve_chunk` call.
type ChunkAnswer = Box<dyn Fn(usize) -> ChunkResolution + Send + Sync>;

/// A resolver that records every call and answers from the closures of each layer.
struct Scripted {
    node: NodeAnswer,
    metadata: MetadataAnswer,
    chunks: ChunksResolution,
    /// The collisions `resolve_chunks` reads; `None`: all of them.
    reads: Option<usize>,
    chunk: ChunkAnswer,
    calls: Mutex<Vec<Call>>,
    read: Mutex<Vec<ChunkCollision>>,
}

impl Default for Scripted {
    fn default() -> Self {
        Self {
            node: Box::new(|_| Ok(NodeResolution::Inspect)),
            metadata: Box::new(|_| Ok(MetadataResolution::Fail)),
            chunks: ChunksResolution::Fail,
            reads: Some(0),
            chunk: Box::new(|_| ChunkResolution::Fail),
            calls: Mutex::new(Vec::new()),
            read: Mutex::new(Vec::new()),
        }
    }
}

impl Scripted {
    fn node(answer: NodeResolution) -> Self {
        Self { node: Box::new(move |_| Ok(answer)), ..Self::default() }
    }

    fn metadata(
        answer: impl Fn(&MetadataConflict<'_>) -> MetadataResolution + Send + Sync + 'static,
    ) -> Self {
        Self { metadata: Box::new(move |c| Ok(answer(c))), ..Self::default() }
    }

    fn chunks(answer: ChunksResolution) -> Self {
        Self { chunks: answer, ..Self::default() }
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    fn record(&self, call: Call) {
        self.calls.lock().unwrap().push(call);
    }
}

#[async_trait]
impl MergeConflictResolver for Scripted {
    async fn resolve_node(
        &self,
        _ctx: &SolverContext<'_>,
        conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        self.record(Call::Node(conflict.path.to_string(), conflict.cause));
        (self.node)(conflict)
    }

    async fn resolve_metadata(
        &self,
        _ctx: &SolverContext<'_>,
        conflict: &MetadataConflict<'_>,
    ) -> SolverResult<MetadataResolution> {
        self.record(Call::Metadata(conflict.path.to_string(), conflict.cause));
        (self.metadata)(conflict)
    }

    async fn resolve_chunks(
        &self,
        _ctx: &SolverContext<'_>,
        mut conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        self.record(Call::Chunks(conflict.path.to_string()));
        let mut read = Vec::new();
        while self.reads.is_none_or(|n| read.len() < n) {
            match conflict.collisions.try_next().await? {
                Some(c) => read.push(c),
                None => break,
            }
        }
        self.read.lock().unwrap().extend(read);
        Ok(self.chunks)
    }

    async fn resolve_chunk(
        &self,
        _ctx: &SolverContext<'_>,
        array: &ArrayRef<'_>,
        collision: &ChunkCollision,
    ) -> SolverResult<ChunkResolution> {
        let i = {
            let mut calls = self.calls.lock().unwrap();
            let i = calls.iter().filter(|c| matches!(c, Call::Chunk(..))).count();
            calls.push(Call::Chunk(array.path.to_string(), collision.coords.0.clone()));
            i
        };
        Ok((self.chunk)(i))
    }
}

async fn merge_with(
    repo: &Repository,
    resolver: Arc<dyn MergeConflictResolver>,
) -> RepositoryResult<MergeOutcome> {
    let options = MergeOptions { resolver: Some(resolver), ..MergeOptions::default() };
    repo.merge(&branch("dev"), "main", options).await
}

/// Merges `dev` into `main` with `resolver`, which must resolve everything.
async fn resolved(repo: &Repository, resolver: &Arc<Scripted>) -> TestResult<SnapshotId> {
    match merge_with(repo, Arc::<Scripted>::clone(resolver)).await? {
        MergeOutcome::Merged(id) => Ok(id),
        other => panic!("a merge commit expected, got {other:?}"),
    }
}

/// `m` with `attributes` replaced.
fn with_attributes(m: &NodeMetadata, attributes: serde_json::Value) -> NodeMetadata {
    let mut doc = json(&m.zarr_json);
    doc["attributes"] = attributes;
    NodeMetadata {
        zarr_json: Bytes::from(serde_json::to_vec(&doc).unwrap()),
        ..m.clone()
    }
}

/// The replacement metadata of the tests: the target's (else the source's) metadata
/// with attributes `{"r": 1}`.
fn replacement(c: &MetadataConflict<'_>) -> MetadataResolution {
    let m = c.target.or(c.source).expect("a side with the node");
    MetadataResolution::Replace(with_attributes(m, serde_json::json!({"r": 1})))
}

#[derive(Clone, Copy, Debug)]
enum Side2 {
    Main,
    Dev,
}

/// The state a resolution must give.
#[derive(Clone, Copy, Debug)]
enum Want {
    /// `main` as it was.
    Main,
    /// `dev`'s state.
    Dev,
    /// `main` with the node's metadata of that branch, or `Replaced` metadata, and
    /// the chunks of both sides merged.
    Blend(Option<Side2>),
    /// That branch's state with the node's attributes `{"r": 1}`.
    Replaced(Side2),
    /// The conflict left unresolved; the metadata layer isn't asked.
    Unresolved,
}

/// The node's chunks of `main` and `dev` merged against the base.
fn blend_chunks(
    base: &State,
    main: &State,
    dev: &State,
    p: &str,
) -> BTreeMap<Vec<u32>, Bytes> {
    let no_chunks = BTreeMap::new();
    let b = base.get(p).map_or(&no_chunks, |n| &n.1);
    let (t, s) = (&main[p].1, &dev[p].1);
    let mut out = t.clone();
    for c in b.keys().chain(s.keys()) {
        if s.get(c) != b.get(c) {
            match s.get(c) {
                Some(bytes) => out.insert(c.clone(), bytes.clone()),
                None => out.remove(c),
            };
        }
    }
    out
}

fn with_r(mut state: State, p: &str) -> State {
    let node = state.get_mut(p).expect(p);
    node.0["attributes"] = serde_json::json!({"r": 1});
    state
}

/// The columns of [`resolutions_table`]: the answer, and whether it's the metadata
/// layer's (after `Inspect`).
#[derive(Clone, Copy, Debug)]
enum Column {
    NodeTarget,
    NodeSource,
    MetadataTarget,
    MetadataSource,
    MetadataReplace,
}

const COLUMNS: [Column; 5] = [
    Column::NodeTarget,
    Column::NodeSource,
    Column::MetadataTarget,
    Column::MetadataSource,
    Column::MetadataReplace,
];

fn scripted(column: Column) -> Scripted {
    match column {
        Column::NodeTarget => Scripted::node(NodeResolution::TakeTarget),
        Column::NodeSource => Scripted::node(NodeResolution::TakeSource),
        Column::MetadataTarget => Scripted::metadata(|_| MetadataResolution::TakeTarget),
        Column::MetadataSource => Scripted::metadata(|_| MetadataResolution::TakeSource),
        Column::MetadataReplace => Scripted::metadata(replacement),
    }
}

/// A name, the changes on `main` and on `dev`, the conflict, and the state each
/// column must give (`None`: the layer isn't asked for this cause).
type Row = (&'static str, Vec<Op>, Vec<Op>, (&'static str, Cause), [Option<Want>; 5]);

/// `/a`, `/g` and `/g/x` of 8×8; in the tree, `/a` and `/g/x` have 40 chunks each.
async fn table_base(repo: &Repository, in_tree: bool) -> TestResult<SnapshotId> {
    let all: Vec<Vec<u32>> = random_coords(40, 8, 8).into_iter().collect();
    fork(repo, async |s| {
        add_array(s, "/a", &[8, 8]).await?;
        s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
        add_array(s, "/g/x", &[8, 8]).await?;
        if in_tree {
            write_chunks(s, "/a", all.clone(), 0).await?;
            write_chunks(s, "/g/x", all.clone(), 100).await
        } else {
            write_chunk(s, "/a", &[0, 0], chunk_bytes(0)).await?;
            Ok(())
        }
    })
    .await
}

/// Every row and column of the resolutions table: the resulting state of `main`, and
/// the resolver's calls.
#[tokio_test]
async fn resolutions_table() -> TestResult {
    use Cause::{
        CreatedOnBoth, DeletedVsChanged, MetadataChangedOnBoth, MetadataVsChunks,
        SameChunks,
    };
    use Op::*;
    use Side2::{Dev, Main};
    use Want::{Blend, Replaced, Unresolved};
    let (source, target) = (Side::Source, Side::Target);
    let metadata_wants = [
        Some(Want::Main),
        Some(Want::Dev),
        Some(Blend(Some(Main))),
        Some(Blend(Some(Dev))),
        Some(Blend(None)),
    ];
    // F6: the metadata layer would decide the chunks too
    let unresolved = [
        Some(Want::Main),
        Some(Want::Dev),
        Some(Unresolved),
        Some(Unresolved),
        Some(Unresolved),
    ];
    for in_tree in [false, true] {
        let many = if in_tree { 40 } else { 1 };
        let rows: Vec<Row> = vec![
            (
                "metadata on both",
                vec![ArrayAttrs("/a", 1), WriteChunk("/a", [2, 2])],
                vec![ArrayAttrs("/a", 2), WriteChunk("/a", [3, 3])],
                ("/a", MetadataChangedOnBoth),
                metadata_wants,
            ),
            (
                "the source's metadata against chunks",
                vec![WriteChunk("/a", [2, 2])],
                vec![ArrayAttrs("/a", 2)],
                ("/a", MetadataVsChunks { metadata_changed_by: source }),
                metadata_wants,
            ),
            (
                "the target's metadata against chunks",
                vec![ArrayAttrs("/a", 1)],
                vec![WriteChunk("/a", [3, 3])],
                ("/a", MetadataVsChunks { metadata_changed_by: target }),
                metadata_wants,
            ),
            (
                "arrays created on both",
                vec![AddArray("/n"), WriteMany("/n", many)],
                vec![AddArray("/n"), WriteMany("/n", many)],
                ("/n", CreatedOnBoth),
                unresolved,
            ),
            (
                "groups created on both",
                vec![AddGroupWith("/n", 1)],
                vec![AddGroupWith("/n", 2)],
                ("/n", CreatedOnBoth),
                [
                    Some(Want::Main),
                    Some(Want::Dev),
                    Some(Want::Main),
                    Some(Want::Dev),
                    Some(Replaced(Main)),
                ],
            ),
            (
                "the source deletes a changed array",
                vec![ArrayAttrs("/a", 1), WriteChunk("/a", [2, 2])],
                vec![DeleteArray("/a")],
                ("/a", DeletedVsChanged { deleted_by: source }),
                unresolved,
            ),
            (
                "the source deletes a group the target changed under",
                vec![AddGroup("/g/new"), WriteChunk("/g/x", [1, 1])],
                vec![DeleteGroup("/g")],
                ("/g", DeletedVsChanged { deleted_by: source }),
                unresolved,
            ),
            (
                "the target deletes a changed array",
                vec![DeleteArray("/a")],
                vec![ArrayAttrs("/a", 1), WriteChunk("/a", [2, 2])],
                ("/a", DeletedVsChanged { deleted_by: target }),
                unresolved,
            ),
            (
                "the target deletes a group the source added to",
                vec![DeleteGroup("/g")],
                vec![
                    AddGroup("/g/new"),
                    AddArray("/g/new/b"),
                    WriteChunk("/g/x", [1, 1]),
                ],
                ("/g", DeletedVsChanged { deleted_by: target }),
                unresolved,
            ),
            (
                "the same chunks",
                vec![WriteChunk("/a", [1, 1]), WriteChunk("/a", [2, 2])],
                vec![WriteChunk("/a", [1, 1]), WriteChunk("/a", [3, 3])],
                ("/a", SameChunks),
                [Some(Want::Main), Some(Want::Dev), None, None, None],
            ),
            (
                "the target replaces an array by a group with a child, the source deletes it",
                vec![DeleteArray("/a"), AddGroup("/a"), AddGroup("/a/c")],
                vec![DeleteArray("/a")],
                ("/a", DeletedVsChanged { deleted_by: source }),
                unresolved,
            ),
            (
                "the source replaces an array by a group with a child, the target deletes it",
                vec![DeleteArray("/a")],
                vec![DeleteArray("/a"), AddGroup("/a"), AddGroup("/a/c")],
                ("/a", DeletedVsChanged { deleted_by: target }),
                unresolved,
            ),
            (
                "the source replaces a changed array by another array",
                vec![ArrayAttrs("/a", 1)],
                vec![DeleteArray("/a"), AddArray("/a"), WriteMany("/a", many)],
                ("/a", DeletedVsChanged { deleted_by: source }),
                unresolved,
            ),
            (
                "the source replaces a changed array by a group",
                vec![ArrayAttrs("/a", 1)],
                vec![DeleteArray("/a"), AddGroup("/a"), AddGroup("/a/c")],
                ("/a", DeletedVsChanged { deleted_by: source }),
                unresolved,
            ),
            (
                "the source replaces a group by an array, the target adds to it",
                vec![AddGroup("/g/new")],
                vec![DeleteGroup("/g"), AddArray("/g"), WriteMany("/g", many)],
                ("/g", DeletedVsChanged { deleted_by: source }),
                unresolved,
            ),
            (
                "an array and a group created on both",
                vec![AddArray("/n"), WriteMany("/n", many)],
                vec![AddGroup("/n"), AddGroup("/n/c")],
                ("/n", CreatedOnBoth),
                unresolved,
            ),
            (
                "a group and an array created on both",
                vec![AddGroup("/n"), AddGroup("/n/c")],
                vec![AddArray("/n"), WriteMany("/n", many)],
                ("/n", CreatedOnBoth),
                unresolved,
            ),
        ];
        for (name, on_main, on_dev, (p, cause), wants) in &rows {
            for (column, want) in COLUMNS.into_iter().zip(wants) {
                let Some(want) = *want else { continue };
                let case = format!("{name}, {column:?}, in tree: {in_tree}");
                let storage = new_in_memory_storage().await?;
                let repo = if in_tree {
                    create_v3_with(&storage, &small_tree_config()).await?
                } else {
                    create_v3(&storage).await?
                };
                let m = table_base(&repo, in_tree).await?;
                let t = commit(&repo, "main", async |s| {
                    apply_ops(s, on_main, 1, &[8, 8]).await
                })
                .await?;
                let src = commit(&repo, "dev", async |s| {
                    apply_ops(s, on_dev, 2, &[8, 8]).await
                })
                .await?;
                let (base, main, dev) = (
                    snapshot_state(&repo, &m).await?,
                    state(&repo, "main").await?,
                    state(&repo, "dev").await?,
                );
                let resolver = Arc::new(scripted(column));
                let mut want_calls = vec![Call::Node(p.to_string(), *cause)];
                if matches!(
                    column,
                    Column::MetadataTarget
                        | Column::MetadataSource
                        | Column::MetadataReplace
                ) && !matches!(want, Unresolved)
                {
                    want_calls.push(Call::Metadata(p.to_string(), *cause));
                }

                if let Unresolved = want {
                    let err = merge_with(&repo, Arc::<Scripted>::clone(&resolver))
                        .await
                        .expect_err(&case);
                    let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind
                    else {
                        panic!("{case}: MergeFailed expected, got {err}");
                    };
                    let unresolved = UnresolvedConflict {
                        path: path(p),
                        cause: *cause,
                        chunks: None,
                        target_moved_to: None,
                        source_moved_to: None,
                    };
                    assert_eq!(conflicts, [unresolved], "{case}");
                    assert_eq!(repo.lookup_branch("main").await?, t, "{case}");
                    assert_eq!(resolver.calls(), want_calls, "{case}");
                    continue;
                }
                let x = resolved(&repo, &resolver)
                    .await
                    .map_err(|e| format!("{case}: {e}"))?;
                let wanted = match want {
                    Want::Main => main.clone(),
                    Want::Dev => dev.clone(),
                    Blend(from) => {
                        let mut out = main.clone();
                        let doc = match from {
                            Some(Main) => main[*p].0.clone(),
                            Some(Dev) => dev[*p].0.clone(),
                            None => with_r(main.clone(), p)[*p].0.clone(),
                        };
                        out.insert(
                            p.to_string(),
                            (doc, blend_chunks(&base, &main, &dev, p)),
                        );
                        out
                    }
                    Replaced(Main) => with_r(main.clone(), p),
                    Replaced(Dev) => with_r(dev.clone(), p),
                    Unresolved => unreachable!(),
                };
                assert_eq!(state(&repo, "main").await?, wanted, "{case}");
                assert_eq!(resolver.calls(), want_calls, "{case}");
                // no refs left behind, none missing
                match want {
                    Want::Main => assert_eq!(
                        chunk_refs_entries(&repo, &x).await?,
                        chunk_refs_entries(&repo, &t).await?,
                        "{case}"
                    ),
                    Want::Dev => assert_eq!(
                        chunk_refs_entries(&repo, &x).await?,
                        chunk_refs_entries(&repo, &src).await?,
                        "{case}"
                    ),
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

/// `/a` in the tree with chunks written on both sides: 20 on `main`, 20 on `dev`,
/// 5 of them at the same coordinates with different bytes, 3 of those in the base.
struct Colliding {
    m: SnapshotId,
    colliding: Vec<Vec<u32>>,
}

async fn colliding(repo: &Repository) -> TestResult<Colliding> {
    let all: Vec<Vec<u32>> = random_coords(75, 20, 20).into_iter().collect();
    let m = fork(repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", all[..48].to_vec(), 0).await
    })
    .await?;
    commit(repo, "main", async |s| {
        write_chunks(s, "/a", all[30..50].to_vec(), 1000).await
    })
    .await?;
    commit(repo, "dev", async |s| {
        write_chunks(s, "/a", all[45..65].to_vec(), 2000).await
    })
    .await?;
    Ok(Colliding { m, colliding: all[45..50].to_vec() })
}

/// The merged state of [`colliding`] where the `i`th collision takes `dev`'s bytes
/// when `from_dev(i)`.
async fn colliding_state(
    repo: &Repository,
    c: &Colliding,
    from_dev: impl Fn(usize) -> bool,
) -> TestResult<State> {
    let (base, mut main, dev) = (
        snapshot_state(repo, &c.m).await?,
        state(repo, "main").await?,
        state(repo, "dev").await?,
    );
    let mut chunks = main["/a"].1.clone();
    for (coords, bytes) in &dev["/a"].1 {
        let i = c.colliding.iter().position(|x| x == coords);
        let changed = base["/a"].1.get(coords) != Some(bytes);
        if changed && i.is_none_or(&from_dev) {
            chunks.insert(coords.clone(), bytes.clone());
        }
    }
    main.get_mut("/a").expect("/a").1 = chunks;
    Ok(main)
}

#[tokio_test]
async fn chunks_take_target() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let c = colliding(&repo).await?;
    let want = colliding_state(&repo, &c, |_| false).await?;
    let resolver = Arc::new(Scripted::chunks(ChunksResolution::TakeTarget));
    resolved(&repo, &resolver).await?;
    assert_eq!(state(&repo, "main").await?, want);
    assert_eq!(
        resolver.calls(),
        [Call::Node("/a".to_string(), Cause::SameChunks), Call::Chunks("/a".to_string())]
    );
    Ok(())
}

#[tokio_test]
async fn chunks_take_source() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let c = colliding(&repo).await?;
    let want = colliding_state(&repo, &c, |_| true).await?;
    let resolver = Arc::new(Scripted::chunks(ChunksResolution::TakeSource));
    resolved(&repo, &resolver).await?;
    assert_eq!(state(&repo, "main").await?, want);
    assert_eq!(
        resolver.calls(),
        [Call::Node("/a".to_string(), Cause::SameChunks), Call::Chunks("/a".to_string())]
    );
    Ok(())
}

/// `TakeSource` for collisions that are all the target changed: the refs are exactly
/// the source's and keep its placement.
#[tokio_test]
async fn chunks_take_source_of_every_target_change() -> TestResult {
    for in_tree in [false, true] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3_with(&storage, &small_tree_config()).await?;
        let all: Vec<Vec<u32>> = random_coords(43, 20, 20).into_iter().collect();
        let n = if in_tree { 40 } else { 1 };
        fork(&repo, async |s| {
            add_array(s, "/a", &[20, 20]).await?;
            write_chunks(s, "/a", all[..n].to_vec(), 0).await
        })
        .await?;
        let t = commit(&repo, "main", async |s| {
            write_chunks(s, "/a", [all[41].clone()], 100).await
        })
        .await?;
        let src = commit(&repo, "dev", async |s| {
            write_chunks(s, "/a", all[41..43].to_vec(), 200).await
        })
        .await?;
        let dev = state(&repo, "dev").await?;
        let resolver = Arc::new(Scripted::chunks(ChunksResolution::TakeSource));
        let x = resolved(&repo, &resolver).await?;
        assert_eq!(state(&repo, "main").await?, dev, "in tree: {in_tree}");
        let (in_x, in_src) =
            (record_at(&repo, &x, "/a").await?, record_at(&repo, &src, "/a").await?);
        if in_tree {
            assert_refs_written(&repo, &x, &t, &src, "/a").await?;
        } else {
            assert_source_refs(&repo, &x, &t, &src, "/a").await?;
        }
        assert_eq!(matches!(in_x.refs, RecordRefs::InTree), in_tree);
        if !in_tree {
            assert_eq!(in_x.refs, in_src.refs);
        }
    }
    Ok(())
}

/// Chunk by chunk, alternating: the target's for the even calls, the source's for
/// the odd ones.
#[tokio_test]
async fn chunks_per_chunk() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let c = colliding(&repo).await?;
    let want = colliding_state(&repo, &c, |i| i % 2 == 1).await?;
    let resolver = Arc::new(Scripted {
        chunk: Box::new(|i| {
            if i % 2 == 0 {
                ChunkResolution::TakeTarget
            } else {
                ChunkResolution::TakeSource
            }
        }),
        ..Scripted::chunks(ChunksResolution::PerChunk)
    });
    resolved(&repo, &resolver).await?;
    assert_eq!(state(&repo, "main").await?, want);
    let mut want_calls = vec![
        Call::Node("/a".to_string(), Cause::SameChunks),
        Call::Chunks("/a".to_string()),
    ];
    want_calls
        .extend(c.colliding.iter().map(|x| Call::Chunk("/a".to_string(), x.clone())));
    assert_eq!(resolver.calls(), want_calls);
    Ok(())
}

/// A `Fail` for one chunk leaves the array's collisions unresolved.
#[tokio_test]
async fn chunk_fail_is_unresolved() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let c = colliding(&repo).await?;
    let main_tip = repo.lookup_branch("main").await?;
    let resolver = Arc::new(Scripted {
        chunk: Box::new(|i| {
            if i == 2 { ChunkResolution::Fail } else { ChunkResolution::TakeSource }
        }),
        ..Scripted::chunks(ChunksResolution::PerChunk)
    });
    let err = merge_with(&repo, Arc::<Scripted>::clone(&resolver))
        .await
        .expect_err("a chunk failed");
    let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
        panic!("MergeFailed expected, got {err}");
    };
    assert_eq!(conflicts, [same_chunks("/a", 5, &c.colliding)]);
    assert_eq!(repo.lookup_branch("main").await?, main_tip);
    Ok(())
}

/// The collisions of `resolve_chunks` are read lazily: reading one is enough to
/// answer; draining them gives all of them in key order, with the three refs.
#[tokio_test]
async fn collisions_stream_is_lazy_and_complete() -> TestResult {
    for reads in [Some(1), None] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3_with(&storage, &small_tree_config()).await?;
        let c = colliding(&repo).await?;
        let want = colliding_state(&repo, &c, |_| true).await?;
        let sessions = [
            repo.readonly_session(&VersionInfo::SnapshotId(c.m.clone())).await?,
            main_session(&repo).await?,
            repo.readonly_session(&branch("dev")).await?,
        ];
        let resolver = Arc::new(Scripted {
            reads,
            ..Scripted::chunks(ChunksResolution::TakeSource)
        });
        resolved(&repo, &resolver).await?;
        assert_eq!(state(&repo, "main").await?, want, "{reads:?}");

        let read = resolver.read.lock().unwrap().clone();
        let read_coords: Vec<Vec<u32>> =
            read.iter().map(|x| x.coords.0.clone()).collect();
        let n = reads.unwrap_or(c.colliding.len());
        assert_eq!(read_coords, c.colliding[..n], "{reads:?}");
        for collision in &read {
            let mut refs = Vec::new();
            for session in &sessions {
                refs.push(session.get_chunk_ref(&path("/a"), &collision.coords).await?);
            }
            assert_eq!(
                [&collision.base, &collision.target, &collision.source],
                [&refs[0], &refs[1], &refs[2]]
            );
            assert!(collision.target.is_some() && collision.source.is_some());
        }
        if reads.is_none() {
            assert_eq!(read.iter().filter(|x| x.base.is_some()).count(), 3);
        }
    }
    Ok(())
}

/// An array with a metadata conflict and colliding chunks: the node is asked once,
/// then its metadata, then its chunks.
#[tokio_test]
async fn metadata_then_chunks() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    fork(&repo, async |s| add_array(s, "/a", &[4, 4]).await).await?;
    commit(&repo, "main", async |s| {
        write_chunks(s, "/a", [vec![1, 1], vec![2, 2]], 10).await
    })
    .await?;
    commit(&repo, "dev", async |s| {
        let meta = array_meta(&[4, 4], &serde_json::json!({"units": "m"}));
        s.update_array(&path("/a"), shape(&[4, 4]), dims(), meta).await?;
        write_chunks(s, "/a", [vec![1, 1], vec![3, 3]], 20).await
    })
    .await?;
    let (main, dev) = (state(&repo, "main").await?, state(&repo, "dev").await?);
    let resolver = Arc::new(Scripted {
        chunks: ChunksResolution::TakeTarget,
        ..Scripted::metadata(|_| MetadataResolution::TakeSource)
    });
    resolved(&repo, &resolver).await?;
    let cause = Cause::MetadataVsChunks { metadata_changed_by: Side::Source };
    assert_eq!(
        resolver.calls(),
        [
            Call::Node("/a".to_string(), cause),
            Call::Metadata("/a".to_string(), cause),
            Call::Chunks("/a".to_string()),
        ]
    );
    let got = state(&repo, "main").await?;
    assert_eq!(got["/a"].0, dev["/a"].0);
    let mut chunks = main["/a"].1.clone();
    chunks.insert(vec![3, 3], dev["/a"].1[&vec![3, 3]].clone());
    assert_eq!(got["/a"].1, chunks);
    Ok(())
}

/// Node layer `TakeSource` on an array: exactly the source's array, so the target's
/// other chunks are gone.
#[tokio_test]
async fn whole_node_from_source_drops_target_chunks() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let all: Vec<Vec<u32>> = random_coords(41, 20, 20).into_iter().collect();
    fork(&repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", all[..2].to_vec(), 0).await
    })
    .await?;
    let t = commit(&repo, "main", async |s| {
        write_chunks(s, "/a", all[2..32].to_vec(), 100).await?;
        write_chunks(s, "/a", [all[40].clone()], 200).await
    })
    .await?;
    let src = commit(&repo, "dev", async |s| {
        write_chunks(s, "/a", [all[40].clone()], 300).await
    })
    .await?;
    let dev = state(&repo, "dev").await?;
    assert_eq!(state(&repo, "main").await?["/a"].1.len(), 33);
    let resolver = Arc::new(Scripted::node(NodeResolution::TakeSource));
    let x = resolved(&repo, &resolver).await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, dev);
    assert_eq!(got["/a"].1.len(), 3);
    assert_eq!(resolver.calls(), [Call::Node("/a".to_string(), Cause::SameChunks)]);
    let (in_x, in_src) =
        (record_at(&repo, &x, "/a").await?, record_at(&repo, &src, "/a").await?);
    assert!(matches!(&in_x.refs, RecordRefs::Sparse(r) if r.len() == 3), "{in_x:?}");
    assert_eq!(in_x.refs, in_src.refs);
    assert_source_refs(&repo, &x, &t, &src, "/a").await?;
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 0);
    Ok(())
}

/// The source keeps refs in the record while the target has them in the tree, and
/// both changed the metadata: `TakeSource` keeps the source's placement and removes
/// the array's tree range.
#[tokio_test]
async fn source_in_record_over_target_in_tree() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let all: Vec<Vec<u32>> = random_coords(62, 20, 20).into_iter().collect();
    fork(&repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", all[..2].to_vec(), 0).await
    })
    .await?;
    for (on, v) in [("main", 1), ("dev", 2)] {
        commit(&repo, on, async |s| {
            let meta = array_meta(&[20, 20], &serde_json::json!({"v": v}));
            s.update_array(&path("/a"), shape(&[20, 20]), dims(), meta).await?;
            if on == "main" {
                write_chunks(s, "/a", all[2..].to_vec(), 100).await?;
            }
            Ok(())
        })
        .await?;
    }
    let src = repo.lookup_branch("dev").await?;
    let t = repo.lookup_branch("main").await?;
    assert!(matches!(record_at(&repo, &t, "/a").await?.refs, RecordRefs::InTree));
    let dev = state(&repo, "dev").await?;
    let resolver = Arc::new(Scripted::node(NodeResolution::TakeSource));
    let x = resolved(&repo, &resolver).await?;
    assert_eq!(state(&repo, "main").await?, dev);
    let (in_x, in_src) =
        (record_at(&repo, &x, "/a").await?, record_at(&repo, &src, "/a").await?);
    assert!(matches!(&in_x.refs, RecordRefs::Sparse(r) if r.len() == 2), "{in_x:?}");
    assert_eq!(in_x.refs, in_src.refs);
    assert_source_refs(&repo, &x, &t, &src, "/a").await?;
    assert_eq!(chunk_refs_entries(&repo, &x).await?, 0);
    Ok(())
}

/// Three conflicts, two failed and one resolved: the merge fails with the two and
/// `main` stays as it was.
#[tokio_test]
async fn fail_lists_everything() -> TestResult {
    use Op::*;
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    table_base(&repo, false).await?;
    let main_tip = commit(&repo, "main", async |s| {
        apply_ops(
            s,
            &[ArrayAttrs("/a", 1), AddGroup("/n"), DeleteGroup("/g")],
            1,
            &[8, 8],
        )
        .await
    })
    .await?;
    commit(&repo, "dev", async |s| {
        let ops = [ArrayAttrs("/a", 2), AddArray("/n"), WriteChunk("/g/x", [0, 0])];
        apply_ops(s, &ops, 2, &[8, 8]).await
    })
    .await?;
    let resolver = Arc::new(Scripted {
        node: Box::new(|c| {
            Ok(if c.path.to_string() == "/g" {
                NodeResolution::TakeTarget
            } else {
                NodeResolution::Fail
            })
        }),
        ..Scripted::default()
    });
    let err = merge_with(&repo, Arc::<Scripted>::clone(&resolver))
        .await
        .expect_err("two conflicts fail");
    let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
        panic!("MergeFailed expected, got {err}");
    };
    let unresolved = |p: &str, cause| UnresolvedConflict {
        path: path(p),
        cause,
        chunks: None,
        target_moved_to: None,
        source_moved_to: None,
    };
    assert_eq!(
        conflicts,
        [
            unresolved("/a", Cause::MetadataChangedOnBoth),
            unresolved("/n", Cause::CreatedOnBoth)
        ]
    );
    assert_eq!(
        resolver.calls(),
        [
            Call::Node("/a".to_string(), Cause::MetadataChangedOnBoth),
            Call::Node(
                "/g".to_string(),
                Cause::DeletedVsChanged { deleted_by: Side::Target }
            ),
            Call::Node("/n".to_string(), Cause::CreatedOnBoth),
        ]
    );
    assert_eq!(repo.lookup_branch("main").await?, main_tip);
    Ok(())
}

async fn metadata_on_both(repo: &Repository) -> TestResult<SnapshotId> {
    table_base(repo, false).await?;
    let t = commit(repo, "main", async |s| {
        apply_ops(s, &[Op::ArrayAttrs("/a", 1)], 1, &[8, 8]).await
    })
    .await?;
    commit(repo, "dev", async |s| {
        apply_ops(s, &[Op::ArrayAttrs("/a", 2)], 2, &[8, 8]).await
    })
    .await?;
    Ok(t)
}

#[tokio_test]
async fn resolver_error_aborts() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let main_tip = metadata_on_both(&repo).await?;
    let resolver = Arc::new(Scripted {
        node: Box::new(|_| Err("the resolver blew up".into())),
        ..Scripted::default()
    });
    let err = merge_with(&repo, resolver).await.expect_err("a resolver error");
    assert!(
        matches!(&err.kind, RepositoryErrorKind::MergeResolverError(m) if m.contains("blew up")),
        "{err}"
    );
    assert_eq!(repo.lookup_branch("main").await?, main_tip);
    Ok(())
}

/// `Replace` for two arrays without chunks created at the same path.
#[tokio_test]
async fn invalid_resolution() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = unrelated_group(&repo, "main", "/g").await?;
    repo.create_branch("dev", &m).await?;
    let mut tips = Vec::new();
    for (on, v) in [("main", 1), ("dev", 2)] {
        tips.push(
            commit(&repo, on, async |s| {
                let meta = array_meta(&[4, 4], &serde_json::json!({"v": v}));
                s.add_array(path("/n"), shape(&[4, 4]), dims(), meta).await?;
                Ok(())
            })
            .await?,
        );
    }
    let resolver = Arc::new(Scripted::metadata(replacement));
    let err = merge_with(&repo, resolver).await.expect_err("an invalid resolution");
    assert!(
        matches!(
            &err.kind,
            RepositoryErrorKind::InvalidMergeResolution { path: p, .. } if *p == path("/n")
        ),
        "{err}"
    );
    assert_eq!(repo.lookup_branch("main").await?, tips[0]);
    Ok(())
}

/// Reads the conflicting node's attributes through the three sessions.
#[derive(Default)]
struct Reads {
    seen: Mutex<Vec<serde_json::Value>>,
}

#[async_trait]
impl MergeConflictResolver for Reads {
    async fn resolve_node(
        &self,
        ctx: &SolverContext<'_>,
        conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        for session in [ctx.base, ctx.target, ctx.source] {
            let node = session.get_node(conflict.path).await?;
            self.seen.lock().unwrap().push(json(&node.user_data)["attributes"].clone());
        }
        Ok(NodeResolution::TakeTarget)
    }
}

#[tokio_test]
async fn context_sessions_read_the_three_snapshots() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    metadata_on_both(&repo).await?;
    let resolver = Arc::new(Reads::default());
    let options = MergeOptions {
        resolver: Some(Arc::<Reads>::clone(&resolver)),
        ..MergeOptions::default()
    };
    repo.merge(&branch("dev"), "main", options).await?;
    assert_eq!(
        *resolver.seen.lock().unwrap(),
        [serde_json::json!({}), serde_json::json!({"v": 1}), serde_json::json!({"v": 2})]
    );
    Ok(())
}

fn basic(merge_attributes: bool, on_chunk_conflict: Option<Side>) -> MergeOptions {
    let resolver = BasicMergeConflictResolver { merge_attributes, on_chunk_conflict };
    MergeOptions { resolver: Some(Arc::new(resolver)), ..MergeOptions::default() }
}

#[tokio_test]
async fn basic_resolver_merges_attributes() -> TestResult {
    // disjoint attribute keys on both sides
    for merge_attributes in [true, false] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| {
            s.add_group(path("/g"), group_meta(&serde_json::json!({"a": 1}))).await?;
            Ok(())
        })
        .await?;
        for (on, key) in [("main", "t"), ("dev", "s")] {
            commit(&repo, on, async |s| {
                let attrs = serde_json::json!({"a": 1, key: key});
                s.update_group(&path("/g"), group_meta(&attrs)).await?;
                Ok(())
            })
            .await?;
        }
        let result =
            repo.merge(&branch("dev"), "main", basic(merge_attributes, None)).await;
        if merge_attributes {
            result?;
            assert_eq!(
                state(&repo, "main").await?["/g"].0["attributes"],
                serde_json::json!({"a": 1, "t": "t", "s": "s"})
            );
        } else {
            let err = result.expect_err("strict attributes");
            let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
                panic!("MergeFailed expected, got {err}");
            };
            let causes: Vec<Cause> = conflicts.iter().map(|c| c.cause).collect();
            assert_eq!(causes, [Cause::MetadataChangedOnBoth]);
        }
    }

    // an attribute change against chunk writes passes; a shape change doesn't
    for resize in [false, true] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| add_array(s, "/a", &[4, 4]).await).await?;
        commit(&repo, "main", async |s| write_chunks(s, "/a", [vec![3, 3]], 1).await)
            .await?;
        commit(&repo, "dev", async |s| {
            let lens: &[u64] = if resize { &[2, 2] } else { &[4, 4] };
            let meta = array_meta(lens, &serde_json::json!({"units": "m"}));
            s.update_array(&path("/a"), shape(lens), dims(), meta).await?;
            Ok(())
        })
        .await?;
        let (main, dev) = (state(&repo, "main").await?, state(&repo, "dev").await?);
        let result = repo.merge(&branch("dev"), "main", basic(true, None)).await;
        if resize {
            let err = result.expect_err("a shape change against chunks");
            let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
                panic!("MergeFailed expected, got {err}");
            };
            let causes: Vec<Cause> = conflicts.iter().map(|c| c.cause).collect();
            assert_eq!(
                causes,
                [Cause::MetadataVsChunks { metadata_changed_by: Side::Source }]
            );
        } else {
            result?;
            let got = state(&repo, "main").await?;
            assert_eq!(got["/a"].0, dev["/a"].0);
            assert_eq!(got["/a"].1, main["/a"].1);
        }
    }
    Ok(())
}

#[tokio_test]
async fn basic_resolver_on_chunk_conflict() -> TestResult {
    for side in [Side::Source, Side::Target] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| add_array(s, "/a", &[4, 4]).await).await?;
        for (on, first) in [("main", 1), ("dev", 2)] {
            commit(&repo, on, async |s| {
                write_chunks(
                    s,
                    "/a",
                    [vec![1, 1], vec![first + 1, first + 1]],
                    first as usize * 10,
                )
                .await
            })
            .await?;
        }
        let (main, dev) = (state(&repo, "main").await?, state(&repo, "dev").await?);
        repo.merge(&branch("dev"), "main", basic(false, Some(side))).await?;
        let got = state(&repo, "main").await?;
        let winner = match side {
            Side::Source => &dev,
            Side::Target => &main,
        };
        assert_eq!(got["/a"].1[&vec![1, 1]], winner["/a"].1[&vec![1, 1]], "{side:?}");
        assert_eq!(
            got["/a"].1[&vec![1, 1]] == dev["/a"].1[&vec![1, 1]],
            side == Side::Source
        );
        assert_eq!(got["/a"].1.len(), 3, "{side:?}");
    }
    Ok(())
}

/// Both sides replaced array `/a` by different groups and the source added `/a/c`:
/// the conflict is `/a`'s alone, and `/a/c` merges as a normal addition.
#[tokio_test]
async fn different_groups_replace_an_array() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    fork(&repo, async |s| {
        add_array(s, "/a", &[4, 4]).await?;
        write_chunks(s, "/a", [vec![0, 0]], 0).await
    })
    .await?;
    for (on, k) in [("main", 1), ("dev", 2)] {
        commit(&repo, on, async |s| {
            s.delete_array(path("/a")).await?;
            s.add_group(path("/a"), group_meta(&serde_json::json!({"k": k}))).await?;
            if on == "dev" {
                s.add_group(path("/a/c"), group_meta(&serde_json::json!({}))).await?;
            }
            Ok(())
        })
        .await?;
    }
    let resolver = Arc::new(Scripted::node(NodeResolution::TakeTarget));
    resolved(&repo, &resolver).await?;
    assert_eq!(resolver.calls(), [Call::Node("/a".to_string(), Cause::CreatedOnBoth)]);
    let got = state(&repo, "main").await?;
    assert_eq!(got.keys().collect::<Vec<_>>(), ["/a", "/a/c"]);
    assert_eq!(got["/a"].0["attributes"], serde_json::json!({"k": 1}));
    Ok(())
}

/// `/a` of 8×8 with chunks, in the record or (40 chunks) in the tree, among them
/// (6, 6) and (7, 7), outside a 4×4 grid.
async fn resize_base(repo: &Repository, in_tree: bool) -> TestResult {
    let n = if in_tree { 40 } else { 3 };
    let mut all: BTreeSet<Vec<u32>> = random_coords(n, 8, 8);
    all.extend([vec![6, 6], vec![7, 7]]);
    let m = fork(repo, async |s| {
        add_array(s, "/a", &[8, 8]).await?;
        write_chunks(s, "/a", all, 0).await
    })
    .await?;
    let refs = record_at(repo, &m, "/a").await?.refs;
    assert_eq!(matches!(refs, RecordRefs::InTree), in_tree);
    Ok(())
}

fn inside(chunks: &BTreeMap<Vec<u32>, Bytes>, lens: u32) -> BTreeMap<Vec<u32>, Bytes> {
    chunks
        .iter()
        .filter(|(c, _)| c.iter().all(|&i| i < lens))
        .map(|(c, b)| (c.clone(), b.clone()))
        .collect()
}

/// A metadata resolution that shrinks an array keeps the chunks inside the new grid
/// of both sides, with no refs left outside it.
#[tokio_test]
async fn metadata_resolution_shrinks_an_array() -> TestResult {
    for in_tree in [false, true] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3_with(&storage, &small_tree_config()).await?;
        resize_base(&repo, in_tree).await?;
        // (7, 7) collides with the source's resize: outside the grid it doesn't count
        commit(&repo, "main", async |s| {
            write_chunks(s, "/a", [vec![1, 1], vec![7, 7]], 100).await
        })
        .await?;
        commit(&repo, "dev", async |s| {
            apply_ops(s, &[Op::Resize("/a", [4, 4])], 2, &[]).await
        })
        .await?;
        let (main, dev) = (state(&repo, "main").await?, state(&repo, "dev").await?);
        let resolver = Arc::new(Scripted::metadata(|_| MetadataResolution::TakeSource));
        let x = resolved(&repo, &resolver).await?;
        let got = state(&repo, "main").await?;
        assert_eq!(got["/a"].0, dev["/a"].0, "in tree: {in_tree}");
        let want = inside(&main["/a"].1, 4);
        assert_eq!(got["/a"].1, want, "in tree: {in_tree}");
        let meta = record_at(&repo, &x, "/a").await?;
        if matches!(meta.refs, RecordRefs::InTree) {
            assert!(in_tree);
            assert_eq!(chunk_refs_entries(&repo, &x).await?, want.len() as u64);
        }
    }
    Ok(())
}

// FIXME(ic3): review 1 F6, the metadata layer isn't asked for `DeletedVsChanged`;
// restore if its answers stop deciding the chunks.
// /// `Replace` with a smaller shape on a deleted node: the kept side's chunks inside
// /// the new grid, with no refs left outside it.
// #[tokio_test]
// async fn replace_with_a_smaller_shape() -> TestResult {
//     for in_tree in [false, true] {
//         for deleted_by in [Side::Source, Side::Target] {
//             let case = format!("in tree: {in_tree}, deleted by {deleted_by:?}");
//             let storage = new_in_memory_storage().await?;
//             let repo = create_v3_with(&storage, &small_tree_config()).await?;
//             resize_base(&repo, in_tree).await?;
//             let (deletes, changes) = match deleted_by {
//                 Side::Source => ("dev", "main"),
//                 Side::Target => ("main", "dev"),
//             };
//             commit(&repo, deletes, async |s| {
//                 s.delete_array(path("/a")).await?;
//                 Ok(())
//             })
//             .await?;
//             commit(&repo, changes, async |s| {
//                 write_chunks(s, "/a", [vec![1, 1], vec![7, 7]], 100).await
//             })
//             .await?;
//             let kept = state(&repo, changes).await?;
//             let resolver = Arc::new(Scripted::metadata(|c| {
//                 let m = c.target.or(c.source).expect("a side with the node");
//                 MetadataResolution::Replace(NodeMetadata {
//                     zarr_json: array_meta(&[4, 4], &serde_json::json!({"r": 1})),
//                     shape: Some(shape(&[4, 4])),
//                     ..m.clone()
//                 })
//             }));
//             let x =
//                 resolved(&repo, &resolver).await.map_err(|e| format!("{case}: {e}"))?;
//             let got = state(&repo, "main").await?;
//             assert_eq!(
//                 got["/a"].0,
//                 json(&array_meta(&[4, 4], &serde_json::json!({"r": 1}))),
//                 "{case}"
//             );
//             let want = inside(&kept["/a"].1, 4);
//             assert_eq!(got["/a"].1, want, "{case}");
//             let meta = record_at(&repo, &x, "/a").await?;
//             if matches!(meta.refs, RecordRefs::InTree) {
//                 assert_eq!(
//                     chunk_refs_entries(&repo, &x).await?,
//                     want.len() as u64,
//                     "{case}"
//                 );
//             } else {
//                 assert_eq!(chunk_refs_entries(&repo, &x).await?, 0, "{case}");
//             }
//         }
//     }
//     Ok(())
// }

// FIXME(ic3): review 1 F6, the metadata layer isn't asked for `DeletedVsChanged`;
// restore if its answers stop deciding the chunks.
// /// `Replace` on an array the target deleted, with a grid holding none of the source's
// /// refs: the new node's empty refs get the merge's stamp, not the source's.
// #[tokio_test]
// async fn replace_with_a_grid_without_source_refs() -> TestResult {
//     let storage = new_in_memory_storage().await?;
//     let repo = create_v3_with(&storage, &small_tree_config()).await?;
//     let rows: Vec<Vec<u32>> =
//         (4..8).flat_map(|i| (0..8).map(move |j| vec![i, j])).collect();
//     fork(&repo, async |s| {
//         add_array(s, "/a", &[8, 8]).await?;
//         write_chunks(s, "/a", rows.clone(), 0).await
//     })
//     .await?;
//     commit(&repo, "main", async |s| {
//         s.delete_array(path("/a")).await?;
//         Ok(())
//     })
//     .await?;
//     let src =
//         commit(&repo, "dev", async |s| write_chunks(s, "/a", [vec![7, 7]], 100).await)
//             .await?;
//     let resolver = Arc::new(Scripted::metadata(|c| {
//         let m = c.source.expect("the source's");
//         MetadataResolution::Replace(NodeMetadata {
//             zarr_json: array_meta(&[4, 4], &serde_json::json!({"r": 1})),
//             shape: Some(shape(&[4, 4])),
//             ..m.clone()
//         })
//     }));
//     let x = resolved(&repo, &resolver).await?;
//     assert!(state(&repo, "main").await?["/a"].1.is_empty());
//     let (in_x, in_src) =
//         (record_at(&repo, &x, "/a").await?, record_at(&repo, &src, "/a").await?);
//     assert!(matches!(&in_x.refs, RecordRefs::Sparse(r) if r.is_empty()), "{in_x:?}");
//     assert!(in_x.refs_stamp.is_some());
//     assert_ne!(in_x.refs_stamp, in_src.refs_stamp);
//     Ok(())
// }

/// The stamps a merge gives mark changes for later merges: a blended merge's refs are
/// found by a merge back into the source, and from that merge as the base.
#[tokio_test]
async fn merge_stamps_mark_changes_for_later_merges() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let all: Vec<Vec<u32>> = random_coords(130, 20, 20).into_iter().collect();
    let m = fork(&repo, async |s| {
        add_array(s, "/a", &[20, 20]).await?;
        write_chunks(s, "/a", all[..100].to_vec(), 0).await
    })
    .await?;
    assert!(matches!(record_at(&repo, &m, "/a").await?.refs, RecordRefs::InTree));
    let change = |on: &'static str, written: std::ops::Range<usize>, deleted, first| {
        let (repo, all) = (&repo, &all);
        async move {
            commit(repo, on, async |s| {
                write_chunks(s, "/a", all[written].to_vec(), first).await?;
                let deleted: std::ops::Range<usize> = deleted;
                s.delete_chunks(&path("/a"), all[deleted].iter().map(|c| coords(c)))
                    .await?;
                Ok(())
            })
            .await
        }
    };
    change("main", 100..110, 0..5, 1000).await?;
    let s1 = change("dev", 110..120, 5..10, 2000).await?;
    let want = expected(&repo, &m, "main", "dev").await?;
    let x1 = merged(&repo, "dev", "main").await?;
    assert_eq!(state(&repo, "main").await?, want);

    // base S1; the source X1 changed /a's chunks only
    unrelated_group(&repo, "dev", "/u").await?;
    let want = expected(&repo, &s1, "dev", "main").await?;
    merged(&repo, "main", "dev").await?;
    let got = state(&repo, "dev").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"], state(&repo, "main").await?["/a"]);

    // base X1, chunks of /a changed on both sides
    change("main", 120..125, 10..12, 3000).await?;
    change("dev", 125..130, 12..14, 4000).await?;
    let want = expected(&repo, &x1, "main", "dev").await?;
    merged(&repo, "dev", "main").await?;
    let got = state(&repo, "main").await?;
    assert_eq!(got, want);
    assert_eq!(got["/a"].1.len(), 130 - 14);
    Ok(())
}

/// A chunk both sides changed outside the merge's grid is no collision: the source's
/// resize deleted it, the target rewrote it.
#[tokio_test]
async fn collisions_outside_the_final_grid_are_ignored() -> TestResult {
    for in_tree in [false, true] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3_with(&storage, &small_tree_config()).await?;
        resize_base(&repo, in_tree).await?;
        commit(&repo, "main", async |s| {
            write_chunks(s, "/a", [vec![6, 6], vec![1, 1]], 100).await
        })
        .await?;
        commit(&repo, "dev", async |s| {
            apply_ops(s, &[Op::Resize("/a", [4, 4])], 2, &[]).await
        })
        .await?;
        let (main, dev) = (state(&repo, "main").await?, state(&repo, "dev").await?);
        let resolver = Arc::new(Scripted::metadata(|_| MetadataResolution::TakeSource));
        resolved(&repo, &resolver)
            .await
            .map_err(|e| format!("in tree: {in_tree}: {e}"))?;
        let cause = Cause::MetadataVsChunks { metadata_changed_by: Side::Source };
        assert_eq!(
            resolver.calls(),
            [
                Call::Node("/a".to_string(), cause),
                Call::Metadata("/a".to_string(), cause)
            ]
        );
        let got = state(&repo, "main").await?;
        assert_eq!(got["/a"].0, dev["/a"].0);
        assert_eq!(got["/a"].1, inside(&main["/a"].1, 4), "in tree: {in_tree}");
    }
    Ok(())
}

/// Metadata `TakeTarget` or `Replace` keeps a larger grid than the source's: a
/// collision outside the source's grid but inside the merge's is still asked.
#[tokio_test]
async fn collisions_inside_a_grid_kept_larger_are_asked() -> TestResult {
    for in_tree in [false, true] {
        for replace in [false, true] {
            let case = format!("in tree: {in_tree}, replace: {replace}");
            let storage = new_in_memory_storage().await?;
            let repo = create_v3_with(&storage, &small_tree_config()).await?;
            resize_base(&repo, in_tree).await?;
            commit(&repo, "main", async |s| {
                write_chunks(s, "/a", [vec![6, 6], vec![1, 1]], 100).await
            })
            .await?;
            commit(&repo, "dev", async |s| {
                apply_ops(s, &[Op::Resize("/a", [4, 4])], 2, &[]).await
            })
            .await?;
            let main = state(&repo, "main").await?;
            let resolver = Arc::new(Scripted {
                chunks: ChunksResolution::TakeTarget,
                ..Scripted::metadata(move |c| {
                    let t = c.target.expect("the target's");
                    if replace {
                        MetadataResolution::Replace(with_attributes(
                            t,
                            serde_json::json!({"r": 1}),
                        ))
                    } else {
                        MetadataResolution::TakeTarget
                    }
                })
            });
            resolved(&repo, &resolver).await.map_err(|e| format!("{case}: {e}"))?;
            let cause = Cause::MetadataVsChunks { metadata_changed_by: Side::Source };
            assert_eq!(
                resolver.calls(),
                [
                    Call::Node("/a".to_string(), cause),
                    Call::Metadata("/a".to_string(), cause),
                    Call::Chunks("/a".to_string()),
                ],
                "{case}"
            );
            let got = state(&repo, "main").await?;
            let attrs = match replace {
                true => serde_json::json!({"r": 1}),
                false => main["/a"].0["attributes"].clone(),
            };
            assert_eq!(got["/a"].0["attributes"], attrs, "{case}");
            // the source's resize deleted the rest outside 4×4
            let want: BTreeMap<Vec<u32>, Bytes> = main["/a"]
                .1
                .iter()
                .filter(|(c, _)| c.iter().all(|&i| i < 4) || **c == vec![6, 6])
                .map(|(c, b)| (c.clone(), b.clone()))
                .collect();
            assert_eq!(got["/a"].1, want, "{case}");
        }
    }
    Ok(())
}

/// A replacement metadata must have the node's type and, for an array, a shape, and
/// agree with its own `zarr.json`.
#[tokio_test]
async fn invalid_replacements() -> TestResult {
    type Spoil = fn(NodeMetadata) -> NodeMetadata;
    let spoils: [(&str, Spoil); 5] = [
        ("a group's node type", |m| NodeMetadata { node_type: NodeType::Group, ..m }),
        ("no shape", |m| NodeMetadata { shape: None, ..m }),
        ("a group's zarr.json", |m| NodeMetadata {
            zarr_json: group_meta(&serde_json::json!({})),
            ..m
        }),
        ("another shape than the zarr.json's", |m| NodeMetadata {
            shape: Some(shape(&[4, 4])),
            ..m
        }),
        ("other dimension names than the zarr.json's", |m| NodeMetadata {
            dimension_names: None,
            ..m
        }),
    ];
    for (name, spoil) in spoils {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        let main_tip = metadata_on_both(&repo).await?;
        let resolver = Arc::new(Scripted::metadata(move |c| {
            MetadataResolution::Replace(spoil(c.target.expect("the target's").clone()))
        }));
        let err = merge_with(&repo, resolver).await.expect_err(name);
        assert!(
            matches!(
                &err.kind,
                RepositoryErrorKind::InvalidMergeResolution { path: p, .. } if *p == path("/a")
            ),
            "{name}: {err}"
        );
        assert_eq!(repo.lookup_branch("main").await?, main_tip, "{name}");
    }
    Ok(())
}

// Review 1, F1: a merge never puts a node under an array

/// Panics if a node of `st` is under an array.
fn assert_no_node_under_array(st: &State, case: &str) {
    for (p, (doc, _)) in st {
        if doc["node_type"] == "array" {
            let prefix = format!("{}/", p.trim_end_matches('/'));
            let under: Vec<&String> =
                st.keys().filter(|q| *q != p && q.starts_with(&prefix)).collect();
            assert!(under.is_empty(), "{case}: {under:?} under the array {p}");
        }
    }
}

/// Nodes without a parent group record let one side put an array where the other has
/// nodes under that path, or nodes under the other's array: a conflict at the array's
/// path, whose resolutions keep the hierarchy valid.
#[tokio_test]
async fn never_a_node_under_an_array() -> TestResult {
    use Cause::{CreatedOnBoth, DeletedVsChanged};
    use Op::*;
    let source = Side::Source;
    type Case = (&'static str, Vec<Op>, Vec<Op>, Vec<Op>, (&'static str, Cause));
    let cases: Vec<Case> = vec![
        (
            "the source puts an array over the target's implicit children",
            vec![],
            vec![AddGroup("/a/c")],
            vec![AddArray("/a")],
            ("/a", CreatedOnBoth),
        ),
        (
            "the source puts an array over the target's deeper implicit children",
            vec![],
            vec![AddGroup("/a/c"), AddGroup("/a/c/d")],
            vec![AddArray("/a")],
            ("/a", CreatedOnBoth),
        ),
        (
            "the source puts a node under the target's array",
            vec![],
            vec![AddArray("/a")],
            vec![AddGroup("/a/c")],
            ("/a", CreatedOnBoth),
        ),
        (
            "the source puts a deep node under the target's array",
            vec![],
            vec![AddArray("/a")],
            vec![AddGroup("/a/b/c")],
            ("/a", CreatedOnBoth),
        ),
        (
            "the target replaces a group by an array, the source deletes it and \
             puts a node under it",
            vec![AddGroup("/a")],
            vec![DeleteGroup("/a"), AddArray("/a")],
            vec![DeleteGroup("/a"), AddGroup("/a/b/c")],
            ("/a", DeletedVsChanged { deleted_by: source }),
        ),
        (
            "the target replaces a group by an array, the source deletes it and \
             puts it back under an implicit parent",
            vec![AddGroup("/a"), AddGroup("/a/b")],
            vec![DeleteGroup("/a"), AddArray("/a")],
            vec![DeleteGroup("/a"), AddGroup("/a/b"), AddGroup("/a/b/c")],
            ("/a", DeletedVsChanged { deleted_by: source }),
        ),
        (
            "the target replaces implicit children by an array, the source adds to them",
            vec![AddGroup("/a/c")],
            vec![DeleteGroup("/a/c"), AddArray("/a")],
            vec![AddGroup("/a/c/d")],
            ("/a", CreatedOnBoth),
        ),
    ];
    for (name, on_base, on_main, on_dev, (p, cause)) in &cases {
        for answer in
            [None, Some(NodeResolution::TakeTarget), Some(NodeResolution::TakeSource)]
        {
            let case = format!("{name}, {answer:?}");
            let storage = new_in_memory_storage().await?;
            let repo = create_v3(&storage).await?;
            fork(&repo, async |s| {
                s.add_group(path("/u"), group_meta(&serde_json::json!({}))).await?;
                apply_ops(s, on_base, 0, &[4, 4]).await
            })
            .await?;
            commit(&repo, "main", async |s| apply_ops(s, on_main, 1, &[4, 4]).await)
                .await?;
            commit(&repo, "dev", async |s| apply_ops(s, on_dev, 2, &[4, 4]).await)
                .await?;
            let (main, dev) = (state(&repo, "main").await?, state(&repo, "dev").await?);
            let Some(answer) = answer else {
                let conflicts = merge_conflicts(&repo).await?;
                let want = [UnresolvedConflict {
                    path: path(p),
                    cause: *cause,
                    chunks: None,
                    target_moved_to: None,
                    source_moved_to: None,
                }];
                assert_eq!(conflicts, want, "{case}");
                continue;
            };
            let resolver = Arc::new(Scripted::node(answer));
            resolved(&repo, &resolver).await.map_err(|e| format!("{case}: {e}"))?;
            assert_eq!(resolver.calls(), [Call::Node(p.to_string(), *cause)], "{case}");
            let got = state(&repo, "main").await?;
            assert_no_node_under_array(&got, &case);
            let want = match answer {
                NodeResolution::TakeTarget => &main,
                _ => &dev,
            };
            assert_eq!(&got, want, "{case}");
        }
    }
    Ok(())
}

/// A node under a path where the merge deletes or replaces the array is no conflict.
#[tokio_test]
async fn nodes_under_a_removed_array_merge() -> TestResult {
    use Op::*;
    type Case = (&'static str, Vec<Op>, Vec<Op>, Vec<Op>);
    let cases: Vec<Case> = vec![
        (
            "the source deletes an array and puts a node under its path",
            vec![AddArray("/a")],
            vec![AddGroup("/x")],
            vec![DeleteArray("/a"), AddGroup("/a/c")],
        ),
        (
            "the source replaces an array by a group with a child",
            vec![AddArray("/a")],
            vec![AddGroup("/x")],
            vec![DeleteArray("/a"), AddGroup("/a"), AddGroup("/a/c")],
        ),
        (
            "the source deletes implicit children and puts an array over them",
            vec![AddGroup("/a/c")],
            vec![AddGroup("/x")],
            vec![DeleteGroup("/a/c"), AddArray("/a")],
        ),
        (
            "the source replaces a group with children by an array",
            vec![AddGroup("/g"), AddGroup("/g/c"), AddArray("/g/c/x")],
            vec![AddGroup("/x")],
            vec![DeleteGroup("/g"), AddArray("/g")],
        ),
    ];
    for (name, on_base, on_main, on_dev) in &cases {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        let m = fork(&repo, async |s| apply_ops(s, on_base, 0, &[4, 4]).await).await?;
        commit(&repo, "main", async |s| apply_ops(s, on_main, 1, &[4, 4]).await).await?;
        commit(&repo, "dev", async |s| apply_ops(s, on_dev, 2, &[4, 4]).await).await?;
        let (base, main, dev) = (
            snapshot_state(&repo, &m).await?,
            state(&repo, "main").await?,
            state(&repo, "dev").await?,
        );
        let out =
            merge(&repo, "dev", "main").await.map_err(|e| format!("{name}: {e}"))?;
        assert!(matches!(out, MergeOutcome::Merged(_)), "{name}: {out:?}");
        let got = state(&repo, "main").await?;
        assert_no_node_under_array(&got, name);
        assert_eq!(got, merged_state(&base, &main, &dev), "{name}");
    }
    Ok(())
}

// Review 1, F6: a metadata answer doesn't decide chunks

/// For arrays created on both sides with chunks, and for a node deleted on one side,
/// the metadata can't be taken apart from the chunks: after `Inspect` the conflict
/// stays unresolved and `resolve_metadata` isn't asked.
#[tokio_test]
async fn metadata_answers_dont_decide_chunks() -> TestResult {
    use Op::*;
    let (source, target) = (Side::Source, Side::Target);
    type Case = (&'static str, Vec<Op>, Vec<Op>, (&'static str, Cause));
    let cases: Vec<Case> = vec![
        (
            "arrays created on both, with chunks",
            vec![AddArray("/n"), ArrayAttrs("/n", 1), WriteChunk("/n", [0, 0])],
            vec![AddArray("/n"), ArrayAttrs("/n", 2), WriteChunk("/n", [1, 1])],
            ("/n", Cause::CreatedOnBoth),
        ),
        (
            "arrays created on both, one with chunks",
            vec![AddArray("/n"), ArrayAttrs("/n", 1)],
            vec![AddArray("/n"), ArrayAttrs("/n", 2), WriteChunk("/n", [1, 1])],
            ("/n", Cause::CreatedOnBoth),
        ),
        (
            "an array and a group created on both",
            vec![AddArray("/n")],
            vec![AddGroup("/n")],
            ("/n", Cause::CreatedOnBoth),
        ),
        (
            "the target deletes a changed array",
            vec![DeleteArray("/a")],
            vec![ArrayAttrs("/a", 1), WriteChunk("/a", [2, 2])],
            ("/a", Cause::DeletedVsChanged { deleted_by: target }),
        ),
        (
            "the source deletes a changed array",
            vec![ArrayAttrs("/a", 1), WriteChunk("/a", [2, 2])],
            vec![DeleteArray("/a")],
            ("/a", Cause::DeletedVsChanged { deleted_by: source }),
        ),
    ];
    for (name, on_main, on_dev, (p, cause)) in &cases {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| {
            add_array(s, "/a", &[4, 4]).await?;
            write_chunk(s, "/a", &[0, 0], chunk_bytes(0)).await?;
            Ok(())
        })
        .await?;
        let main_tip =
            commit(&repo, "main", async |s| apply_ops(s, on_main, 1, &[4, 4]).await)
                .await?;
        commit(&repo, "dev", async |s| apply_ops(s, on_dev, 2, &[4, 4]).await).await?;
        // source's metadata, target's chunks
        let resolver = Arc::new(Scripted {
            metadata: Box::new(|_| Ok(MetadataResolution::TakeSource)),
            chunks: ChunksResolution::TakeTarget,
            ..Scripted::default()
        });
        let err =
            merge_with(&repo, Arc::<Scripted>::clone(&resolver)).await.expect_err(name);
        let RepositoryErrorKind::MergeFailed { conflicts, .. } = err.kind else {
            panic!("{name}: MergeFailed expected, got {err}");
        };
        let want = [UnresolvedConflict {
            path: path(p),
            cause: *cause,
            chunks: None,
            target_moved_to: None,
            source_moved_to: None,
        }];
        assert_eq!(conflicts, want, "{name}");
        assert_eq!(resolver.calls(), [Call::Node(p.to_string(), *cause)], "{name}");
        assert_eq!(repo.lookup_branch("main").await?, main_tip, "{name}");
    }
    Ok(())
}

/// Refless arrays created on both sides with other metadata: the metadata answer
/// decides, there are no chunks.
#[tokio_test]
async fn metadata_answer_for_refless_arrays_created_on_both() -> TestResult {
    use Op::*;
    for answer in [MetadataResolution::TakeTarget, MetadataResolution::TakeSource] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| {
            s.add_group(path("/u"), group_meta(&serde_json::json!({}))).await?;
            Ok(())
        })
        .await?;
        let on_main = [AddArray("/n"), ArrayAttrs("/n", 1)];
        let on_dev = [AddArray("/n"), ArrayAttrs("/n", 2)];
        commit(&repo, "main", async |s| apply_ops(s, &on_main, 1, &[4, 4]).await).await?;
        commit(&repo, "dev", async |s| apply_ops(s, &on_dev, 2, &[4, 4]).await).await?;
        let (main, dev) = (state(&repo, "main").await?, state(&repo, "dev").await?);
        let answer2 = answer.clone();
        let resolver = Arc::new(Scripted::metadata(move |_| answer2.clone()));
        resolved(&repo, &resolver).await?;
        let cause = Cause::CreatedOnBoth;
        assert_eq!(
            resolver.calls(),
            [
                Call::Node("/n".to_string(), cause),
                Call::Metadata("/n".to_string(), cause)
            ]
        );
        let want = match answer {
            MetadataResolution::TakeTarget => main,
            _ => dev,
        };
        assert_eq!(state(&repo, "main").await?, want, "{answer:?}");
    }
    Ok(())
}

// Merge timings of bigger repositories (review 1, F11: range diffs decode only the
// range). Ignored: they print wall time and GETs, run with `--run-ignored only`.
mod merge_size_benches {
    use icechunk::{config::Ic3Config, storage::metering::MeteringStorage};

    use super::*;

    fn gets(storage: &MeteringStorage) -> u64 {
        storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests)
    }

    async fn metered_repo(
        max_bytes: u64,
    ) -> TestResult<(Repository, Arc<dyn Storage + Send + Sync>, Arc<MeteringStorage>)>
    {
        let inner = new_in_memory_storage().await?;
        let metered = Arc::new(MeteringStorage::new(Arc::clone(&inner)));
        let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(&metered) as _;
        let config = Ic3Config {
            in_record_refs_max_bytes: Some(max_bytes),
            ..Ic3Config::default()
        };
        let repo = create_v3_with(&storage, &config).await?;
        Ok((repo, storage, metered))
    }

    async fn timed_merge(
        label: &str,
        storage: &Arc<dyn Storage + Send + Sync>,
        metered: &MeteringStorage,
    ) -> TestResult {
        let cold = Repository::open(Arc::clone(storage)).execute().await?;
        let (before, start) = (gets(metered), std::time::Instant::now());
        let out = cold.merge(&branch("dev"), "main", MergeOptions::default()).await?;
        assert!(matches!(out, MergeOutcome::Merged(_)));
        println!("{label}: {:?}, {} GETs", start.elapsed(), gets(metered) - before);
        Ok(())
    }

    /// n in-tree arrays of 24 refs, one chunk written in each by both sides.
    async fn in_tree_arrays_changed_on_both_sides(n: usize) -> TestResult {
        let (repo, storage, metered) = metered_repo(96).await?;
        fork(&repo, async |s| {
            for i in 0..n {
                let p = format!("/a{i:06}");
                add_array(s, &p, &[8, 8]).await?;
                for c in 0..24u32 {
                    write_chunk(s, &p, &[c / 8, c % 8], inline_bytes(c as u8)).await?;
                }
            }
            Ok(())
        })
        .await?;
        for (b, col) in [("main", 6u32), ("dev", 7)] {
            commit(&repo, b, async |s| {
                for i in 0..n {
                    write_chunk(
                        s,
                        &format!("/a{i:06}"),
                        &[7, col],
                        inline_bytes(col as u8),
                    )
                    .await?;
                }
                Ok(())
            })
            .await?;
        }
        let label = format!("{n} in-tree arrays changed on both sides");
        timed_merge(&label, &storage, &metered).await
    }

    #[tokio_test]
    #[ignore = "benchmark"]
    async fn merge_sizes() -> TestResult {
        for n in [500usize, 2_000] {
            let (repo, storage, metered) = metered_repo(96).await?;
            fork(&repo, async |s| {
                s.add_group(path("/m"), group_meta(&serde_json::json!({}))).await?;
                s.add_group(path("/d"), group_meta(&serde_json::json!({}))).await?;
                Ok(())
            })
            .await?;
            for (b, top) in [("main", "/m"), ("dev", "/d")] {
                commit(&repo, b, async |s| {
                    for i in 0..n {
                        let meta = group_meta(&serde_json::json!({"i": i}));
                        s.add_group(path(&format!("{top}/g{i:06}")), meta).await?;
                    }
                    Ok(())
                })
                .await?;
            }
            timed_merge(&format!("{n} new groups per side"), &storage, &metered).await?;
        }
        for n in [500usize, 2_000] {
            in_tree_arrays_changed_on_both_sides(n).await?;
        }
        Ok(())
    }

    #[tokio_test]
    #[ignore = "benchmark"]
    async fn merge_shapes() -> TestResult {
        // the source creates n in-tree arrays, main has an unrelated commit
        for n in [500usize, 2_000] {
            let (repo, storage, metered) = metered_repo(96).await?;
            fork(&repo, async |s| {
                s.add_group(path("/m"), group_meta(&serde_json::json!({}))).await?;
                Ok(())
            })
            .await?;
            unrelated_group(&repo, "main", "/t").await?;
            commit(&repo, "dev", async |s| {
                for i in 0..n {
                    let p = format!("/a{i:06}");
                    add_array(s, &p, &[8, 8]).await?;
                    for c in 0..24u32 {
                        write_chunk(s, &p, &[c / 8, c % 8], inline_bytes(c as u8))
                            .await?;
                    }
                }
                Ok(())
            })
            .await?;
            timed_merge(&format!("{n} new in-tree arrays"), &storage, &metered).await?;
        }
        // one array, n chunks changed on each side, disjoint
        for n in [5_000u32, 20_000] {
            let (repo, storage, metered) = metered_repo(96).await?;
            fork(&repo, async |s| {
                add_array(s, "/a", &[1000, 1000]).await?;
                for i in 0..1000u32 {
                    write_chunk(s, "/a", &[i, 999], inline_bytes(1)).await?;
                }
                Ok(())
            })
            .await?;
            for (b, col) in [("main", 0u32), ("dev", 500)] {
                commit(&repo, b, async |s| {
                    for i in 0..n {
                        write_chunk(
                            s,
                            "/a",
                            &[i % 1000, col + i / 1000],
                            inline_bytes(2),
                        )
                        .await?;
                    }
                    Ok(())
                })
                .await?;
            }
            let label = format!("{n} chunks per side of one array");
            timed_merge(&label, &storage, &metered).await?;
        }
        // the source deletes n sibling groups with one array each
        for n in [500usize, 2_000] {
            let (repo, storage, metered) = metered_repo(1024).await?;
            fork(&repo, async |s| {
                for i in 0..n {
                    let g = format!("/g{i:06}");
                    s.add_group(path(&g), group_meta(&serde_json::json!({}))).await?;
                    add_array(s, &format!("{g}/x"), &[2, 2]).await?;
                }
                Ok(())
            })
            .await?;
            unrelated_group(&repo, "main", "/t").await?;
            commit(&repo, "dev", async |s| {
                for i in 0..n {
                    s.delete_group(path(&format!("/g{i:06}"))).await?;
                }
                Ok(())
            })
            .await?;
            let label = format!("{n} groups deleted by the source");
            timed_merge(&label, &storage, &metered).await?;
        }
        // both sides change the attributes of n different groups
        for n in [500usize, 2_000] {
            let (repo, storage, metered) = metered_repo(1024).await?;
            fork(&repo, async |s| {
                for i in 0..2 * n {
                    let g = format!("/g{i:06}");
                    s.add_group(path(&g), group_meta(&serde_json::json!({}))).await?;
                }
                Ok(())
            })
            .await?;
            for (b, first) in [("main", 0usize), ("dev", n)] {
                commit(&repo, b, async |s| {
                    for i in first..first + n {
                        let g = format!("/g{i:06}");
                        let meta = group_meta(&serde_json::json!({"v": 1}));
                        s.update_group(&path(&g), meta).await?;
                    }
                    Ok(())
                })
                .await?;
            }
            timed_merge(&format!("{n} groups updated per side"), &storage, &metered)
                .await?;
        }
        Ok(())
    }
}

// ---- review 1, F7: merges in opposite directions that overlap in time ----

/// Merges `main` into `dev` through its own repository handle on the first call (the
/// opposite merge lands while this one runs), then takes the source's side.
struct MergesBack {
    repo: Repository,
    calls: Mutex<usize>,
}

#[async_trait]
impl MergeConflictResolver for MergesBack {
    async fn resolve_node(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        let call = {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            *calls
        };
        if call == 1 {
            let options = MergeOptions {
                resolver: Some(Arc::new(Scripted::node(NodeResolution::TakeSource))),
                ..MergeOptions::default()
            };
            let out = self.repo.merge(&branch("main"), "dev", options).await?;
            assert!(matches!(out, MergeOutcome::Merged(_)), "{out:?}");
        }
        Ok(NodeResolution::TakeSource)
    }
}

/// The source branch moving during an attempt starts the merge over on its new tip:
/// the two merges don't criss-cross, and later merges find a single base.
#[tokio_test]
async fn opposite_merges_overlapping_in_time() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m0 = metadata_on_both(&repo).await?;
    let resolver = Arc::new(MergesBack {
        repo: Repository::open(Arc::clone(&storage)).execute().await?,
        calls: Mutex::new(0),
    });
    let options = MergeOptions {
        resolver: Some(Arc::<MergesBack>::clone(&resolver)),
        ..MergeOptions::default()
    };
    let MergeOutcome::Merged(x) = repo.merge(&branch("dev"), "main", options).await?
    else {
        panic!("a merge commit expected");
    };
    // the second attempt finds main's tip behind dev's merge commit: fast path
    assert_eq!(*resolver.calls.lock().unwrap(), 1);
    let z = repo.lookup_branch("dev").await?;
    assert_eq!(repo.lookup_snapshot(&z).await?.merge_source, Some(m0.clone()));
    let info = repo.lookup_snapshot(&x).await?;
    assert_eq!((info.parent_id, info.merge_source), (Some(m0), Some(z)));
    assert_eq!(state(&repo, "main").await?, state(&repo, "dev").await?);

    unrelated_group(&repo, "main", "/after_t").await?;
    unrelated_group(&repo, "dev", "/after_s").await?;
    merged(&repo, "dev", "main").await?;
    merged(&repo, "main", "dev").await?;
    assert_eq!(state(&repo, "main").await?, state(&repo, "dev").await?);
    Ok(())
}

// ---- review 1, F4: amending a merge commit the other branch already merged ----

/// `X` merges `dev` into `main`, `Z` merges `main` back into `dev`; amending `X` then
/// leaves the branches criss-crossed: every later merge between them fails.
#[tokio_test]
async fn amended_merge_commit_merged_elsewhere_is_criss_cross() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    diverged(&repo).await?;
    unrelated_group(&repo, "main", "/t1").await?;
    merged(&repo, "dev", "main").await?;
    merged(&repo, "main", "dev").await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/h"), group_meta(&serde_json::json!({}))).await?;
    session.commit("amended").amend().execute().await?;
    unrelated_group(&repo, "dev", "/d9").await?;
    for (source, into) in [("dev", "main"), ("main", "dev")] {
        let err = merge(&repo, source, into).await.expect_err("criss-cross");
        assert!(
            matches!(&err.kind, RepositoryErrorKind::MergeBaseAmbiguous { candidates } if candidates.len() == 2),
            "{source} -> {into}: {err}"
        );
    }
    Ok(())
}

// ---- review 1, F12: a source snapshot with a timestamp ahead of the local clock ----

/// The merge commit is ordered after the target only, as a commit after its parent: a
/// source written by a machine whose clock is ahead merges, on both paths.
#[tokio_test]
async fn source_timestamp_ahead_of_the_clock() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let m = fork(&repo, async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    })
    .await?;
    let s = unrelated_group(&repo, "dev", "/s").await?;
    let t = unrelated_group(&repo, "main", "/t").await?;
    let am = repo.asset_manager();
    let source = am.fetch_snapshot_v3(&s).await?;
    // a snapshot of the source's content, written an hour from now
    let ahead = am
        .write_snapshot_v3(&SnapshotData {
            id: SnapshotId::random(),
            flushed_at: source.data.flushed_at + chrono::TimeDelta::hours(1),
            ..source.data.clone()
        })
        .await?;
    let base = am.fetch_snapshot_v3(&m).await?;
    let config = repo.config().clone();
    let resolver = BasicMergeConflictResolver::default();
    for target in [m.clone(), t] {
        let target_snap = am.fetch_snapshot_v3(&target).await?;
        let mut sessions = Vec::new();
        // `ahead` is not in the repo info: the source session reads `s`, its content
        for id in [&m, &target, &s] {
            sessions
                .push(repo.readonly_session(&VersionInfo::SnapshotId(id.clone())).await?);
        }
        let [b, t, s] = sessions.try_into().expect("three sessions");
        let ctx = SolverContext { base: &b, target: &t, source: &s };
        let merged = merge_snapshots(MergeRequest {
            am,
            config: &config,
            base: &base,
            target: &target_snap,
            source: &ahead,
            parent: &target,
            resolver: &resolver,
            ctx: &ctx,
            message: "merge",
            properties: SnapshotProperties::default(),
        })
        .await?;
        let MergeResult::Snapshot(x) = merged else {
            panic!("a merge snapshot expected, got {merged:?}");
        };
        assert!(x.data.flushed_at > target_snap.data.flushed_at);
    }
    Ok(())
}

// ---- review 1, test coverage: the root group, virtual refs, number of dimensions ----

mod review_1_edge_cases {
    use icechunk::format::{
        manifest::{ChunkPayload, VirtualChunkLocation, VirtualChunkRef},
        snapshot::DimensionName,
    };
    use pretty_assertions::assert_eq;

    use super::*;

    /// `dev` branched at the repository's first snapshot, which has no root group.
    async fn from_empty(repo: &Repository) -> TestResult<SnapshotId> {
        let initial = repo.lookup_branch("main").await?;
        repo.create_branch("dev", &initial).await?;
        Ok(initial)
    }

    /// Both branches create the root group, each with a child.
    async fn roots_on_both(v: [u32; 2]) -> TestResult<(Repository, SnapshotId)> {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        let initial = from_empty(&repo).await?;
        for (b, child, v) in [("main", "/t", v[0]), ("dev", "/s", v[1])] {
            commit(&repo, b, async |s| {
                s.add_group(path("/"), group_meta(&serde_json::json!({"v": v}))).await?;
                add_array(s, child, &[2, 2]).await?;
                write_chunk(s, child, &[0, 0], chunk_bytes(v as usize)).await?;
                Ok(())
            })
            .await?;
        }
        Ok((repo, initial))
    }

    #[tokio_test]
    async fn root_group_created_on_both_sides() -> TestResult {
        // equal root groups, different children
        let (repo, initial) = roots_on_both([1, 1]).await?;
        let want = expected(&repo, &initial, "main", "dev").await?;
        merged(&repo, "dev", "main").await?;
        let got = state(&repo, "main").await?;
        assert_eq!(got, want);
        assert_eq!(got.keys().collect::<Vec<_>>(), ["/", "/s", "/t"]);

        // different root groups
        let (repo, _) = roots_on_both([1, 2]).await?;
        assert_eq!(
            merge_conflicts(&repo).await?,
            [UnresolvedConflict {
                path: path("/"),
                cause: Cause::CreatedOnBoth,
                chunks: None,
                target_moved_to: None,
                source_moved_to: None
            }]
        );
        for (answer, v) in
            [(MetadataResolution::TakeSource, 2), (MetadataResolution::TakeTarget, 1)]
        {
            let (repo, _) = roots_on_both([1, 2]).await?;
            let resolver = Arc::new(Scripted::metadata(move |_| answer.clone()));
            resolved(&repo, &resolver).await?;
            let got = state(&repo, "main").await?;
            assert_eq!(got["/"].0["attributes"], serde_json::json!({"v": v}));
            assert_eq!(got.keys().collect::<Vec<_>>(), ["/", "/s", "/t"]);
        }
        Ok(())
    }

    /// One branch makes the root an array; the other creates the root group with a
    /// child, or only the child (no root record).
    async fn root_array_vs_group(
        source_has_the_array: bool,
        root_record: bool,
    ) -> TestResult<Repository> {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        from_empty(&repo).await?;
        let (array_side, group_side) =
            if source_has_the_array { ("dev", "main") } else { ("main", "dev") };
        commit(&repo, array_side, async |s| {
            add_array(s, "/", &[2, 2]).await?;
            write_chunk(s, "/", &[0, 0], chunk_bytes(0)).await?;
            Ok(())
        })
        .await?;
        commit(&repo, group_side, async |s| {
            if root_record {
                s.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
            }
            s.add_group(path("/s"), group_meta(&serde_json::json!({}))).await?;
            Ok(())
        })
        .await?;
        Ok(repo)
    }

    #[tokio_test]
    async fn root_array_on_one_side() -> TestResult {
        for source_has_the_array in [false, true] {
            for root_record in [true, false] {
                let case = format!(
                    "source array {source_has_the_array}, root record {root_record}"
                );
                let repo = root_array_vs_group(source_has_the_array, root_record).await?;
                let conflicts = merge_conflicts(&repo).await?;
                assert_eq!(
                    conflicts
                        .iter()
                        .map(|c| (c.path.to_string(), c.cause))
                        .collect::<Vec<_>>(),
                    [("/".to_string(), Cause::CreatedOnBoth)],
                    "{case}"
                );
                for (answer, side) in [
                    (NodeResolution::TakeSource, "dev"),
                    (NodeResolution::TakeTarget, "main"),
                ] {
                    let repo =
                        root_array_vs_group(source_has_the_array, root_record).await?;
                    let want = state(&repo, side).await?;
                    resolved(&repo, &Arc::new(Scripted::node(answer))).await?;
                    let got = state(&repo, "main").await?;
                    assert_eq!(got, want, "{case}, {answer:?}");
                    assert_no_node_under_array(&got, &case);
                }
            }
        }
        Ok(())
    }

    fn virtual_ref(offset: u64) -> ChunkPayload {
        ChunkPayload::Virtual(VirtualChunkRef {
            location: VirtualChunkLocation::from_url("s3://bucket/data/file.nc")
                .expect("a location"),
            offset,
            length: 8,
            checksum: None,
        })
    }

    async fn chunk_ref(
        repo: &Repository,
        on: &str,
        p: &str,
        c: &[u32],
    ) -> TestResult<Option<ChunkPayload>> {
        let session = repo.readonly_session(&branch(on)).await?;
        Ok(session.get_chunk_ref(&path(p), &coords(c)).await?)
    }

    #[tokio_test]
    async fn equal_virtual_refs_on_both_sides() -> TestResult {
        // an existing array: equal refs at the same coordinates are not a collision
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| add_array(s, "/v", &[4, 4]).await).await?;
        for (b, row, offset) in [("main", 2, 100), ("dev", 3, 200)] {
            commit(&repo, b, async |s| {
                s.set_chunk_ref(path("/v"), coords(&[1, 0]), Some(virtual_ref(0)))
                    .await?;
                s.set_chunk_ref(path("/v"), coords(&[row, 0]), Some(virtual_ref(offset)))
                    .await?;
                Ok(())
            })
            .await?;
        }
        merged(&repo, "dev", "main").await?;
        for (row, offset) in [(1, 0), (2, 100), (3, 200)] {
            assert_eq!(
                chunk_ref(&repo, "main", "/v", &[row, 0]).await?,
                Some(virtual_ref(offset))
            );
        }

        // arrays created on both sides with equal metadata and equal virtual refs
        // conflict, as all arrays created on both sides with refs do
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| {
            s.add_group(path("/u"), group_meta(&serde_json::json!({}))).await?;
            Ok(())
        })
        .await?;
        for b in ["main", "dev"] {
            commit(&repo, b, async |s| {
                add_array(s, "/w", &[2, 2]).await?;
                s.set_chunk_ref(path("/w"), coords(&[0, 0]), Some(virtual_ref(0)))
                    .await?;
                Ok(())
            })
            .await?;
        }
        assert_eq!(
            merge_conflicts(&repo).await?,
            [UnresolvedConflict {
                path: path("/w"),
                cause: Cause::CreatedOnBoth,
                chunks: None,
                target_moved_to: None,
                source_moved_to: None
            }]
        );
        Ok(())
    }

    #[tokio_test]
    async fn virtual_against_native_ref() -> TestResult {
        for answer in [ChunksResolution::TakeSource, ChunksResolution::TakeTarget] {
            let storage = new_in_memory_storage().await?;
            let repo = create_v3(&storage).await?;
            fork(&repo, async |s| add_array(s, "/v", &[2, 2]).await).await?;
            commit(&repo, "dev", async |s| {
                s.set_chunk_ref(path("/v"), coords(&[0, 0]), Some(virtual_ref(0)))
                    .await?;
                Ok(())
            })
            .await?;
            commit(&repo, "main", async |s| {
                write_chunk(s, "/v", &[0, 0], chunk_bytes(1)).await?;
                Ok(())
            })
            .await?;
            assert_eq!(
                merge_conflicts(&repo).await?,
                [same_chunks("/v", 1, &[vec![0, 0]])]
            );
            let native = chunk_ref(&repo, "main", "/v", &[0, 0]).await?;
            assert!(matches!(native, Some(ChunkPayload::Native(_))), "{native:?}");
            resolved(&repo, &Arc::new(Scripted::chunks(answer))).await?;
            let want = match answer {
                ChunksResolution::TakeSource => Some(virtual_ref(0)),
                _ => native,
            };
            assert_eq!(chunk_ref(&repo, "main", "/v", &[0, 0]).await?, want);
        }
        Ok(())
    }

    fn one_dim_meta(len: u64) -> Bytes {
        serde_json::to_vec(&serde_json::json!({
            "zarr_format": 3, "node_type": "array", "shape": [len], "data_type": "int32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
            "dimension_names": ["t"],
        }))
        .expect("JSON")
        .into()
    }

    /// `/a` is 4 × 4 with two chunks; `dev` makes it one-dimensional and writes a
    /// chunk; `main` writes a chunk of the 4 × 4 array, or changes something else.
    async fn ndim_changed_on_source(target_writes: bool) -> TestResult<Repository> {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| {
            add_array(s, "/a", &[4, 4]).await?;
            write_chunk(s, "/a", &[0, 0], chunk_bytes(0)).await?;
            write_chunk(s, "/a", &[1, 1], chunk_bytes(1)).await?;
            Ok(())
        })
        .await?;
        commit(&repo, "dev", async |s| {
            let dims = Some(vec![DimensionName::Name("t".to_string())]);
            s.update_array(&path("/a"), shape(&[4]), dims, one_dim_meta(4)).await?;
            write_chunk(s, "/a", &[2], chunk_bytes(2)).await?;
            Ok(())
        })
        .await?;
        if target_writes {
            commit(&repo, "main", async |s| {
                write_chunk(s, "/a", &[3, 3], chunk_bytes(3)).await?;
                Ok(())
            })
            .await?;
        } else {
            unrelated_group(&repo, "main", "/t").await?;
        }
        Ok(repo)
    }

    #[tokio_test]
    async fn source_changes_the_number_of_dimensions() -> TestResult {
        let repo = ndim_changed_on_source(false).await?;
        merged(&repo, "dev", "main").await?;
        assert_eq!(state(&repo, "main").await?["/a"], state(&repo, "dev").await?["/a"]);

        let repo = ndim_changed_on_source(true).await?;
        assert_eq!(
            merge_conflicts(&repo).await?,
            [UnresolvedConflict {
                path: path("/a"),
                cause: Cause::MetadataVsChunks { metadata_changed_by: Side::Source },
                chunks: None,
                target_moved_to: None,
                source_moved_to: None
            }]
        );
        // the source's metadata: its array
        let repo = ndim_changed_on_source(true).await?;
        let want = state(&repo, "dev").await?["/a"].clone();
        let resolver = Arc::new(Scripted::metadata(|_| MetadataResolution::TakeSource));
        resolved(&repo, &resolver).await?;
        assert_eq!(state(&repo, "main").await?["/a"], want);
        // the target's metadata: chunks still merge, so the base chunks the source's
        // reshape removed are gone
        let repo = ndim_changed_on_source(true).await?;
        let mut want = state(&repo, "main").await?["/a"].clone();
        want.1.retain(|c, _| *c == [3, 3]);
        let resolver = Arc::new(Scripted::metadata(|_| MetadataResolution::TakeTarget));
        resolved(&repo, &resolver).await?;
        assert_eq!(state(&repo, "main").await?["/a"], want);
        Ok(())
    }
}

// ---- merge cost (review 1: F2, F10) ----

mod merge_cost {
    use std::collections::btree_map::Entry;

    use icechunk::{
        format::v3::{ids::CommitStamp, record::RecordBody},
        ic3::read::existing_record,
        storage::{latency::LatencyStorage, metering::MeteringStorage},
    };
    use pretty_assertions::assert_eq;

    use super::*;

    /// Equal `refs_stamp`s of one array id mean equal chunks, over every snapshot of
    /// every branch: a merge skips comparing in-tree refs with equal stamps.
    async fn check_stamps(repo: &Repository) -> TestResult {
        let mut snapshots = BTreeSet::new();
        for b in repo.list_branches().await? {
            let ancestry = repo.ancestry(&branch(&b)).await?;
            let infos: Vec<_> = ancestry.try_collect().await?;
            snapshots.extend(infos.into_iter().map(|info| info.id));
        }
        let am = repo.asset_manager();
        type Seen = (SnapshotId, String, BTreeMap<Vec<u32>, Bytes>);
        let mut seen: BTreeMap<(NodeId, CommitStamp), Seen> = BTreeMap::new();
        for id in snapshots {
            let snap = am.fetch_snapshot_v3(&id).await?;
            for (p, (_, chunks)) in snapshot_state(repo, &id).await? {
                let rec = existing_record(am, &snap, &path(&p)).await?.expect("a node");
                let (RecordBody::Array(meta), node) = (&rec.body, rec.id.clone()) else {
                    continue;
                };
                let Some(stamp) = meta.refs_stamp else { continue };
                match seen.entry((node, stamp)) {
                    Entry::Occupied(e) => {
                        let (other, q, want) = e.get();
                        assert_eq!(&chunks, want, "{p} in {id}, {q} in {other}");
                    }
                    Entry::Vacant(e) => {
                        e.insert((id.clone(), p, chunks));
                    }
                }
            }
        }
        Ok(())
    }

    fn gets(storage: &MeteringStorage) -> u64 {
        storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests)
    }

    /// The GETs of 12 cold merges of `dev` into `main`; each round `dev` writes 100 new
    /// chunks of one in-tree array, and `main` one more when `main_writes`.
    async fn merge_gets(main_writes: bool) -> TestResult<Vec<u64>> {
        let inner = new_in_memory_storage().await?;
        let metered = Arc::new(MeteringStorage::new(Arc::clone(&inner)));
        let storage: Arc<dyn Storage + Send + Sync> =
            Arc::<MeteringStorage>::clone(&metered);
        let repo = create_v3_with(&storage, &small_tree_config()).await?;
        let all: Vec<Vec<u32>> = random_coords(8000, 200, 200).into_iter().collect();
        fork(&repo, async |s| {
            add_array(s, "/a", &[200, 200]).await?;
            for (i, c) in all[..3000].iter().enumerate() {
                write_chunk(s, "/a", c, inline_bytes((i % 250) as u8)).await?;
            }
            Ok(())
        })
        .await?;
        let per_round = 100;
        let mut out = Vec::new();
        for round in 0..12 {
            let lo = 3000 + round * per_round;
            commit(&repo, "dev", async |s| {
                for (i, c) in all[lo..lo + per_round].iter().enumerate() {
                    write_chunk(s, "/a", c, inline_bytes((i % 250) as u8)).await?;
                }
                Ok(())
            })
            .await?;
            if main_writes {
                commit(&repo, "main", async |s| {
                    write_chunk(s, "/a", &all[7000 + round], inline_bytes(7)).await?;
                    Ok(())
                })
                .await?;
            }
            // a cold process: empty caches
            let cold = Repository::open(Arc::clone(&storage)).execute().await?;
            let before = gets(&metered);
            merged(&cold, "dev", "main").await?;
            out.push(gets(&metered) - before);
        }
        let expected: BTreeMap<_, _> = all[..3000]
            .iter()
            .enumerate()
            .chain(
                all[3000..3000 + 12 * per_round]
                    .iter()
                    .enumerate()
                    .map(|(i, c)| (i % per_round, c)),
            )
            .map(|(i, c)| (c.clone(), inline_bytes((i % 250) as u8)))
            .chain(
                (0..12)
                    .filter(|_| main_writes)
                    .map(|r| (all[7000 + r].clone(), inline_bytes(7))),
            )
            .collect();
        assert_eq!(state(&repo, "main").await?["/a"].1, expected);
        check_stamps(&repo).await?;
        Ok(out)
    }

    /// Stamps stay a change marker through merges: refs exactly the source's carry
    /// its stamp, any others a fresh one. Covers regridded copies (a `Replace` with a
    /// smaller shape of an array the target deleted), blended refs, and merges in
    /// both directions.
    #[tokio_test]
    async fn merge_stamps_mean_equal_refs() -> TestResult {
        for in_tree in [false, true] {
            let case = format!("in tree: {in_tree}");
            let storage = new_in_memory_storage().await?;
            let repo = create_v3_with(&storage, &small_tree_config()).await?;
            resize_base(&repo, in_tree).await?;
            // a resolution that shrinks the array regrids the target's refs
            // (DeletedVsChanged + Replace no longer reaches copy_regridded, review 1 F6)
            commit(&repo, "main", async |s| {
                write_chunks(s, "/a", [vec![1, 1], vec![7, 7]], 100).await
            })
            .await?;
            commit(&repo, "dev", async |s| {
                apply_ops(s, &[Op::Resize("/a", [4, 4])], 2, &[]).await
            })
            .await?;
            let resolver =
                Arc::new(Scripted::metadata(|_| MetadataResolution::TakeSource));
            resolved(&repo, &resolver).await.map_err(|e| format!("{case}: {e}"))?;
            assert!(!state(&repo, "main").await?["/a"].1.is_empty(), "{case}");
            check_stamps(&repo).await?;

            // refs blended or taken from the source, in merges both ways
            let storage = new_in_memory_storage().await?;
            let repo = create_v3_with(&storage, &small_tree_config()).await?;
            let n = if in_tree { 40 } else { 2 };
            let all: Vec<Vec<u32>> = random_coords(n + 8, 20, 20).into_iter().collect();
            fork(&repo, async |s| {
                add_array(s, "/b", &[20, 20]).await?;
                write_chunks(s, "/b", all[..n].to_vec(), 0).await
            })
            .await?;
            let rounds =
                [("dev", "main"), ("main", "dev"), ("dev", "main"), ("main", "dev")];
            for (i, (from, into)) in rounds.into_iter().enumerate() {
                let c = n + 2 * i;
                commit(&repo, from, async |s| {
                    write_chunks(s, "/b", [all[c].clone()], 100 + i).await
                })
                .await?;
                if i % 2 == 0 {
                    commit(&repo, into, async |s| {
                        write_chunks(s, "/b", [all[c + 1].clone()], 200 + i).await
                    })
                    .await?;
                }
                merged(&repo, from, into).await?;
                check_stamps(&repo).await?;
            }
        }
        Ok(())
    }

    /// The chunk phase reads ahead for many arrays at once: a merge of arrays both
    /// sides changed takes far less than one read latency per array. The clock is
    /// paused, so the time measured is the read latencies waited in sequence.
    #[tokio_test(start_paused = true)]
    async fn chunk_phase_reads_concurrently() -> TestResult {
        let inner = new_in_memory_storage().await?;
        let repo = create_v3_with(&inner, &small_tree_config()).await?;
        let (arrays, latency) = (64, 20);
        let all: Vec<Vec<u32>> = random_coords(202, 20, 20).into_iter().collect();
        let names: Vec<String> = (0..arrays).map(|i| format!("/a{i}")).collect();
        let m = fork(&repo, async |s| {
            for a in &names {
                add_array(s, a, &[20, 20]).await?;
                write_chunks(s, a, all[..200].to_vec(), 0).await?;
            }
            Ok(())
        })
        .await?;
        assert!(matches!(record_at(&repo, &m, "/a0").await?.refs, RecordRefs::InTree));
        for (on, c) in [("main", 200), ("dev", 201)] {
            commit(&repo, on, async |s| {
                for a in &names {
                    write_chunks(s, a, [all[c].clone()], 100).await?;
                }
                Ok(())
            })
            .await?;
        }
        let want = expected(&repo, &m, "main", "dev").await?;
        let slow: Arc<dyn Storage + Send + Sync> =
            Arc::new(LatencyStorage::new(Arc::clone(&inner), 0, latency));
        let cold = Repository::open(slow).execute().await?;
        let start = tokio::time::Instant::now();
        merged(&cold, "dev", "main").await?;
        let took = start.elapsed();
        assert_eq!(state(&repo, "main").await?, want);
        let sequential = std::time::Duration::from_millis(arrays * latency);
        println!("{arrays} arrays, {latency} ms per read: {took:?}");
        assert!(took < sequential / 2, "{took:?}");
        Ok(())
    }

    /// A later merge costs what the source changed since the previous one, not what
    /// earlier merges wrote.
    #[tokio_test]
    async fn later_merges_cost_what_the_source_changed() -> TestResult {
        for main_writes in [false, true] {
            let gets = merge_gets(main_writes).await?;
            println!("main writes: {main_writes}, GETs per merge: {gets:?}");
            let (first, last) = (gets[1], gets[gets.len() - 1]);
            assert!(last <= first + 8, "main writes: {main_writes}, {gets:?}");
        }
        Ok(())
    }
}

// ---- review 2, F1: a job in its turn reads a page a suspended read-ahead started ----

mod unpolled_cache_fills {
    use icechunk::{
        config::Ic3Config, format::ChunkIndices, storage::latency::LatencyStorage,
    };
    use pretty_assertions::assert_eq;

    use super::*;

    /// Forty 8x8 in-tree arrays with every chunk written, so that neighbours share
    /// chunk-refs leaves. Odd arrays are changed on both sides (`ThreeWay`: their
    /// read-ahead looks up the target's leaves), even arrays by the source only (their
    /// flush reads the target's leaves in the job's turn). Returns the fork point.
    async fn shared_leaves(
        storage: &Arc<dyn Storage + Send + Sync>,
        batch: Option<u64>,
    ) -> TestResult<(Repository, SnapshotId)> {
        let config = Ic3Config {
            in_record_refs_max_bytes: Some(96),
            merge_refs_batch: batch,
            ..small_tree_config()
        };
        let repo = create_v3_with(storage, &config).await?;
        let names: Vec<String> = (0..40).map(|i| format!("/a{i:03}")).collect();
        let m = fork(&repo, async |s| {
            for a in &names {
                add_array(s, a, &[8, 8]).await?;
                for i in 0..64u32 {
                    write_chunk(s, a, &[i / 8, i % 8], chunk_bytes(i as usize)).await?;
                }
            }
            Ok(())
        })
        .await?;
        assert!(matches!(record_at(&repo, &m, "/a000").await?.refs, RecordRefs::InTree));
        commit(&repo, "main", async |s| {
            for a in names.iter().skip(1).step_by(2) {
                write_chunk(s, a, &[3, 3], chunk_bytes(100)).await?;
            }
            Ok(())
        })
        .await?;
        commit(&repo, "dev", async |s| {
            for (i, a) in names.iter().enumerate() {
                write_chunk(s, a, &[7, 7], chunk_bytes(200)).await?;
                if i % 2 == 1 {
                    write_chunk(s, a, &[0, 0], chunk_bytes(201)).await?;
                }
            }
            Ok(())
        })
        .await?;
        Ok((repo, m))
    }

    /// Merges `dev` into `main` through a cold repository with 20 ms reads.
    async fn cold_merge(
        storage: &Arc<dyn Storage + Send + Sync>,
        options: MergeOptions,
    ) -> TestResult {
        let slow: Arc<dyn Storage + Send + Sync> =
            Arc::new(LatencyStorage::new(Arc::clone(storage), 0, 20));
        let cold = Repository::open(slow).execute().await?;
        let dev = branch("dev");
        let merge = cold.merge(&dev, "main", options);
        let out = tokio::time::timeout(std::time::Duration::from_secs(60), merge)
            .await
            .map_err(|_| "the merge doesn't finish")??;
        assert!(matches!(out, MergeOutcome::Merged(_)), "{out:?}");
        Ok(())
    }

    /// A flush in a job's turn reads target leaves whose fetch a later job's
    /// read-ahead started and then left unpolled.
    #[tokio_test]
    async fn a_flush_in_turn_reads_pages_a_read_ahead_started() -> TestResult {
        for batch in [Some(1), Some(3), None] {
            let storage = new_in_memory_storage().await?;
            let (repo, m) = shared_leaves(&storage, batch).await?;
            let want = expected(&repo, &m, "main", "dev").await?;
            cold_merge(&storage, MergeOptions::default()).await?;
            assert_eq!(state(&repo, "main").await?, want, "batch {batch:?}");
        }
        Ok(())
    }

    /// Takes the source's node after reading, through the target session, a chunk ref
    /// of another array.
    struct ReadsNeighbour {
        other: String,
    }

    #[async_trait]
    impl MergeConflictResolver for ReadsNeighbour {
        async fn resolve_node(
            &self,
            ctx: &SolverContext<'_>,
            _conflict: &NodeConflict<'_>,
        ) -> SolverResult<NodeResolution> {
            let read = ctx
                .target
                .get_chunk_ref(&path(&self.other), &ChunkIndices(vec![0, 0]))
                .await?;
            assert!(read.is_some());
            Ok(NodeResolution::TakeSource)
        }
    }

    /// The resolver of the first array's chunk collision reads target leaves whose
    /// fetch a later job's read-ahead started and then left unpolled.
    #[tokio_test]
    async fn a_resolver_reads_pages_a_read_ahead_started() -> TestResult {
        for other in ["/a003", "/a005", "/a007", "/a009", "/a021"] {
            let storage = new_in_memory_storage().await?;
            let (repo, m) = shared_leaves(&storage, None).await?;
            commit(&repo, "main", async |s| {
                write_chunk(s, "/a000", &[7, 7], chunk_bytes(300)).await?;
                Ok(())
            })
            .await?;
            let mut target = state(&repo, "main").await?;
            let source = state(&repo, "dev").await?;
            target.insert("/a000".to_string(), source["/a000"].clone());
            let want = merged_state(&snapshot_state(&repo, &m).await?, &target, &source);
            let options = MergeOptions {
                resolver: Some(Arc::new(ReadsNeighbour { other: other.to_string() })),
                ..MergeOptions::default()
            };
            cold_merge(&storage, options).await?;
            assert_eq!(state(&repo, "main").await?, want, "reading {other}");
        }
        Ok(())
    }
}
