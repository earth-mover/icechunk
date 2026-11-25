//! Node moves in spec version 3 repositories (design doc 022): what an uncommitted
//! rearrange session sees, and its commits.

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk::{
    Repository,
    diff::Diff,
    format::{
        Move, NodeId, Path, SnapshotId,
        snapshot::NodeType,
        v3::record::{NodeRecord, RecordBody, RecordRefs},
    },
    ic3::{
        index::IndexDefinition,
        query::{QueryExpr, QueryOutput, QueryResult},
        read::existing_record,
    },
    new_in_memory_storage,
    repository::VersionInfo,
    session::{Session, SessionErrorKind},
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;
use proptest::{prelude::*, sample::Index, test_runner::TestCaseError};

use crate::test_ic3::{
    add_array, chunk_bytes, chunk_coords, create_v3, create_v3_with, group_meta,
    main_session, path, random_coords, read_chunk, record_at, small_tree_config,
    write_chunk,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Every node of a session, path to id.
pub(crate) type View = BTreeMap<String, NodeId>;

/// Chunks written to an array: coordinates and bytes, in coordinate order.
pub(crate) type Written = Vec<(Vec<u32>, Bytes)>;

pub(crate) struct Fixture {
    pub(crate) repo: Repository,
    pub(crate) base: View,
    pub(crate) chunks: BTreeMap<String, Written>,
}

/// `/`, `/a`, `/a/g`, `/other` groups; `/a/x` and `/other/z` with refs in their
/// records, `/a/g/y` with refs in the chunk-refs tree.
pub(crate) async fn fixture() -> TestResult<Fixture> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, small_tree_config()).await?;
    let arrays = [
        ("/a/x", [20, 20], vec![vec![0, 1], vec![3, 2]]),
        ("/a/g/y", [64, 64], random_coords(100, 64, 64).into_iter().collect()),
        ("/other/z", [20, 20], vec![vec![1, 1], vec![2, 0]]),
    ];
    let mut session = repo.writable_session("main").await?;
    for g in ["/", "/a", "/a/g", "/other"] {
        session.add_group(path(g), group_meta(&serde_json::json!({}))).await?;
    }
    let mut chunks = BTreeMap::new();
    for (n, (p, lens, cs)) in arrays.into_iter().enumerate() {
        add_array(&mut session, p, &lens).await?;
        let mut written = Written::new();
        for (i, c) in cs.into_iter().enumerate() {
            let bytes = chunk_bytes(1000 * n + i);
            write_chunk(&mut session, p, &c, bytes.clone()).await?;
            written.push((c, bytes));
        }
        chunks.insert(p.to_string(), written);
    }
    let snap = session.commit("fixture").execute().await?;
    for (p, in_tree) in [("/a/x", false), ("/a/g/y", true), ("/other/z", false)] {
        let refs = record_at(&repo, &snap, p).await?.refs;
        assert_eq!(matches!(refs, RecordRefs::InTree), in_tree, "{p}: {refs:?}");
    }
    let base = view(&repo.rearrange_session("main").await?).await?;
    Ok(Fixture { repo, base, chunks })
}

pub(crate) async fn view(session: &Session) -> TestResult<View> {
    let mut out = View::new();
    for node in session.list_nodes(&Path::root()).await? {
        let node = node?;
        let p = node.path.to_string();
        assert!(out.insert(p.clone(), node.id).is_none(), "{p} listed twice");
    }
    Ok(out)
}

/// `view` with the node at `from` and everything under it moved to `to`.
pub(crate) fn moved(view: &View, from: &str, to: &str) -> View {
    let (from, to) = (path(from), path(to));
    view.iter()
        .map(|(p, id)| {
            let p = path(p);
            let p = if p == from || p.starts_with(&from) {
                let rest = p.as_str().strip_prefix(from.as_str()).unwrap_or_default();
                format!("{to}{rest}")
            } else {
                p.to_string()
            };
            (p, id.clone())
        })
        .collect()
}

pub(crate) async fn move_all(
    session: &mut Session,
    moves: &[(&str, &str)],
) -> TestResult {
    for (from, to) in moves {
        session.move_node(path(from), path(to)).await?;
    }
    Ok(())
}

/// The array at `at` has exactly the chunks written at `written_at`.
pub(crate) async fn assert_chunks(
    f: &Fixture,
    session: &Session,
    at: &str,
    written_at: &str,
) -> TestResult {
    let written = &f.chunks[written_at];
    let coords: Vec<Vec<u32>> = written.iter().map(|(c, _)| c.clone()).collect();
    assert_eq!(chunk_coords(session, at).await?, coords, "{at}");
    for (c, bytes) in written {
        assert_eq!(read_chunk(session, at, c).await?.as_ref(), Some(bytes), "{at} {c:?}");
    }
    Ok(())
}

async fn children(session: &Session, group: &str) -> TestResult<Vec<String>> {
    let mut out: Vec<String> = session
        .list_children(&path(group))
        .await?
        .into_iter()
        .map(|n| n.path.to_string())
        .collect();
    out.sort();
    Ok(out)
}

fn assert_not_found(res: Result<impl std::fmt::Debug, icechunk::session::SessionError>) {
    match res {
        Err(e) => {
            assert!(matches!(e.kind, SessionErrorKind::NodeNotFound { .. }), "{e}");
        }
        Ok(found) => panic!("found {found:?}"),
    }
}

#[tokio_test]
async fn move_group_view() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b")]).await?;
    for gone in ["/a", "/a/x", "/a/g", "/a/g/y"] {
        assert_not_found(session.get_node(&path(gone)).await);
    }
    for (now, was) in [("/b", "/a"), ("/b/x", "/a/x"), ("/b/g/y", "/a/g/y")] {
        assert_eq!(session.get_node(&path(now)).await?.id, f.base[was], "{now}");
    }
    let want: Vec<&str> = vec!["/", "/b", "/b/g", "/b/g/y", "/b/x", "/other", "/other/z"];
    assert_eq!(
        view(&session).await?.keys().map(String::as_str).collect::<Vec<_>>(),
        want
    );
    assert_eq!(view(&session).await?, moved(&f.base, "/a", "/b"));
    assert_eq!(children(&session, "/b").await?, ["/b/g", "/b/x"]);
    assert_chunks(&f, &session, "/b/x", "/a/x").await?;
    assert_chunks(&f, &session, "/b/g/y", "/a/g/y").await?;
    assert_chunks(&f, &session, "/other/z", "/other/z").await?;
    Ok(())
}

#[tokio_test]
async fn move_array_rename() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a/x", "/a/w")]).await?;
    assert_not_found(session.get_node(&path("/a/x")).await);
    assert_eq!(session.get_node(&path("/a/w")).await?.id, f.base["/a/x"]);
    assert_eq!(view(&session).await?, moved(&f.base, "/a/x", "/a/w"));
    assert_eq!(children(&session, "/a").await?, ["/a/g", "/a/w"]);
    assert_chunks(&f, &session, "/a/w", "/a/x").await?;
    assert_chunks(&f, &session, "/a/g/y", "/a/g/y").await
}

#[tokio_test]
async fn move_chain() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b"), ("/b", "/c")]).await?;
    for gone in ["/a", "/a/x", "/b", "/b/x", "/b/g/y"] {
        assert_not_found(session.get_node(&path(gone)).await);
    }
    assert_eq!(view(&session).await?, moved(&f.base, "/a", "/c"));
    assert_eq!(children(&session, "/c").await?, ["/c/g", "/c/x"]);
    assert_chunks(&f, &session, "/c/x", "/a/x").await?;
    assert_chunks(&f, &session, "/c/g/y", "/a/g/y").await
}

#[tokio_test]
async fn move_swap() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/tmp"), ("/other", "/a"), ("/tmp", "/other")])
        .await?;
    let want =
        moved(&moved(&moved(&f.base, "/a", "/tmp"), "/other", "/a"), "/tmp", "/other");
    assert_eq!(view(&session).await?, want);
    assert_eq!(session.get_node(&path("/a")).await?.id, f.base["/other"]);
    assert_eq!(session.get_node(&path("/other")).await?.id, f.base["/a"]);
    assert_not_found(session.get_node(&path("/tmp")).await);
    assert_eq!(children(&session, "/a").await?, ["/a/z"]);
    assert_eq!(children(&session, "/other").await?, ["/other/g", "/other/x"]);
    assert_chunks(&f, &session, "/a/z", "/other/z").await?;
    assert_chunks(&f, &session, "/other/x", "/a/x").await?;
    assert_chunks(&f, &session, "/other/g/y", "/a/g/y").await
}

#[tokio_test]
async fn move_nested_out() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b"), ("/b/x", "/other/x")]).await?;
    assert_eq!(
        view(&session).await?,
        moved(&moved(&f.base, "/a", "/b"), "/b/x", "/other/x")
    );
    assert_not_found(session.get_node(&path("/b/x")).await);
    assert_eq!(children(&session, "/b").await?, ["/b/g"]);
    assert_eq!(children(&session, "/other").await?, ["/other/x", "/other/z"]);
    assert_chunks(&f, &session, "/other/x", "/a/x").await?;
    assert_chunks(&f, &session, "/b/g/y", "/a/g/y").await
}

#[tokio_test]
async fn move_back() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b"), ("/b", "/a")]).await?;
    assert_eq!(view(&session).await?, f.base);
    assert_not_found(session.get_node(&path("/b")).await);
    assert_eq!(children(&session, "/a").await?, ["/a/g", "/a/x"]);
    assert_eq!(children(&session, "/").await?, ["/a", "/other"]);
    assert_chunks(&f, &session, "/a/x", "/a/x").await?;
    assert_chunks(&f, &session, "/a/g/y", "/a/g/y").await
}

/// The spec's checks, in its order; a refused move leaves the view as it was.
#[tokio_test]
async fn move_checks() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a/g", "/h")]).await?;
    let before = view(&session).await?;
    let cases: [(&str, &str, &str); 9] = [
        ("/nope", "/q", "NodeNotFound"),
        ("/a/g", "/q", "NodeNotFound"),
        ("/a", "/a", "MoveIntoSelfOrDescendant"),
        ("/a", "/a/q", "MoveIntoSelfOrDescendant"),
        ("/a/x", "/other", "MoveWontOverwrite"),
        ("/a/x", "/h", "MoveWontOverwrite"),
        ("/a/x", "/nope/x", "MoveDestinationParentMissing"),
        ("/other", "/a/g/o", "MoveDestinationParentMissing"),
        ("/h", "/other/z/h", "MoveDestinationParentNotGroup"),
    ];
    for (from, to, want) in cases {
        let err = session
            .move_node(path(from), path(to))
            .await
            .expect_err(&format!("{from} -> {to}"));
        assert_eq!(error_name(&err.kind), Some(want), "{from} -> {to}: {err}");
        assert_eq!(view(&session).await?, before, "{from} -> {to}");
    }
    Ok(())
}

fn error_name(kind: &SessionErrorKind) -> Option<&'static str> {
    Some(match kind {
        SessionErrorKind::NodeNotFound { .. } => "NodeNotFound",
        SessionErrorKind::MoveIntoSelfOrDescendant { .. } => "MoveIntoSelfOrDescendant",
        SessionErrorKind::MoveWontOverwrite(_) => "MoveWontOverwrite",
        SessionErrorKind::MoveDestinationParentMissing { .. } => {
            "MoveDestinationParentMissing"
        }
        SessionErrorKind::MoveDestinationParentNotGroup { .. } => {
            "MoveDestinationParentNotGroup"
        }
        _ => return None,
    })
}

#[tokio_test]
async fn move_refuses_destination_with_orphans() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.writable_session("main").await?;
    add_array(&mut session, "/c/z", &[2, 2]).await?;
    session.commit("orphan").execute().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    assert_not_found(session.get_node(&path("/c")).await);
    let err = session.move_node(path("/a"), path("/c")).await.expect_err("refused");
    assert!(matches!(err.kind, SessionErrorKind::MoveWontOverwrite(_)), "{err}");
    Ok(())
}

#[tokio_test]
async fn move_takes_orphans() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.writable_session("main").await?;
    session.add_group(path("/o"), group_meta(&serde_json::json!({}))).await?;
    add_array(&mut session, "/o/p/z", &[2, 2]).await?;
    write_chunk(&mut session, "/o/p/z", &[1, 0], chunk_bytes(7)).await?;
    session.commit("orphan").execute().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    let base = view(&session).await?;
    let z = base["/o/p/z"].clone();
    move_all(&mut session, &[("/o", "/q")]).await?;
    assert_eq!(view(&session).await?, moved(&base, "/o", "/q"));
    assert_eq!(session.get_node(&path("/q/p/z")).await?.id, z);
    assert_not_found(session.get_node(&path("/o/p/z")).await);
    assert_eq!(read_chunk(&session, "/q/p/z", &[1, 0]).await?, Some(chunk_bytes(7)));
    Ok(())
}

#[tokio_test]
async fn status_reports_moves() -> TestResult {
    let f = fixture().await?;
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b"), ("/other/z", "/b/z")]).await?;
    let want = Diff {
        moved_nodes: vec![
            Move {
                from: path("/a"),
                to: path("/b"),
                node_id: f.base["/a"].clone(),
                node_type: NodeType::Group,
            },
            Move {
                from: path("/other/z"),
                to: path("/b/z"),
                node_id: f.base["/other/z"].clone(),
                node_type: NodeType::Array,
            },
        ],
        ..Diff::default()
    };
    assert_eq!(session.status().await?, want);
    Ok(())
}

/// Commits `moves` in a rearrange session of `main`.
async fn commit_moves(f: &Fixture, moves: &[(&str, &str)]) -> TestResult<SnapshotId> {
    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, moves).await?;
    Ok(session.commit("moves").execute().await?)
}

async fn ancestry(repo: &Repository) -> TestResult<Vec<SnapshotId>> {
    Ok(repo
        .ancestry(&VersionInfo::BranchTipRef("main".to_string()))
        .await?
        .map_ok(|info| info.id)
        .try_collect()
        .await?)
}

/// Commits `moves`: `main` then shows the base moved, every array with the chunks it
/// had, and the same chunk-refs tree.
async fn assert_committed(f: &Fixture, moves: &[(&str, &str)]) -> TestResult<Session> {
    let before = main_session(&f.repo).await?.snapshot_v3().await?;
    commit_moves(f, moves).await?;
    let session = main_session(&f.repo).await?;
    let want = moves.iter().fold(f.base.clone(), |v, (from, to)| moved(&v, from, to));
    assert_eq!(view(&session).await?, want);
    for was in f.chunks.keys() {
        let (now, _) = want.iter().find(|(_, id)| **id == f.base[was]).expect(was);
        assert_chunks(f, &session, now, was).await?;
    }
    let after = session.snapshot_v3().await?;
    assert_eq!(after.data.chunk_refs, before.data.chunk_refs);
    Ok(session)
}

#[tokio_test]
async fn commit_group_move() -> TestResult {
    let f = fixture().await?;
    let parent = f.repo.lookup_branch("main").await?;
    let snap = commit_moves(&f, &[("/a", "/b")]).await?;
    let session = main_session(&f.repo).await?;
    assert_eq!(session.snapshot_id(), &snap);
    assert_eq!(view(&session).await?, moved(&f.base, "/a", "/b"));
    for gone in ["/a", "/a/x", "/a/g", "/a/g/y"] {
        assert_not_found(session.get_node(&path(gone)).await);
    }
    for (now, was) in [("/b", "/a"), ("/b/x", "/a/x"), ("/b/g/y", "/a/g/y")] {
        assert_eq!(session.get_node(&path(now)).await?.id, f.base[was], "{now}");
    }
    assert_eq!(children(&session, "/b").await?, ["/b/g", "/b/x"]);
    assert_chunks(&f, &session, "/b/x", "/a/x").await?;
    assert_chunks(&f, &session, "/b/g/y", "/a/g/y").await?;
    assert_chunks(&f, &session, "/other/z", "/other/z").await?;
    for (p, in_tree) in [("/b/x", false), ("/b/g/y", true)] {
        let refs = record_at(&f.repo, &snap, p).await?.refs;
        assert_eq!(matches!(refs, RecordRefs::InTree), in_tree, "{p}: {refs:?}");
    }
    assert_eq!(ancestry(&f.repo).await?[..2], [snap, parent]);
    Ok(())
}

#[tokio_test]
async fn commit_keeps_chunk_refs_tree() -> TestResult {
    let f = fixture().await?;
    let before = main_session(&f.repo).await?.snapshot_v3().await?;
    commit_moves(&f, &[("/a", "/b")]).await?;
    let after = main_session(&f.repo).await?.snapshot_v3().await?;
    assert_eq!(after.data.chunk_refs, before.data.chunk_refs);
    assert_ne!(after.data.nodes, before.data.nodes);
    Ok(())
}

#[tokio_test]
async fn commit_keeps_refs_stamp() -> TestResult {
    let f = fixture().await?;
    let am = f.repo.asset_manager();
    let before = am.fetch_snapshot_v3(&f.repo.lookup_branch("main").await?).await?;
    let after = am.fetch_snapshot_v3(&commit_moves(&f, &[("/a", "/b")]).await?).await?;
    for (was, now) in [("/a/x", "/b/x"), ("/a/g/y", "/b/g/y")] {
        let old = existing_record(am, &before, &path(was)).await?.expect(was);
        let new = existing_record(am, &after, &path(now)).await?.expect(now);
        let (RecordBody::Array(o), RecordBody::Array(n)) = (&old.body, &new.body) else {
            panic!("{was}: not an array");
        };
        assert!(o.refs_stamp.is_some(), "{was}");
        assert_eq!(n.refs_stamp, o.refs_stamp, "{was}");
        assert_eq!(NodeRecord { key: old.key.clone(), ..new }, old, "{was}");
        assert!(existing_record(am, &after, &path(was)).await?.is_none(), "{was}");
    }
    Ok(())
}

#[tokio_test]
async fn commit_swap() -> TestResult {
    let f = fixture().await?;
    assert_committed(&f, &[("/a", "/tmp"), ("/other", "/a"), ("/tmp", "/other")]).await?;
    Ok(())
}

#[tokio_test]
async fn commit_chain() -> TestResult {
    let f = fixture().await?;
    assert_committed(&f, &[("/a", "/b"), ("/b", "/c")]).await?;
    Ok(())
}

#[tokio_test]
async fn commit_nested_out() -> TestResult {
    let f = fixture().await?;
    assert_committed(&f, &[("/a", "/b"), ("/b/x", "/other/x")]).await?;
    Ok(())
}

#[tokio_test]
async fn commit_move_back() -> TestResult {
    let f = fixture().await?;
    let before = main_session(&f.repo).await?.snapshot_v3().await?;
    let session = assert_committed(&f, &[("/a", "/b"), ("/b", "/a")]).await?;
    assert_eq!(session.snapshot_v3().await?.data.nodes, before.data.nodes);
    Ok(())
}

fn kind_index() -> TestResult<IndexDefinition> {
    Ok(serde_json::from_value(serde_json::json!({
        "name": "kind", "value_type": "string", "strict": false,
        "where": {"node_type": "group"},
        "pipeline": {"selector": {"attr": "/kind"}},
    }))?)
}

async fn kind_paths(repo: &Repository, kind: &str) -> TestResult<Vec<String>> {
    let expr =
        QueryExpr::Eq { index: "kind".to_string(), value: serde_json::json!(kind) };
    match main_session(repo).await?.query(&expr, QueryOutput::Paths, None, None).await? {
        QueryResult::Paths(paths) => {
            let mut out: Vec<String> = paths.iter().map(Path::to_string).collect();
            out.sort();
            Ok(out)
        }
        other => panic!("paths expected, got {other:?}"),
    }
}

#[tokio_test]
async fn index_follows_move() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    session.create_index(kind_index()?).await?;
    for (p, kind) in [
        ("/", None),
        ("/a", Some("z")),
        ("/a/p", Some("x")),
        ("/a/q", Some("x")),
        ("/a/r", Some("y")),
        ("/other", None),
        ("/other/s", Some("x")),
    ] {
        let attrs = match kind {
            Some(k) => serde_json::json!({"kind": k}),
            None => serde_json::json!({}),
        };
        session.add_group(path(p), group_meta(&attrs)).await?;
    }
    session.commit("tree").execute().await?;
    assert_eq!(kind_paths(&repo, "x").await?, ["/a/p", "/a/q", "/other/s"]);

    let mut session = repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b")]).await?;
    session.commit("move").execute().await?;
    assert_eq!(kind_paths(&repo, "x").await?, ["/b/p", "/b/q", "/other/s"]);
    assert_eq!(kind_paths(&repo, "y").await?, ["/b/r"]);
    assert_eq!(kind_paths(&repo, "z").await?, ["/b"]);
    Ok(())
}

/// Missing entries follow a move; a move out of an index's population removes
/// them and a move into it adds them.
#[tokio_test]
async fn missing_entries_follow_move() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let def = |name: &str, glob: &str| -> TestResult<IndexDefinition> {
        Ok(serde_json::from_value(serde_json::json!({
            "name": name, "value_type": "string", "index_missing": true,
            "where": {"path_glob": glob},
            "pipeline": {"selector": {"attr": "/kind"}},
        }))?)
    };
    let query = async |expr: QueryExpr| -> TestResult<Vec<String>> {
        match main_session(&repo)
            .await?
            .query(&expr, QueryOutput::Paths, None, None)
            .await?
        {
            QueryResult::Paths(paths) => Ok(paths.iter().map(Path::to_string).collect()),
            other => panic!("paths expected, got {other:?}"),
        }
    };
    let missing = |index: &str| query(QueryExpr::Missing { index: index.to_string() });
    let kind_x = |index: &str| {
        query(QueryExpr::Eq { index: index.to_string(), value: serde_json::json!("x") })
    };
    let none: [&str; 0] = [];

    let mut session = repo.writable_session("main").await?;
    session.create_index(def("anywhere", "/*/*")?).await?;
    session.create_index(def("under_a", "/a/*")?).await?;
    for (p, kind) in [
        ("/", None),
        ("/a", None),
        ("/a/p", Some("x")),
        ("/a/q", None),
        ("/other", None),
        ("/other/s", None),
    ] {
        let attrs = match kind {
            Some(k) => serde_json::json!({"kind": k}),
            None => serde_json::json!({}),
        };
        session.add_group(path(p), group_meta(&attrs)).await?;
    }
    session.commit("tree").execute().await?;
    assert_eq!(missing("anywhere").await?, ["/a/q", "/other/s"]);
    assert_eq!(missing("under_a").await?, ["/a/q"]);
    assert_eq!(kind_x("under_a").await?, ["/a/p"]);

    let mut session = repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b")]).await?;
    session.commit("move out").execute().await?;
    assert_eq!(missing("anywhere").await?, ["/b/q", "/other/s"]);
    assert_eq!(kind_x("anywhere").await?, ["/b/p"]);
    assert_eq!(missing("under_a").await?, none);
    assert_eq!(kind_x("under_a").await?, none);

    let mut session = repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/other", "/a")]).await?;
    session.commit("move in").execute().await?;
    assert_eq!(missing("anywhere").await?, ["/a/s", "/b/q"]);
    assert_eq!(missing("under_a").await?, ["/a/s"]);
    Ok(())
}

#[tokio_test]
async fn amend_with_moves() -> TestResult {
    let f = fixture().await?;
    let parent = f.repo.lookup_branch("main").await?;

    let mut session = f.repo.writable_session("main").await?;
    session.add_group(path("/n"), group_meta(&serde_json::json!({}))).await?;
    session.commit("edit").execute().await?;
    let edited = view(&main_session(&f.repo).await?).await?;
    assert!(edited.contains_key("/n"));

    let mut session = f.repo.rearrange_session("main").await?;
    move_all(&mut session, &[("/a", "/b")]).await?;
    let amended = session.commit("move").amend().execute().await?;
    assert_eq!(ancestry(&f.repo).await?[..2], [amended, parent.clone()]);
    let want = moved(&edited, "/a", "/b");
    let session = main_session(&f.repo).await?;
    assert_eq!(view(&session).await?, want);
    assert_chunks(&f, &session, "/b/x", "/a/x").await?;

    let mut session = f.repo.writable_session("main").await?;
    write_chunk(&mut session, "/b/x", &[4, 4], chunk_bytes(99)).await?;
    let amended = session.commit("write").amend().execute().await?;
    assert_eq!(ancestry(&f.repo).await?[..2], [amended, parent]);
    let session = main_session(&f.repo).await?;
    assert_eq!(view(&session).await?, want);
    assert_eq!(read_chunk(&session, "/b/x", &[4, 4]).await?, Some(chunk_bytes(99)));
    for (c, bytes) in &f.chunks["/a/x"] {
        assert_eq!(read_chunk(&session, "/b/x", c).await?.as_ref(), Some(bytes));
    }
    assert_chunks(&f, &session, "/b/g/y", "/a/g/y").await
}

#[tokio_test]
async fn move_then_edit() -> TestResult {
    let f = fixture().await?;
    commit_moves(&f, &[("/a", "/b")]).await?;
    let mut session = f.repo.writable_session("main").await?;
    write_chunk(&mut session, "/b/x", &[5, 5], chunk_bytes(77)).await?;
    session.commit("edit").execute().await?;

    let session = main_session(&f.repo).await?;
    assert_eq!(view(&session).await?, moved(&f.base, "/a", "/b"));
    let mut want: Vec<Vec<u32>> =
        f.chunks["/a/x"].iter().map(|(c, _)| c.clone()).collect();
    want.push(vec![5, 5]);
    want.sort();
    assert_eq!(chunk_coords(&session, "/b/x").await?, want);
    assert_eq!(read_chunk(&session, "/b/x", &[5, 5]).await?, Some(chunk_bytes(77)));
    for (c, bytes) in &f.chunks["/a/x"] {
        assert_eq!(read_chunk(&session, "/b/x", c).await?.as_ref(), Some(bytes));
    }
    Ok(())
}

const NAMES: [&str; 4] = ["a", "b", "c", "d"];

/// A node to add: under the `parent`th group added so far (the root first).
#[derive(Clone, Debug)]
struct NewNode {
    parent: Index,
    name: usize,
    array: bool,
}

/// A move attempt: from an existing node or any path, to a name under any node or
/// any path.
#[derive(Clone, Debug)]
struct Attempt {
    from: Index,
    from_any: Option<String>,
    to_parent: Index,
    to_name: usize,
    to_any: Option<String>,
}

fn any_path() -> impl Strategy<Value = String> {
    prop::collection::vec(0..NAMES.len(), 1..=3)
        .prop_map(|names| names.iter().map(|&n| format!("/{}", NAMES[n])).collect())
}

fn new_node() -> impl Strategy<Value = NewNode> {
    (any::<Index>(), 0..NAMES.len(), any::<bool>())
        .prop_map(|(parent, name, array)| NewNode { parent, name, array })
}

fn attempt() -> impl Strategy<Value = Attempt> {
    (
        any::<Index>(),
        prop::option::weighted(0.2, any_path()),
        any::<Index>(),
        0..NAMES.len(),
        prop::option::weighted(0.2, any_path()),
    )
        .prop_map(|(from, from_any, to_parent, to_name, to_any)| Attempt {
            from,
            from_any,
            to_parent,
            to_name,
            to_any,
        })
}

fn child(parent: &str, name: usize) -> String {
    format!("{}/{}", parent.trim_end_matches('/'), NAMES[name])
}

/// The tree's paths with their types: every parent a group, depth at most 3.
fn tree(nodes: &[NewNode]) -> BTreeMap<String, NodeType> {
    let mut out = BTreeMap::from([("/".to_string(), NodeType::Group)]);
    let mut groups = vec!["/".to_string()];
    for n in nodes {
        let p = child(n.parent.get(&groups), n.name);
        if out.contains_key(&p) {
            continue;
        }
        let depth = p.matches('/').count();
        let array = n.array || depth == 3;
        out.insert(p.clone(), if array { NodeType::Array } else { NodeType::Group });
        if !array {
            groups.push(p);
        }
    }
    out
}

/// The spec's checks against `view`, in order: the error a move gets, if any.
fn model_check(
    view: &View,
    types: &HashMap<NodeId, NodeType>,
    from: &str,
    to: &str,
) -> Option<&'static str> {
    let (from_p, to_p) = (path(from), path(to));
    if !view.contains_key(from) {
        return Some("NodeNotFound");
    }
    if to_p == from_p || to_p.starts_with(&from_p) {
        return Some("MoveIntoSelfOrDescendant");
    }
    if view.keys().any(|p| path(p) == to_p || path(p).starts_with(&to_p)) {
        return Some("MoveWontOverwrite");
    }
    let parent = to_p.parent().expect("not the root").to_string();
    match view.get(&parent).map(|id| &types[id]) {
        None => Some("MoveDestinationParentMissing"),
        Some(NodeType::Array) => Some("MoveDestinationParentNotGroup"),
        Some(NodeType::Group) => None,
    }
}

async fn run_moves(nodes: &[NewNode], attempts: &[Attempt]) -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    for (p, t) in tree(nodes) {
        match t {
            NodeType::Group => {
                session.add_group(path(&p), group_meta(&serde_json::json!({}))).await?;
            }
            NodeType::Array => add_array(&mut session, &p, &[2, 2]).await?,
        }
    }
    session.commit("tree").execute().await?;

    let mut session = repo.rearrange_session("main").await?;
    let mut types = HashMap::new();
    for node in session.list_nodes(&Path::root()).await? {
        let node = node?;
        types.insert(node.id.clone(), node.node_type());
    }
    let mut model = view(&session).await?;
    for a in attempts {
        let paths: Vec<String> = model.keys().cloned().collect();
        let from = a.from_any.clone().unwrap_or_else(|| a.from.get(&paths).clone());
        let to =
            a.to_any.clone().unwrap_or_else(|| child(a.to_parent.get(&paths), a.to_name));
        let want = model_check(&model, &types, &from, &to);
        let got = session.move_node(path(&from), path(&to)).await;
        match (&got, want) {
            (Ok(()), None) => model = moved(&model, &from, &to),
            (Err(e), Some(want)) => {
                assert_eq!(error_name(&e.kind), Some(want), "{from} -> {to}: {e}");
            }
            _ => panic!("{from} -> {to}: session {got:?}, model {want:?}"),
        }
        assert_eq!(view(&session).await?, model, "after {from} -> {to}");
        for (g, id) in &model {
            if matches!(types[id], NodeType::Group) {
                let want: Vec<&String> = model
                    .keys()
                    .filter(|p| path(p).parent().as_ref() == Some(&path(g)))
                    .collect();
                assert_eq!(children(&session, g).await?.iter().collect::<Vec<_>>(), want);
            }
        }
    }
    session.commit("moves").allow_empty(true).execute().await?;
    assert_eq!(view(&main_session(&repo).await?).await?, model, "committed");
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

    #[test]
    fn moves_match_model(
        nodes in prop::collection::vec(new_node(), 0..=11),
        attempts in prop::collection::vec(attempt(), 1..=6),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        rt.block_on(run_moves(&nodes, &attempts))
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
    }
}
