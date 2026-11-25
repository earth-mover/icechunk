//! Index definitions in branch merges (design doc 021, "Indexes").

use icechunk::{
    Repository,
    config::Ic3Config,
    format::{Path, SnapshotId, v3::ids::IndexId},
    ic3::{
        index::IndexDefinition,
        query::{QueryExpr, QueryOutput, QueryResult},
    },
    new_in_memory_storage,
    repository::{MergeOutcome, RepositoryErrorKind, VersionInfo},
    session::Session,
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::{
    test_ic3::{create_v3, create_v3_with, group_meta, main_session, path},
    test_ic3_merge::{TestResult, commit, fork, merge, merged, ops_count},
};

/// A string index on the attribute `/kind` of every group.
fn kind_index(name: &str) -> IndexDefinition {
    index(name, "string", "/kind", false)
}

fn index(name: &str, value_type: &str, pointer: &str, strict: bool) -> IndexDefinition {
    serde_json::from_value(serde_json::json!({
        "name": name, "value_type": value_type, "strict": strict,
        "where": {"node_type": "group"},
        "pipeline": {"selector": {"attr": pointer}},
    }))
    .expect("index definition")
}

async fn add_kind(s: &mut Session, p: &str, kind: &str) -> TestResult {
    s.add_group(path(p), group_meta(&serde_json::json!({"kind": kind}))).await?;
    Ok(())
}

/// Index names and ids on the tip of `branch`, by name.
async fn indexes(repo: &Repository, branch: &str) -> TestResult<Vec<(String, IndexId)>> {
    let session =
        repo.readonly_session(&VersionInfo::BranchTipRef(branch.to_string())).await?;
    let mut out: Vec<_> = session
        .list_indexes()
        .await?
        .into_iter()
        .map(|(id, def)| (def.name().to_string(), id))
        .collect();
    out.sort();
    Ok(out)
}

/// The paths with `kind` = `value` on `main`, through the index `index`.
async fn kind_paths(
    repo: &Repository,
    index: &str,
    value: &str,
) -> TestResult<Vec<Path>> {
    let expr =
        QueryExpr::Eq { index: index.to_string(), value: serde_json::json!(value) };
    match main_session(repo).await?.query(&expr, QueryOutput::Paths, None, None).await? {
        QueryResult::Paths(paths) => Ok(paths),
        other => panic!("paths expected, got {other:?}"),
    }
}

fn paths(ps: &[&str]) -> Vec<Path> {
    ps.iter().map(|p| path(p)).collect()
}

/// A merge failing with `MergeIndexConflict` on `index`, leaving `main` unchanged.
async fn assert_index_conflict(repo: &Repository, index: &str) -> TestResult {
    let (tip, ops) = (repo.lookup_branch("main").await?, ops_count(repo).await?);
    let err = merge(repo, "dev", "main").await.expect_err("an index conflict");
    let RepositoryErrorKind::MergeIndexConflict { index: got, .. } = &err.kind else {
        panic!("MergeIndexConflict expected, got {err}");
    };
    assert_eq!(got, index, "{err}");
    assert_eq!(repo.lookup_branch("main").await?, tip);
    assert_eq!(ops_count(repo).await?, ops);
    Ok(())
}

/// `main` at `M` with `/m` of kind `x` and `setup`; `dev` branched there.
async fn forked(
    repo: &Repository,
    setup: impl AsyncFnOnce(&mut Session) -> TestResult,
) -> TestResult<SnapshotId> {
    fork(repo, async |s| {
        add_kind(s, "/m", "x").await?;
        setup(s).await
    })
    .await
}

#[tokio_test]
async fn source_creates_an_index() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |_| Ok(())).await?;
    commit(&repo, "dev", async |s| {
        s.create_index(kind_index("kind")).await?;
        add_kind(s, "/d", "x").await?;
        add_kind(s, "/dy", "y").await
    })
    .await?;
    commit(&repo, "main", async |s| {
        add_kind(s, "/t", "x").await?;
        add_kind(s, "/ty", "y").await
    })
    .await?;
    merged(&repo, "dev", "main").await?;

    assert_eq!(indexes(&repo, "main").await?, indexes(&repo, "dev").await?);
    assert_eq!(kind_paths(&repo, "kind", "x").await?, paths(&["/d", "/m", "/t"]));
    assert_eq!(kind_paths(&repo, "kind", "y").await?, paths(&["/dy", "/ty"]));
    Ok(())
}

/// Missing entries through a merge: nodes without a value that each side adds, one
/// the source gives a value, one the target deletes; then an index with
/// `index_missing` that the source creates covers the nodes of the target.
#[tokio_test]
async fn missing_entries_through_a_merge() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let def = |name: &str| -> IndexDefinition {
        serde_json::from_value(serde_json::json!({
            "name": name, "value_type": "string", "index_missing": true,
            "where": {"path_glob": "/*"},
            "pipeline": {"selector": {"attr": "/kind"}},
        }))
        .expect("index definition")
    };
    let plain = async |s: &mut Session, p: &str| -> TestResult {
        s.add_group(path(p), group_meta(&serde_json::json!({}))).await?;
        Ok(())
    };
    let query = async |expr: QueryExpr| -> TestResult<Vec<String>> {
        match main_session(&repo)
            .await?
            .query(&expr, QueryOutput::Paths, None, None)
            .await?
        {
            QueryResult::Paths(found) => {
                let mut out: Vec<String> = found.iter().map(Path::to_string).collect();
                out.sort();
                Ok(out)
            }
            other => panic!("paths expected, got {other:?}"),
        }
    };
    let missing = |index: &str| query(QueryExpr::Missing { index: index.to_string() });
    let kind = |index: &str, value: &str| {
        query(QueryExpr::Eq { index: index.to_string(), value: serde_json::json!(value) })
    };

    forked(&repo, async |s| {
        s.create_index(def("kind")).await?;
        plain(s, "/gets_kind").await?;
        plain(s, "/deleted").await?;
        plain(s, "/stays").await
    })
    .await?;
    commit(&repo, "dev", async |s| {
        let attrs = serde_json::json!({"kind": "y"});
        s.update_group(&path("/gets_kind"), group_meta(&attrs)).await?;
        plain(s, "/d_none").await?;
        add_kind(s, "/d_x", "x").await
    })
    .await?;
    commit(&repo, "main", async |s| {
        s.delete_group(path("/deleted")).await?;
        plain(s, "/t_none").await
    })
    .await?;
    merged(&repo, "dev", "main").await?;
    assert_eq!(missing("kind").await?, ["/d_none", "/stays", "/t_none"]);
    assert_eq!(kind("kind", "x").await?, ["/d_x", "/m"]);
    assert_eq!(kind("kind", "y").await?, ["/gets_kind"]);

    commit(&repo, "dev", async |s| {
        s.create_index(def("late")).await?;
        plain(s, "/d_late").await
    })
    .await?;
    commit(&repo, "main", async |s| plain(s, "/t_late").await).await?;
    merged(&repo, "dev", "main").await?;
    let all_missing = ["/d_late", "/d_none", "/stays", "/t_late", "/t_none"];
    assert_eq!(missing("late").await?, all_missing);
    assert_eq!(missing("kind").await?, all_missing);
    assert_eq!(kind("late", "x").await?, ["/d_x", "/m"]);
    Ok(())
}

/// An index the source creates sees the merge's own changes: an update, a delete and
/// a fix of a record its strict sibling would reject on the target.
#[tokio_test]
async fn source_created_index_sees_the_merge_changes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| {
        add_kind(s, "/k", "x").await?;
        add_kind(s, "/n", "x").await?;
        s.add_group(path("/bad"), group_meta(&serde_json::json!({"n": "one"}))).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "dev", async |s| {
        s.create_index(kind_index("kind")).await?;
        s.create_index(index("number", "int64", "/n", true)).await?;
        s.update_group(&path("/m"), group_meta(&serde_json::json!({"kind": "y"})))
            .await?;
        s.update_group(&path("/bad"), group_meta(&serde_json::json!({"n": 2}))).await?;
        s.delete_group(path("/n")).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| add_kind(s, "/t", "x").await).await?;
    merged(&repo, "dev", "main").await?;

    assert_eq!(indexes(&repo, "main").await?, indexes(&repo, "dev").await?);
    assert_eq!(kind_paths(&repo, "kind", "x").await?, paths(&["/k", "/t"]));
    assert_eq!(kind_paths(&repo, "kind", "y").await?, paths(&["/m"]));
    Ok(())
}

/// Dropping an index and creating one of the same name: a new definition.
#[tokio_test]
async fn source_redefines_an_index() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| {
        s.create_index(kind_index("kind")).await?;
        s.add_group(path("/n"), group_meta(&serde_json::json!({"other": "x"}))).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "dev", async |s| {
        s.drop_index("kind").await?;
        s.create_index(index("kind", "string", "/other", false)).await?;
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| add_kind(s, "/t", "x").await).await?;
    merged(&repo, "dev", "main").await?;

    assert_eq!(indexes(&repo, "main").await?, indexes(&repo, "dev").await?);
    assert_eq!(kind_paths(&repo, "kind", "x").await?, paths(&["/n"]));
    Ok(())
}

#[tokio_test]
async fn source_drops_an_index() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| {
        s.create_index(kind_index("kind")).await?;
        s.create_index(kind_index("keep")).await?;
        Ok(())
    })
    .await?;
    let keep = indexes(&repo, "main").await?[0].clone();
    assert_eq!(keep.0, "keep");
    commit(&repo, "dev", async |s| s.drop_index("kind").await.map_err(Into::into))
        .await?;
    commit(&repo, "main", async |s| add_kind(s, "/t", "x").await).await?;
    merged(&repo, "dev", "main").await?;

    assert_eq!(indexes(&repo, "main").await?, [keep]);
    assert_eq!(kind_paths(&repo, "keep", "x").await?, paths(&["/m", "/t"]));
    assert!(kind_paths(&repo, "kind", "x").await.is_err());
    Ok(())
}

#[tokio_test]
async fn source_renames_an_index() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| {
        s.create_index(kind_index("kind")).await?;
        s.create_index(kind_index("a")).await?;
        s.create_index(kind_index("b")).await?;
        Ok(())
    })
    .await?;
    let id = |name: &str, all: &[(String, IndexId)]| {
        all.iter().find(|(n, _)| n == name).map(|(_, id)| *id).expect("an index")
    };
    let before = indexes(&repo, "main").await?;
    commit(&repo, "dev", async |s| {
        s.rename_index("kind", "sort").await?;
        // a swap
        s.rename_index("a", "tmp").await?;
        s.rename_index("b", "a").await?;
        s.rename_index("tmp", "b").await?;
        Ok(())
    })
    .await?;
    commit(&repo, "main", async |s| add_kind(s, "/t", "x").await).await?;
    merged(&repo, "dev", "main").await?;

    let after = indexes(&repo, "main").await?;
    assert_eq!(after, indexes(&repo, "dev").await?);
    assert_eq!(id("sort", &after), id("kind", &before));
    assert_eq!((id("a", &after), id("b", &after)), (id("b", &before), id("a", &before)));
    assert_eq!(kind_paths(&repo, "sort", "x").await?, paths(&["/m", "/t"]));
    assert!(kind_paths(&repo, "kind", "x").await.is_err());
    Ok(())
}

#[tokio_test]
async fn same_index_created_on_both_sides() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |_| Ok(())).await?;
    commit(&repo, "dev", async |s| {
        s.create_index(kind_index("kind")).await?;
        add_kind(s, "/d", "x").await
    })
    .await?;
    commit(&repo, "main", async |s| {
        s.create_index(kind_index("kind")).await?;
        add_kind(s, "/t", "x").await
    })
    .await?;
    let source = indexes(&repo, "dev").await?;
    assert_ne!(indexes(&repo, "main").await?, source);
    merged(&repo, "dev", "main").await?;
    // the target's index, under the source's id
    assert_eq!(indexes(&repo, "main").await?, source);
    assert_eq!(kind_paths(&repo, "kind", "x").await?, paths(&["/d", "/m", "/t"]));

    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |_| Ok(())).await?;
    commit(&repo, "dev", async |s| {
        s.create_index(kind_index("kind")).await.map_err(Into::into)
    })
    .await?;
    commit(&repo, "main", async |s| {
        s.create_index(index("kind", "string", "/other", false)).await.map_err(Into::into)
    })
    .await?;
    assert_index_conflict(&repo, "kind").await
}

/// Definitions that differ only in `index_missing` are different definitions.
#[tokio_test]
async fn index_missing_is_part_of_the_definition() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let with_missing = || -> IndexDefinition {
        let mut def = serde_json::to_value(kind_index("kind")).expect("JSON");
        def["index_missing"] = serde_json::json!(true);
        serde_json::from_value(def).expect("index definition")
    };
    forked(&repo, async |_| Ok(())).await?;
    commit(&repo, "dev", async |s| {
        s.create_index(with_missing()).await.map_err(Into::into)
    })
    .await?;
    commit(&repo, "main", async |s| {
        s.create_index(kind_index("kind")).await.map_err(Into::into)
    })
    .await?;
    assert_index_conflict(&repo, "kind").await
}

#[tokio_test]
async fn rename_conflicts() -> TestResult {
    // renamed differently on both sides
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| s.create_index(kind_index("kind")).await.map_err(Into::into))
        .await?;
    commit(&repo, "dev", async |s| s.rename_index("kind", "a").await.map_err(Into::into))
        .await?;
    commit(&repo, "main", async |s| {
        s.rename_index("kind", "b").await.map_err(Into::into)
    })
    .await?;
    assert_index_conflict(&repo, "kind").await?;

    // renamed on the source, dropped on the target
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| s.create_index(kind_index("kind")).await.map_err(Into::into))
        .await?;
    commit(&repo, "dev", async |s| s.rename_index("kind", "a").await.map_err(Into::into))
        .await?;
    commit(&repo, "main", async |s| s.drop_index("kind").await.map_err(Into::into))
        .await?;
    assert_index_conflict(&repo, "kind").await?;

    // dropped on the source, renamed on the target
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| s.create_index(kind_index("kind")).await.map_err(Into::into))
        .await?;
    commit(&repo, "dev", async |s| s.drop_index("kind").await.map_err(Into::into))
        .await?;
    commit(&repo, "main", async |s| {
        s.rename_index("kind", "b").await.map_err(Into::into)
    })
    .await?;
    assert_index_conflict(&repo, "kind").await?;

    // renamed on the source to a name the target took
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| s.create_index(kind_index("kind")).await.map_err(Into::into))
        .await?;
    commit(&repo, "dev", async |s| s.rename_index("kind", "a").await.map_err(Into::into))
        .await?;
    commit(&repo, "main", async |s| {
        s.create_index(index("a", "string", "/other", false)).await.map_err(Into::into)
    })
    .await?;
    assert_index_conflict(&repo, "kind").await?;

    // renamed the same way on both sides: no conflict
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |s| s.create_index(kind_index("kind")).await.map_err(Into::into))
        .await?;
    commit(&repo, "dev", async |s| s.rename_index("kind", "a").await.map_err(Into::into))
        .await?;
    commit(&repo, "main", async |s| {
        s.rename_index("kind", "a").await.map_err(Into::into)
    })
    .await?;
    merged(&repo, "dev", "main").await?;
    assert_eq!(indexes(&repo, "main").await?, indexes(&repo, "dev").await?);
    assert_eq!(kind_paths(&repo, "a", "x").await?, paths(&["/m"]));
    Ok(())
}

/// A strict index of either side and a value of the other side it can't convert.
#[tokio_test]
async fn strict_index_rejects_the_merge() -> TestResult {
    for (indexed, bad) in [("main", "dev"), ("dev", "main")] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3(&storage).await?;
        fork(&repo, async |s| {
            s.add_group(path("/m"), group_meta(&serde_json::json!({"n": 1}))).await?;
            Ok(())
        })
        .await?;
        commit(&repo, bad, async |s| {
            s.add_group(path("/bad"), group_meta(&serde_json::json!({"n": "one"})))
                .await?;
            Ok(())
        })
        .await?;
        commit(&repo, indexed, async |s| {
            s.create_index(index("number", "int64", "/n", true)).await.map_err(Into::into)
        })
        .await?;
        let (tip, ops) = (repo.lookup_branch("main").await?, ops_count(&repo).await?);

        let err = merge(&repo, "dev", "main").await.expect_err("strict").to_string();
        assert!(err.contains("\"number\"") && err.contains("/bad"), "{err}");
        assert_eq!(repo.lookup_branch("main").await?, tip);
        assert_eq!(ops_count(&repo).await?, ops);
    }
    Ok(())
}

#[tokio_test]
async fn fast_path_takes_the_source_indexes() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |_| Ok(())).await?;
    commit(&repo, "dev", async |s| {
        s.create_index(kind_index("kind")).await?;
        add_kind(s, "/d", "x").await
    })
    .await?;
    merged(&repo, "dev", "main").await?;

    assert_eq!(indexes(&repo, "main").await?, indexes(&repo, "dev").await?);
    assert_eq!(kind_paths(&repo, "kind", "x").await?, paths(&["/d", "/m"]));
    Ok(())
}

#[tokio_test]
async fn later_merge_does_not_adopt_twice() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    forked(&repo, async |_| Ok(())).await?;
    commit(&repo, "dev", async |s| {
        s.create_index(kind_index("kind")).await?;
        add_kind(s, "/d1", "x").await
    })
    .await?;
    commit(&repo, "main", async |s| add_kind(s, "/t1", "x").await).await?;
    merged(&repo, "dev", "main").await?;

    commit(&repo, "dev", async |s| add_kind(s, "/d2", "x").await).await?;
    commit(&repo, "main", async |s| add_kind(s, "/t2", "x").await).await?;
    let MergeOutcome::Merged(_) = merge(&repo, "dev", "main").await? else {
        panic!("a merge commit expected");
    };

    let all = indexes(&repo, "main").await?;
    assert_eq!(all, indexes(&repo, "dev").await?);
    assert_eq!(all.len(), 1);
    assert_eq!(
        kind_paths(&repo, "kind", "x").await?,
        paths(&["/d1", "/d2", "/m", "/t1", "/t2"])
    );
    Ok(())
}

// ---- review 1, F3: an index created on both sides converges on the source's id ----

/// Both branches create `kind` with equal definitions and index a group each; `dev`
/// is merged into `main`.
async fn kind_created_on_both(repo: &Repository) -> TestResult {
    forked(repo, async |_| Ok(())).await?;
    commit(repo, "dev", async |s| {
        s.create_index(kind_index("kind")).await?;
        add_kind(s, "/d", "x").await
    })
    .await?;
    commit(repo, "main", async |s| {
        s.create_index(kind_index("kind")).await?;
        add_kind(s, "/t", "x").await
    })
    .await?;
    merged(repo, "dev", "main").await?;
    assert_eq!(indexes(repo, "main").await?, indexes(repo, "dev").await?);
    assert_eq!(kind_paths(repo, "kind", "x").await?, paths(&["/d", "/m", "/t"]));
    Ok(())
}

#[tokio_test]
async fn index_created_on_both_then_dropped_on_source() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    kind_created_on_both(&repo).await?;
    commit(&repo, "dev", async |s| s.drop_index("kind").await.map_err(Into::into))
        .await?;
    commit(&repo, "main", async |s| add_kind(s, "/t2", "x").await).await?;
    merged(&repo, "dev", "main").await?;
    assert_eq!(indexes(&repo, "main").await?, Vec::new());
    Ok(())
}

/// With a delta fanout of 2 every merge consumes the target's delta, which the
/// first merge reads under the target's id.
#[tokio_test]
async fn index_created_on_both_then_renamed_on_source() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let config = Ic3Config { delta_fanout: Some(2), ..Ic3Config::default() };
    let repo = create_v3_with(&storage, config).await?;
    kind_created_on_both(&repo).await?;
    commit(&repo, "dev", async |s| {
        s.rename_index("kind", "sort").await.map_err(Into::into)
    })
    .await?;
    commit(&repo, "main", async |s| add_kind(s, "/t2", "x").await).await?;
    merged(&repo, "dev", "main").await?;
    assert_eq!(indexes(&repo, "main").await?, indexes(&repo, "dev").await?);
    assert_eq!(kind_paths(&repo, "sort", "x").await?, paths(&["/d", "/m", "/t", "/t2"]));
    Ok(())
}
