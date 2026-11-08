//! Spec version 3 repositories.

use std::{
    collections::BTreeSet,
    num::{NonZeroU16, NonZeroUsize},
    sync::Arc,
};

use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk::{
    Repository, RepositoryConfig, Storage,
    config::Ic3Config,
    conflicts::detector::ConflictDetector,
    format::{
        OVERWRITTEN_FILES_PATH, Path, SnapshotId,
        format_constants::SpecVersionBin,
        repo_info::{RepoAvailability, RepoStatus},
        snapshot::{
            ArrayShape, DimensionName, NodeData, NodeSnapshot, SnapshotProperties,
        },
        v3::{
            ids::{REPO_D_DIR, node_generation},
            keys::node_key,
        },
    },
    new_in_memory_storage,
    ops::{
        GCError,
        gc::{GCConfig, garbage_collect},
    },
    repository::{RepositoryErrorKind, VersionInfo},
    session::{Session, SessionErrorKind},
    storage::{Settings, StorageContext, latency::LatencyStorage},
};
use icechunk_macros::tokio_test;
use itertools::Itertools as _;
use pretty_assertions::assert_eq;

async fn create_v3(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> Result<Repository, Box<dyn std::error::Error>> {
    Ok(Repository::create(Arc::clone(storage))
        .spec_version(SpecVersionBin::V3)
        .execute()
        .await?)
}

async fn listed(
    storage: &Arc<dyn Storage + Send + Sync>,
    prefix: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let mut names: Vec<_> = storage
        .list_objects(&ctx, &format!("{prefix}/"))
        .await?
        .map_ok(|info| info.id)
        .try_collect()
        .await?;
    names.sort();
    Ok(names)
}

fn names<const N: usize>(names: [&str; N]) -> BTreeSet<String> {
    names.into_iter().map(String::from).collect()
}

#[tokio_test]
async fn create_and_reopen() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let before = chrono::Utc::now().timestamp_millis() as u64;
    let repo = create_v3(&storage).await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V3);
    assert_eq!(repo.list_branches().await?, names(["main"]));
    assert!(Repository::exists(Arc::clone(&storage), None).await?);

    // the first version is numbered with the creation time in milliseconds
    let versions = listed(&storage, REPO_D_DIR).await?;
    assert_eq!(versions.len(), 1);
    let n: u64 = versions[0].parse()?;
    assert!(n >= before && n <= chrono::Utc::now().timestamp_millis() as u64);
    // no IC2 repo object, no transaction log
    assert!(listed(&storage, "transactions").await?.is_empty());
    let all = listed(&storage, "").await?;
    assert!(!all.contains(&"repo".to_string()), "{all:?}");
    assert!(all.contains(&format!("{REPO_D_DIR}/{n}")), "{all:?}");
    assert!(all.iter().all(|name| !name.starts_with("refs/")), "{all:?}");

    let main = repo.lookup_branch("main").await?;
    let initial = repo.lookup_snapshot(&main).await?;
    assert!(initial.parent_id.is_none());
    assert_eq!(initial.flushed_at.timestamp_subsec_nanos() % 1000, 0);
    assert!(initial.pruned_ancestor_tx_logs.is_empty());

    repo.create_branch("dev", &main).await?;
    repo.create_tag("v1", &main).await?;

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.spec_version(), SpecVersionBin::V3);
    assert_eq!(reopened.list_branches().await?, names(["dev", "main"]));
    assert_eq!(reopened.list_tags().await?, names(["v1"]));
    assert_eq!(reopened.lookup_branch("dev").await?, main);
    assert_eq!(reopened.lookup_tag("v1").await?, main);
    let ancestry: Vec<_> = reopened
        .ancestry(&VersionInfo::TagRef("v1".to_string()))
        .await?
        .try_collect()
        .await?;
    assert_eq!(ancestry, vec![initial]);

    // open_or_create opens it
    let again = Repository::open_or_create(Arc::clone(&storage)).execute().await?;
    assert_eq!(again.spec_version(), SpecVersionBin::V3);

    // creating over it fails
    let err = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V3)
        .check_clean_root(false)
        .execute()
        .await
        .expect_err("repo.d/ holds a version");
    assert!(matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated), "{err}");
    Ok(())
}

/// The repo info content keeps working through the update loop: metadata,
/// config, status, feature flags and the ops log over the backups.
#[tokio_test]
async fn repo_info_changes() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let metadata: SnapshotProperties =
        [("team".to_string(), serde_json::json!("ic3"))].into_iter().collect();
    repo.set_metadata(&metadata).await?;
    let repo = repo
        .reopen(
            Some(RepositoryConfig {
                inline_chunk_threshold_bytes: Some(17),
                ..Default::default()
            }),
            None,
        )
        .await?;
    repo.save_config().await?;
    repo.set_feature_flag("create_tag", Some(false)).await?;

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.get_metadata().await?, metadata);
    assert_eq!(reopened.config().inline_chunk_threshold_bytes(), 17);
    let main = reopened.lookup_branch("main").await?;
    assert!(reopened.create_tag("t", &main).await.is_err());
    reopened.set_feature_flag("create_tag", None).await?;
    reopened.create_tag("t", &main).await?;

    reopened
        .set_status(&RepoStatus {
            availability: RepoAvailability::ReadOnly,
            set_at: chrono::Utc::now(),
            limited_availability_reason: Some("maintenance".to_string()),
        })
        .await?;
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    let status = reopened.get_status().await?;
    assert_eq!(status.availability, RepoAvailability::ReadOnly);
    assert_eq!(status.limited_availability_reason.as_deref(), Some("maintenance"));
    let err = reopened.create_tag("u", &main).await.expect_err("read-only");
    assert!(matches!(err.kind, RepositoryErrorKind::ReadonlyRepository(_)), "{err}");
    reopened
        .set_status(&RepoStatus {
            availability: RepoAvailability::Online,
            set_at: chrono::Utc::now(),
            limited_availability_reason: None,
        })
        .await?;
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.get_status().await?.availability, RepoAvailability::Online);

    let (ops, _, _) = reopened.ops_log().await?;
    let ops: Vec<_> = ops.try_collect().await?;
    // initialization, metadata, config, flag, flag, tag, status, status
    assert_eq!(ops.len(), 8);
    assert_eq!(listed(&storage, REPO_D_DIR).await?.len(), 1);
    Ok(())
}

#[tokio_test]
async fn changes_leave_one_version_and_backups() -> Result<(), Box<dyn std::error::Error>>
{
    let storage = new_in_memory_storage().await?;
    // creation and four changes: five versions
    let repo = create_v3(&storage).await?;
    let main = repo.lookup_branch("main").await?;
    repo.create_branch("a", &main).await?;
    repo.create_branch("b", &main).await?;
    repo.create_tag("t", &main).await?;
    repo.delete_branch("a").await?;

    assert_eq!(listed(&storage, REPO_D_DIR).await?.len(), 1);
    assert_eq!(listed(&storage, OVERWRITTEN_FILES_PATH).await?.len(), 4);
    assert_eq!(repo.list_branches().await?, names(["b", "main"]));
    Ok(())
}

#[tokio_test]
async fn concurrent_changes_retry() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let main = repo.lookup_branch("main").await?;
    // Every request waits, so both writers read the same version before
    // either writes it: one of them loses and retries.
    let slow: Arc<dyn Storage + Send + Sync> =
        Arc::new(LatencyStorage::new(Arc::clone(&storage), 5, 5));
    let first = Repository::open(Arc::clone(&slow)).execute().await?;
    let second = Repository::open(Arc::clone(&slow)).execute().await?;
    let (a, b) =
        tokio::join!(first.create_branch("a", &main), second.create_branch("b", &main));
    a?;
    b?;
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.list_branches().await?, names(["a", "b", "main"]));
    assert_eq!(listed(&storage, REPO_D_DIR).await?.len(), 1);
    // two winning changes and the attempt that lost
    assert_eq!(listed(&storage, OVERWRITTEN_FILES_PATH).await?.len(), 3);
    Ok(())
}

#[tokio_test]
async fn unsupported_operations() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let main = repo.lookup_branch("main").await?;

    let gc = garbage_collect(
        Arc::clone(repo.asset_manager()),
        &GCConfig::clean_all(
            chrono::Utc::now(),
            chrono::Utc::now(),
            None,
            NonZeroU16::MIN,
            NonZeroUsize::MIN,
            NonZeroUsize::MIN,
            NonZeroU16::MIN,
            NonZeroU16::MIN,
            NonZeroU16::MIN,
            None,
            false,
        ),
        None,
        100,
    )
    .await
    .expect_err("no GC in ic3");
    assert!(
        matches!(
            &gc,
            GCError::Repository(err) if matches!(&err.kind, RepositoryErrorKind::Unsupported(_))
        ),
        "{gc}"
    );
    let err = repo.lookup_manifest_files(&main).await.err().expect("no manifests in ic3");
    assert!(matches!(err.kind, RepositoryErrorKind::Unsupported(_)), "{err}");
    let err = repo.rearrange_session("main").await.expect_err("no moves in ic3");
    assert_eq!(err.kind.to_string(), "rearrange sessions is not supported in ic3");
    Ok(())
}

#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn filesystem_storage_is_refused() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let storage = icechunk::storage::new_filesystem_storage(dir.path()).await?;
    let err = Repository::create(storage)
        .spec_version(SpecVersionBin::V3)
        .execute()
        .await
        .expect_err("ic3 refuses filesystem storage");
    assert_eq!(err.kind.to_string(), "filesystem storage is not supported in ic3");
    Ok(())
}

fn path(p: &str) -> Path {
    Path::new(p).expect("valid path")
}

fn json(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).expect("JSON metadata")
}

fn group_meta(attrs: &serde_json::Value) -> Bytes {
    serde_json::to_vec(&serde_json::json!({
        "zarr_format": 3, "node_type": "group", "attributes": attrs
    }))
    .expect("JSON")
    .into()
}

fn array_meta(shape: &[u64], attrs: &serde_json::Value) -> Bytes {
    serde_json::to_vec(&serde_json::json!({
        "zarr_format": 3, "node_type": "array", "shape": shape, "data_type": "int32",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, 1]}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": attrs,
        "dimension_names": ["t", null],
    }))
    .expect("JSON")
    .into()
}

fn dims() -> Option<Vec<DimensionName>> {
    Some(vec![DimensionName::Name("t".to_string()), DimensionName::NotSpecified])
}

fn shape(lens: &[u64]) -> ArrayShape {
    ArrayShape::new(lens.iter().map(|&n| (n, n as u32))).expect("shape")
}

async fn main_session(repo: &Repository) -> Result<Session, Box<dyn std::error::Error>> {
    Ok(repo.readonly_session(&VersionInfo::BranchTipRef("main".to_string())).await?)
}

/// Sorted, with duplicates kept.
fn paths_of(nodes: Vec<NodeSnapshot>) -> Vec<String> {
    nodes.into_iter().map(|n| n.path.to_string()).sorted().collect()
}

fn sorted<const N: usize>(paths: [&str; N]) -> Vec<String> {
    paths.into_iter().map(String::from).sorted().collect()
}

/// Every node of `expected` reads back from `session` with equal metadata.
async fn assert_nodes(
    session: &Session,
    expected: &[NodeSnapshot],
) -> Result<(), Box<dyn std::error::Error>> {
    for want in expected {
        let got = session.get_node(&want.path).await?;
        assert_eq!(got.id, want.id, "{}", want.path);
        assert_eq!(json(&got.user_data), json(&want.user_data), "{}", want.path);
        match (&got.node_data, &want.node_data) {
            (NodeData::Group, NodeData::Group) => {}
            (
                NodeData::Array { shape, dimension_names, .. },
                NodeData::Array { shape: s, dimension_names: d, .. },
            ) => {
                assert_eq!((shape, dimension_names), (s, d), "{}", want.path);
            }
            other => panic!("{}: {other:?}", want.path),
        }
    }
    let listed: Vec<_> =
        session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    assert_eq!(listed.len(), expected.len());
    Ok(())
}

async fn snapshot_generation(
    repo: &Repository,
    id: &SnapshotId,
) -> Result<u64, Box<dyn std::error::Error>> {
    Ok(repo.asset_manager().fetch_snapshot_v3(id).await?.data.generation)
}

/// Metadata commits: create, update and delete groups and arrays, and read them back
/// from new sessions.
#[tokio_test]
async fn metadata_commits() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;

    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/"), group_meta(&serde_json::json!({"root": true}))).await?;
    session.add_group(path("/a"), group_meta(&serde_json::json!({"n": 1}))).await?;
    session.add_group(path("/a/b"), group_meta(&serde_json::json!({}))).await?;
    session
        .add_array(
            path("/a/x"),
            shape(&[10, 4]),
            dims(),
            array_meta(&[10, 4], &serde_json::json!({"x": "y"})),
        )
        .await?;
    session
        .add_array(
            path("/a/b/y"),
            shape(&[3, 3]),
            dims(),
            array_meta(&[3, 3], &serde_json::json!({})),
        )
        .await?;
    let status = session.status().await?;
    assert_eq!(status.new_groups, ["/", "/a", "/a/b"].map(path).into());
    assert_eq!(status.new_arrays, ["/a/x", "/a/b/y"].map(path).into());
    let created: Vec<NodeSnapshot> =
        session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    let first = session.commit("create").execute().await?;

    // ids: the base's generation, a fresh salt, indexes in node-key order
    let base_generation = snapshot_generation(&repo, &first).await? - 1;
    let reader = main_session(&repo).await?;
    let mut committed: Vec<NodeSnapshot> = Vec::new();
    for node in &created {
        committed.push(NodeSnapshot {
            id: reader.get_node(&node.path).await?.id,
            ..node.clone()
        });
    }
    committed.sort_by_key(|n| node_key(&n.path));
    for (i, node) in committed.iter().enumerate() {
        assert_eq!(node_generation(&node.id), base_generation);
        assert_eq!(node.id.0[..12], committed[0].id.0[..12]);
        assert_eq!(node.id.0[12..], (i as u32).to_be_bytes());
    }
    assert_nodes(&reader, &committed).await?;
    assert_eq!(
        paths_of(reader.list_nodes(&path("/a")).await?.collect::<Result<_, _>>()?),
        sorted(["/a", "/a/b", "/a/x", "/a/b/y"])
    );
    assert_eq!(
        paths_of(reader.list_children(&path("/a")).await?),
        sorted(["/a/b", "/a/x"])
    );

    // nothing to commit, unless allowed
    let mut empty = repo.writable_session("main").await?;
    let err = empty.commit("nothing").execute().await.expect_err("no changes");
    assert!(matches!(err.kind, SessionErrorKind::NoChangesToCommit), "{err}");

    // update an array and a group, delete an array
    let mut session = repo.writable_session("main").await?;
    let x_meta = array_meta(&[20, 4], &serde_json::json!({"x": "z", "more": [1, 2]}));
    session.update_array(&path("/a/x"), shape(&[20, 4]), dims(), x_meta.clone()).await?;
    let a_meta = group_meta(&serde_json::json!({"n": 2}));
    session.update_group(&path("/a"), a_meta.clone()).await?;
    session.delete_array(path("/a/b/y")).await?;
    let status = session.status().await?;
    assert_eq!(status.updated_arrays, [path("/a/x")].into());
    assert_eq!(status.updated_groups, [path("/a")].into());
    assert_eq!(status.deleted_arrays, [path("/a/b/y")].into());
    assert!(status.new_groups.is_empty() && status.new_arrays.is_empty());
    let second = session.commit("update").execute().await?;
    assert_eq!(snapshot_generation(&repo, &second).await?, base_generation + 2);

    let expected: Vec<NodeSnapshot> = committed
        .iter()
        .filter(|n| n.path != path("/a/b/y"))
        .map(|n| match n.path.to_string().as_str() {
            "/a/x" => NodeSnapshot {
                user_data: x_meta.clone(),
                node_data: NodeData::Array {
                    shape: shape(&[20, 4]),
                    dimension_names: dims(),
                    manifests: Vec::new(),
                },
                ..n.clone()
            },
            "/a" => NodeSnapshot { user_data: a_meta.clone(), ..n.clone() },
            _ => n.clone(),
        })
        .collect();
    let reader = main_session(&repo).await?;
    assert_nodes(&reader, &expected).await?;
    assert!(reader.list_children(&path("/a/b")).await?.is_empty());
    assert!(reader.get_node(&path("/a/b/y")).await.is_err());

    // a node created by a later commit carries that commit's base generation, and a
    // node deleted and created again at the same path gets a new id
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/a/z"), group_meta(&serde_json::json!({}))).await?;
    session.delete_group(path("/a/b")).await?;
    session
        .add_group(path("/a/b"), group_meta(&serde_json::json!({"again": true})))
        .await?;
    let third = session.commit("more").execute().await?;
    let reader = main_session(&repo).await?;
    let z = reader.get_node(&path("/a/z")).await?;
    assert_eq!(node_generation(&z.id), snapshot_generation(&repo, &second).await?);
    let b = reader.get_node(&path("/a/b")).await?;
    let old_b = expected.iter().find(|n| n.path == path("/a/b")).expect("/a/b");
    assert_ne!(b.id, old_b.id);
    assert_eq!(json(&b.user_data)["attributes"]["again"], true);
    assert_eq!(
        paths_of(reader.list_children(&path("/a")).await?),
        sorted(["/a/b", "/a/x", "/a/z"])
    );
    // untouched and updated nodes keep their ids
    for n in expected.iter().filter(|n| n.path != path("/a/b")) {
        assert_eq!(reader.get_node(&n.path).await?.id, n.id);
    }

    let mut empty = repo.writable_session("main").await?;
    let fourth = empty.commit("empty").allow_empty(true).execute().await?;
    assert_eq!(repo.lookup_snapshot(&fourth).await?.parent_id, Some(third.clone()),);
    let reader = main_session(&repo).await?;
    assert_eq!(reader.list_nodes(&Path::root()).await?.count(), 5);
    let ancestry: Vec<_> = repo
        .ancestry(&VersionInfo::BranchTipRef("main".to_string()))
        .await?
        .map_ok(|info| info.id)
        .try_collect()
        .await?;
    assert_eq!(ancestry.len(), 5);
    assert_eq!(ancestry[..4], [fourth, third, second, first]);
    Ok(())
}

/// Enough nodes for a node tree of height ≥ 1 under a tiny configuration.
#[tokio_test]
async fn many_groups() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let config = RepositoryConfig {
        ic3: Some(Ic3Config {
            node_leaf_target_bytes: Some(4 << 10),
            internal_target_bytes: Some(4 << 10),
            root_budget_bytes: Some(4 << 10),
            ..Ic3Config::default()
        }),
        ..RepositoryConfig::default()
    };
    let repo = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V3)
        .config(config)
        .execute()
        .await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
    for i in 0..3_000 {
        let p = path(&format!("/g{i:04}"));
        session.add_group(p, group_meta(&serde_json::json!({"i": i}))).await?;
    }
    let snap = session.commit("many").execute().await?;
    let stored = repo.asset_manager().fetch_snapshot_v3(&snap).await?;
    assert!(stored.data.nodes.height >= 1, "height {}", stored.data.nodes.height);
    assert_eq!(stored.data.nodes.entry_count, 3_001);

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    let reader = main_session(&reopened).await?;
    let children = reader.list_children(&Path::root()).await?;
    assert_eq!(children.len(), 3_000);
    for (i, child) in children.iter().enumerate() {
        assert_eq!(child.path, path(&format!("/g{i:04}")));
        assert_eq!(json(&child.user_data)["attributes"]["i"], i);
    }
    for i in [0, 1, 1_499, 2_999] {
        let node = reader.get_node(&path(&format!("/g{i:04}"))).await?;
        assert_eq!(json(&node.user_data)["attributes"]["i"], i);
    }
    assert_eq!(reader.list_nodes(&Path::root()).await?.count(), 3_001);
    assert!(reader.get_node(&path("/g3000")).await.is_err());

    // one more group: the tree is updated in place
    let mut session = reopened.writable_session("main").await?;
    session.delete_group(path("/g1500")).await?;
    session.add_group(path("/g1500x"), group_meta(&serde_json::json!({}))).await?;
    session.commit("one more").execute().await?;
    let reader = main_session(&reopened).await?;
    assert_eq!(reader.list_children(&Path::root()).await?.len(), 3_000);
    assert!(reader.get_node(&path("/g1500")).await.is_err());
    reader.get_node(&path("/g1500x")).await?;
    Ok(())
}

/// A commit whose branch moved fails with a conflict; there is no rebase.
#[tokio_test]
async fn commit_on_a_moved_branch_conflicts() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut first = repo.writable_session("main").await?;
    let mut second = repo.writable_session("main").await?;
    first.add_group(path("/a"), group_meta(&serde_json::json!({}))).await?;
    second.add_group(path("/b"), group_meta(&serde_json::json!({}))).await?;
    let tip = first.commit("first").execute().await?;

    let err = second.commit("second").execute().await.expect_err("branch moved");
    assert!(
        matches!(
            &err.kind,
            SessionErrorKind::Conflict { actual_parent: Some(actual), .. } if *actual == tip
        ),
        "{err}"
    );
    let err = second
        .commit("second")
        .rebase(&ConflictDetector, 3)
        .execute()
        .await
        .expect_err("no rebase in ic3");
    assert_eq!(err.kind.to_string(), "rebase is not supported in ic3");
    assert_eq!(repo.lookup_branch("main").await?, tip);
    let reader = main_session(&repo).await?;
    reader.get_node(&path("/a")).await?;
    assert!(reader.get_node(&path("/b")).await.is_err());
    Ok(())
}

/// Deleting a group with committed descendants deletes the subtree only.
#[tokio_test]
async fn delete_a_committed_subtree() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    for p in ["/", "/a", "/a/b", "/ab", "/s"] {
        session.add_group(path(p), group_meta(&serde_json::json!({}))).await?;
    }
    for p in ["/a/b/c", "/a/x", "/ab/c", "/s/t"] {
        let meta = array_meta(&[2, 2], &serde_json::json!({}));
        session.add_array(path(p), shape(&[2, 2]), dims(), meta).await?;
    }
    session.commit("tree").execute().await?;

    let mut session = repo.writable_session("main").await?;
    session.delete_group(path("/a")).await?;
    let status = session.status().await?;
    assert_eq!(status.deleted_groups, ["/a", "/a/b"].map(path).into());
    assert_eq!(status.deleted_arrays, ["/a/b/c", "/a/x"].map(path).into());
    session.commit("delete /a").execute().await?;

    let reader = main_session(&repo).await?;
    let all: Vec<_> =
        reader.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    assert_eq!(paths_of(all), sorted(["/", "/ab", "/ab/c", "/s", "/s/t"]));
    for gone in ["/a", "/a/b", "/a/b/c", "/a/x"] {
        let err = reader.get_node(&path(gone)).await.expect_err(gone);
        assert!(matches!(err.kind, SessionErrorKind::NodeNotFound { .. }), "{err}");
    }
    assert_eq!(
        paths_of(reader.list_children(&Path::root()).await?),
        sorted(["/ab", "/s"])
    );
    assert!(reader.list_nodes(&path("/a")).await?.next().is_none());
    Ok(())
}

/// Metadata is checked when it is set; a fork with changes waits for id adoption.
#[tokio_test]
async fn invalid_metadata_and_forks() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    for bad in [&b"not json"[..], b"[1, 2]", b""] {
        let err = session
            .add_group(path("/g"), Bytes::copy_from_slice(bad))
            .await
            .expect_err("not a JSON object");
        assert!(err.to_string().contains("metadata of /g"), "{err}");
        let err = session
            .add_array(path("/x"), shape(&[2]), None, Bytes::copy_from_slice(bad))
            .await
            .expect_err("not a JSON object");
        assert!(err.to_string().contains("metadata of /x"), "{err}");
    }
    session.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
    let err = session
        .update_group(&path("/g"), Bytes::from_static(b"{"))
        .await
        .expect_err("not JSON");
    assert!(err.to_string().contains("metadata of /g"), "{err}");
    assert!(!session.status().await?.is_empty());

    // no changes: the fork starts from the session's snapshot
    let clean = repo.writable_session("main").await?;
    let fork = clean.fork().await?;
    assert_eq!(fork.snapshot_id(), clean.snapshot_id());
    let err = session.fork().await.expect_err("fork with changes");
    assert_eq!(err.kind.to_string(), "fork with changes is not supported in ic3");
    Ok(())
}
