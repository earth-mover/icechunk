//! Spec version 3 repositories.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use bytes::Bytes;
use futures::TryStreamExt as _;
#[cfg(feature = "arrow")]
use icechunk::ic3::query::FilterMode;
use icechunk::{
    Repository, RepositoryConfig, Storage,
    config::Ic3Config,
    conflicts::detector::ConflictDetector,
    format::{
        ByteRange, ChunkIndices, OVERWRITTEN_FILES_PATH, Path, SnapshotId,
        format_constants::SpecVersionBin,
        manifest::{ChunkPayload, VirtualChunkLocation, VirtualChunkRef},
        repo_info::{RepoAvailability, RepoStatus, UpdateType},
        snapshot::{
            ArrayShape, DimensionName, NodeData, NodeSnapshot, SnapshotProperties,
        },
        v3::{
            ids::{
                CATALOG_ROOTS_DIR, IndexId, RECENT, STAMP_LEN, catalog_root_path,
                chunk_name, is_handle, node_generation, snapshot_path, stamp_bytes,
            },
            keys::node_key,
            page::{
                BTreeDeltaData, BTreeIndexData, IndexEntryData, PageId, SnapshotKind,
            },
            record::{ArrayMeta, RecordBody, RecordRefs},
        },
    },
    ic3::{
        compact::CompactionScope,
        index::{
            IndexDefinition, IndexKind, delta::visible_entries, maintain::record_entries,
        },
        merge::resolver::Strict,
        query::{QueryExpr, QueryOutput, QueryResult, QueryStrategy},
        read::{existing_descendants, existing_record},
        snapshot::SnapshotV3,
        tree::{TreeReader, one_range},
    },
    new_in_memory_storage, new_local_filesystem_storage,
    repository::{MergeOptions, MergeOutcome, RepositoryErrorKind, VersionInfo},
    session::{Session, SessionErrorKind, get_chunk},
    storage::{Settings, StorageContext, latency::LatencyStorage},
    store::Store,
};
use icechunk_macros::tokio_test;
use itertools::Itertools as _;
use pretty_assertions::assert_eq;
use tokio::sync::RwLock;

pub(crate) async fn create_v3(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> Result<Repository, Box<dyn std::error::Error>> {
    Ok(Repository::create(Arc::clone(storage))
        .spec_version(SpecVersionBin::V3)
        .execute()
        .await?)
}

/// The bytes of the object at `path`.
async fn object(
    storage: &Arc<dyn Storage + Send + Sync>,
    path: &str,
) -> Result<Bytes, Box<dyn std::error::Error>> {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let read = storage.get_object(&ctx, path, None).await?;
    Ok(icechunk::asset_manager::async_reader_to_bytes(read, 0).await?)
}

pub(crate) async fn listed(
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
    let roots = listed(&storage, CATALOG_ROOTS_DIR).await?;
    assert_eq!(roots.len(), 1);
    let n: u64 = roots[0].rsplit('/').next().ok_or("a root name")?.parse()?;
    assert!(n >= before && n <= chrono::Utc::now().timestamp_millis() as u64);
    assert_eq!(
        roots,
        vec![catalog_root_path(n).replacen(&format!("{CATALOG_ROOTS_DIR}/"), "", 1)]
    );
    // `recent` is a copy of the root
    assert_eq!(
        object(&storage, RECENT).await?,
        object(&storage, &catalog_root_path(n)).await?
    );
    // no IC2 repo object, no transaction log, no markers
    assert!(listed(&storage, "transactions").await?.is_empty());
    let all = listed(&storage, "").await?;
    assert!(!all.contains(&"repo".to_string()), "{all:?}");
    assert!(all.iter().all(|name| !name.starts_with("repo.d/")), "{all:?}");
    assert!(all.contains(&RECENT.to_string()), "{all:?}");
    assert!(all.contains(&catalog_root_path(n)), "{all:?}");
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
        .expect_err("the repository exists");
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

    let (ops, _) = reopened.ops_log().await?;
    let ops: Vec<_> = ops.try_collect().await?;
    // initialization, metadata, config, flag, flag, tag, status, status
    assert_eq!(ops.len(), 8);
    Ok(())
}

#[tokio_test]
async fn changes_keep_every_version() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    // creation and four changes: five versions
    let repo = create_v3(&storage).await?;
    let main = repo.lookup_branch("main").await?;
    repo.create_branch("a", &main).await?;
    repo.create_branch("b", &main).await?;
    repo.create_tag("t", &main).await?;
    repo.delete_branch("a").await?;

    let roots = listed(&storage, CATALOG_ROOTS_DIR).await?;
    assert_eq!(roots.len(), 5);
    let newest = format!(
        "{CATALOG_ROOTS_DIR}/{}",
        roots
            .iter()
            .max_by_key(|name| {
                name.rsplit('/').next().and_then(|n| n.parse::<u64>().ok())
            })
            .ok_or("a root")?
    );
    assert_eq!(object(&storage, RECENT).await?, object(&storage, &newest).await?);
    assert!(listed(&storage, OVERWRITTEN_FILES_PATH).await?.is_empty());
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
    // creation and the two changes; the attempt that lost wrote no version
    assert_eq!(listed(&storage, CATALOG_ROOTS_DIR).await?.len(), 3);
    assert!(listed(&storage, OVERWRITTEN_FILES_PATH).await?.is_empty());
    Ok(())
}

#[tokio_test]
async fn unsupported_operations() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let main = repo.lookup_branch("main").await?;
    let err = repo.lookup_manifest_files(&main).await.err().expect("no manifests in ic3");
    assert!(matches!(err.kind, RepositoryErrorKind::Unsupported(_)), "{err}");
    Ok(())
}

pub(crate) fn path(p: &str) -> Path {
    Path::new(p).expect("valid path")
}

pub(crate) fn json(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).expect("JSON metadata")
}

pub(crate) fn group_meta(attrs: &serde_json::Value) -> Bytes {
    serde_json::to_vec(&serde_json::json!({
        "zarr_format": 3, "node_type": "group", "attributes": attrs
    }))
    .expect("JSON")
    .into()
}

pub(crate) fn array_meta(shape: &[u64], attrs: &serde_json::Value) -> Bytes {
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

pub(crate) fn dims() -> Option<Vec<DimensionName>> {
    Some(vec![DimensionName::Name("t".to_string()), DimensionName::NotSpecified])
}

pub(crate) fn shape(lens: &[u64]) -> ArrayShape {
    ArrayShape::new(lens.iter().map(|&n| (n, n as u32))).expect("shape")
}

pub(crate) async fn main_session(
    repo: &Repository,
) -> Result<Session, Box<dyn std::error::Error>> {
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

pub(crate) async fn snapshot_generation(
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
        assert_eq!(stamp_bytes(&node.id), stamp_bytes(&committed[0].id));
        assert_eq!(node.id.0[STAMP_LEN..], (i as u32).to_be_bytes());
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

#[tokio_test]
async fn snapshot_ids_ascend_along_a_branch() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut ids = Vec::new();
    for name in ["/a", "/b", "/c"] {
        let mut session = repo.writable_session("main").await?;
        session.add_group(path(name), group_meta(&serde_json::json!({}))).await?;
        ids.push(session.commit(name).execute().await?);
        // ids order by the millisecond
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    assert!(ids.is_sorted(), "{ids:?}");
    assert!(ids.iter().map(|id| id.to_string()).is_sorted(), "{ids:?}");
    let stored = listed(&storage, "").await?;
    for id in &ids {
        assert!(stored.contains(&snapshot_path(id)), "{id} not in {stored:?}");
    }
    Ok(())
}

/// A commit whose branch moved fails with a conflict; standalone rebase is refused.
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
    let err = second.rebase(&ConflictDetector).await.expect_err("no standalone rebase");
    assert!(matches!(err.kind, SessionErrorKind::RebaseNotAvailableInIc3), "{err}");
    assert!(err.kind.to_string().contains("commit with a merge conflict resolver"));
    assert_eq!(repo.lookup_branch("main").await?, tip);
    let reader = main_session(&repo).await?;
    reader.get_node(&path("/a")).await?;
    assert!(reader.get_node(&path("/b")).await.is_err());
    Ok(())
}

/// Amend can't be combined with rebase.
#[tokio_test]
async fn amend_with_rebase_is_refused() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/a"), group_meta(&serde_json::json!({}))).await?;
    session.commit("first").execute().await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/b"), group_meta(&serde_json::json!({}))).await?;
    let err = session
        .commit("amend")
        .amend()
        .rebase_with_resolver(&Strict, 3)
        .execute()
        .await
        .expect_err("amend + rebase");
    assert!(
        matches!(
            err.kind,
            SessionErrorKind::InvalidCommitConfiguration {
                reason: "amend cannot be combined with rebase"
            }
        ),
        "{err}"
    );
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
    let mut clean = repo.writable_session("main").await?;
    let fork = clean.fork().await?;
    assert_eq!(fork.snapshot_id(), clean.snapshot_id());
    Ok(())
}

pub(crate) fn coords(c: &[u32]) -> ChunkIndices {
    ChunkIndices(c.to_vec())
}

/// Above the default inline threshold (512 bytes), distinct per `i`.
pub(crate) fn chunk_bytes(i: usize) -> Bytes {
    Bytes::from(format!("{i:08}").repeat(80))
}

pub(crate) async fn write_chunk(
    session: &mut Session,
    p: &str,
    c: &[u32],
    data: Bytes,
) -> Result<ChunkPayload, Box<dyn std::error::Error>> {
    let payload = session.get_chunk_writer(&path(p), &coords(c))?(data).await?;
    session.set_chunk_ref(path(p), coords(c), Some(payload.clone())).await?;
    Ok(payload)
}

pub(crate) async fn read_chunk(
    session: &Session,
    p: &str,
    c: &[u32],
) -> Result<Option<Bytes>, Box<dyn std::error::Error>> {
    let reader = session.get_chunk_reader(&path(p), &coords(c), &ByteRange::ALL).await?;
    Ok(get_chunk(reader).await?)
}

pub(crate) async fn chunk_coords(
    session: &Session,
    p: &str,
) -> Result<Vec<Vec<u32>>, Box<dyn std::error::Error>> {
    let p = path(p);
    let listed: Vec<ChunkIndices> =
        session.chunk_coordinates(&p).await?.try_collect().await?;
    Ok(listed.into_iter().map(|c| c.0).sorted().dedup().collect())
}

pub(crate) async fn record_at(
    repo: &Repository,
    snap: &SnapshotId,
    p: &str,
) -> Result<ArrayMeta, Box<dyn std::error::Error>> {
    let snap = repo.asset_manager().fetch_snapshot_v3(snap).await?;
    let rec = existing_record(repo.asset_manager(), &snap, &path(p)).await?.expect(p);
    match rec.body {
        RecordBody::Array(meta) => Ok(meta),
        RecordBody::Group => panic!("{p} is a group"),
    }
}

pub(crate) async fn chunk_refs_entries(
    repo: &Repository,
    snap: &SnapshotId,
) -> Result<u64, Box<dyn std::error::Error>> {
    Ok(repo.asset_manager().fetch_snapshot_v3(snap).await?.data.chunk_refs.entry_count)
}

pub(crate) async fn create_v3_with(
    storage: &Arc<dyn Storage + Send + Sync>,
    ic3: &Ic3Config,
) -> Result<Repository, Box<dyn std::error::Error>> {
    let config = RepositoryConfig { ic3: Some(*ic3), ..RepositoryConfig::default() };
    Ok(Repository::create(Arc::clone(storage))
        .spec_version(SpecVersionBin::V3)
        .config(config)
        .execute()
        .await?)
}

pub(crate) async fn add_array(
    session: &mut Session,
    p: &str,
    lens: &[u64],
) -> Result<(), Box<dyn std::error::Error>> {
    let meta = array_meta(lens, &serde_json::json!({}));
    session.add_array(path(p), shape(lens), dims(), meta).await?;
    Ok(())
}

/// Distinct pseudo-random chunk coordinates in a `rows × cols` grid.
pub(crate) fn random_coords(n: usize, rows: u32, cols: u32) -> BTreeSet<Vec<u32>> {
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut out = BTreeSet::new();
    while out.len() < n {
        state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let x = (state >> 33) as u32;
        out.insert(vec![x % rows, (x / rows) % cols]);
    }
    out
}

/// Sessions deserialized from the same bytes draw their own writer ids; clones
/// share theirs.
#[tokio_test]
async fn writer_ids_per_session_instance() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/a", &[2, 2]).await?;
    let bytes = session.as_bytes()?;
    let mut first = Session::from_bytes(&bytes)?;
    let mut second = Session::from_bytes(&bytes)?;
    let one = write_chunk(&mut first, "/a", &[0, 0], chunk_bytes(1)).await?;
    let two = write_chunk(&mut second, "/a", &[0, 0], chunk_bytes(2)).await?;
    let (ChunkPayload::Native(one), ChunkPayload::Native(two)) = (one, two) else {
        panic!("native chunks expected");
    };
    assert_ne!(one.writer, two.writer);
    assert_eq!((one.seq, two.seq), (0, 0));
    assert_ne!(chunk_name(&one.writer, one.seq), chunk_name(&two.writer, two.seq));
    assert_eq!(read_chunk(&first, "/a", &[0, 0]).await?, Some(chunk_bytes(1)));
    assert_eq!(read_chunk(&second, "/a", &[0, 0]).await?, Some(chunk_bytes(2)));

    let mut clone = first.clone();
    let ChunkPayload::Native(three) =
        write_chunk(&mut clone, "/a", &[1, 1], chunk_bytes(3)).await?
    else {
        panic!("native chunk expected");
    };
    assert_eq!((three.writer, three.seq), (one.writer, 1));

    // the computed key; deserialized in-memory sessions have their own storage
    let ChunkPayload::Native(own) =
        write_chunk(&mut session, "/a", &[0, 1], chunk_bytes(4)).await?
    else {
        panic!("native chunk expected");
    };
    let keys: Vec<String> = listed(&storage, "")
        .await?
        .into_iter()
        .filter(|key| key.starts_with("chunks/"))
        .collect();
    let name = chunk_name(&own.writer, own.seq);
    assert_eq!(keys, [format!("chunks/{}/{}/{name}", &name[0..2], &name[2..4])]);
    Ok(())
}

/// A fully written small array keeps dense refs in its record.
#[tokio_test]
async fn dense_refs_in_the_record() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/a", &[4, 4]).await?;
    for (i, c) in (0..4).cartesian_product(0..4).enumerate() {
        write_chunk(&mut session, "/a", &[c.0, c.1], chunk_bytes(i)).await?;
    }
    let snap = session.commit("dense").execute().await?;
    let meta = record_at(&repo, &snap, "/a").await?;
    assert!(
        matches!(&meta.refs, RecordRefs::Dense(refs) if refs.len() == 16),
        "{meta:?}"
    );
    assert!(meta.refs_stamp.is_some());
    assert_eq!(chunk_refs_entries(&repo, &snap).await?, 0);

    let reader = main_session(&repo).await?;
    for (i, c) in (0..4).cartesian_product(0..4).enumerate() {
        assert_eq!(read_chunk(&reader, "/a", &[c.0, c.1]).await?, Some(chunk_bytes(i)));
    }
    let all: Vec<Vec<u32>> =
        (0..4).cartesian_product(0..4).map(|(i, j)| vec![i, j]).collect();
    assert_eq!(chunk_coords(&reader, "/a").await?, all);
    assert_eq!(reader.all_chunks().await?.try_collect::<Vec<_>>().await?.len(), 16);
    Ok(())
}

pub(crate) fn small_tree_config() -> Ic3Config {
    Ic3Config {
        in_record_refs_max_bytes: Some(256),
        chunk_refs_leaf_target_bytes: Some(1 << 10),
        internal_target_bytes: Some(1 << 10),
        root_budget_bytes: Some(1 << 10),
        ..Ic3Config::default()
    }
}

/// A large sparse array keeps its refs in the chunk-refs tree.
#[tokio_test]
async fn sparse_refs_in_the_tree() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/a", &[100, 100]).await?;
    let mut model = BTreeMap::new();
    for (i, c) in random_coords(300, 100, 100).into_iter().enumerate() {
        write_chunk(&mut session, "/a", &c, chunk_bytes(i)).await?;
        model.insert(c, chunk_bytes(i));
    }
    let snap = session.commit("sparse").execute().await?;
    assert!(matches!(record_at(&repo, &snap, "/a").await?.refs, RecordRefs::InTree));
    let stored = repo.asset_manager().fetch_snapshot_v3(&snap).await?;
    assert_eq!(stored.data.chunk_refs.entry_count, 300);
    assert!(stored.data.chunk_refs.height >= 1, "{}", stored.data.chunk_refs.height);

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    let reader = main_session(&reopened).await?;
    for (c, data) in &model {
        assert_eq!(read_chunk(&reader, "/a", c).await?.as_ref(), Some(data), "{c:?}");
    }
    for c in random_coords(50, 100, 100).iter().filter(|c| !model.contains_key(*c)) {
        assert_eq!(read_chunk(&reader, "/a", c).await?, None, "{c:?}");
    }
    assert_eq!(chunk_coords(&reader, "/a").await?, model.keys().cloned().collect_vec());
    let iterated: Vec<_> =
        reader.array_chunk_iterator(&path("/a")).await.try_collect().await?;
    assert_eq!(iterated.len(), 300);
    Ok(())
}

/// An array whose refs outgrow its record moves to the tree and stays there.
#[tokio_test]
async fn refs_move_to_the_tree() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/a", &[20, 20]).await?;
    let all = random_coords(108, 20, 20).into_iter().collect_vec();
    for (i, c) in all.iter().take(8).enumerate() {
        write_chunk(&mut session, "/a", c, chunk_bytes(i)).await?;
    }
    let first = session.commit("small").execute().await?;
    let meta = record_at(&repo, &first, "/a").await?;
    assert!(
        matches!(&meta.refs, RecordRefs::Sparse(refs) if refs.len() == 8),
        "{meta:?}"
    );

    let mut session = repo.writable_session("main").await?;
    for (i, c) in all.iter().enumerate().skip(8) {
        write_chunk(&mut session, "/a", c, chunk_bytes(i)).await?;
    }
    let second = session.commit("grown").execute().await?;
    let meta = record_at(&repo, &second, "/a").await?;
    assert!(matches!(meta.refs, RecordRefs::InTree));
    assert_ne!(meta.refs_stamp, record_at(&repo, &first, "/a").await?.refs_stamp);
    assert_eq!(chunk_refs_entries(&repo, &second).await?, 108);
    let reader = main_session(&repo).await?;
    for (i, c) in all.iter().enumerate() {
        assert_eq!(read_chunk(&reader, "/a", c).await?, Some(chunk_bytes(i)), "{c:?}");
    }
    assert_eq!(chunk_coords(&reader, "/a").await?, all);

    // sticky: back under the threshold, the refs stay in the tree
    let mut session = repo.writable_session("main").await?;
    session.delete_chunks(&path("/a"), all.iter().skip(3).map(|c| coords(c))).await?;
    let third = session.commit("shrunk").execute().await?;
    assert!(matches!(record_at(&repo, &third, "/a").await?.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &third).await?, 3);
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/a").await?, all[..3].to_vec());
    assert_eq!(read_chunk(&reader, "/a", &all[3]).await?, None);
    Ok(())
}

/// Virtual and inline refs read back as set, in the record and in the tree.
#[tokio_test]
async fn virtual_and_inline_refs() -> Result<(), Box<dyn std::error::Error>> {
    for in_record_max in [None, Some(64)] {
        let storage = new_in_memory_storage().await?;
        let ic3 =
            Ic3Config { in_record_refs_max_bytes: in_record_max, ..Ic3Config::default() };
        let repo = create_v3_with(&storage, &ic3).await?;
        let mut session = repo.writable_session("main").await?;
        add_array(&mut session, "/v", &[50, 1]).await?;
        add_array(&mut session, "/i", &[4, 1]).await?;
        let location = VirtualChunkLocation::from_url("s3://bucket/data/file.nc")?;
        let mut offset = 4096;
        let mut virtual_refs = Vec::new();
        for row in 0..50u32 {
            let length = 1000 + 7 * u64::from(row);
            let r = ChunkPayload::Virtual(VirtualChunkRef {
                location: location.clone(),
                offset,
                length,
                checksum: None,
            });
            offset += length;
            session.set_chunk_ref(path("/v"), coords(&[row, 0]), Some(r.clone())).await?;
            virtual_refs.push(r);
        }
        let mut inline = Vec::new();
        for row in 0..3u32 {
            let data = Bytes::from(format!("inline {row}"));
            let r = write_chunk(&mut session, "/i", &[row, 0], data.clone()).await?;
            assert!(matches!(r, ChunkPayload::Inline(_)));
            inline.push(data);
        }
        let snap = session.commit("refs").execute().await?;
        let (v, i) =
            (record_at(&repo, &snap, "/v").await?, record_at(&repo, &snap, "/i").await?);
        match in_record_max {
            None => {
                assert!(matches!(v.refs, RecordRefs::Dense(_)), "{v:?}");
                assert!(matches!(i.refs, RecordRefs::Sparse(_)), "{i:?}");
                assert_eq!(chunk_refs_entries(&repo, &snap).await?, 0);
            }
            Some(_) => {
                assert!(matches!(v.refs, RecordRefs::InTree));
                assert!(matches!(i.refs, RecordRefs::InTree));
                assert_eq!(chunk_refs_entries(&repo, &snap).await?, 53);
            }
        }

        let reader = main_session(&repo).await?;
        for (row, r) in virtual_refs.iter().enumerate() {
            let got =
                reader.get_chunk_ref(&path("/v"), &coords(&[row as u32, 0])).await?;
            assert_eq!(got.as_ref(), Some(r));
        }
        for (row, data) in inline.iter().enumerate() {
            assert_eq!(
                read_chunk(&reader, "/i", &[row as u32, 0]).await?.as_ref(),
                Some(data)
            );
        }
        assert_eq!(read_chunk(&reader, "/i", &[3, 0]).await?, None);
        let locations: Vec<String> =
            reader.all_virtual_chunk_locations().await?.try_collect().await?;
        assert_eq!(locations.len(), 50);
    }
    Ok(())
}

/// Deleted chunks read `None`; after a shrink, chunks outside the grid are not read
/// or iterated, though an in-tree array keeps their refs.
#[tokio_test]
async fn delete_chunks_and_shrink() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/t", &[10, 10]).await?;
    add_array(&mut session, "/r", &[4, 1]).await?;
    let written = random_coords(40, 10, 10).into_iter().collect_vec();
    for (i, c) in written.iter().enumerate() {
        write_chunk(&mut session, "/t", c, chunk_bytes(i)).await?;
    }
    for row in 0..4u32 {
        write_chunk(&mut session, "/r", &[row, 0], chunk_bytes(row as usize)).await?;
    }
    let first = session.commit("written").execute().await?;
    assert!(matches!(record_at(&repo, &first, "/t").await?.refs, RecordRefs::InTree));
    assert!(matches!(record_at(&repo, &first, "/r").await?.refs, RecordRefs::Dense(_)));

    let mut session = repo.writable_session("main").await?;
    let deleted = written.iter().step_by(4).cloned().collect_vec();
    session.delete_chunks(&path("/t"), deleted.iter().map(|c| coords(c))).await?;
    for (p, lens) in [("/t", [5, 10]), ("/r", [2, 1])] {
        let meta = array_meta(&lens, &serde_json::json!({}));
        session.update_array(&path(p), shape(&lens), dims(), meta).await?;
    }
    let second = session.commit("deleted and shrunk").execute().await?;
    // the shrink deletes the refs outside the grid (R19)
    let in_grid = written.iter().filter(|c| c[0] < 5 && !deleted.contains(c)).count();
    assert_eq!(chunk_refs_entries(&repo, &second).await?, in_grid as u64);
    let meta = record_at(&repo, &second, "/r").await?;
    assert!(matches!(&meta.refs, RecordRefs::Dense(refs) if refs.len() == 2), "{meta:?}");
    assert_ne!(meta.refs_stamp, record_at(&repo, &first, "/r").await?.refs_stamp);

    let reader = main_session(&repo).await?;
    let mut expected = Vec::new();
    for (i, c) in written.iter().enumerate() {
        let got = read_chunk(&reader, "/t", c).await?;
        if deleted.contains(c) || c[0] >= 5 {
            assert_eq!(got, None, "{c:?}");
        } else {
            assert_eq!(got, Some(chunk_bytes(i)), "{c:?}");
            expected.push(c.clone());
        }
    }
    assert!(!expected.is_empty() && expected.len() < 30);
    assert_eq!(chunk_coords(&reader, "/t").await?, expected);
    let all: Vec<_> = reader.all_chunks().await?.try_collect().await?;
    assert_eq!(all.len(), expected.len() + 2);
    assert_eq!(chunk_coords(&reader, "/r").await?, vec![vec![0, 0], vec![1, 0]]);
    Ok(())
}

/// Deleting an in-tree array deletes its range of the chunk-refs tree.
#[tokio_test]
async fn delete_an_in_tree_array() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/a", &[10, 10]).await?;
    add_array(&mut session, "/b", &[10, 10]).await?;
    for (p, n) in [("/a", 40), ("/b", 60)] {
        for (i, c) in random_coords(n, 10, 10).iter().enumerate() {
            write_chunk(&mut session, p, c, chunk_bytes(i)).await?;
        }
    }
    let first = session.commit("two arrays").execute().await?;
    assert_eq!(chunk_refs_entries(&repo, &first).await?, 100);

    let mut session = repo.writable_session("main").await?;
    session.delete_array(path("/a")).await?;
    let second = session.commit("delete /a").execute().await?;
    assert_eq!(chunk_refs_entries(&repo, &second).await?, 60);
    let reader = main_session(&repo).await?;
    let b = random_coords(60, 10, 10).into_iter().collect_vec();
    assert_eq!(chunk_coords(&reader, "/b").await?, b);
    for (i, c) in b.iter().enumerate() {
        assert_eq!(read_chunk(&reader, "/b", c).await?, Some(chunk_bytes(i)));
    }
    Ok(())
}

/// Every chunk of a 2-d `int32` array written and read back through the Zarr store.
#[tokio_test]
async fn zarr_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let session = Arc::new(RwLock::new(repo.writable_session("main").await?));
    let store = Store::from_session(Arc::clone(&session)).await;
    store.set("zarr.json", group_meta(&serde_json::json!({}))).await?;
    let meta = serde_json::json!({
        "zarr_format": 3, "node_type": "array", "shape": [60, 40], "data_type": "int32",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [20, 20]}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": 0, "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
        "attributes": {},
    });
    store.set("x/zarr.json", Bytes::from(serde_json::to_vec(&meta)?)).await?;
    let chunk = |i: u32, j: u32| -> Bytes {
        (0..400i32).flat_map(|k| (k + (i * 2 + j) as i32 * 1000).to_le_bytes()).collect()
    };
    for (i, j) in (0..3).cartesian_product(0..2) {
        store.set(&format!("x/c/{i}/{j}"), chunk(i, j)).await?;
    }
    session.write().await.commit("zarr").execute().await?;

    let reader = Arc::new(RwLock::new(main_session(&repo).await?));
    let store = Store::from_session(reader).await;
    for (i, j) in (0..3).cartesian_product(0..2) {
        let got = store.get(&format!("x/c/{i}/{j}"), &ByteRange::ALL).await?;
        assert_eq!(got, chunk(i, j), "{i}/{j}");
    }
    let got = store.get("x/c/1/1", &ByteRange::bounded(8, 16)).await?;
    assert_eq!(got, chunk(1, 1).slice(8..16));
    assert!(store.get("x/c/3/0", &ByteRange::ALL).await.is_err());
    Ok(())
}

/// A shrink then a grow of an in-tree array reads the fill value in the regrown
/// region, as Icechunk 2 does: the shrink deletes the refs outside the grid (R19),
/// also when the number of dimensions changes.
#[tokio_test]
async fn regrow_after_shrink() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/t", &[10, 10]).await?;
    let written = random_coords(40, 10, 10).into_iter().collect_vec();
    for (i, c) in written.iter().enumerate() {
        write_chunk(&mut session, "/t", c, chunk_bytes(i)).await?;
    }
    let first = session.commit("written").execute().await?;
    let kept = written.iter().filter(|c| c[0] < 5).cloned().collect_vec();
    assert!(!kept.is_empty() && kept.len() < written.len());

    let resize = |lens: Vec<u64>| {
        let repo = &repo;
        async move {
            let mut session = repo.writable_session("main").await?;
            let meta = array_meta(&lens, &serde_json::json!({}));
            let dims = (lens.len() == 2).then(dims).flatten();
            session.update_array(&path("/t"), shape(&lens), dims, meta).await?;
            Ok::<_, Box<dyn std::error::Error>>(session)
        }
    };
    let shrunk = resize(vec![5, 10]).await?.commit("shrunk").execute().await?;
    assert_eq!(chunk_refs_entries(&repo, &shrunk).await?, kept.len() as u64);
    assert_ne!(
        record_at(&repo, &shrunk, "/t").await?.refs_stamp,
        record_at(&repo, &first, "/t").await?.refs_stamp
    );
    resize(vec![10, 10]).await?.commit("regrown").execute().await?;
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/t").await?, kept);
    for (i, c) in written.iter().enumerate() {
        let want = (c[0] < 5).then(|| chunk_bytes(i));
        assert_eq!(read_chunk(&reader, "/t", c).await?, want, "{c:?}");
    }

    // a change of ndim deletes every old ref; the new-ndim writes of the same
    // commit stay
    let mut session = resize(vec![10, 10, 1]).await?;
    write_chunk(&mut session, "/t", &[0, 0, 0], chunk_bytes(7)).await?;
    let three = session.commit("3-d").execute().await?;
    assert!(matches!(record_at(&repo, &three, "/t").await?.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &three).await?, 1);
    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/t").await?, vec![vec![0, 0, 0]]);
    assert_eq!(read_chunk(&reader, "/t", &[0, 0, 0]).await?, Some(chunk_bytes(7)));
    let back = resize(vec![10, 10]).await?.commit("2-d").execute().await?;
    assert_eq!(chunk_refs_entries(&repo, &back).await?, 0);
    let reader = main_session(&repo).await?;
    assert!(chunk_coords(&reader, "/t").await?.is_empty());
    Ok(())
}

/// A shift of a committed array writes chunk changes that commit.
#[tokio_test]
async fn shift_a_committed_array() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/a", &[4, 1]).await?;
    for row in 0..4u32 {
        write_chunk(&mut session, "/a", &[row, 0], chunk_bytes(row as usize)).await?;
    }
    session.commit("written").execute().await?;

    let mut session = repo.writable_session("main").await?;
    session.shift_array(&path("/a"), &[1, 0]).await?;
    session.commit("shifted").execute().await?;
    let reader = main_session(&repo).await?;
    assert_eq!(read_chunk(&reader, "/a", &[0, 0]).await?, None);
    for row in 1..4u32 {
        let want = Some(chunk_bytes(row as usize - 1));
        assert_eq!(read_chunk(&reader, "/a", &[row, 0]).await?, want, "{row}");
    }
    Ok(())
}

/// An in-tree array deleted and created again at the same path in one commit: the
/// new array has none of the old refs.
#[tokio_test]
async fn recreate_an_in_tree_array() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, &small_tree_config()).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/a", &[10, 10]).await?;
    let old = random_coords(40, 10, 10).into_iter().collect_vec();
    for (i, c) in old.iter().enumerate() {
        write_chunk(&mut session, "/a", c, chunk_bytes(i)).await?;
    }
    let first = session.commit("old").execute().await?;
    let old_id = repo.asset_manager().fetch_snapshot_v3(&first).await?;
    let old_id = existing_record(repo.asset_manager(), &old_id, &path("/a")).await?;

    let mut session = repo.writable_session("main").await?;
    session.delete_array(path("/a")).await?;
    add_array(&mut session, "/a", &[10, 10]).await?;
    let new = random_coords(80, 10, 10).into_iter().filter(|c| c[1] >= 5).collect_vec();
    for (i, c) in new.iter().enumerate() {
        write_chunk(&mut session, "/a", c, chunk_bytes(100 + i)).await?;
    }
    let second = session.commit("new").execute().await?;
    let meta = record_at(&repo, &second, "/a").await?;
    assert!(matches!(meta.refs, RecordRefs::InTree));
    assert_eq!(chunk_refs_entries(&repo, &second).await?, new.len() as u64);
    let snap = repo.asset_manager().fetch_snapshot_v3(&second).await?;
    let rec =
        existing_record(repo.asset_manager(), &snap, &path("/a")).await?.expect("/a");
    assert_ne!(Some(rec.id), old_id.map(|r| r.id));

    let reader = main_session(&repo).await?;
    assert_eq!(chunk_coords(&reader, "/a").await?, new);
    for (i, c) in new.iter().enumerate() {
        assert_eq!(read_chunk(&reader, "/a", c).await?, Some(chunk_bytes(100 + i)));
    }
    for c in old.iter().filter(|c| !new.contains(c)) {
        assert_eq!(read_chunk(&reader, "/a", c).await?, None, "{c:?}");
    }
    Ok(())
}

/// A dense record becomes sparse when a chunk is deleted.
#[tokio_test]
async fn dense_to_sparse() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    add_array(&mut session, "/a", &[3, 2]).await?;
    for (i, c) in (0..3).cartesian_product(0..2).enumerate() {
        write_chunk(&mut session, "/a", &[c.0, c.1], chunk_bytes(i)).await?;
    }
    let first = session.commit("dense").execute().await?;
    assert!(matches!(record_at(&repo, &first, "/a").await?.refs, RecordRefs::Dense(_)));

    let mut session = repo.writable_session("main").await?;
    session.delete_chunks(&path("/a"), [coords(&[1, 0])]).await?;
    let second = session.commit("sparse").execute().await?;
    let meta = record_at(&repo, &second, "/a").await?;
    assert!(
        matches!(&meta.refs, RecordRefs::Sparse(refs) if refs.len() == 5),
        "{meta:?}"
    );
    let reader = main_session(&repo).await?;
    for (i, c) in (0..3).cartesian_product(0..2).enumerate() {
        let want = (c != (1, 0)).then(|| chunk_bytes(i));
        assert_eq!(read_chunk(&reader, "/a", &[c.0, c.1]).await?, want, "{c:?}");
    }
    Ok(())
}

/// The latest change in the repo info.
pub(crate) async fn last_change(
    repo: &Repository,
) -> Result<UpdateType, Box<dyn std::error::Error>> {
    let (ops, _) = repo.ops_log().await?;
    let ops: Vec<_> = ops.try_collect().await?;
    Ok(ops.into_iter().next().expect("a change").1)
}

/// A detached flush leaves the branch alone; an amend replaces the tip.
#[tokio_test]
async fn detached_flush_and_amend() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let initial = repo.lookup_branch("main").await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
    add_array(&mut session, "/a", &[2, 2]).await?;
    write_chunk(&mut session, "/a", &[0, 0], chunk_bytes(0)).await?;
    let first = session.commit("first").execute().await?;

    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/g"), group_meta(&serde_json::json!({"flushed": 1}))).await?;
    write_chunk(&mut session, "/a", &[1, 1], chunk_bytes(1)).await?;
    let detached = session.commit("detached").anonymous().execute().await?;
    assert!(session.read_only());
    assert_eq!(repo.lookup_branch("main").await?, first);
    assert_eq!(repo.lookup_snapshot(&detached).await?.parent_id, Some(first.clone()));
    assert_eq!(
        last_change(&repo).await?,
        UpdateType::NewDetachedSnapshotUpdate { new_snap_id: detached.clone() }
    );
    let reader =
        repo.readonly_session(&VersionInfo::SnapshotId(detached.clone())).await?;
    assert_eq!(
        json(&reader.get_node(&path("/g")).await?.user_data)["attributes"]["flushed"],
        1
    );
    assert_eq!(read_chunk(&reader, "/a", &[0, 0]).await?, Some(chunk_bytes(0)));
    assert_eq!(read_chunk(&reader, "/a", &[1, 1]).await?, Some(chunk_bytes(1)));
    let tip = main_session(&repo).await?;
    assert!(tip.get_node(&path("/g")).await.is_err());
    assert_eq!(read_chunk(&tip, "/a", &[1, 1]).await?, None);

    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/h"), group_meta(&serde_json::json!({}))).await?;
    let second = session.commit("second").execute().await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/k"), group_meta(&serde_json::json!({}))).await?;
    write_chunk(&mut session, "/a", &[0, 1], chunk_bytes(2)).await?;
    let amended = session.commit("amended").amend().execute().await?;
    assert_eq!(repo.lookup_branch("main").await?, amended);
    let info = repo.lookup_snapshot(&amended).await?;
    assert_eq!(info.parent_id, Some(first.clone()));
    assert_eq!(info.message, "amended");
    assert_eq!(
        last_change(&repo).await?,
        UpdateType::CommitAmendedUpdate {
            branch: "main".to_string(),
            previous_snap_id: second.clone(),
            new_snap_id: amended.clone(),
        }
    );
    assert_eq!(
        snapshot_generation(&repo, &amended).await?,
        snapshot_generation(&repo, &second).await? + 1
    );
    let ancestry: Vec<_> = repo
        .ancestry(&VersionInfo::BranchTipRef("main".to_string()))
        .await?
        .map_ok(|info| info.id)
        .try_collect()
        .await?;
    assert_eq!(ancestry, [amended, first, initial]);

    // the amended snapshot's trees plus the new changes
    let tip = main_session(&repo).await?;
    assert_eq!(
        paths_of(tip.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?),
        sorted(["/", "/a", "/h", "/k"])
    );
    assert_eq!(read_chunk(&tip, "/a", &[0, 0]).await?, Some(chunk_bytes(0)));
    assert_eq!(read_chunk(&tip, "/a", &[0, 1]).await?, Some(chunk_bytes(2)));
    assert_eq!(read_chunk(&tip, "/a", &[1, 1]).await?, None);
    Ok(())
}

async fn parent_of(
    repo: &Repository,
    snap: &SnapshotId,
) -> Result<Option<SnapshotId>, Box<dyn std::error::Error>> {
    Ok(repo.asset_manager().fetch_snapshot_v3(snap).await?.data.parent_id.clone())
}

#[tokio_test]
async fn snapshots_record_their_parent() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let initial = repo.lookup_branch("main").await?;
    assert_eq!(parent_of(&repo, &initial).await?, None);

    let mut s = repo.writable_session("main").await?;
    add_array(&mut s, "/a", &[4]).await?;
    let c1 = s.commit("c1").execute().await?;
    assert_eq!(parent_of(&repo, &c1).await?, Some(initial.clone()));

    let mut s = repo.writable_session("main").await?;
    write_chunk(&mut s, "/a", &[0], Bytes::from_static(b"x")).await?;
    let c2 = s.commit("c2").execute().await?;
    assert_eq!(parent_of(&repo, &c2).await?, Some(c1.clone()));

    let mut s = repo.writable_session("main").await?;
    write_chunk(&mut s, "/a", &[2], Bytes::from_static(b"z")).await?;
    let detached = s.commit("detached").anonymous().execute().await?;
    assert_eq!(parent_of(&repo, &detached).await?, Some(c2.clone()));

    let mut s = repo.writable_session("main").await?;
    write_chunk(&mut s, "/a", &[1], Bytes::from_static(b"y")).await?;
    let amended = s.commit("c2'").amend().execute().await?;
    assert_eq!(parent_of(&repo, &amended).await?, Some(c1.clone()));

    // amending an amended commit keeps the original parent
    let mut s = repo.writable_session("main").await?;
    write_chunk(&mut s, "/a", &[3], Bytes::from_static(b"w")).await?;
    let amended = s.commit("c2''").amend().execute().await?;
    assert_eq!(parent_of(&repo, &amended).await?, Some(c1));
    Ok(())
}

/// Both merge paths (target unmoved since the base, and three-way) and a rebase
/// write snapshots whose parent is the target's tip.
#[tokio_test]
async fn merges_and_rebases_record_the_target_tip()
-> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut s = repo.writable_session("main").await?;
    add_array(&mut s, "/a", &[4]).await?;
    let m = s.commit("m").execute().await?;
    repo.create_branch("dev", &m).await?;
    let dev = VersionInfo::BranchTipRef("dev".to_string());

    let mut s = repo.writable_session("dev").await?;
    write_chunk(&mut s, "/a", &[0], Bytes::from_static(b"d0")).await?;
    s.commit("dev 0").execute().await?;
    let MergeOutcome::Merged(x) =
        repo.merge(&dev, "main", MergeOptions::default()).await?
    else {
        panic!("a merge commit expected");
    };
    assert_eq!(parent_of(&repo, &x).await?, Some(m));

    let mut s = repo.writable_session("dev").await?;
    write_chunk(&mut s, "/a", &[1], Bytes::from_static(b"d1")).await?;
    s.commit("dev 1").execute().await?;
    let mut s = repo.writable_session("main").await?;
    write_chunk(&mut s, "/a", &[2], Bytes::from_static(b"m2")).await?;
    let t = s.commit("main 2").execute().await?;
    let MergeOutcome::Merged(y) =
        repo.merge(&dev, "main", MergeOptions::default()).await?
    else {
        panic!("a merge commit expected");
    };
    assert_eq!(parent_of(&repo, &y).await?, Some(t));

    let mut behind = repo.writable_session("main").await?;
    let mut s = repo.writable_session("main").await?;
    write_chunk(&mut s, "/a", &[3], Bytes::from_static(b"m3")).await?;
    let tip = s.commit("main 3").execute().await?;
    write_chunk(&mut behind, "/a", &[0], Bytes::from_static(b"b0")).await?;
    let rebased =
        behind.commit("rebased").rebase_with_resolver(&Strict, 3).execute().await?;
    assert_eq!(repo.lookup_snapshot(&rebased).await?.parent_id, Some(tip.clone()));
    assert_eq!(parent_of(&repo, &rebased).await?, Some(tip));
    Ok(())
}

#[tokio_test]
async fn compaction_records_the_tip() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(
        &storage,
        &Ic3Config { delta_tiers: Some(1), ..Ic3Config::default() },
    )
    .await?;
    let mut s = repo.writable_session("main").await?;
    for p in ["/", "/2025", "/2025/07", "/2025/07/01"] {
        s.add_group(path(p), group_meta(&serde_json::json!({}))).await?;
    }
    for def in granule_indexes() {
        s.create_index(def).await?;
    }
    s.commit("indexes").execute().await?;
    let mut s = repo.writable_session("main").await?;
    s.add_group(granule_path(0), group_meta(&granule_attrs(0, 5))).await?;
    let tip = s.commit("granule").execute().await?;

    let compacted =
        repo.compact_indexes("main", CompactionScope::All, None).await?.expect("a delta");
    assert_eq!(parent_of(&repo, &compacted).await?, Some(tip));
    Ok(())
}

/// Distributed writes: the fork gives ids to the parent's new nodes, three workers
/// deserialized from bytes write disjoint thirds of `/x` (one also creates `/y`),
/// and the parent merges them and commits.
#[tokio_test]
async fn fork_and_merge() -> Result<(), Box<dyn std::error::Error>> {
    // deserialized sessions must reach the same storage
    let dir = tempfile::tempdir()?;
    let storage = new_local_filesystem_storage(dir.path()).await?;
    let repo = create_v3(&storage).await?;
    let base = repo.lookup_branch("main").await?;
    let base_generation = snapshot_generation(&repo, &base).await?;

    let mut parent = repo.writable_session("main").await?;
    parent.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
    add_array(&mut parent, "/x", &[10, 10]).await?;
    parent.add_group(path("/g"), group_meta(&serde_json::json!({"g": 1}))).await?;
    // overwritten by a worker
    write_chunk(&mut parent, "/x", &[9, 9], chunk_bytes(500)).await?;
    assert!(is_handle(&parent.get_node(&path("/x")).await?.id));

    let fork = parent.fork().await?;
    assert_ne!(fork.snapshot_id(), parent.snapshot_id());
    assert_eq!(parent.snapshot_id(), &base);
    // the fork snapshot is not registered
    assert!(repo.lookup_snapshot(fork.snapshot_id()).await.is_err());
    let mut assigned = BTreeMap::new();
    for p in ["/", "/x", "/g"] {
        let id = parent.get_node(&path(p)).await?.id;
        assert!(!is_handle(&id), "{p}");
        assert_eq!(node_generation(&id), base_generation, "{p}");
        assert_eq!(fork.get_node(&path(p)).await?.id, id, "{p}");
        assigned.insert(p, id);
    }
    assert_eq!(read_chunk(&fork, "/x", &[9, 9]).await?, Some(chunk_bytes(500)));
    assert!(!fork.has_uncommitted_changes());

    // the parent changes again and forks again: only the new handle gets an id
    parent.add_group(path("/h"), group_meta(&serde_json::json!({}))).await?;
    assert!(is_handle(&parent.get_node(&path("/h")).await?.id));
    let second_fork = parent.fork().await?;
    let h_id = parent.get_node(&path("/h")).await?.id;
    assert!(!is_handle(&h_id));
    assert_eq!(second_fork.get_node(&path("/h")).await?.id, h_id);
    for (p, id) in &assigned {
        assert_eq!(&parent.get_node(&path(p)).await?.id, id, "{p}");
        assert_eq!(&second_fork.get_node(&path(p)).await?.id, id, "{p}");
    }

    let bytes = fork.as_bytes()?;
    let mut returned = Vec::new();
    for worker in 0..3usize {
        let mut session = Session::from_bytes(&bytes)?;
        for i in (0..100).filter(|i| i % 3 == worker) {
            let c = [(i / 10) as u32, (i % 10) as u32];
            write_chunk(&mut session, "/x", &c, chunk_bytes(i)).await?;
        }
        if worker == 1 {
            add_array(&mut session, "/y", &[2, 2]).await?;
            for (i, c) in (0..2).cartesian_product(0..2).enumerate() {
                write_chunk(&mut session, "/y", &[c.0, c.1], chunk_bytes(1000 + i))
                    .await?;
            }
        }
        returned.push(session.as_bytes()?);
    }
    for bytes in returned {
        parent.merge(Session::from_bytes(&bytes)?).await?;
    }
    let committed = parent.commit("distributed").execute().await?;
    assert_eq!(repo.lookup_snapshot(&committed).await?.parent_id, Some(base));

    let storage = new_local_filesystem_storage(dir.path()).await?;
    let repo = Repository::open(storage).execute().await?;
    let reader = main_session(&repo).await?;
    for i in 0..100 {
        let c = [(i / 10) as u32, (i % 10) as u32];
        assert_eq!(read_chunk(&reader, "/x", &c).await?, Some(chunk_bytes(i)), "{c:?}");
    }
    assert_eq!(chunk_coords(&reader, "/x").await?.len(), 100);
    for (i, c) in (0..2).cartesian_product(0..2).enumerate() {
        assert_eq!(
            read_chunk(&reader, "/y", &[c.0, c.1]).await?,
            Some(chunk_bytes(1000 + i))
        );
    }
    for (p, id) in &assigned {
        assert_eq!(&reader.get_node(&path(p)).await?.id, id, "{p}");
    }
    assert_eq!(reader.get_node(&path("/h")).await?.id, h_id);
    let y = reader.get_node(&path("/y")).await?.id;
    assert!(!is_handle(&y));
    assert_eq!(node_generation(&y), base_generation);
    assert!(!assigned.values().any(|id| id == &y));
    assert_eq!(
        json(&reader.get_node(&path("/g")).await?.user_data)["attributes"]["g"],
        1
    );
    assert_eq!(
        paths_of(reader.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?),
        sorted(["/", "/g", "/h", "/x", "/y"])
    );
    Ok(())
}

fn index_def(
    name: &str,
    value_type: &str,
    pointer: &str,
    strict: bool,
) -> IndexDefinition {
    serde_json::from_value(serde_json::json!({
        "name": name, "value_type": value_type, "strict": strict,
        "where": {"and": [{"node_type": "group"}, {"path_glob": "/2025/*/*/*"}]},
        "pipeline": {"selector": {"attr": pointer}},
    }))
    .expect("index definition")
}

fn granule_indexes() -> [IndexDefinition; 3] {
    [
        index_def("datetime", "timestamp", "/datetime", true),
        index_def("tile", "string", "/tile", false),
        index_def("cloud", "int64", "/cloud", false),
    ]
}

fn granule_path(i: u32) -> Path {
    path(&format!("/2025/07/{:02}/G{i:04}", 1 + i % 28))
}

fn granule_datetime(i: u32) -> String {
    format!("2025-07-{:02}T{:02}:{:02}:00Z", 1 + i % 28, i % 24, (i * 7) % 60)
}

fn granule_tile(i: u32) -> String {
    format!("T{:02}", i % 20)
}

fn granule_attrs(i: u32, cloud: u32) -> serde_json::Value {
    serde_json::json!({
        "datetime": granule_datetime(i),
        "tile": granule_tile(i),
        "cloud": cloud,
    })
}

/// A deterministic pseudo-random sequence.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n as u64) as usize
    }
}

type IndexEntriesByName = BTreeMap<String, (IndexId, Vec<Vec<u8>>)>;

fn btree(entry: &IndexEntryData) -> &BTreeIndexData {
    entry.data.btree().expect("a btree index")
}

/// The deltas of every index of a snapshot, index by index.
fn all_deltas(snap: &SnapshotV3) -> impl Iterator<Item = &BTreeDeltaData> {
    snap.data.indexes.iter().flat_map(|i| &btree(i).deltas)
}

/// Every index's entries visible in a snapshot: its tree merged with its deltas.
async fn visible(
    repo: &Repository,
    snap: &SnapshotV3,
) -> Result<IndexEntriesByName, Box<dyn std::error::Error>> {
    let reader = TreeReader::new(Arc::clone(repo.asset_manager()), snap);
    let mut out = BTreeMap::new();
    for (pos, IndexEntryData { def, .. }) in snap.data.indexes.iter().enumerate() {
        let entries: Vec<Vec<u8>> =
            visible_entries(&reader, pos, one_range(Vec::new(), None))
                .try_collect()
                .await?;
        out.insert(def.name.clone(), (def.id, entries));
    }
    Ok(out)
}

/// Every index's entries computed from all records of a snapshot.
async fn brute_force(
    repo: &Repository,
    snap: &SnapshotV3,
) -> Result<IndexEntriesByName, Box<dyn std::error::Error>> {
    let defs: Vec<(IndexId, IndexDefinition)> = snap
        .data
        .indexes
        .iter()
        .map(|i| Ok((i.def.id, IndexDefinition::from_data(&i.def)?)))
        .collect::<Result<_, icechunk::session::SessionError>>()?;
    let mut by_id: BTreeMap<IndexId, Vec<Vec<u8>>> =
        defs.iter().map(|(id, _)| (*id, Vec::new())).collect();
    for rec in existing_descendants(repo.asset_manager(), snap, &Path::root()).await? {
        for (id, key) in record_entries(&defs, &rec)? {
            by_id.get_mut(&id).expect("known index").push(key);
        }
    }
    Ok(defs
        .iter()
        .map(|(id, def)| {
            let mut keys = by_id.remove(id).unwrap_or_default();
            keys.sort();
            (def.name.clone(), (*id, keys))
        })
        .collect())
}

const GRANULE_FANOUT: u8 = 3;
const GRANULE_TIERS: u8 = 3;

/// 25 commits of 80 new granules each; the indexes are created in commit 11. Commits
/// 12–25 update `cloud` on 200 random granules, commits 14–25 delete 100.
struct GranuleHistory {
    repo: Repository,
    /// Live granule → its cloud.
    live: BTreeMap<u32, u32>,
    rng: Lcg,
    updated: u32,
    deleted: u32,
}

impl GranuleHistory {
    async fn new(
        storage: &Arc<dyn Storage + Send + Sync>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let repo = create_v3_with(
            storage,
            &Ic3Config {
                node_leaf_target_bytes: Some(4 << 10),
                index_leaf_target_bytes: Some(1 << 10),
                internal_target_bytes: Some(1 << 10),
                root_budget_bytes: Some(2 << 10),
                index_root_budget_bytes: Some(2 << 10),
                delta_root_budget_bytes: Some(256),
                delta_fanout: Some(GRANULE_FANOUT),
                delta_tiers: Some(GRANULE_TIERS),
                ..Ic3Config::default()
            },
        )
        .await?;
        Ok(GranuleHistory {
            repo,
            live: BTreeMap::new(),
            rng: Lcg(7),
            updated: 0,
            deleted: 0,
        })
    }

    async fn commit(
        &mut self,
        commit: u32,
    ) -> Result<SnapshotId, Box<dyn std::error::Error>> {
        let (live, rng) = (&mut self.live, &mut self.rng);
        let mut session = self.repo.writable_session("main").await?;
        if commit == 1 {
            session.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
            session.add_group(path("/2025"), group_meta(&serde_json::json!({}))).await?;
            session
                .add_group(path("/2025/07"), group_meta(&serde_json::json!({})))
                .await?;
            for d in 1..=28 {
                let p = path(&format!("/2025/07/{d:02}"));
                session.add_group(p, group_meta(&serde_json::json!({}))).await?;
            }
        }
        if commit == 11 {
            for def in granule_indexes() {
                session.create_index(def).await?;
            }
        }
        if commit >= 12 {
            let n = if commit == 25 { 200 - self.updated } else { 15 };
            let mut touched = BTreeSet::new();
            for _ in 0..n {
                let i = *live.keys().nth(rng.below(live.len())).expect("a granule");
                let cloud = rng.below(101) as u32;
                session
                    .update_group(&granule_path(i), group_meta(&granule_attrs(i, cloud)))
                    .await?;
                live.insert(i, cloud);
                touched.insert(i);
                self.updated += 1;
            }
            if commit >= 14 {
                let n = if commit == 25 { 100 - self.deleted } else { 8 };
                for _ in 0..n {
                    let candidates: Vec<u32> =
                        live.keys().copied().filter(|i| !touched.contains(i)).collect();
                    let i = candidates[rng.below(candidates.len())];
                    session.delete_group(granule_path(i)).await?;
                    live.remove(&i);
                    touched.insert(i);
                    self.deleted += 1;
                }
            }
        }
        for i in (commit - 1) * 80..commit * 80 {
            let cloud = (i * 37) % 101;
            session
                .add_group(granule_path(i), group_meta(&granule_attrs(i, cloud)))
                .await?;
            live.insert(i, cloud);
        }
        Ok(session.commit(format!("commit {commit}")).execute().await?)
    }
}

/// Indexes created after 10 commits of granules, then 15 commits of new, updated and
/// deleted granules: after every commit each index's tree merged with its deltas
/// equals the entries of the current records, and each index's delta list stays within
/// the N§8.4 bound while deltas merge up the tiers.
#[tokio_test]
async fn index_deltas_match_the_records() -> Result<(), Box<dyn std::error::Error>> {
    let (fanout, tiers) = (GRANULE_FANOUT, GRANULE_TIERS);
    let storage = new_in_memory_storage().await?;
    let mut history = GranuleHistory::new(&storage).await?;
    let (mut max_tier, mut paged_deltas, mut paged_trees) = (0u8, false, false);
    for commit in 1..=25u32 {
        let id = history.commit(commit).await?;
        let repo = &history.repo;
        let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
        if commit <= 10 {
            assert!(snap.data.indexes.is_empty());
            continue;
        }
        let got = visible(repo, &snap).await?;
        assert_eq!(got.keys().collect::<Vec<_>>(), ["cloud", "datetime", "tile"]);
        assert_eq!(got, brute_force(repo, &snap).await?, "commit {commit}");
        for (name, (_, entries)) in &got {
            assert_eq!(entries.len(), history.live.len(), "{name} after commit {commit}");
        }
        for deltas in snap.data.indexes.iter().map(|i| &btree(i).deltas) {
            let below_top = deltas.iter().filter(|d| d.tier < tiers - 1).count();
            assert!(below_top <= usize::from(tiers - 1) * usize::from(fanout - 1));
            assert!(deltas.windows(2).all(|w| w[0].tier >= w[1].tier));
        }
        max_tier = all_deltas(&snap).map(|d| d.tier).max().unwrap_or(0).max(max_tier);
        paged_deltas |= all_deltas(&snap).any(|d| d.tree.height > 0);
        paged_trees |= snap.data.indexes.iter().any(|i| btree(i).tree.height > 0);
    }
    assert_eq!((history.updated, history.deleted), (200, 100));
    assert_eq!(history.live.len(), 1900);
    assert_eq!(max_tier, tiers - 1);
    assert!(paged_deltas && paged_trees);
    let session = main_session(&history.repo).await?;
    let listed: Vec<String> = session
        .list_indexes()
        .await?
        .into_iter()
        .map(|(_, d)| d.name().to_string())
        .collect();
    assert_eq!(
        listed.into_iter().sorted().collect::<Vec<_>>(),
        ["cloud", "datetime", "tile"]
    );
    Ok(())
}

/// Commits of granules with indexes, over enough commits to merge deltas, and each
/// live granule's cloud.
async fn indexed_granules(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> Result<(Repository, SnapshotId, BTreeMap<u32, u32>), Box<dyn std::error::Error>> {
    let repo = create_v3_with(
        storage,
        &Ic3Config {
            index_leaf_target_bytes: Some(1 << 10),
            internal_target_bytes: Some(1 << 10),
            delta_root_budget_bytes: Some(256),
            delta_fanout: Some(3),
            delta_tiers: Some(2),
            ..Ic3Config::default()
        },
    )
    .await?;
    let mut session = repo.writable_session("main").await?;
    for p in ["/", "/2025", "/2025/07"] {
        session.add_group(path(p), group_meta(&serde_json::json!({}))).await?;
    }
    for d in 1..=28 {
        session
            .add_group(
                path(&format!("/2025/07/{d:02}")),
                group_meta(&serde_json::json!({})),
            )
            .await?;
    }
    let mut live = BTreeMap::new();
    for i in 0..100 {
        session
            .add_group(granule_path(i), group_meta(&granule_attrs(i, i % 101)))
            .await?;
        live.insert(i, i % 101);
    }
    for def in granule_indexes() {
        session.create_index(def).await?;
    }
    let mut id = session.commit("first").execute().await?;
    for commit in 1..6u32 {
        let mut session = repo.writable_session("main").await?;
        for i in commit * 100..commit * 100 + 50 {
            session
                .add_group(granule_path(i), group_meta(&granule_attrs(i, i % 101)))
                .await?;
            live.insert(i, i % 101);
        }
        for i in (commit - 1) * 100..(commit - 1) * 100 + 10 {
            session
                .update_group(
                    &granule_path(i),
                    group_meta(&granule_attrs(i, 100 - i % 101)),
                )
                .await?;
            live.insert(i, 100 - i % 101);
        }
        let deleted = (commit - 1) * 100 + 20;
        session.delete_group(granule_path(deleted)).await?;
        live.remove(&deleted);
        id = session.commit(format!("commit {commit}")).execute().await?;
    }
    Ok((repo, id, live))
}

/// The tip session of `indexed_granules` and each live granule's cloud.
async fn granules_tip()
-> Result<(Session, BTreeMap<u32, u32>), Box<dyn std::error::Error>> {
    let (repo, _, live) = indexed_granules(&new_in_memory_storage().await?).await?;
    let session =
        repo.readonly_session(&VersionInfo::BranchTipRef("main".into())).await?;
    Ok((session, live))
}

/// The session of a commit with groups `groups` (path, attributes) and one index
/// `name` on attribute `/name`.
#[cfg(feature = "arrow")]
async fn one_index_session(
    name: &str,
    value_type: &str,
    groups: &[(&str, serde_json::Value)],
) -> Result<Session, Box<dyn std::error::Error>> {
    let repo = create_v3(&new_in_memory_storage().await?).await?;
    let mut session = repo.writable_session("main").await?;
    for (p, attrs) in groups {
        session.add_group(path(p), group_meta(attrs)).await?;
    }
    session
        .create_index(serde_json::from_value(serde_json::json!({
            "name": name, "value_type": value_type,
            "pipeline": {"selector": {"attr": format!("/{name}")}},
        }))?)
        .await?;
    let id = session.commit(name).execute().await?;
    Ok(repo.readonly_session(&VersionInfo::SnapshotId(id)).await?)
}

/// A dropped index loses its tree and its deltas, the others keep their entries and
/// deltas; a renamed index keeps its id and entries.
#[tokio_test]
async fn drop_and_rename_indexes() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let (repo, id, _) = indexed_granules(&storage).await?;
    let before_snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    let before = visible(&repo, &before_snap).await?;
    assert_eq!(before, brute_force(&repo, &before_snap).await?);
    let cloud = before["cloud"].0;
    assert!(all_deltas(&before_snap).any(|d| d.tier == 1));
    let cloud_entry = before_snap.data.indexes.iter().find(|i| i.def.id == cloud);
    assert!(!btree(cloud_entry.expect("cloud")).deltas.is_empty());

    let mut session = repo.writable_session("main").await?;
    session.drop_index("cloud").await?;
    let id = session.commit("drop cloud").execute().await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    assert!(snap.data.indexes.iter().all(|i| i.def.id != cloud && i.def.name != "cloud"));
    let mut expected = before.clone();
    expected.remove("cloud");
    assert_eq!(visible(&repo, &snap).await?, expected);
    assert_eq!(
        snap.data.indexes,
        before_snap
            .data
            .indexes
            .iter()
            .filter(|i| i.def.id != cloud)
            .cloned()
            .collect::<Vec<_>>()
    );

    let mut session = repo.writable_session("main").await?;
    session.rename_index("tile", "mgrs").await?;
    let id = session.commit("rename tile").execute().await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    let renamed = visible(&repo, &snap).await?;
    assert_eq!(renamed["mgrs"], expected["tile"]);
    assert_eq!(renamed["datetime"], expected["datetime"]);
    assert!(!renamed.contains_key("tile"));
    assert_eq!(renamed, brute_force(&repo, &snap).await?);
    let session = main_session(&repo).await?;
    let listed: BTreeMap<String, IndexId> = session
        .list_indexes()
        .await?
        .into_iter()
        .map(|(id, d)| (d.name().to_string(), id))
        .collect();
    assert_eq!(listed["mgrs"], expected["tile"].0);
    assert_eq!(listed.len(), 2);

    // later commits keep maintaining the renamed index under its id
    let mut session = repo.writable_session("main").await?;
    session.update_group(&granule_path(140), group_meta(&granule_attrs(1, 3))).await?;
    let id = session.commit("update").execute().await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    let after = visible(&repo, &snap).await?;
    assert_eq!(after, brute_force(&repo, &snap).await?);
    assert_ne!(after["mgrs"], renamed["mgrs"]);
    Ok(())
}

/// Index operations are checked against the base snapshot and the pending ones;
/// creates, renames and drops of one commit apply in order.
#[tokio_test]
async fn index_operations_are_validated() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
    session.add_group(granule_path(1), group_meta(&granule_attrs(1, 5))).await?;
    let [datetime, tile, cloud] = granule_indexes();
    session.create_index(cloud.clone()).await?;
    assert!(session.create_index(cloud.clone()).await.is_err());
    assert!(session.drop_index("tile").await.is_err());
    assert!(session.rename_index("tile", "x").await.is_err());
    assert!(session.rename_index("cloud", "").await.is_err());
    let mut invalid = tile.clone();
    let IndexKind::BTree(b) = &mut invalid.kind;
    b.r#where = serde_json::from_value(serde_json::json!({"path_glob": "x"}))?;
    assert!(session.create_index(invalid).await.is_err());
    // only the valid operation was recorded
    session.commit("cloud").execute().await?;
    let indexes = main_session(&repo).await?.list_indexes().await?;
    assert_eq!(indexes.len(), 1);
    let first_cloud = indexes[0].0;

    let mut session = repo.writable_session("main").await?;
    assert!(session.create_index(cloud.clone()).await.is_err());
    session.rename_index("cloud", "cc").await?;
    session.create_index(cloud.clone()).await?;
    session.drop_index("cc").await?;
    session.create_index(tile.clone()).await?;
    session.rename_index("tile", "mgrs").await?;
    session.create_index(datetime.clone()).await?;
    session.drop_index("datetime").await?;
    session.commit("ops").execute().await?;
    let snap_id = repo.lookup_branch("main").await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&snap_id).await?;
    let got = visible(&repo, &snap).await?;
    assert_eq!(got.keys().collect::<Vec<_>>(), ["cloud", "mgrs"]);
    assert_ne!(got["cloud"].0, first_cloud);
    assert_eq!(got, brute_force(&repo, &snap).await?);
    assert_eq!(got["cloud"].1.len(), 1);

    let mut reader = main_session(&repo).await?;
    assert!(matches!(
        reader.create_index(datetime.clone()).await.map_err(|e| e.kind),
        Err(SessionErrorKind::ReadOnlySession)
    ));

    // a strict index fails the commit that creates it over a record it can't convert
    let mut session = repo.writable_session("main").await?;
    let mut bad = granule_attrs(2, 1);
    bad["datetime"] = serde_json::json!("yesterday");
    session.add_group(granule_path(2), group_meta(&bad)).await?;
    session.commit("bad datetime").execute().await?;
    let mut session = repo.writable_session("main").await?;
    session.create_index(datetime.clone()).await?;
    let err = session.commit("strict").execute().await.expect_err("strict").to_string();
    assert!(
        err.contains("datetime") && err.contains(&granule_path(2).to_string()),
        "{err}"
    );

    // ... and a commit that writes such a record to a strict index
    let mut session = repo.writable_session("main").await?;
    session.delete_group(granule_path(2)).await?;
    session.create_index(datetime.clone()).await?;
    session.commit("strict").execute().await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(granule_path(3), group_meta(&bad)).await?;
    let err = session.commit("bad").execute().await.expect_err("strict").to_string();
    assert!(
        err.contains("datetime") && err.contains(&granule_path(3).to_string()),
        "{err}"
    );

    let v2 = Repository::create(new_in_memory_storage().await?)
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let mut session = v2.writable_session("main").await?;
    let tile_eq = QueryExpr::Eq { index: "tile".to_string(), value: "T01".into() };
    for result in [
        session.create_index(tile).await,
        session.drop_index("tile").await,
        session.list_indexes().await.map(|_| ()),
        session.query(&tile_eq, QueryOutput::Count, None).await.map(|_| ()),
    ] {
        assert!(matches!(
            result.map_err(|e| e.kind),
            Err(SessionErrorKind::RequiresSpecVersion3 { version: 2, .. })
        ));
    }
    Ok(())
}

/// Three indexes created in one commit equal the same indexes created one per
/// commit: the same entries and query answers. The commits also add, update and
/// delete granules, one of them a record the strict index can't convert.
#[tokio_test]
async fn indexes_created_together_equal_one_per_commit()
-> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(
        &storage,
        &Ic3Config {
            node_leaf_target_bytes: Some(4 << 10),
            index_leaf_target_bytes: Some(1 << 10),
            internal_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(2 << 10),
            index_root_budget_bytes: Some(2 << 10),
            ..Ic3Config::default()
        },
    )
    .await?;
    let mut session = repo.writable_session("main").await?;
    for p in ["/", "/2025", "/2025/07"] {
        session.add_group(path(p), group_meta(&serde_json::json!({}))).await?;
    }
    for d in 1..=28 {
        let p = path(&format!("/2025/07/{d:02}"));
        session.add_group(p, group_meta(&serde_json::json!({}))).await?;
    }
    let mut live = BTreeMap::new();
    for i in 0..300 {
        session
            .add_group(granule_path(i), group_meta(&granule_attrs(i, i % 101)))
            .await?;
        live.insert(i, i % 101);
    }
    let mut bad = granule_attrs(300, 1);
    bad["datetime"] = serde_json::json!("yesterday");
    session.add_group(granule_path(300), group_meta(&bad)).await?;
    let base = session.commit("granules").execute().await?;
    let base_snap = repo.asset_manager().fetch_snapshot_v3(&base).await?;
    assert!(base_snap.data.nodes.object_count >= 3);
    repo.create_branch("separate", &base).await?;

    let changes =
        async |session: &mut Session| -> Result<(), Box<dyn std::error::Error>> {
            session.delete_group(granule_path(300)).await?;
            for i in 0..10 {
                session
                    .update_group(
                        &granule_path(i),
                        group_meta(&granule_attrs(i, 100 - i)),
                    )
                    .await?;
            }
            for i in 10..15 {
                session.delete_group(granule_path(i)).await?;
            }
            for i in 301..321 {
                session
                    .add_group(granule_path(i), group_meta(&granule_attrs(i, i % 101)))
                    .await?;
            }
            Ok(())
        };
    (0..10).for_each(|i| {
        live.insert(i, 100 - i);
    });
    (10..15).for_each(|i| {
        live.remove(&i);
    });
    (301..321).for_each(|i| {
        live.insert(i, i % 101);
    });

    let mut s = repo.writable_session("main").await?;
    changes(&mut s).await?;
    for def in granule_indexes() {
        s.create_index(def).await?;
    }
    let together = s.commit("together").execute().await?;

    let mut separate = base;
    for (n, def) in granule_indexes().into_iter().enumerate() {
        let mut s = repo.writable_session("separate").await?;
        if n == 0 {
            changes(&mut s).await?;
        }
        s.create_index(def).await?;
        separate = s.commit(format!("index {n}")).execute().await?;
    }

    let entries = async |id: &SnapshotId| -> Result<_, Box<dyn std::error::Error>> {
        let snap = repo.asset_manager().fetch_snapshot_v3(id).await?;
        let got = visible(&repo, &snap).await?;
        assert_eq!(got, brute_force(&repo, &snap).await?);
        Ok(got.into_iter().map(|(name, (_, keys))| (name, keys)).collect::<Vec<_>>())
    };
    let got = entries(&together).await?;
    assert_eq!(got, entries(&separate).await?);
    assert_eq!(
        got.iter().map(|(name, keys)| (name.as_str(), keys.len())).collect::<Vec<_>>(),
        [("cloud", live.len()), ("datetime", live.len()), ("tile", live.len())]
    );
    check_granule_queries(&repo, &together, &live).await?;
    check_granule_queries(&repo, &separate, &live).await?;
    Ok(())
}

fn eq(index: &str, value: serde_json::Value) -> QueryExpr {
    QueryExpr::Eq { index: index.to_string(), value }
}

fn range(
    index: &str,
    lo: Option<serde_json::Value>,
    hi: Option<serde_json::Value>,
) -> QueryExpr {
    QueryExpr::Range {
        index: index.to_string(),
        lo,
        hi,
        lo_inclusive: true,
        hi_inclusive: false,
    }
}

fn tile(t: u32) -> QueryExpr {
    eq("tile", serde_json::json!(format!("T{t:02}")))
}

fn cloud(lo: Option<i64>, hi: Option<i64>) -> QueryExpr {
    range("cloud", lo.map(Into::into), hi.map(Into::into))
}

fn datetime(lo: Option<&str>, hi: Option<&str>) -> QueryExpr {
    range("datetime", lo.map(Into::into), hi.map(Into::into))
}

/// Eq, Range with open and closed bounds, And, Or, an And with an empty side, nesting.
fn granule_queries() -> Vec<QueryExpr> {
    use QueryExpr::{And, Or};
    let s = |v: &'static str| Some(v);
    vec![
        tile(0),
        tile(7),
        tile(19),
        tile(10),
        tile(99),
        eq("cloud", 0.into()),
        eq("cloud", 37.into()),
        eq("cloud", 100.into()),
        eq("datetime", granule_datetime(123).into()),
        eq("datetime", "2024-01-01T00:00:00Z".into()),
        cloud(Some(10), Some(20)),
        cloud(None, Some(5)),
        cloud(Some(95), None),
        cloud(None, None),
        cloud(Some(50), Some(50)),
        cloud(Some(60), Some(40)),
        cloud(Some(0), Some(2000)),
        datetime(s("2025-07-03T00:00:00Z"), s("2025-07-05T12:00:00Z")),
        datetime(None, s("2025-07-02T00:00:00Z")),
        datetime(s("2025-07-27T06:00:00Z"), None),
        datetime(None, None),
        // date-only bounds are midnight UTC
        datetime(s("2025-07-10"), s("2025-07-11")),
        range("tile", Some("T05".into()), Some("T08".into())),
        And(vec![
            tile(3),
            datetime(s("2025-07-04T00:00:00Z"), s("2025-07-20T00:00:00Z")),
        ]),
        And(vec![datetime(None, s("2025-07-15T00:00:00Z")), tile(12)]),
        And(vec![tile(18), datetime(s("2025-07-01T00:00:00Z"), None)]),
        And(vec![tile(5), cloud(Some(0), Some(101))]),
        And(vec![cloud(Some(20), Some(40)), tile(6)]),
        And(vec![eq("cloud", 74.into()), tile(2)]),
        Or(vec![tile(1), tile(2)]),
        Or(vec![tile(11), tile(99)]),
        Or(vec![tile(4), cloud(Some(90), None)]),
        And(vec![tile(3), cloud(Some(200), Some(300))]),
        And(vec![tile(99), datetime(None, None)]),
        And(vec![cloud(Some(50), Some(50)), tile(1)]),
        And(vec![Or(vec![tile(1), tile(2)]), cloud(Some(0), Some(30))]),
        Or(vec![
            And(vec![tile(1), cloud(None, Some(50))]),
            And(vec![tile(2), cloud(Some(50), None)]),
        ]),
        And(vec![
            tile(4),
            datetime(s("2025-07-05T00:00:00Z"), s("2025-07-25T00:00:00Z")),
            cloud(Some(10), Some(80)),
        ]),
        And(vec![cloud(Some(0), Some(10)), cloud(Some(5), Some(15))]),
        Or(vec![eq("cloud", 1.into()), cloud(Some(99), None)]),
    ]
}

/// A granule's value of an index, and a query value, in comparable form.
#[derive(Debug, PartialEq, PartialOrd)]
enum GranuleValue {
    Str(String),
    Int(i64),
    Time(chrono::DateTime<chrono::Utc>),
}

fn granule_value(index: &str, i: u32, cloud: u32) -> GranuleValue {
    match index {
        "tile" => GranuleValue::Str(granule_tile(i)),
        "cloud" => GranuleValue::Int(i64::from(cloud)),
        _ => query_value(index, &granule_datetime(i).into()),
    }
}

fn query_value(index: &str, v: &serde_json::Value) -> GranuleValue {
    match index {
        "tile" => GranuleValue::Str(v.as_str().expect("a tile").to_string()),
        "cloud" => GranuleValue::Int(v.as_i64().expect("a cloud")),
        _ => {
            let s = v.as_str().expect("a datetime");
            let date = format!("{s}T00:00:00Z");
            let s = if s.len() == 10 { &date } else { s };
            GranuleValue::Time(
                chrono::DateTime::parse_from_rfc3339(s).expect("RFC 3339").to_utc(),
            )
        }
    }
}

fn granule_matches(e: &QueryExpr, i: u32, cloud: u32) -> bool {
    match e {
        QueryExpr::Eq { index, value } => {
            granule_value(index, i, cloud) == query_value(index, value)
        }
        QueryExpr::Range { index, lo, hi, lo_inclusive, hi_inclusive } => {
            let v = granule_value(index, i, cloud);
            lo.as_ref().is_none_or(|lo| {
                let lo = query_value(index, lo);
                if *lo_inclusive { lo <= v } else { lo < v }
            }) && hi.as_ref().is_none_or(|hi| {
                let hi = query_value(index, hi);
                if *hi_inclusive { v <= hi } else { v < hi }
            })
        }
        // every granule has every indexed attribute
        QueryExpr::Missing { .. } => false,
        QueryExpr::And(children) => children.iter().all(|c| granule_matches(c, i, cloud)),
        QueryExpr::Or(children) => children.iter().any(|c| granule_matches(c, i, cloud)),
    }
}

/// The matching live granules in node-key order, with their `zarr.json`.
fn brute_force_query(
    live: &BTreeMap<u32, u32>,
    e: &QueryExpr,
) -> Vec<(Path, serde_json::Value)> {
    live.iter()
        .filter(|&(&i, &cloud)| granule_matches(e, i, cloud))
        .map(|(&i, &cloud)| {
            (granule_path(i), json(&group_meta(&granule_attrs(i, cloud))))
        })
        .sorted_by_key(|(p, _)| node_key(p))
        .collect()
}

/// Paths and records by every strategy, and the count, equal `expected`.
async fn check_query(
    session: &Session,
    e: &QueryExpr,
    expected: &[(Path, serde_json::Value)],
) -> Result<(), Box<dyn std::error::Error>> {
    let paths: Vec<Path> = expected.iter().map(|(p, _)| p.clone()).collect();
    let mut strategies = vec![QueryStrategy::Auto];
    if let QueryExpr::And(children) = e {
        strategies.extend([QueryStrategy::Scan, QueryStrategy::Probe { driver: None }]);
        strategies.extend(
            (0..children.len()).map(|d| QueryStrategy::Probe { driver: Some(d) }),
        );
    }
    for strategy in strategies {
        let got = session.query_with(e, QueryOutput::Paths, None, strategy).await?;
        assert_eq!(got, QueryResult::Paths(paths.clone()), "{e:?} {strategy:?}");
    }
    let count = session.query(e, QueryOutput::Count, None).await?;
    assert_eq!(count, QueryResult::Count(expected.len() as u64), "{e:?}");
    let QueryResult::Records(records) =
        session.query(e, QueryOutput::Records, None).await?
    else {
        panic!("records expected");
    };
    let records: Vec<(Path, serde_json::Value)> =
        records.into_iter().map(|(p, zarr_json)| (p, json(&zarr_json))).collect();
    assert_eq!(records, expected, "{e:?}");
    Ok(())
}

/// `Range` with each pair of inclusive flags gives the brute-force answer, alone and
/// in an `And`, by scan and by probe. A query takes no Arrow literal.
#[tokio_test]
async fn query_range_flags() -> Result<(), Box<dyn std::error::Error>> {
    let (session, live) = granules_tip().await?;
    for (lo_inclusive, hi_inclusive) in
        [(false, true), (true, false), (true, true), (false, false)]
    {
        let r = QueryExpr::Range {
            index: "cloud".to_string(),
            lo: Some(20.into()),
            hi: Some(50.into()),
            lo_inclusive,
            hi_inclusive,
        };
        let queries = [
            r.clone(),
            QueryExpr::And(vec![tile(3), r.clone()]),
            QueryExpr::And(vec![r.clone(), QueryExpr::Or(vec![tile(1), tile(2)])]),
        ];
        for q in &queries {
            let expected = brute_force_query(&live, q);
            assert!(!expected.is_empty(), "{q:?}");
            check_query(&session, q, &expected).await?;
        }
        let expected = brute_force_query(&live, &r);
        if (lo_inclusive, hi_inclusive) == (false, true) {
            let n = live.values().filter(|c| 20 < **c && **c <= 50).count();
            assert_eq!(expected.len(), n);
        }
    }
    let arrow_eq = eq("tile", serde_json::json!({"arrow": 0}));
    let err =
        session.query(&arrow_eq, QueryOutput::Paths, None).await.unwrap_err().to_string();
    assert!(err.contains("Arrow literal 0"), "{err}");
    Ok(())
}

/// Queries on the granule history before the indexes exist, mid-way with deltas and
/// after all commits give exactly the brute-force answers, by scan and by probe.
#[tokio_test]
async fn queries_match_brute_force() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let mut history = GranuleHistory::new(&storage).await?;
    let queries = granule_queries();
    assert_eq!(queries.len(), 40);
    for commit in 1..=25u32 {
        let id = history.commit(commit).await?;
        if ![5, 18, 25].contains(&commit) {
            continue;
        }
        let repo = &history.repo;
        let session = repo.readonly_session(&VersionInfo::SnapshotId(id.clone())).await?;
        if commit == 5 {
            let err =
                session.query(&tile(3), QueryOutput::Paths, None).await.unwrap_err();
            assert!(err.to_string().contains(r#"unknown index "tile""#), "{err}");
            continue;
        }
        let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
        assert!(all_deltas(&snap).next().is_some());
        for q in &queries {
            check_query(&session, q, &brute_force_query(&history.live, q)).await?;
        }

        let all = cloud(None, None);
        let expected: Vec<Path> =
            brute_force_query(&history.live, &all).into_iter().map(|(p, _)| p).collect();
        assert_eq!(expected.len(), history.live.len());
        fn send<F: Send>(f: F) -> F {
            f
        }
        let got = send(session.query(&all, QueryOutput::Paths, Some(7))).await?;
        assert_eq!(got, QueryResult::Paths(expected[..7].to_vec()));
        // a limit doesn't apply to counts
        let got = session.query(&all, QueryOutput::Count, Some(7)).await?;
        assert_eq!(got, QueryResult::Count(history.live.len() as u64));
        let probed = QueryExpr::And(vec![tile(5), cloud(Some(0), Some(101))]);
        let expected: Vec<Path> = brute_force_query(&history.live, &probed)
            .into_iter()
            .map(|(p, _)| p)
            .collect();
        let got = session
            .query_with(
                &probed,
                QueryOutput::Paths,
                Some(3),
                QueryStrategy::Probe { driver: Some(0) },
            )
            .await?;
        assert_eq!(got, QueryResult::Paths(expected[..3].to_vec()));
        let QueryResult::Records(records) =
            session.query(&probed, QueryOutput::Records, Some(3)).await?
        else {
            panic!("records expected");
        };
        assert_eq!(
            records.into_iter().map(|(p, _)| p).collect::<Vec<_>>(),
            expected[..3]
        );

        let bad = eq("cloud", "cloudy".into());
        let err = session.query(&bad, QueryOutput::Count, None).await.unwrap_err();
        assert!(err.to_string().contains("doesn't convert"), "{err}");
        let err = session.query(&QueryExpr::And(vec![]), QueryOutput::Count, None).await;
        assert!(err.is_err());
    }
    Ok(())
}

/// The granule queries on snapshot `id` give the brute-force answers of `live`.
async fn check_granule_queries(
    repo: &Repository,
    id: &SnapshotId,
    live: &BTreeMap<u32, u32>,
) -> Result<(), Box<dyn std::error::Error>> {
    let session = repo.readonly_session(&VersionInfo::SnapshotId(id.clone())).await?;
    for q in &granule_queries() {
        check_query(&session, q, &brute_force_query(live, q)).await?;
    }
    Ok(())
}

/// Compacting the granule history folds its top-tier delta into the index trees as a
/// maintenance snapshot on `main`, then compacting all folds the lower tiers too:
/// every index's entries and every query answer stay the same, also after a later
/// commit; tips without a delta in scope are left alone.
#[tokio_test]
async fn compaction_keeps_answers() -> Result<(), Box<dyn std::error::Error>> {
    const TOP: CompactionScope = CompactionScope::TopTier;
    const ALL: CompactionScope = CompactionScope::All;
    let storage = new_in_memory_storage().await?;
    let mut history = GranuleHistory::new(&storage).await?;
    let top = GRANULE_TIERS - 1;
    let mut untouched_with_deltas = 0;
    // each index's tiers after commit 29: [2, 2, 0]
    for commit in 1..=29u32 {
        let id = history.commit(commit).await?;
        let snap = history.repo.asset_manager().fetch_snapshot_v3(&id).await?;
        if all_deltas(&snap).all(|d| d.tier < top) {
            assert_eq!(history.repo.compact_indexes("main", TOP, None).await?, None);
            assert_eq!(history.repo.lookup_branch("main").await?, id);
            untouched_with_deltas += usize::from(all_deltas(&snap).next().is_some());
        }
    }
    assert!(untouched_with_deltas > 0);

    let repo = &history.repo;
    let tip_id = repo.lookup_branch("main").await?;
    let tip = repo.asset_manager().fetch_snapshot_v3(&tip_id).await?;
    let (consumed, kept): (Vec<_>, Vec<_>) =
        all_deltas(&tip).partition(|d| d.tier == top);
    assert!(consumed.len() > 1 && !kept.is_empty());
    let before = visible(repo, &tip).await?;
    check_granule_queries(repo, &tip_id, &history.live).await?;

    let id = repo.compact_indexes("main", TOP, None).await?.expect("a top-tier delta");
    assert_eq!(repo.lookup_branch("main").await?, id);
    assert_eq!(repo.lookup_snapshot(&id).await?.parent_id, Some(tip_id.clone()));
    let (ops, _) = repo.ops_log().await?;
    let ops: Vec<_> = ops.try_collect().await?;
    assert_eq!(
        ops[0].1,
        UpdateType::NewCommitUpdate {
            branch: "main".to_string(),
            new_snap_id: id.clone()
        }
    );

    let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    assert_eq!(snap.data.kind, SnapshotKind::Maintenance);
    assert_eq!(snap.data.message, "compaction");
    assert_eq!(snap.data.generation, tip.data.generation + 1);
    assert!(snap.data.flushed_at > tip.data.flushed_at);
    assert_eq!(snap.data.nodes, tip.data.nodes);
    assert_eq!(snap.data.chunk_refs, tip.data.chunk_refs);
    assert_eq!(all_deltas(&snap).collect::<Vec<_>>(), kept);
    assert!(all_deltas(&snap).count() < all_deltas(&tip).count());
    assert_eq!(snap.data.indexes.len(), tip.data.indexes.len());
    for (new, old) in snap.data.indexes.iter().zip(&tip.data.indexes) {
        assert_eq!(new.def, old.def);
        let folded = btree(old).deltas.iter().any(|d| d.tier == top);
        assert_eq!(btree(new).tree != btree(old).tree, folded, "index {}", new.def.name);
    }
    let after = visible(repo, &snap).await?;
    assert_eq!(after, before);
    assert_eq!(after, brute_force(repo, &snap).await?);
    check_granule_queries(repo, &id, &history.live).await?;
    assert_eq!(repo.compact_indexes("main", TOP, None).await?, None);

    let top_id = id;
    let id = repo.compact_indexes("main", ALL, None).await?.expect("lower-tier deltas");
    assert_eq!(repo.lookup_snapshot(&id).await?.parent_id, Some(top_id));
    let all = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    assert_eq!(all.data.kind, SnapshotKind::Maintenance);
    assert!(all_deltas(&all).next().is_none());
    assert_eq!(
        (&all.data.nodes, &all.data.chunk_refs),
        (&tip.data.nodes, &tip.data.chunk_refs)
    );
    let all_visible = visible(repo, &all).await?;
    assert_eq!(all_visible, before);
    assert_eq!(all_visible, brute_force(repo, &all).await?);
    check_granule_queries(repo, &id, &history.live).await?;
    assert_eq!(repo.compact_indexes("main", ALL, None).await?, None);

    let id = history.commit(30).await?;
    let repo = &history.repo;
    let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    assert_eq!(visible(repo, &snap).await?, brute_force(repo, &snap).await?);
    check_granule_queries(repo, &id, &history.live).await?;

    let v2 = Repository::create(new_in_memory_storage().await?)
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let err = v2.compact_indexes("main", ALL, None).await.expect_err("unsupported");
    assert!(
        matches!(err.kind, RepositoryErrorKind::RequiresSpecVersion3 { version: 2, .. }),
        "{err}"
    );
    Ok(())
}

/// A compaction and a commit racing from the same tip: exactly one moves the branch,
/// the other fails with `Conflict` (P19); in practice the compaction loses.
#[tokio_test]
async fn compaction_and_commit_race() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let (repo, _, _) = indexed_granules(&storage).await?;
    let mut cloud = 0;
    let mut update =
        async |repo: &Repository| -> Result<Session, Box<dyn std::error::Error>> {
            let mut session = repo.writable_session("main").await?;
            session
                .update_group(&granule_path(1), group_meta(&granule_attrs(1, cloud)))
                .await?;
            cloud += 1;
            Ok(session)
        };
    for _ in 0..4 {
        loop {
            let tip = repo.lookup_branch("main").await?;
            let tip = repo.asset_manager().fetch_snapshot_v3(&tip).await?;
            // tier 1 is the top
            if all_deltas(&tip).any(|d| d.tier == 1) {
                break;
            }
            update(&repo).await?.commit("more").execute().await?;
        }
        let mut session = update(&repo).await?;
        let (compacted, committed) = tokio::join!(
            repo.compact_indexes("main", CompactionScope::TopTier, None),
            session.commit("race").execute()
        );
        let tip = repo.lookup_branch("main").await?;
        match (compacted, committed) {
            (Ok(Some(id)), Err(err)) => {
                assert!(matches!(err.kind, SessionErrorKind::Conflict { .. }), "{err}");
                assert_eq!(tip, id);
            }
            (Err(err), Ok(id)) => {
                assert!(
                    matches!(err.kind, RepositoryErrorKind::Conflict { .. }),
                    "{err}"
                );
                assert_eq!(tip, id);
            }
            // the commit landed before the compaction read the tip
            (Ok(Some(id)), Ok(committed)) => {
                assert_eq!(repo.lookup_snapshot(&id).await?.parent_id, Some(committed));
                assert_eq!(tip, id);
            }
            other => panic!("one of them must win: {other:?}"),
        }
    }
    Ok(())
}

/// Indexes "a" on `/a` of the groups `/a*` and "b" on `/b` of the groups `/b*`,
/// fanout 3 and 2 tiers. Commit 0 creates them, commit 1 adds `/b0`, commits 2–4
/// add `/a0`–`/a2`; the snapshot of each commit, in order.
async fn two_index_history(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> Result<(Repository, Vec<SnapshotId>), Box<dyn std::error::Error>> {
    let repo = create_v3_with(
        storage,
        &Ic3Config {
            delta_fanout: Some(3),
            delta_tiers: Some(2),
            ..Ic3Config::default()
        },
    )
    .await?;
    let def = |name: &str| -> IndexDefinition {
        serde_json::from_value(serde_json::json!({
            "name": name, "value_type": "int64",
            "where": {"path_glob": format!("/{name}*")},
            "pipeline": {"selector": {"attr": format!("/{name}")}},
        }))
        .expect("index definition")
    };
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
    session.create_index(def("a")).await?;
    session.create_index(def("b")).await?;
    let mut snaps = vec![session.commit("indexes").execute().await?];
    for (name, n) in [("b", 1), ("a", 0), ("a", 1), ("a", 2)] {
        let mut session = repo.writable_session("main").await?;
        let attrs = serde_json::json!({ name: n });
        session.add_group(path(&format!("/{name}{n}")), group_meta(&attrs)).await?;
        snaps.push(session.commit(format!("{name}{n}")).execute().await?);
    }
    Ok((repo, snaps))
}

/// Id and tier of each delta of index `name` in snapshot `snap`.
async fn deltas_of(
    repo: &Repository,
    snap: &SnapshotId,
    name: &str,
) -> Result<Vec<(PageId, u8)>, Box<dyn std::error::Error>> {
    let snap = repo.asset_manager().fetch_snapshot_v3(snap).await?;
    let entry =
        snap.data.indexes.iter().find(|i| i.def.name == name).ok_or("no index")?;
    Ok(btree(entry).deltas.iter().map(|d| (d.id.clone(), d.tier)).collect())
}

async fn count(
    session: &Session,
    q: QueryExpr,
) -> Result<u64, Box<dyn std::error::Error>> {
    match session.query(&q, QueryOutput::Count, None).await? {
        QueryResult::Count(n) => Ok(n),
        other => Err(format!("a count expected, got {other:?}").into()),
    }
}

/// Paths by scan and by every probe driver, and the count, equal `expected`.
async fn check_paths(
    session: &Session,
    e: &QueryExpr,
    expected: &[&str],
) -> Result<(), Box<dyn std::error::Error>> {
    let paths: Vec<Path> = expected.iter().map(|p| path(p)).collect();
    let mut strategies = vec![QueryStrategy::Auto, QueryStrategy::Scan];
    if let QueryExpr::And(children) = e {
        strategies.push(QueryStrategy::Probe { driver: None });
        strategies.extend(
            (0..children.len()).map(|d| QueryStrategy::Probe { driver: Some(d) }),
        );
    }
    for strategy in strategies {
        let got = session.query_with(e, QueryOutput::Paths, None, strategy).await?;
        assert_eq!(got, QueryResult::Paths(paths.clone()), "{e:?} {strategy:?}");
    }
    assert_eq!(count(session, e.clone()).await?, expected.len() as u64, "{e:?}");
    Ok(())
}

/// An index with `index_missing` over the groups `/img/*`: the nodes without a
/// version are found by `missing` and never by `eq` or `range`, after the build and
/// after commits that add, update and delete nodes.
#[tokio_test]
async fn missing_values_are_indexed() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let def = |name: &str, index_missing: bool| -> IndexDefinition {
        serde_json::from_value(serde_json::json!({
            "name": name, "value_type": "int64", "index_missing": index_missing,
            "where": {"path_glob": "/img/*"},
            "pipeline": {"selector": {"attr": format!("/{name}")}},
        }))
        .expect("index definition")
    };
    let missing = || QueryExpr::Missing { index: "version".into() };
    let below = |hi: i64| range("version", None, Some(hi.into()));
    let any_version = || range("version", None, None);
    let campaign = |c: i64| QueryExpr::Eq { index: "campaign".into(), value: c.into() };
    let meta = |attrs: serde_json::Value| group_meta(&attrs);
    let main = || VersionInfo::BranchTipRef("main".to_string());

    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/"), meta(serde_json::json!({}))).await?;
    session.add_group(path("/img"), meta(serde_json::json!({}))).await?;
    session
        .add_group(path("/img/a"), meta(serde_json::json!({"version": 3, "campaign": 1})))
        .await?;
    session.add_group(path("/img/b"), meta(serde_json::json!({}))).await?;
    session.commit("images").execute().await?;

    // built from the existing nodes; `/other` is outside the population
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/other"), meta(serde_json::json!({}))).await?;
    session.create_index(def("version", true)).await?;
    session.create_index(def("campaign", false)).await?;
    session.commit("indexes").execute().await?;
    let session = repo.readonly_session(&main()).await?;
    check_paths(&session, &missing(), &["/img/b"]).await?;
    check_paths(&session, &below(4), &["/img/a"]).await?;
    check_paths(&session, &any_version(), &["/img/a"]).await?;
    check_paths(
        &session,
        &QueryExpr::Or(vec![missing(), below(4)]),
        &["/img/a", "/img/b"],
    )
    .await?;
    let err = session
        .query(&QueryExpr::Missing { index: "campaign".into() }, QueryOutput::Count, None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("campaign"), "{err}");

    // deltas: new nodes, a node that gets a version, a node that loses it
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/img/c"), meta(serde_json::json!({"campaign": 1}))).await?;
    session
        .add_group(path("/img/d"), meta(serde_json::json!({"version": 4, "campaign": 2})))
        .await?;
    session
        .update_group(&path("/img/b"), meta(serde_json::json!({"version": 4})))
        .await?;
    session
        .update_group(&path("/img/a"), meta(serde_json::json!({"campaign": 1})))
        .await?;
    session.commit("process").execute().await?;
    let session = repo.readonly_session(&main()).await?;
    check_paths(&session, &missing(), &["/img/a", "/img/c"]).await?;
    check_paths(&session, &below(5), &["/img/b", "/img/d"]).await?;
    check_paths(&session, &any_version(), &["/img/b", "/img/d"]).await?;
    check_paths(
        &session,
        &QueryExpr::And(vec![missing(), campaign(1)]),
        &["/img/a", "/img/c"],
    )
    .await?;
    check_paths(&session, &QueryExpr::And(vec![missing(), campaign(2)]), &[]).await?;

    let mut session = repo.writable_session("main").await?;
    session.delete_group(path("/img/c")).await?;
    session.commit("delete").execute().await?;
    let session = repo.readonly_session(&main()).await?;
    check_paths(&session, &missing(), &["/img/a"]).await?;

    // without deltas the count of `missing` comes from entry counts
    repo.compact_indexes("main", CompactionScope::All, None).await?.expect("deltas");
    let session = repo.readonly_session(&main()).await?;
    check_paths(&session, &missing(), &["/img/a"]).await?;
    check_paths(&session, &any_version(), &["/img/b", "/img/d"]).await?;
    Ok(())
}

/// Tiers are per index: commits that only add entries to "a" merge a's deltas and
/// leave b's delta untouched.
#[tokio_test]
async fn tiers_are_per_index() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let (repo, snaps) = two_index_history(&storage).await?;
    assert!(deltas_of(&repo, &snaps[1], "a").await?.is_empty());
    let a_before = deltas_of(&repo, &snaps[3], "a").await?;
    assert_eq!(a_before.iter().map(|(_, tier)| *tier).collect::<Vec<_>>(), [0, 0]);
    assert_ne!(a_before[0].0, a_before[1].0);
    let b_before = deltas_of(&repo, &snaps[3], "b").await?;
    let a_after = deltas_of(&repo, &snaps[4], "a").await?;
    let b_after = deltas_of(&repo, &snaps[4], "b").await?;
    assert_eq!(a_after.iter().map(|(_, tier)| *tier).collect::<Vec<_>>(), [1]);
    assert_eq!(b_after, b_before);
    assert_eq!(b_after.len(), 1);
    assert_eq!(b_after, deltas_of(&repo, &snaps[1], "b").await?);
    let session4 =
        repo.readonly_session(&VersionInfo::SnapshotId(snaps[4].clone())).await?;
    assert_eq!(count(&session4, eq("a", 2.into())).await?, 1);
    assert_eq!(count(&session4, eq("a", 0.into())).await?, 1);
    assert_eq!(count(&session4, eq("b", 1.into())).await?, 1);
    Ok(())
}

/// Compaction applies its scope index by index.
#[tokio_test]
async fn compaction_is_per_index() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let (repo, snaps) = two_index_history(&storage).await?;
    let tip = repo.asset_manager().fetch_snapshot_v3(&snaps[4]).await?;
    let check = async |id: &SnapshotId| -> Result<(), Box<dyn std::error::Error>> {
        let snap = repo.asset_manager().fetch_snapshot_v3(id).await?;
        assert_eq!(visible(&repo, &snap).await?, brute_force(&repo, &snap).await?);
        let session = repo.readonly_session(&VersionInfo::SnapshotId(id.clone())).await?;
        for (name, n) in [("a", 0), ("a", 1), ("a", 2), ("b", 1)] {
            assert_eq!(count(&session, eq(name, n.into())).await?, 1, "{name} {n}");
        }
        Ok(())
    };

    // a's tier-1 delta is the top tier with 2 tiers; b's tier-0 delta isn't
    let top =
        repo.compact_indexes("main", CompactionScope::TopTier, None).await?.expect("a");
    assert!(deltas_of(&repo, &top, "a").await?.is_empty());
    assert_eq!(
        deltas_of(&repo, &top, "b").await?,
        deltas_of(&repo, &snaps[4], "b").await?
    );
    let snap = repo.asset_manager().fetch_snapshot_v3(&top).await?;
    let tree = |s: &SnapshotV3, name: &str| {
        let (pos, _) = s.index_by_name(name).expect("an index");
        btree(&s.data.indexes[pos]).tree.clone()
    };
    assert_ne!(tree(&snap, "a"), tree(&tip, "a"));
    assert_eq!(tree(&snap, "b"), tree(&tip, "b"));
    check(&top).await?;
    assert_eq!(repo.compact_indexes("main", CompactionScope::TopTier, None).await?, None);

    let all = repo.compact_indexes("main", CompactionScope::All, None).await?.expect("b");
    let snap = repo.asset_manager().fetch_snapshot_v3(&all).await?;
    assert!(all_deltas(&snap).next().is_none());
    assert_ne!(tree(&snap, "b"), tree(&tip, "b"));
    check(&all).await?;
    assert_eq!(repo.compact_indexes("main", CompactionScope::All, None).await?, None);
    Ok(())
}

/// Compaction folds only the indexes it is given, and applies its scope to them.
#[tokio_test]
async fn compaction_of_selected_indexes() -> Result<(), Box<dyn std::error::Error>> {
    const ALL: CompactionScope = CompactionScope::All;
    const TOP: CompactionScope = CompactionScope::TopTier;
    let storage = new_in_memory_storage().await?;
    let (repo, snaps) = two_index_history(&storage).await?;
    let tip = repo.asset_manager().fetch_snapshot_v3(&snaps[4]).await?;
    let tree = |s: &SnapshotV3, name: &str| {
        let (pos, _) = s.index_by_name(name).expect("an index");
        btree(&s.data.indexes[pos]).tree.clone()
    };
    let check = async |id: &SnapshotId| -> Result<(), Box<dyn std::error::Error>> {
        let snap = repo.asset_manager().fetch_snapshot_v3(id).await?;
        assert_eq!(visible(&repo, &snap).await?, brute_force(&repo, &snap).await?);
        Ok(())
    };

    let err = repo
        .compact_indexes("main", ALL, Some(&["a", "nope"]))
        .await
        .expect_err("an unknown index");
    assert!(err.to_string().contains("\"nope\""), "{err}");
    assert_eq!(repo.lookup_branch("main").await?, snaps[4]);

    assert_eq!(repo.compact_indexes("main", ALL, Some(&[])).await?, None);
    // a has a top-tier delta, but only b is selected, and b's delta is tier 0
    assert_eq!(repo.compact_indexes("main", TOP, Some(&["b"])).await?, None);

    let only_b = repo.compact_indexes("main", ALL, Some(&["b"])).await?.expect("b");
    assert!(deltas_of(&repo, &only_b, "b").await?.is_empty());
    assert_eq!(
        deltas_of(&repo, &only_b, "a").await?,
        deltas_of(&repo, &snaps[4], "a").await?
    );
    let snap = repo.asset_manager().fetch_snapshot_v3(&only_b).await?;
    assert_eq!(tree(&snap, "a"), tree(&tip, "a"));
    assert_ne!(tree(&snap, "b"), tree(&tip, "b"));
    check(&only_b).await?;
    // nothing left to fold in b, though a still has its delta
    assert_eq!(repo.compact_indexes("main", ALL, Some(&["b"])).await?, None);

    let only_a = repo.compact_indexes("main", TOP, Some(&["a", "a"])).await?.expect("a");
    let snap = repo.asset_manager().fetch_snapshot_v3(&only_a).await?;
    assert!(all_deltas(&snap).next().is_none());
    assert_ne!(tree(&snap, "a"), tree(&tip, "a"));
    check(&only_a).await?;
    Ok(())
}

/// The data of the only index in `snap`.
async fn only_btree_index(
    repo: &Repository,
    snap: &SnapshotId,
) -> Result<BTreeIndexData, Box<dyn std::error::Error>> {
    let stored = repo.asset_manager().fetch_snapshot_v3(snap).await?;
    let [entry] = stored.data.indexes.as_slice() else {
        panic!("one index expected");
    };
    Ok(btree(entry).clone())
}

/// An index tree larger than its budget lives outside the snapshot, whether built by
/// the commit that creates the index or by compaction; queries agree.
#[tokio_test]
async fn large_index_trees_are_not_embedded() -> Result<(), Box<dyn std::error::Error>> {
    let value = |i: u32| serde_json::json!(format!("value-{i:04}"));
    // sorts right after `value(i)`
    let later_value = |i: u32| serde_json::json!(format!("value-{i:04}x"));
    let def: IndexDefinition = serde_json::from_value(serde_json::json!({
        "name": "v", "value_type": "string", "strict": false,
        "where": {"node_type": "group"},
        "pipeline": {"selector": {"attr": "/v"}},
    }))?;
    for (index_root_budget_bytes, embedded) in [(None, false), (Some(1 << 20), true)] {
        let storage = new_in_memory_storage().await?;
        let repo = create_v3_with(
            &storage,
            &Ic3Config { index_root_budget_bytes, ..Ic3Config::default() },
        )
        .await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
        for i in 0..3_000 {
            let attrs = serde_json::json!({"v": value(i)});
            session.add_group(path(&format!("/g{i:04}")), group_meta(&attrs)).await?;
        }
        session.commit("groups").execute().await?;

        let mut session = repo.writable_session("main").await?;
        session.create_index(def.clone()).await?;
        let created = session.commit("index").execute().await?;
        let index = only_btree_index(&repo, &created).await?;
        assert_eq!(index.tree.entry_count, 3_000);
        assert!(index.deltas.is_empty());
        let height = index.tree.height;
        assert_eq!(height == 0, embedded, "{index_root_budget_bytes:?}: built {height}");

        let mut session = repo.writable_session("main").await?;
        for i in 1_000..1_500 {
            let attrs = serde_json::json!({"v": later_value(i)});
            session.add_group(path(&format!("/h{i:04}")), group_meta(&attrs)).await?;
        }
        let later = session.commit("later groups").execute().await?;
        assert_eq!(only_btree_index(&repo, &later).await?.deltas.len(), 1);
        let compacted = repo
            .compact_indexes("main", CompactionScope::All, None)
            .await?
            .expect("a compacted snapshot");
        let index = only_btree_index(&repo, &compacted).await?;
        assert_eq!(index.tree.entry_count, 3_500);
        assert!(index.deltas.is_empty());
        let height = index.tree.height;
        assert_eq!(
            height == 0,
            embedded,
            "{index_root_budget_bytes:?}: compacted {height}"
        );

        let session = main_session(&repo).await?;
        for v in [value(1234), later_value(1234)] {
            assert_eq!(
                session.query(&eq("v", v), QueryOutput::Count, None).await?,
                QueryResult::Count(1)
            );
        }
        let between = range("v", Some(value(1000)), Some(value(2000)));
        assert_eq!(
            session.query(&between, QueryOutput::Count, None).await?,
            QueryResult::Count(1_500)
        );
    }
    Ok(())
}

fn band_kind(i: u32) -> &'static str {
    if i.is_multiple_of(3) { "a" } else { "b" }
}

fn bands_attrs(bands: &[i64], i: u32) -> serde_json::Value {
    serde_json::json!({"bands": bands, "kind": band_kind(i)})
}

/// `bands` of node `i`: one to three distinct values below 20.
fn bands_of(i: u32, salt: u32) -> Vec<i64> {
    let n = 1 + (i + salt) % 3;
    (0..n).map(|j| i64::from((i * 7 + j * 5 + salt) % 20)).collect()
}

fn multi_valued_matches(e: &QueryExpr, bands: &[i64], kind: &str) -> bool {
    match e {
        QueryExpr::Eq { index, value } if index == "kind" => value.as_str() == Some(kind),
        QueryExpr::Eq { value, .. } => bands.contains(&value.as_i64().expect("an int")),
        QueryExpr::Range { lo, hi, .. } => bands.iter().any(|b| {
            lo.as_ref().is_none_or(|lo| lo.as_i64().expect("an int") <= *b)
                && hi.as_ref().is_none_or(|hi| *b < hi.as_i64().expect("an int"))
        }),
        // every node has bands and a kind
        QueryExpr::Missing { .. } => false,
        QueryExpr::And(children) => {
            children.iter().all(|c| multi_valued_matches(c, bands, kind))
        }
        QueryExpr::Or(children) => {
            children.iter().any(|c| multi_valued_matches(c, bands, kind))
        }
    }
}

/// A multi-valued index (an int64 list): a node with several values in a range is
/// one result; counts from entry counts (an `Eq` over an index without deltas); a key
/// tombstoned by one delta and put again by a later one is visible.
#[tokio_test]
async fn queries_on_a_multi_valued_index() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(
        &storage,
        &Ic3Config {
            index_leaf_target_bytes: Some(1 << 10),
            internal_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(2 << 10),
            index_root_budget_bytes: Some(2 << 10),
            delta_root_budget_bytes: Some(256),
            ..Ic3Config::default()
        },
    )
    .await?;
    let node = |i: u32| path(&format!("/m/N{i:03}"));
    // node → (bands, attrs)
    let mut live: BTreeMap<u32, Vec<i64>> = BTreeMap::new();
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
    session.add_group(path("/m"), group_meta(&serde_json::json!({}))).await?;
    for i in 0..300 {
        let bands = bands_of(i, 0);
        session.add_group(node(i), group_meta(&bands_attrs(&bands, i))).await?;
        live.insert(i, bands);
    }
    // alone in their ranges, their node keys come out as [k, k] and [a, a, b]
    for (i, bands) in [(900, vec![40, 41]), (901, vec![50, 51]), (902, vec![51])] {
        session.add_group(node(i), group_meta(&bands_attrs(&bands, i))).await?;
        live.insert(i, bands);
    }
    session.commit("nodes").execute().await?;

    let queries = || {
        let r = |lo: Option<i64>, hi: Option<i64>| {
            range("bands", lo.map(Into::into), hi.map(Into::into))
        };
        let kind = |k: &str| eq("kind", k.into());
        vec![
            eq("bands", 4.into()),
            eq("bands", 7.into()),
            kind("a"),
            r(Some(3), Some(9)),
            r(None, Some(10)),
            r(Some(12), None),
            r(None, None),
            r(Some(0), Some(5000)),
            r(Some(40), Some(42)),
            r(Some(50), Some(52)),
            QueryExpr::And(vec![kind("a"), r(Some(40), Some(60))]),
            QueryExpr::And(vec![kind("a"), r(Some(2), Some(9))]),
            QueryExpr::And(vec![r(Some(0), Some(6)), r(Some(4), Some(12))]),
            QueryExpr::And(vec![eq("bands", 7.into()), r(Some(5), Some(15))]),
            QueryExpr::Or(vec![eq("bands", 1.into()), r(Some(15), None)]),
        ]
    };
    let check = |session: Session, live: BTreeMap<u32, Vec<i64>>| async move {
        for q in queries() {
            let expected: Vec<(Path, serde_json::Value)> = live
                .iter()
                .filter(|(i, bands)| multi_valued_matches(&q, bands, band_kind(**i)))
                .map(|(&i, bands)| (node(i), json(&group_meta(&bands_attrs(bands, i)))))
                .sorted_by_key(|(p, _)| node_key(p))
                .collect();
            check_query(&session, &q, &expected).await?;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    };

    // the index built from the base nodes, no delta: counts from entry counts
    let mut session = repo.writable_session("main").await?;
    let def = |name: &str, value_type: &str, pointer: &str| -> IndexDefinition {
        serde_json::from_value(serde_json::json!({
            "name": name, "value_type": value_type,
            "pipeline": {"selector": {"attr": pointer}},
        }))
        .expect("index definition")
    };
    session.create_index(def("bands", "int64", "/bands")).await?;
    session.create_index(def("kind", "string", "/kind")).await?;
    let id = session.commit("indexes").execute().await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    assert!(all_deltas(&snap).next().is_none());
    assert!(snap.data.indexes.iter().any(|i| btree(i).tree.height > 0));
    let session = repo.readonly_session(&VersionInfo::SnapshotId(id)).await?;
    let fours = live.values().filter(|b| b.contains(&4)).count() as u64;
    assert!(fours > 0);
    let got = session.query(&eq("bands", 4.into()), QueryOutput::Count, None).await?;
    assert_eq!(got, QueryResult::Count(fours));
    // some node has two values in [3, 9)
    assert!(live.values().any(|b| b.iter().filter(|v| (3..9).contains(*v)).count() > 1));
    check(session, live.clone()).await?;

    // node 0 loses value `original[0]`, then gets it back in a later delta
    let original = live[&0].clone();
    let probe_back = eq("bands", original[0].into());
    let mut session = repo.writable_session("main").await?;
    session.update_group(&node(0), group_meta(&bands_attrs(&[19], 0))).await?;
    live.insert(0, vec![19]);
    for i in (1..300).step_by(7) {
        let bands = bands_of(i, 1);
        session.update_group(&node(i), group_meta(&bands_attrs(&bands, i))).await?;
        live.insert(i, bands);
    }
    for i in (3..300).step_by(11) {
        session.delete_group(node(i)).await?;
        live.remove(&i);
    }
    for i in 300..350 {
        let bands = bands_of(i, 0);
        session.add_group(node(i), group_meta(&bands_attrs(&bands, i))).await?;
        live.insert(i, bands);
    }
    let id = session.commit("updates").execute().await?;
    let session = repo.readonly_session(&VersionInfo::SnapshotId(id)).await?;
    let QueryResult::Paths(paths) =
        session.query(&probe_back, QueryOutput::Paths, None).await?
    else {
        panic!("paths expected");
    };
    assert!(!paths.contains(&node(0)));
    check(session, live.clone()).await?;

    let mut session = repo.writable_session("main").await?;
    session.update_group(&node(0), group_meta(&bands_attrs(&original, 0))).await?;
    live.insert(0, original);
    let id = session.commit("back").execute().await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&id).await?;
    // "back" changes no `kind` entry
    let deltas: Vec<_> =
        snap.data.indexes.iter().map(|i| (&*i.def.name, btree(i).deltas.len())).collect();
    assert_eq!(deltas, [("bands", 2), ("kind", 1)]);
    let session = repo.readonly_session(&VersionInfo::SnapshotId(id)).await?;
    let QueryResult::Paths(paths) =
        session.query(&probe_back, QueryOutput::Paths, None).await?
    else {
        panic!("paths expected");
    };
    assert!(paths.contains(&node(0)));
    check(session, live).await?;
    Ok(())
}

#[cfg(feature = "arrow")]
#[derive(Clone, Debug, PartialEq, PartialOrd)]
enum Cell {
    /// The value of a missing entry.
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
}

/// The schema and the batches of one scan of `source`.
#[cfg(feature = "arrow")]
async fn read_table(
    source: icechunk::ic3::index::table::IndexTableSource,
) -> icechunk::session::SessionResult<(
    arrow_schema::SchemaRef,
    Vec<arrow_array::RecordBatch>,
)> {
    Ok((source.schema(), source.stream().try_collect().await?))
}

/// The `(value, path)` rows of the batches; every batch has 1 to `batch_rows` rows.
#[cfg(feature = "arrow")]
fn table_rows(
    batches: &[arrow_array::RecordBatch],
    batch_rows: usize,
) -> Vec<(Cell, String)> {
    use arrow_array::{
        Array as _, BooleanArray, Float64Array, Int64Array, StringViewArray,
        TimestampMicrosecondArray, cast::AsArray as _,
    };
    let mut rows = Vec::new();
    for batch in batches {
        assert!((1..=batch_rows).contains(&batch.num_rows()), "{}", batch.num_rows());
        let value = batch.column_by_name("value").expect("value column");
        let paths = batch.column_by_name("path").expect("path column");
        let paths: &StringViewArray = paths.as_string_view();
        for i in 0..batch.num_rows() {
            let cell = if value.is_null(i) {
                Cell::Null
            } else if let Some(a) = value.as_any().downcast_ref::<StringViewArray>() {
                Cell::Str(a.value(i).to_string())
            } else if let Some(a) = value.as_any().downcast_ref::<Int64Array>() {
                Cell::Int(a.value(i))
            } else if let Some(a) = value.as_any().downcast_ref::<Float64Array>() {
                Cell::Float(a.value(i))
            } else if let Some(a) = value.as_any().downcast_ref::<BooleanArray>() {
                Cell::Bool(a.value(i))
            } else if let Some(a) =
                value.as_any().downcast_ref::<TimestampMicrosecondArray>()
            {
                Cell::Int(a.value(i))
            } else {
                panic!("unexpected value type {}", value.data_type());
            };
            rows.push((cell, paths.value(i).to_string()));
        }
    }
    rows
}

#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_tables_match_queries() -> Result<(), Box<dyn std::error::Error>> {
    use icechunk::ic3::index::table::BATCH_ROWS;

    let (session, _) = granules_tip().await?;
    let cases: [(&str, Option<serde_json::Value>, Option<serde_json::Value>); 7] = [
        ("tile", None, None),
        ("tile", Some("T03".into()), Some("T07".into())),
        ("cloud", None, None),
        ("cloud", Some(20.into()), Some(50.into())),
        ("cloud", None, Some(10.into())),
        ("datetime", Some("2025-07-10T00:00:00Z".into()), None),
        ("cloud", Some(50.into()), Some(50.into())),
    ];
    for (index, lo, hi) in cases {
        let expr = range(index, lo.clone(), hi.clone());
        let QueryResult::Paths(paths) =
            session.query(&expr, QueryOutput::Paths, None).await?
        else {
            panic!("paths expected");
        };
        let QueryResult::Count(count) =
            session.query(&expr, QueryOutput::Count, None).await?
        else {
            panic!("count expected");
        };
        let expected: BTreeSet<String> = paths.iter().map(ToString::to_string).collect();
        let mut first = None;
        for batch_rows in [1, 7, BATCH_ROWS] {
            let (schema, batches) = read_table(
                session
                    .index_table_source(index, Some(&expr), &[], FilterMode::Exact)
                    .await?
                    .with_batch_rows(batch_rows),
            )
            .await?;
            assert!(batches.iter().all(|b| b.schema() == schema));
            let rows = table_rows(&batches, batch_rows);
            let got: BTreeSet<String> = rows.iter().map(|(_, p)| p.clone()).collect();
            assert_eq!(got, expected, "{index} {lo:?} {hi:?}");
            assert_eq!(rows.len() as u64, count, "{index} {lo:?} {hi:?}");
            assert!(rows.windows(2).all(|w| w[0].0 <= w[1].0), "{index}");
            assert_eq!(&rows, first.get_or_insert_with(|| rows.clone()), "{batch_rows}");
        }
    }
    Ok(())
}

#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_value_types() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_schema::{DataType, TimeUnit};
    use icechunk::ic3::index::table::BATCH_ROWS;

    let (session, _) = granules_tip().await?;

    let (schema, batches) = read_table(
        session.index_table_source("datetime", None, &[], FilterMode::Exact).await?,
    )
    .await?;
    assert_eq!(
        schema.field_with_name("value")?.data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(schema.field_with_name("path")?.data_type(), &DataType::Utf8View);
    let expected =
        chrono::DateTime::parse_from_rfc3339(&granule_datetime(0))?.timestamp_micros();
    let wanted = granule_path(0).to_string();
    assert!(wanted.starts_with('/'));
    let found: Vec<_> = table_rows(&batches, BATCH_ROWS)
        .into_iter()
        .filter_map(|(v, p)| (p == wanted).then_some(v))
        .collect();
    assert_eq!(found, [Cell::Int(expected)]);

    let (schema, _) = read_table(
        session.index_table_source("tile", None, &[], FilterMode::Exact).await?,
    )
    .await?;
    assert_eq!(schema.field_with_name("value")?.data_type(), &DataType::Utf8View);
    let (schema, _) = read_table(
        session.index_table_source("cloud", None, &[], FilterMode::Exact).await?,
    )
    .await?;
    assert_eq!(schema.field_with_name("value")?.data_type(), &DataType::Int64);
    Ok(())
}

#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_dedups_long_values() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::{Array as _, StringViewArray, cast::AsArray as _};

    const LONG: &str = "a-value-longer-than-twelve-bytes";
    let groups = ["/", "/a", "/b", "/c"].map(|p| (p, serde_json::json!({"kind": LONG})));
    let session = one_index_session("kind", "string", &groups).await?;
    let (_, batches) = read_table(
        session.index_table_source("kind", None, &[], FilterMode::Exact).await?,
    )
    .await?;
    assert_eq!(batches.len(), 1);
    let array: &StringViewArray =
        batches[0].column_by_name("value").unwrap().as_string_view();
    assert_eq!(array.len(), 4);
    assert_eq!(array.data_buffers().iter().map(|b| b.len()).sum::<usize>(), LONG.len());
    Ok(())
}

#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_builders_fit_the_batch() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::{Int64Array, StringViewArray, cast::AsArray as _};

    let (session, _) = granules_tip().await?;
    let fits = |capacity: usize, len: usize| capacity <= len * 11 / 10;
    for index in ["cloud", "tile"] {
        let (_, batches) = read_table(
            session
                .index_table_source(index, None, &[], FilterMode::Exact)
                .await?
                .with_batch_rows(64),
        )
        .await?;
        assert!(batches.len() > 1, "{index}");
        for batch in &batches[..batches.len() - 1] {
            let paths: &StringViewArray =
                batch.column_by_name("path").unwrap().as_string_view();
            let views = paths.views().inner();
            assert!(fits(views.capacity(), views.len()), "{index} path");
            let value = batch.column_by_name("value").unwrap();
            if let Some(values) = value.as_any().downcast_ref::<Int64Array>() {
                let buffer = values.values().inner();
                assert!(fits(buffer.capacity(), buffer.len()), "{index} value");
            } else {
                let views = value.as_string_view().views().inner();
                assert!(fits(views.capacity(), views.len()), "{index} value");
            }
        }
    }
    Ok(())
}

#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_multi_valued() -> Result<(), Box<dyn std::error::Error>> {
    use icechunk::ic3::index::table::BATCH_ROWS;

    let groups = [
        ("/", serde_json::json!({})),
        ("/a", serde_json::json!({"tags": ["x", "y"]})),
        ("/b", serde_json::json!({"tags": ["y"]})),
        ("/c", serde_json::json!({"tags": []})),
    ];
    let session = one_index_session("tags", "string", &groups).await?;
    let rows =
        async |filter: Option<&QueryExpr>| -> Result<_, Box<dyn std::error::Error>> {
            let source = session
                .index_table_source("tags", filter, &[], FilterMode::Exact)
                .await?;
            let (_, batches) = read_table(source).await?;
            Ok(table_rows(&batches, BATCH_ROWS))
        };
    let s = |v: &str, p: &str| (Cell::Str(v.to_string()), p.to_string());
    assert_eq!(rows(None).await?, [s("x", "/a"), s("y", "/a"), s("y", "/b")]);
    let from_y = range("tags", Some("y".into()), None);
    assert_eq!(rows(Some(&from_y)).await?, [s("y", "/a"), s("y", "/b")]);
    Ok(())
}

#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_float_and_bool() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_schema::DataType;
    use icechunk::ic3::index::table::BATCH_ROWS;

    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(path("/"), group_meta(&serde_json::json!({}))).await?;
    for (p, f, b) in [("/a", 1.5, true), ("/b", -2.25, false), ("/c", 10.0, true)] {
        let attrs = serde_json::json!({"f": f, "b": b});
        session.add_group(path(p), group_meta(&attrs)).await?;
    }
    for (name, value_type) in [("f", "float64"), ("b", "bool")] {
        session
            .create_index(serde_json::from_value(serde_json::json!({
                "name": name, "value_type": value_type,
                "pipeline": {"selector": {"attr": format!("/{name}")}},
            }))?)
            .await?;
    }
    let id = session.commit("float and bool").execute().await?;
    let session = repo.readonly_session(&VersionInfo::SnapshotId(id)).await?;

    let (schema, batches) =
        read_table(session.index_table_source("f", None, &[], FilterMode::Exact).await?)
            .await?;
    assert_eq!(schema.field_with_name("value")?.data_type(), &DataType::Float64);
    let f = |v: f64, p: &str| (Cell::Float(v), p.to_string());
    assert_eq!(
        table_rows(&batches, BATCH_ROWS),
        [f(-2.25, "/b"), f(1.5, "/a"), f(10.0, "/c")]
    );
    let (schema, batches) =
        read_table(session.index_table_source("b", None, &[], FilterMode::Exact).await?)
            .await?;
    assert_eq!(schema.field_with_name("value")?.data_type(), &DataType::Boolean);
    let b = |v: bool, p: &str| (Cell::Bool(v), p.to_string());
    assert_eq!(
        table_rows(&batches, BATCH_ROWS),
        [b(false, "/b"), b(true, "/a"), b(true, "/c")]
    );

    for (index, lo) in [("f", serde_json::json!(0)), ("b", serde_json::json!(true))] {
        let expr = range(index, Some(lo.clone()), None);
        let QueryResult::Paths(paths) =
            session.query(&expr, QueryOutput::Paths, None).await?
        else {
            panic!("paths expected");
        };
        let expected: BTreeSet<String> = paths.iter().map(ToString::to_string).collect();
        let source = session
            .index_table_source(index, Some(&expr), &[], FilterMode::Exact)
            .await?;
        let (_, batches) = read_table(source).await?;
        let got: BTreeSet<String> =
            table_rows(&batches, BATCH_ROWS).into_iter().map(|(_, p)| p).collect();
        assert!(!got.is_empty());
        assert_eq!(got, expected, "{index}");
    }
    Ok(())
}

/// A table shows a stored timestamp rounded down to the microsecond, for any year. A
/// microsecond literal keeps the rows that show a matching value.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_timestamp_microseconds() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::{ArrayRef, TimestampMicrosecondArray, TimestampNanosecondArray};

    let stamps = [
        ("/a", "1500-01-01T00:00:00Z"),
        ("/b", "1969-12-31T23:59:59.999998999Z"),
        ("/c", "1969-12-31T23:59:59.999999Z"),
        ("/d", "1969-12-31T23:59:59.999999999Z"),
        ("/e", "1970-01-01T00:00:00Z"),
        ("/f", "1970-01-01T00:00:00.000000999Z"),
        ("/g", "1970-01-01T00:00:00.000001Z"),
        ("/h", "9999-12-31T23:59:59.999999999Z"),
    ];
    let groups = stamps.map(|(p, t)| (p, serde_json::json!({"t": t})));
    let session = one_index_session("t", "timestamp", &groups).await?;
    let (_, batches) =
        read_table(session.index_table_source("t", None, &[], FilterMode::Exact).await?)
            .await?;
    let rows = table_rows(&batches, 8);
    let shown: Vec<i64> = rows
        .iter()
        .map(|(v, _)| match v {
            Cell::Int(us) => *us,
            _ => panic!("{v:?}"),
        })
        .collect();
    assert_eq!(shown[1..7], [-2, -1, -1, 0, 0, 1]);
    assert_eq!((shown[0], shown[7]), (-14_831_769_600_000_000, 253_402_300_799_999_999));

    let arrow = |i: u8| Some(serde_json::json!({"arrow": i}));
    let keep = |f: &dyn Fn(i64) -> bool| -> Vec<_> {
        let kept = rows.iter().zip(&shown).filter(|(_, us)| f(**us));
        kept.map(|(row, _)| row.clone()).collect()
    };
    for us in -3..=2 {
        let micros: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![us]).with_timezone("UTC"));
        let nanos: ArrayRef = Arc::new(
            TimestampNanosecondArray::from(vec![us * 1000]).with_timezone("UTC"),
        );
        for literal in [[micros], [nanos]] {
            let read = async |e: QueryExpr| {
                table_where(&session, "t", &e, &literal, FilterMode::Exact).await
            };
            assert_eq!(
                read(eq("t", serde_json::json!({"arrow": 0}))).await?,
                keep(&|v| v == us)
            );
            for inclusive in [false, true] {
                let lo = QueryExpr::Range {
                    index: "t".into(),
                    lo: arrow(0),
                    hi: None,
                    lo_inclusive: inclusive,
                    hi_inclusive: false,
                };
                let hi = QueryExpr::Range {
                    index: "t".into(),
                    lo: None,
                    hi: arrow(0),
                    lo_inclusive: true,
                    hi_inclusive: inclusive,
                };
                let at = |v| inclusive && v == us;
                assert_eq!(
                    read(lo).await?,
                    keep(&|v| v > us || at(v)),
                    "{us} {inclusive}"
                );
                assert_eq!(
                    read(hi).await?,
                    keep(&|v| v < us || at(v)),
                    "{us} {inclusive}"
                );
            }
        }
    }

    // a literal below the microsecond matches no shown value exactly
    let fine: [ArrayRef; 1] =
        [Arc::new(TimestampNanosecondArray::from(vec![1]).with_timezone("UTC"))];
    let leaf = eq("t", serde_json::json!({"arrow": 0}));
    assert!(table_where(&session, "t", &leaf, &fine, FilterMode::Exact).await.is_err());
    assert_eq!(
        table_where(&session, "t", &leaf, &fine, FilterMode::Superset).await?,
        rows
    );
    Ok(())
}

#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_errors() -> Result<(), Box<dyn std::error::Error>> {
    let (session, _) = granules_tip().await?;
    let err = session
        .index_table_source("nope", None, &[], FilterMode::Exact)
        .await
        .unwrap_err();
    assert!(err.to_string().contains(r#"unknown index "nope""#), "{err}");
    let bad = range("cloud", Some("x".into()), None);
    let filtered =
        session.index_table_source("cloud", Some(&bad), &[], FilterMode::Exact);
    assert!(filtered.await.is_err());

    let v2 = Repository::create(new_in_memory_storage().await?)
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let session = v2.writable_session("main").await?;
    let err = session
        .index_table_source("tile", None, &[], FilterMode::Exact)
        .await
        .unwrap_err();
    assert!(
        matches!(err.kind, SessionErrorKind::RequiresSpecVersion3 { version: 2, .. }),
        "{err}"
    );
    Ok(())
}

/// A source outlives its session and streams on another task. Its clone gives the same
/// rows after a later commit.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_source_ignores_later_commits()
-> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let (repo, _, _) = indexed_granules(&storage).await?;
    let session =
        repo.readonly_session(&VersionInfo::BranchTipRef("main".into())).await?;
    let source = session
        .index_table_source("tile", None, &[], FilterMode::Exact)
        .await?
        .with_batch_rows(7);
    drop(session);
    let before: Vec<arrow_array::RecordBatch> =
        tokio::spawn(source.stream().try_collect::<Vec<_>>()).await??;

    let mut writer = repo.writable_session("main").await?;
    writer
        .add_group(
            granule_path(9999),
            group_meta(&serde_json::json!({
                "datetime": granule_datetime(9999),
                "tile": "T03",
                "cloud": 5,
            })),
        )
        .await?;
    writer.commit("later").execute().await?;

    let after: Vec<_> = source.clone().stream().try_collect().await?;
    let rows = table_rows(&after, 7);
    assert_eq!(table_rows(&before, 7), rows);
    let added = granule_path(9999).to_string();
    assert!(rows.iter().all(|(_, p)| *p != added));

    let tip = repo.readonly_session(&VersionInfo::BranchTipRef("main".into())).await?;
    let (_, latest) = read_table(
        tip.index_table_source("tile", None, &[], FilterMode::Exact)
            .await?
            .with_batch_rows(7),
    )
    .await?;
    assert!(table_rows(&latest, 7).iter().any(|(_, p)| *p == added));
    Ok(())
}

/// The rows of a table filter on `index`, in scan order.
#[cfg(feature = "arrow")]
async fn table_where(
    session: &Session,
    index: &str,
    expr: &QueryExpr,
    literals: &[arrow_array::ArrayRef],
    mode: FilterMode,
) -> icechunk::session::SessionResult<Vec<(Cell, String)>> {
    use icechunk::ic3::index::table::BATCH_ROWS;
    let source = session.index_table_source(index, Some(expr), literals, mode).await?;
    let (_, batches) = read_table(source).await?;
    Ok(table_rows(&batches, BATCH_ROWS))
}

/// A table of an index with `index_missing` has one row with a null value for each
/// missing entry, before the rows with a value. `Missing` keeps those rows, and `Eq`
/// and `Range` never keep them.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn index_table_missing_entries() -> Result<(), Box<dyn std::error::Error>> {
    use icechunk::ic3::index::table::BATCH_ROWS;

    let repo = create_v3(&new_in_memory_storage().await?).await?;
    let mut session = repo.writable_session("main").await?;
    let groups = [
        ("/a", serde_json::json!({"n": 2, "s": "a-value-longer-than-twelve-bytes"})),
        ("/b", serde_json::json!({})),
        ("/c", serde_json::json!({"n": 1, "s": "a-value-longer-than-twelve-bytes"})),
        ("/d", serde_json::json!({})),
    ];
    for (p, attrs) in &groups {
        session.add_group(path(p), group_meta(attrs)).await?;
    }
    for (name, value_type, index_missing) in
        [("n", "int64", true), ("s", "string", true), ("plain", "int64", false)]
    {
        session
            .create_index(serde_json::from_value(serde_json::json!({
                "name": name, "value_type": value_type, "index_missing": index_missing,
                "where": {"path_glob": "/*"},
                "pipeline": {"selector": {"attr": format!("/{}", name.replace("plain", "n"))}},
            }))?)
            .await?;
    }
    let id = session.commit("indexes").execute().await?;
    let session = repo.readonly_session(&VersionInfo::SnapshotId(id)).await?;
    let row = |c: Cell, p: &str| (c, p.to_string());
    let missing = |index: &str| QueryExpr::Missing { index: index.into() };

    for batch_rows in [1, BATCH_ROWS] {
        let source = session
            .index_table_source("n", None, &[], FilterMode::Exact)
            .await?
            .with_batch_rows(batch_rows);
        assert!(source.schema().field_with_name("value")?.is_nullable());
        let (schema, batches) = read_table(source).await?;
        assert!(batches.iter().all(|b| b.schema() == schema));
        assert_eq!(
            table_rows(&batches, batch_rows),
            [
                row(Cell::Null, "/b"),
                row(Cell::Null, "/d"),
                row(Cell::Int(1), "/c"),
                row(Cell::Int(2), "/a"),
            ]
        );
    }
    let long = || Cell::Str("a-value-longer-than-twelve-bytes".into());
    let (_, batches) =
        read_table(session.index_table_source("s", None, &[], FilterMode::Exact).await?)
            .await?;
    assert_eq!(
        table_rows(&batches, BATCH_ROWS),
        [
            row(Cell::Null, "/b"),
            row(Cell::Null, "/d"),
            row(long(), "/a"),
            row(long(), "/c")
        ]
    );

    for mode in [FilterMode::Exact, FilterMode::Superset] {
        assert_eq!(
            table_where(&session, "n", &missing("n"), &[], mode).await?,
            [row(Cell::Null, "/b"), row(Cell::Null, "/d")]
        );
        assert_eq!(
            table_where(&session, "n", &range("n", None, None), &[], mode).await?,
            [row(Cell::Int(1), "/c"), row(Cell::Int(2), "/a")]
        );
        assert_eq!(
            table_where(&session, "n", &eq("n", 1.into()), &[], mode).await?,
            [row(Cell::Int(1), "/c")]
        );
        let either = QueryExpr::Or(vec![missing("n"), eq("n", 2.into())]);
        assert_eq!(
            table_where(&session, "n", &either, &[], mode).await?,
            [row(Cell::Null, "/b"), row(Cell::Null, "/d"), row(Cell::Int(2), "/a")]
        );
    }

    // an index without `index_missing` has no null and no `Missing` filter
    let source =
        session.index_table_source("plain", None, &[], FilterMode::Exact).await?;
    assert!(!source.schema().field_with_name("value")?.is_nullable());
    let (_, batches) = read_table(source).await?;
    assert_eq!(
        table_rows(&batches, BATCH_ROWS),
        [row(Cell::Int(1), "/c"), row(Cell::Int(2), "/a")]
    );
    let err = table_where(&session, "plain", &missing("plain"), &[], FilterMode::Exact)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("doesn't index missing values"), "{err}");
    Ok(())
}

/// A table filter has row meaning: an `And` of two ranges that one node matches with
/// two entries gives no rows, while `query` gives that node.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_where_row_and() -> Result<(), Box<dyn std::error::Error>> {
    let groups =
        [("/x", serde_json::json!({"n": [1, 5]})), ("/y", serde_json::json!({"n": [1]}))];
    let session = one_index_session("n", "int64", &groups).await?;
    let both = QueryExpr::And(vec![
        range("n", Some(1.into()), Some(2.into())),
        range("n", Some(4.into()), Some(6.into())),
    ]);
    for mode in [FilterMode::Exact, FilterMode::Superset] {
        assert_eq!(table_where(&session, "n", &both, &[], mode).await?, []);
    }
    assert_eq!(
        session.query(&both, QueryOutput::Paths, None).await?,
        QueryResult::Paths(vec![path("/x")])
    );
    Ok(())
}

/// An `Or` of overlapping ranges gives each row of their union once, in key order.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_where_or_overlap() -> Result<(), Box<dyn std::error::Error>> {
    let (session, live) = granules_tip().await?;
    let or = QueryExpr::Or(vec![cloud(Some(10), Some(50)), cloud(Some(30), Some(70))]);
    let rows = table_where(&session, "cloud", &or, &[], FilterMode::Exact).await?;
    let union = cloud(Some(10), Some(70));
    assert_eq!(
        rows,
        table_where(&session, "cloud", &union, &[], FilterMode::Exact).await?
    );
    let n = live.values().filter(|c| (10..70).contains(*c)).count();
    assert_eq!(rows.len(), n);
    assert!(rows.windows(2).all(|w| w[0] < w[1]), "rows not in key order");
    Ok(())
}

/// An `Or` of disjoint ranges scans each range in key order; a batch can span both.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_where_disjoint_ranges() -> Result<(), Box<dyn std::error::Error>> {
    use icechunk::ic3::index::table::BATCH_ROWS;

    let (session, _) = granules_tip().await?;
    let or = QueryExpr::Or(vec![cloud(Some(10), Some(20)), cloud(Some(50), Some(60))]);
    let mut expected = Vec::new();
    for (lo, hi) in [(10, 20), (50, 60)] {
        let part = cloud(Some(lo), Some(hi));
        let rows = table_where(&session, "cloud", &part, &[], FilterMode::Exact).await?;
        assert!(!rows.is_empty());
        expected.extend(rows);
    }
    assert!(expected.windows(2).all(|w| w[0] < w[1]), "rows not in key order");
    for batch_rows in [3, BATCH_ROWS] {
        let source = session
            .index_table_source("cloud", Some(&or), &[], FilterMode::Exact)
            .await?
            .with_batch_rows(batch_rows);
        let (_, batches) = read_table(source).await?;
        assert_eq!(table_rows(&batches, batch_rows), expected, "{batch_rows}");
        let spans = batches.iter().any(|b| {
            let rows = table_rows(std::slice::from_ref(b), batch_rows);
            rows.iter().any(|(v, _)| *v < Cell::Int(20))
                && rows.iter().any(|(v, _)| *v >= Cell::Int(50))
        });
        assert!(spans, "no batch of {batch_rows} rows spans both ranges");
    }
    Ok(())
}

/// A leaf with a null Arrow literal is an error in `Exact` mode and no row in
/// `Superset` mode; an `Or` with it keeps the other side's rows.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_where_null_literal() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::{ArrayRef, NullArray, StringArray};

    let (session, _) = granules_tip().await?;
    let t03 = eq("tile", "T03".into());
    let t03_rows = table_where(&session, "tile", &t03, &[], FilterMode::Exact).await?;
    assert!(!t03_rows.is_empty());
    let arrow = serde_json::json!({"arrow": 0});
    let nulls: [ArrayRef; 2] =
        [Arc::new(StringArray::from(vec![None::<&str>])), Arc::new(NullArray::new(1))];
    for null in nulls {
        let null = [null];
        for leaf in [eq("tile", arrow.clone()), range("tile", Some(arrow.clone()), None)]
        {
            let exact = table_where(&session, "tile", &leaf, &null, FilterMode::Exact);
            assert!(exact.await.is_err());
            let rows =
                table_where(&session, "tile", &leaf, &null, FilterMode::Superset).await?;
            assert!(rows.is_empty(), "{leaf:?}");
            let or = QueryExpr::Or(vec![leaf, t03.clone()]);
            assert_eq!(
                table_where(&session, "tile", &or, &null, FilterMode::Superset).await?,
                t03_rows
            );
        }
    }
    Ok(())
}

/// A leaf with an Arrow literal of another type, or with JSON and Arrow literals, is an
/// error in `Exact` mode. The first is all rows in `Superset` mode. An `And` with it
/// keeps the other side's rows.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_where_modes() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::{ArrayRef, Int32Array};

    let (session, _) = granules_tip().await?;
    let int: [ArrayRef; 1] = [Arc::new(Int32Array::from(vec![3]))];
    let leaf = range("tile", Some(serde_json::json!({"arrow": 0})), None);
    let err = table_where(&session, "tile", &leaf, &int, FilterMode::Exact)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("tile") && err.contains("Int32"), "{err}");
    let mixed = range("tile", Some(serde_json::json!({"arrow": 0})), Some("T09".into()));
    let err = table_where(&session, "tile", &mixed, &int, FilterMode::Exact)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("mixes"), "{err}");

    let every =
        table_where(&session, "tile", &range("tile", None, None), &[], FilterMode::Exact)
            .await?;
    assert!(!every.is_empty());
    assert_eq!(
        table_where(&session, "tile", &leaf, &int, FilterMode::Superset).await?,
        every
    );

    let and = QueryExpr::And(vec![leaf, tile(3)]);
    let rows = table_where(&session, "tile", &and, &int, FilterMode::Superset).await?;
    let t03: Vec<_> =
        every.into_iter().filter(|(v, _)| *v == Cell::Str("T03".into())).collect();
    assert!(!t03.is_empty());
    assert_eq!(rows, t03);
    Ok(())
}

/// A literal that the index pipeline cannot convert is an error in exact mode.
/// Superset mode keeps every row.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_where_unconvertible_literal() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::{ArrayRef, Float64Array};

    let (session, _) = granules_tip().await?;
    let bad = range("cloud", Some("x".into()), None);
    let every = table_where(
        &session,
        "cloud",
        &range("cloud", None, None),
        &[],
        FilterMode::Exact,
    )
    .await?;
    assert!(!every.is_empty());
    assert!(table_where(&session, "cloud", &bad, &[], FilterMode::Exact).await.is_err());
    assert_eq!(
        table_where(&session, "cloud", &bad, &[], FilterMode::Superset).await?,
        every
    );

    let groups = [
        ("/", serde_json::json!({})),
        ("/a", serde_json::json!({"f": 1.5})),
        ("/b", serde_json::json!({"f": -2.25})),
    ];
    let session = one_index_session("f", "float64", &groups).await?;
    let nan: [ArrayRef; 1] = [Arc::new(Float64Array::from(vec![f64::NAN]))];
    let leaf = eq("f", serde_json::json!({"arrow": 0}));
    let every =
        table_where(&session, "f", &range("f", None, None), &[], FilterMode::Exact)
            .await?;
    assert_eq!(every.len(), 2);
    assert!(table_where(&session, "f", &leaf, &nan, FilterMode::Exact).await.is_err());
    assert_eq!(
        table_where(&session, "f", &leaf, &nan, FilterMode::Superset).await?,
        every
    );
    Ok(())
}

/// A leaf on another index is an error in both modes.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_where_other_index() -> Result<(), Box<dyn std::error::Error>> {
    let (session, _) = granules_tip().await?;
    for expr in
        [cloud(Some(10), None), QueryExpr::Or(vec![tile(3), cloud(Some(10), None)])]
    {
        for mode in [FilterMode::Exact, FilterMode::Superset] {
            let err = session
                .index_table_source("tile", Some(&expr), &[], mode)
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("cloud") && err.contains("tile"), "{err}");
        }
    }
    Ok(())
}

#[cfg(feature = "arrow")]
#[tokio_test]
async fn key_bounds_inclusive_and_exclusive() -> Result<(), Box<dyn std::error::Error>> {
    use std::ops::Bound::{Excluded, Included, Unbounded};

    let groups = [
        ("/a", serde_json::json!({"n": [1, 2]})),
        ("/b", serde_json::json!({"n": 2})),
        ("/c", serde_json::json!({"n": 3})),
    ];
    let session = one_index_session("n", "int64", &groups).await?;
    let rows = async |lo: std::ops::Bound<i64>,
                      hi: std::ops::Bound<i64>|
           -> Result<_, Box<dyn std::error::Error>> {
        // A bound as (JSON value, inclusive); `Unbounded` is an open side.
        let side = |b: std::ops::Bound<i64>| match b {
            Included(v) => (Some(v.into()), true),
            Excluded(v) => (Some(v.into()), false),
            Unbounded => (None, true),
        };
        let ((lo, lo_inclusive), (hi, hi_inclusive)) = (side(lo), side(hi));
        let expr =
            QueryExpr::Range { index: "n".into(), lo, hi, lo_inclusive, hi_inclusive };
        Ok(table_where(&session, "n", &expr, &[], FilterMode::Exact).await?)
    };
    let r = |v: i64, p: &str| (Cell::Int(v), p.to_string());
    assert_eq!(rows(Excluded(1), Unbounded).await?, [r(2, "/a"), r(2, "/b"), r(3, "/c")]);
    assert_eq!(rows(Unbounded, Included(2)).await?, [r(1, "/a"), r(2, "/a"), r(2, "/b")]);
    assert_eq!(rows(Excluded(2), Excluded(3)).await?, []);
    assert_eq!(rows(Included(3), Included(1)).await?, []);
    Ok(())
}
