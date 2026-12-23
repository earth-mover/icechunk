use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::DateTime;
use futures::TryStreamExt as _;
use serde_json::{Value, json};

use crate::{
    Repository, RepositoryConfig, Storage,
    asset_manager::AssetManager,
    config::Ic3Config,
    format::{
        ChunkIndices, Path, SnapshotId,
        format_constants::SpecVersionBin,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, SnapshotInfo},
        v3::{
            ids::catalog_root_path,
            page::{LeafOrInternal, PageId, TreeRootData},
        },
    },
    ic3::{index::def::IndexDefinition, pages::PageDir, snapshot::TreeSel},
    inspect::v3::*,
    new_in_memory_storage,
    repository::{RepositoryErrorKind, VersionInfo},
    storage::{
        Confirmed, Confirmer, StorageContext, StorageResult, WriteHint,
        intercepting::{Intercept, InterceptingStorage},
    },
};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub(super) fn path(p: &str) -> Path {
    Path::new(p).expect("valid path")
}

pub(super) fn group_meta(attrs: Value) -> Bytes {
    let mut doc = json!({"zarr_format": 3, "node_type": "group"});
    doc["attributes"] = attrs;
    serde_json::to_vec(&doc).expect("JSON").into()
}

pub(super) fn array_meta(n: u64) -> Bytes {
    serde_json::to_vec(&json!({
        "zarr_format": 3, "node_type": "array", "shape": [n], "data_type": "int32",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
    }))
    .expect("JSON")
    .into()
}

/// Every tree spills into pages after a few entries.
pub(super) fn tiny_trees() -> Ic3Config {
    Ic3Config {
        node_leaf_target_bytes: Some(512),
        chunk_refs_leaf_target_bytes: Some(512),
        index_leaf_target_bytes: Some(512),
        internal_target_bytes: Some(256),
        root_budget_bytes: Some(256),
        delta_root_budget_bytes: Some(128),
        index_root_budget_bytes: Some(128),
        catalog_snapshots_low_bytes: Some(256),
        catalog_snapshots_high_bytes: Some(512),
        catalog_ops_low_bytes: Some(256),
        catalog_ops_high_bytes: Some(512),
        catalog_snapshot_leaf_target_bytes: Some(512),
        catalog_ops_leaf_target_bytes: Some(512),
        catalog_internal_target_bytes: Some(256),
        catalog_root_budget_bytes: Some(256),
        ..Ic3Config::default()
    }
}

/// `main` holds the root group, groups /g0../g59 and an array /arr of 200 inline
/// chunks, written over 30 commits so the catalog trees have pages.
pub(super) async fn repo(ic3: &Ic3Config) -> TestResult<Repository> {
    let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
    let config = RepositoryConfig { ic3: Some(*ic3), ..RepositoryConfig::default() };
    let repo = Repository::create(storage)
        .spec_version(SpecVersionBin::V3)
        .config(config)
        .execute()
        .await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta(json!({}))).await?;
    for i in 0..60 {
        session.add_group(path(&format!("/g{i}")), group_meta(json!({"a": i}))).await?;
    }
    let shape = ArrayShape::new([(200, 200)]).ok_or("shape")?;
    session.add_array(path("/arr"), shape, None, array_meta(200)).await?;
    for i in 0..200u32 {
        let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
        session.set_chunk_ref(path("/arr"), ChunkIndices(vec![i]), Some(payload)).await?;
    }
    session.commit("nodes").execute().await?;
    for i in 0..29 {
        let mut session = repo.writable_session("main").await?;
        session.update_group(&path("/g0"), group_meta(json!({"a": i}))).await?;
        session.commit(format!("commit {i}")).execute().await?;
    }
    Ok(repo)
}

/// `repo` plus a btree index "a" over /g*'s attribute `a`, created after the data so
/// the base tree holds 60 entries, then 10 commits so there are deltas.
pub(super) async fn indexed_repo(ic3: &Ic3Config) -> TestResult<Repository> {
    let repo = repo(ic3).await?;
    let mut session = repo.writable_session("main").await?;
    let def: IndexDefinition = serde_json::from_value(json!({
        "name": "a", "value_type": "int64", "pipeline": {"selector": {"attr": "/a"}},
    }))?;
    session.create_index(def).await?;
    session.commit("index").execute().await?;
    for i in 0..10 {
        let mut session = repo.writable_session("main").await?;
        session
            .update_group(&path(&format!("/g{i}")), group_meta(json!({"a": 1000 + i})))
            .await?;
        session.commit(format!("index delta {i}")).execute().await?;
    }
    Ok(repo)
}

pub(super) async fn tip(repo: &Repository) -> TestResult<SnapshotId> {
    Ok(repo.lookup_branch("main").await?)
}

pub(super) fn parse(json: &str) -> TestResult<Value> {
    Ok(serde_json::from_str(json)?)
}

/// The first child page id of `tree`'s root in the tip snapshot.
pub(super) async fn first_child(repo: &Repository, tree: TreeSel) -> TestResult<PageId> {
    let snap = repo.asset_manager().fetch_snapshot_v3(&tip(repo).await?).await?;
    match &snap.root(tree).ok_or("no tree")?.root {
        LeafOrInternal::Internal { children, .. } => {
            Ok(children.first().ok_or("no child")?.id.clone())
        }
        LeafOrInternal::Leaf(_) => Err("embedded root; shrink the tree config".into()),
    }
}

/// The entry listing of a page: a leaf's entries or an internal page's children.
pub(super) fn page_listing(page: &Value) -> TestResult<&Value> {
    match (page.get("leaf"), page.get("internal")) {
        (Some(leaf), _) => Ok(leaf),
        (None, Some(internal)) => Ok(&internal["children"]),
        (None, None) => Err("neither a leaf nor an internal page".into()),
    }
}

/// The first leaf page of the nodes tree in the tip snapshot.
async fn first_node_leaf(repo: &Repository) -> TestResult<PageId> {
    let am = repo.asset_manager();
    let mut id = first_child(repo, TreeSel::Nodes).await?;
    loop {
        let page = parse(&node_page_json(am, &id, false, false).await?)?;
        if page.get("leaf").is_some() {
            return Ok(id);
        }
        let child = &page["internal"]["children"]["entries"][0]["page_id"];
        id = PageId::try_from(child.as_str().ok_or("child id")?)?;
    }
}

#[icechunk_macros::tokio_test]
async fn node_page_lists_records() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    let id = first_child(&repo, TreeSel::Nodes).await?;
    let v = parse(&node_page_json(repo.asset_manager(), &id, false, true).await?)?;
    assert_eq!(v["page_id"], id.to_string());
    assert_eq!(v["tree"], "nodes");
    assert!(v["path"].as_str().ok_or("path")?.starts_with("nodes/"));
    assert!(v["stored_bytes"].as_u64().ok_or("size")? > 0);
    assert_eq!(v["header"]["spec_version"], SpecVersionBin::V3.to_string());
    assert!(page_listing(&v)?["num_entries"].as_u64().ok_or("count")? > 0);
    let leaf = parse(
        &node_page_json(
            repo.asset_manager(),
            &first_node_leaf(&repo).await?,
            false,
            false,
        )
        .await?,
    )?;
    let record = &leaf["leaf"]["entries"][0];
    assert_eq!(record["path"], leaf["leaf"]["first_key"]);
    assert!(record["node_type"] == "group" || record["node_type"] == "array", "{record}");
    assert_eq!(record["doc"]["zarr_format"], 3);
    assert!(record.get("metadata").is_none());
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn leaf_entries_are_truncated_unless_full() -> TestResult {
    let repo =
        repo(&Ic3Config { chunk_refs_leaf_target_bytes: Some(64 << 10), ..tiny_trees() })
            .await?;
    let id = first_child(&repo, TreeSel::ChunkRefs).await?;
    let am = repo.asset_manager();
    let short = parse(&chunk_refs_page_json(am, &id, false, false).await?)?;
    let leaf = &short["leaf"];
    let n = leaf["num_entries"].as_u64().ok_or("count")?;
    assert!(n > DEFAULT_ENTRIES as u64, "need a leaf with more than 20 refs, got {n}");
    assert_eq!(leaf["entries"].as_array().ok_or("entries")?.len(), DEFAULT_ENTRIES);
    assert_eq!(leaf["entries_truncated"], true);
    assert_eq!(leaf["payload_counts"]["inline"], n);
    assert_eq!(leaf["entries"][0]["key"], leaf["first_key"]);
    assert_eq!(leaf["first_key"]["coords"], json!([0]));
    assert_eq!(leaf["entries"][0]["payload"]["kind"], "inline");
    let full = parse(&chunk_refs_page_json(am, &id, true, false).await?)?;
    assert_eq!(full["leaf"]["entries"].as_array().ok_or("entries")?.len() as u64, n);
    assert_eq!(full["leaf"]["entries_truncated"], false);
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn internal_children_reach_pages() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    let am = repo.asset_manager();
    let snap = am.fetch_snapshot_v3(&tip(&repo).await?).await?;
    let root = snap.root(TreeSel::Nodes).ok_or("tree")?;
    assert!(
        root.height >= 2,
        "need an internal page below the root; shrink internal_target_bytes"
    );
    let id = first_child(&repo, TreeSel::Nodes).await?;
    let internal = parse(&node_page_json(am, &id, true, false).await?)?;
    let child = &internal["internal"]["children"]["entries"][0];
    let child_id = PageId::try_from(child["page_id"].as_str().ok_or("id")?)?;
    let page = parse(&node_page_json(am, &child_id, false, false).await?)?;
    assert_eq!(page_listing(&page)?["first_key"], child["first_key"]);
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn page_of_another_tree_is_a_format_error() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    // a leaf: internal pages have one kind for every tree
    let id = first_node_leaf(&repo).await?;
    let am = repo.asset_manager();
    // the same id under chunk-refs/ doesn't exist
    assert!(chunk_refs_page_json(am, &id, false, false).await.is_err());
    // copy the node page under chunk-refs/ and read it there
    let bytes = am.get_ic3_object(&PageDir::Nodes.path(&id)).await?;
    repo.storage()
        .put_object(
            &am.storage_context(),
            &PageDir::ChunkRefs.path(&id),
            bytes,
            None,
            Vec::new(),
            WriteHint::default(),
        )
        .await?;
    let err =
        chunk_refs_page_json(am, &id, false, false).await.err().ok_or("no error")?;
    assert!(matches!(err.kind, RepositoryErrorKind::FormatError(_)), "{err}");
    Ok(())
}

/// Page `id` of `dir`'s tree, with every entry.
async fn page_in(am: &AssetManager, dir: PageDir, id: &PageId) -> TestResult<Value> {
    let json = match dir {
        PageDir::Nodes => node_page_json(am, id, true, false).await?,
        PageDir::CatalogSnapshots => {
            catalog_snapshots_page_json(am, id, true, false).await?
        }
        PageDir::CatalogOps => catalog_ops_page_json(am, id, true, false).await?,
        PageDir::ChunkRefs | PageDir::IndexBase | PageDir::IndexDelta => {
            return Err("not a tree of these tests".into());
        }
    };
    parse(&json)
}

/// Follows first children from page `id` of `dir`'s tree down to a leaf.
async fn leaf_in(am: &AssetManager, dir: PageDir, mut id: PageId) -> TestResult<Value> {
    loop {
        let page = page_in(am, dir, &id).await?;
        if page.get("leaf").is_some() {
            return Ok(page);
        }
        let child = &page["internal"]["children"]["entries"][0]["page_id"];
        id = PageId::try_from(child.as_str().ok_or("child id")?)?;
    }
}

#[icechunk_macros::tokio_test]
async fn catalog_pages_decode_records() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    let am = repo.asset_manager();
    let info = am.fetch_current_repo_info_v3().await?;
    let first = |root: &TreeRootData| match &root.root {
        LeafOrInternal::Internal { children, .. } => {
            children.first().map(|c| c.id.clone())
        }
        LeafOrInternal::Leaf(_) => None,
    };
    let snaps_id =
        first(&info.data.snapshot_tree).ok_or("snapshot tree embedded; shrink config")?;
    let ops_id = first(&info.data.ops_tree).ok_or("ops tree embedded; shrink config")?;

    let snaps = leaf_in(am, PageDir::CatalogSnapshots, snaps_id).await?;
    let entry = &snaps["leaf"]["entries"][0];
    assert_eq!(entry["id"], snaps["leaf"]["first_key"]);
    let ancestry: Vec<SnapshotInfo> = repo
        .ancestry(&VersionInfo::BranchTipRef("main".to_string()))
        .await?
        .try_collect()
        .await?;
    let snapshot = ancestry
        .iter()
        .find(|s| entry["id"] == s.id.to_string())
        .ok_or("the entry is no snapshot of main")?;
    assert_eq!(entry["message"], snapshot.message);
    let flushed_at = entry["flushed_at"].as_str().ok_or("flushed_at")?;
    assert_eq!(DateTime::parse_from_rfc3339(flushed_at)?, snapshot.flushed_at);

    let ops = leaf_in(am, PageDir::CatalogOps, ops_id).await?;
    let op = &ops["leaf"]["entries"][0];
    assert_eq!(op["version"], ops["leaf"]["first_key"]);
    let created = parse(&catalog_created_json(am, false).await?)?;
    assert_eq!(op["version"], created["first_version"]);
    assert_eq!(op["update_type"]["type"], "RepoInitializedUpdate");
    Ok(())
}

/// The record of the node at `node` in the tip snapshot's paged nodes tree.
async fn node_record_at(repo: &Repository, node: &str) -> TestResult<Value> {
    let am = repo.asset_manager();
    let snap = am.fetch_snapshot_v3(&tip(repo).await?).await?;
    let mut pending: Vec<PageId> = match &snap.root(TreeSel::Nodes).ok_or("no tree")?.root
    {
        LeafOrInternal::Internal { children, .. } => {
            children.iter().map(|c| c.id.clone()).collect()
        }
        LeafOrInternal::Leaf(_) => {
            return Err("embedded root; shrink the tree config".into());
        }
    };
    while let Some(id) = pending.pop() {
        let page = page_in(am, PageDir::Nodes, &id).await?;
        if let Some(leaf) = page.get("leaf") {
            let entries = leaf["entries"].as_array().ok_or("entries")?;
            if let Some(record) = entries.iter().find(|r| r["path"] == node) {
                return Ok(record.clone());
            }
        } else {
            for child in
                page["internal"]["children"]["entries"].as_array().ok_or("children")?
            {
                pending.push(PageId::try_from(child["page_id"].as_str().ok_or("id")?)?);
            }
        }
    }
    Err(format!("no record of {node}").into())
}

#[icechunk_macros::tokio_test]
async fn array_record_shows_shape_and_refs() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    let record = node_record_at(&repo, "/arr").await?;
    assert_eq!(record["node_type"], "array");
    assert_eq!(record["doc"]["node_type"], "array");
    assert_eq!(record["shape"], json!([{"array_length": 200, "num_chunks": 200}]));
    assert_eq!(record["refs"], "in_tree");
    assert!(record["refs_stamp"].is_string(), "{record}");
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn pages_need_spec_version_3() -> TestResult {
    let repo = Repository::create(new_in_memory_storage().await?)
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let id = PageId::random();
    let err = node_page_json(repo.asset_manager(), &id, false, false)
        .await
        .err()
        .ok_or("no error")?;
    assert!(
        matches!(err.kind, RepositoryErrorKind::RequiresSpecVersion3 { .. }),
        "{err}"
    );
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn indexed_repo_has_paged_index_and_deltas() -> TestResult {
    let repo = indexed_repo(&tiny_trees()).await?;
    let snap = repo.asset_manager().fetch_snapshot_v3(&tip(&repo).await?).await?;
    let (pos, _) = snap.index_by_name("a").ok_or("no index")?;
    let internal = |tree| {
        snap.root(tree).is_some_and(|r| matches!(r.root, LeafOrInternal::Internal { .. }))
    };
    assert!(internal(TreeSel::Index(pos)), "base root embedded; shrink the config");
    assert!(
        snap.root(TreeSel::Delta { index: pos, delta: 0 }).is_some(),
        "the index has no delta"
    );
    assert!(
        internal(TreeSel::Delta { index: pos, delta: 0 }),
        "delta root embedded; lower delta_root_budget_bytes"
    );
    Ok(())
}

/// The first child page ids of index "a"'s base root and of its first delta's root.
async fn index_children(repo: &Repository) -> TestResult<(PageId, Option<PageId>)> {
    let snap = repo.asset_manager().fetch_snapshot_v3(&tip(repo).await?).await?;
    let (pos, _) = snap.index_by_name("a").ok_or("no index")?;
    let first = |tree| -> TestResult<PageId> {
        match &snap.root(tree).ok_or("tree")?.root {
            LeafOrInternal::Internal { children, .. } => {
                Ok(children.first().ok_or("child")?.id.clone())
            }
            LeafOrInternal::Leaf(_) => Err("embedded".into()),
        }
    };
    let base = first(TreeSel::Index(pos))?;
    let delta = first(TreeSel::Delta { index: pos, delta: 0 }).ok();
    Ok((base, delta))
}

/// Follows first children from page `id` of an index tree down to a leaf.
async fn index_leaf(
    am: &AssetManager,
    mut id: PageId,
    delta: bool,
    ctx: Option<(SnapshotId, String)>,
) -> TestResult<Value> {
    loop {
        let json = if delta {
            index_delta_page_json(am, &id, ctx.clone(), true, false).await?
        } else {
            index_page_json(am, &id, ctx.clone(), true, false).await?
        };
        let page = parse(&json)?;
        if page.get("leaf").is_some() {
            return Ok(page);
        }
        let child = &page["internal"]["children"]["entries"][0]["page_id"];
        id = PageId::try_from(child.as_str().ok_or("child id")?)?;
    }
}

#[icechunk_macros::tokio_test]
async fn index_keys_decode_with_context() -> TestResult {
    let repo = indexed_repo(&tiny_trees()).await?;
    let am = repo.asset_manager();
    let (base, _) = index_children(&repo).await?;
    let raw = parse(&index_page_json(am, &base, None, false, false).await?)?;
    assert_eq!(raw["tree"], "indexes/base");
    assert!(page_listing(&raw)?["first_key"].is_string(), "hex without context");
    let ctx = Some((tip(&repo).await?, "a".to_string()));
    let decoded = parse(&index_page_json(am, &base, ctx.clone(), false, false).await?)?;
    let key = &page_listing(&decoded)?["first_key"];
    assert!(key["value"].is_i64(), "{key}");
    assert!(key["path"].as_str().ok_or("path")?.starts_with("/g"));
    let leaf = index_leaf(am, base, false, ctx).await?;
    let entry = &leaf["leaf"]["entries"][0];
    assert_eq!(entry, &leaf["leaf"]["first_key"]);
    assert!(entry["value"].is_i64(), "{entry}");
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn index_delta_page_counts_puts_and_tombstones() -> TestResult {
    let repo = indexed_repo(&tiny_trees()).await?;
    let (_, delta) = index_children(&repo).await?;
    let delta = delta.ok_or("delta root embedded; lower delta_root_budget_bytes")?;
    let ctx = Some((tip(&repo).await?, "a".to_string()));
    let am = repo.asset_manager();
    let v = parse(&index_delta_page_json(am, &delta, ctx.clone(), true, false).await?)?;
    assert_eq!(v["tree"], "indexes/delta");
    let v = index_leaf(am, delta, true, ctx).await?;
    let leaf = &v["leaf"];
    let n = leaf["num_entries"].as_u64().ok_or("count")?;
    assert!(n > 0);
    assert_eq!(
        leaf["puts"].as_u64().ok_or("puts")? + leaf["tombstones"].as_u64().ok_or("t")?,
        n
    );
    let entry = &leaf["entries"][0];
    let op = entry["op"].as_str().ok_or("op")?;
    assert!(op == "put" || op == "tombstone");
    assert!(entry["key"]["path"].as_str().ok_or("path")?.starts_with("/g"), "{entry}");
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn unknown_index_name_is_invalid_input() -> TestResult {
    let repo = indexed_repo(&tiny_trees()).await?;
    let (base, _) = index_children(&repo).await?;
    let ctx = Some((tip(&repo).await?, "nope".to_string()));
    let err = index_page_json(repo.asset_manager(), &base, ctx, false, false)
        .await
        .err()
        .ok_or("no error")?;
    assert!(matches!(err.kind, RepositoryErrorKind::InvalidInput(_)), "{err}");
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn index_pages_need_spec_version_3_before_reading_the_snapshot() -> TestResult {
    let repo = Repository::create(new_in_memory_storage().await?)
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let ctx = Some((SnapshotId::random(), "a".to_string()));
    let err =
        index_delta_page_json(repo.asset_manager(), &PageId::random(), ctx, false, false)
            .await
            .err()
            .ok_or("no error")?;
    assert!(
        matches!(err.kind, RepositoryErrorKind::RequiresSpecVersion3 { .. }),
        "{err}"
    );
    Ok(())
}

#[test]
fn virtual_payload_shows_its_checksum() -> TestResult {
    use crate::format::manifest::{
        Checksum, SecondsSinceEpoch, VirtualChunkLocation, VirtualChunkRef,
    };
    use icechunk_types::ETag;
    let payload = |checksum| {
        payload_json(&ChunkPayload::Virtual(VirtualChunkRef {
            location: VirtualChunkLocation::from_url("s3://bucket/file.nc")
                .expect("location"),
            offset: 8,
            length: 16,
            checksum,
        }))
    };
    let etag = payload(Some(Checksum::ETag(ETag("abc".to_string()))));
    assert_eq!(etag["kind"], "virtual");
    assert_eq!(etag["location"], "s3://bucket/file.nc");
    assert_eq!(etag["offset"], 8);
    assert_eq!(etag["length"], 16);
    assert_eq!(etag["checksum"], json!({"etag": "abc"}));
    let modified = payload(Some(Checksum::LastModified(SecondsSinceEpoch(86_400))));
    assert_eq!(
        modified["checksum"],
        json!({"last_modified": "1970-01-02T00:00:00+00:00"})
    );
    assert!(payload(None).get("checksum").is_none());
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn repo_info_shows_its_own_contents() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    repo.create_tag("t1", &tip(&repo).await?).await?;
    repo.delete_tag("t1").await?;
    let am = repo.asset_manager();
    let v = parse(&crate::inspect::repo_info_json(am, None, false, false).await?)?;
    let n = am.fetch_current_repo_info_v3().await?.n;
    assert_eq!(v["version"], n);
    assert_eq!(v["path"], catalog_root_path(n));
    assert_eq!(v["header"]["file_type"], "repo-info");
    assert_eq!(v["branches"]["main"], tip(&repo).await?.to_string());
    assert_eq!(v["deleted_tags"], json!(["t1"]));
    assert!(v.get("repo_before_updates").is_none());
    assert!(v["snapshot_tree"]["height"].is_u64());
    assert!(
        v["ops_tree"].get("internal").is_some()
            || v["ops_tree"].get("embedded_leaf").is_some()
    );
    let ops = v["latest_updates"]["entries"].as_array().ok_or("ops")?;
    assert!(!ops.is_empty() && ops.len() <= DEFAULT_ENTRIES);
    assert!(ops[0]["update_type"]["type"].as_str().is_some());
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn older_repo_info_version() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    let am = repo.asset_manager();
    let n = am.fetch_current_repo_info_v3().await?.n;
    let v = parse(&crate::inspect::repo_info_json(am, Some(n - 1), false, false).await?)?;
    assert_eq!(v["version"], n - 1);
    assert!(
        crate::inspect::repo_info_json(am, Some(n + 100), false, false).await.is_err()
    );
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn repo_info_shows_the_version_its_object_holds() -> TestResult {
    let repo = repo(&Ic3Config::default()).await?;
    let am = repo.asset_manager();
    let n = am.fetch_current_repo_info_v3().await?.n;
    let elsewhere = n + 100;
    repo.storage()
        .put_object(
            &am.storage_context(),
            &catalog_root_path(elsewhere),
            am.get_ic3_object(&catalog_root_path(n - 1)).await?,
            None,
            Vec::new(),
            WriteHint::default(),
        )
        .await?;
    let v =
        parse(&crate::inspect::repo_info_json(am, Some(elsewhere), false, false).await?)?;
    assert_eq!(v["version"], n - 1);
    assert_eq!(v["path"], catalog_root_path(elsewhere));
    Ok(())
}

/// Records who confirms.
#[derive(Debug, Default)]
struct Confirmers(Mutex<Vec<Confirmer>>);

impl Confirmers {
    fn take(&self) -> Vec<Confirmer> {
        std::mem::take(&mut *self.0.lock().expect("lock"))
    }
}

#[async_trait]
impl Intercept for Confirmers {
    async fn confirm(
        &self,
        backend: &(dyn Storage + Send + Sync),
        ctx: &StorageContext<'_>,
        path: &str,
        who: Confirmer,
        held: bool,
    ) -> StorageResult<Confirmed> {
        self.0.lock().expect("lock").push(who);
        backend.confirm(ctx, path, who, held).await
    }
}

/// A writer's confirm fails on a read-only filesystem.
#[icechunk_macros::tokio_test]
async fn current_repo_info_is_confirmed_as_a_reader() -> TestResult {
    let confirmers = Arc::new(Confirmers::default());
    let storage = InterceptingStorage::new(
        new_in_memory_storage().await?,
        Arc::clone(&confirmers) as Arc<dyn Intercept>,
    );
    let repo =
        Repository::create(storage).spec_version(SpecVersionBin::V3).execute().await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta(json!({}))).await?;
    session.commit("root").execute().await?;
    let repo = Repository::open(Arc::clone(repo.storage())).execute().await?;
    confirmers.take();
    crate::inspect::repo_info_json(repo.asset_manager(), None, false, false).await?;
    let who = confirmers.take();
    assert!(!who.contains(&Confirmer::Writer), "{who:?}");
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn recent_has_the_repo_info_shape() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    let am = repo.asset_manager();
    let v = parse(&recent_json(am, false, false).await?)?;
    assert_eq!(v["path"], "recent");
    assert!(v["version"].as_u64().ok_or("version")? >= 1);
    assert!(v["branches"]["main"].is_string());
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn catalog_created() -> TestResult {
    let repo = repo(&tiny_trees()).await?;
    let v = parse(&catalog_created_json(repo.asset_manager(), false).await?)?;
    assert_eq!(v["path"], "catalog/created");
    assert!(v["first_version"].is_u64());
    assert_eq!(v["token"].as_str().ok_or("token")?.len(), 24);
    assert!(v.get("header").is_none());
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn ic2_repo_info_rejects_a_version() -> TestResult {
    let repo = Repository::create(new_in_memory_storage().await?)
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    let am = repo.asset_manager();
    assert!(crate::inspect::repo_info_json(am, None, false, false).await.is_ok());
    let err = crate::inspect::repo_info_json(am, Some(1), false, false)
        .await
        .err()
        .ok_or("no error")?;
    assert!(
        matches!(err.kind, RepositoryErrorKind::RequiresSpecVersion3 { .. }),
        "{err}"
    );
    assert!(recent_json(am, false, false).await.is_err());
    assert!(catalog_created_json(am, false).await.is_err());
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn snapshot_shows_roots_not_nodes() -> TestResult {
    let repo = indexed_repo(&tiny_trees()).await?;
    let am = repo.asset_manager();
    let id = tip(&repo).await?;
    let v = parse(&crate::inspect::snapshot_json(am, &id, false, false).await?)?;
    assert_eq!(v["id"], id.to_string());
    assert_eq!(v["header"]["file_type"], "snapshot");
    assert_eq!(v["kind"], "commit");
    assert!(v["generation"].as_u64().ok_or("generation")? > 0);
    assert!(v["parent_id"].is_string());
    assert!(v.get("nodes").is_none() && v.get("manifests").is_none());
    let nodes = &v["nodes_tree"];
    assert!(nodes["entry_count"].as_u64().ok_or("count")? >= 62);
    assert!(nodes.get("internal").is_some(), "tiny trees spill nodes into pages");
    let index = &v["indexes"][0];
    assert_eq!(index["name"], "a");
    assert_eq!(index["kind"], "btree");
    assert_eq!(index["definition"]["value_type"], "int64");
    assert!(index["tree"]["entry_count"].is_u64());
    let delta = &index["deltas"][0];
    assert!(delta["tier"].is_u64() && delta["puts"].is_u64());
    Ok(())
}

#[icechunk_macros::tokio_test]
async fn snapshot_with_embedded_roots_lists_entries() -> TestResult {
    let repo = repo(&Ic3Config::default()).await?;
    let v = parse(
        &crate::inspect::snapshot_json(
            repo.asset_manager(),
            &tip(&repo).await?,
            false,
            false,
        )
        .await?,
    )?;
    let leaf = &v["nodes_tree"]["embedded_leaf"];
    assert_eq!(leaf["num_entries"], 62);
    assert_eq!(leaf["entries"].as_array().ok_or("entries")?.len(), DEFAULT_ENTRIES);
    assert_eq!(leaf["first_key"], "/");
    Ok(())
}
