//! Icechunk 2 repositories upgraded to Icechunk 3, and what they do afterwards.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk::{
    Repository, RepositoryConfig, Storage,
    format::{
        ChunkIndices, Path, SnapshotId,
        format_constants::SpecVersionBin,
        manifest::{ChunkPayload, VirtualChunkLocation, VirtualChunkRef},
        repo_info::UpdateType,
        snapshot::{ArrayShape, DimensionName, NodeData},
        v3::ids::v2_node_id_of,
    },
    ic3::merge::batch::SkipConflicting,
    migrations::{
        MigrationErrorKind,
        v2_to_v3::{
            CheckScope, CleanupOptions, UpgradeOptions, UpgradeOutcome,
            cleanup::delete_icechunk_2_files, migrate_2_to_3,
        },
    },
    new_in_memory_storage, new_local_filesystem_storage,
    ops::gc::ExpiredRefAction,
    repository::{MergeOutcome, RepositoryErrorKind, VersionInfo},
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;
use serde_json::json;

pub(crate) use crate::test_ic3_merge::TestResult;
use crate::{
    test_ic3::{
        array_meta, chunk_bytes, coords, dims, group_meta, listed, path, read_chunk,
        shape, write_chunk,
    },
    test_ic3_gc::{collect, expire_before, now_between_commits},
    test_ic3_merge::{ancestry, branch, commit, merge},
};

const IGNORE: ExpiredRefAction = ExpiredRefAction::Ignore;

/// What a reader sees of one node.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Seen {
    /// The Icechunk 2 node id; `None` for a node created after the upgrade.
    pub(crate) v2_id: Option<[u8; 8]>,
    pub(crate) doc: serde_json::Value,
    pub(crate) array: Option<(ArrayShape, Option<Vec<DimensionName>>)>,
    pub(crate) refs: BTreeMap<Vec<u32>, ChunkPayload>,
    /// The data of native and inline chunks.
    pub(crate) bytes: BTreeMap<Vec<u32>, Bytes>,
}

/// By path.
pub(crate) type View = BTreeMap<String, Seen>;

pub(crate) async fn view(repo: &Repository, version: &VersionInfo) -> TestResult<View> {
    let session = repo.readonly_session(version).await?;
    let nodes: Vec<_> =
        session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    let mut out = View::new();
    for node in nodes {
        let v2_id = match repo.spec_version() {
            SpecVersionBin::V3 => v2_node_id_of(&node.id),
            _ => Some(node.id.v2_bytes().ok_or("an Icechunk 2 node without a v2 id")?),
        };
        let mut seen = Seen {
            v2_id,
            doc: serde_json::from_slice(&node.user_data)?,
            array: None,
            refs: BTreeMap::new(),
            bytes: BTreeMap::new(),
        };
        if let NodeData::Array { shape, dimension_names, .. } = &node.node_data {
            seen.array = Some((shape.clone(), dimension_names.clone()));
            let p = node.path.to_string();
            // Icechunk 2 lists a coordinate once per manifest that holds it
            let listed: Vec<ChunkIndices> =
                session.chunk_coordinates(&node.path).await?.try_collect().await?;
            for c in listed {
                if seen.refs.contains_key(&c.0) {
                    continue;
                }
                let Some(payload) = session.get_chunk_ref(&node.path, &c).await? else {
                    continue;
                };
                if !matches!(payload, ChunkPayload::Virtual(_)) {
                    let data = read_chunk(&session, &p, &c.0).await?.ok_or("a chunk")?;
                    seen.bytes.insert(c.0.clone(), data);
                }
                seen.refs.insert(c.0, payload);
            }
        }
        out.insert(node.path.to_string(), seen);
    }
    Ok(out)
}

/// The snapshots an Icechunk 2 repo info lists.
pub(crate) async fn snapshot_ids(repo: &Repository) -> TestResult<Vec<SnapshotId>> {
    let (info, _) = repo.asset_manager().fetch_repo_info().await?;
    Ok(info.all_snapshots()?.map(|s| s.map(|s| s.id)).collect::<Result<_, _>>()?)
}

pub(crate) async fn views_at(
    repo: &Repository,
    ids: &[SnapshotId],
) -> TestResult<BTreeMap<SnapshotId, View>> {
    let mut out = BTreeMap::new();
    for id in ids {
        out.insert(id.clone(), view(repo, &VersionInfo::SnapshotId(id.clone())).await?);
    }
    Ok(out)
}

/// Branches as `branch:<name>`, tags as `tag:<name>`.
pub(crate) async fn refs(repo: &Repository) -> TestResult<BTreeMap<String, SnapshotId>> {
    let mut out = BTreeMap::new();
    for name in repo.list_branches().await? {
        out.insert(format!("branch:{name}"), repo.lookup_branch(&name).await?);
    }
    for name in repo.list_tags().await? {
        out.insert(format!("tag:{name}"), repo.lookup_tag(&name).await?);
    }
    Ok(out)
}

pub(crate) async fn create_v2(
    storage: &Arc<dyn Storage + Send + Sync>,
    config: RepositoryConfig,
) -> TestResult<Repository> {
    Ok(Repository::create(Arc::clone(storage))
        .spec_version(SpecVersionBin::V2)
        .config(config)
        .execute()
        .await?)
}

pub(crate) fn options(check: CheckScope) -> UpgradeOptions {
    let mut options = UpgradeOptions::new(false);
    options.check = check;
    options.settle_wait = Duration::from_millis(10);
    options
}

/// Upgrades `repo` and opens it again.
pub(crate) async fn upgrade(
    repo: Repository,
    options: UpgradeOptions,
) -> TestResult<Repository> {
    let storage = Arc::clone(repo.storage());
    let config = repo.config().clone();
    let report = migrate_2_to_3(repo, options).await?;
    assert_eq!(report.outcome, UpgradeOutcome::Switched);
    let repo = Repository::open(storage).config(config).execute().await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V3);
    Ok(repo)
}

fn virtual_ref(n: u64) -> ChunkPayload {
    ChunkPayload::Virtual(VirtualChunkRef {
        location: VirtualChunkLocation::from_url("s3://bucket/data/file.nc")
            .expect("a location"),
        offset: n * 1000,
        length: 1000,
        checksum: None,
    })
}

/// An Icechunk 2 history:
/// - `c1` on `main`: `/`, array `/a` (4×4) with native chunks on row 0, an inline
///   chunk at [1, 0] and a virtual one at [1, 1]
/// - `c2` on `main`: group `/g`, a new chunk at `/a` [0, 0]
/// - `d1` on `dev`, branched at `c1`: group `/d`
/// - tag `v1` at `c1`
struct Fixture {
    storage: Arc<dyn Storage + Send + Sync>,
    repo: Repository,
    c1: SnapshotId,
    c2: SnapshotId,
    d1: SnapshotId,
    /// The chunk `c2` replaced at `/a` [0, 0].
    replaced: ChunkPayload,
}

async fn fixture() -> TestResult<Fixture> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v2(&storage, RepositoryConfig::default()).await?;
    let mut s = repo.writable_session("main").await?;
    s.add_group(Path::root(), group_meta(&json!({}))).await?;
    s.add_array(
        path("/a"),
        shape(&[4, 4]),
        dims(),
        array_meta(&[4, 4], &json!({"v": 1})),
    )
    .await?;
    let replaced = write_chunk(&mut s, "/a", &[0, 0], chunk_bytes(0)).await?;
    for j in 1..4u32 {
        write_chunk(&mut s, "/a", &[0, j], chunk_bytes(j as usize)).await?;
    }
    write_chunk(&mut s, "/a", &[1, 0], Bytes::from_static(b"inline")).await?;
    s.set_chunk_ref(path("/a"), coords(&[1, 1]), Some(virtual_ref(1))).await?;
    let c1 = s.commit("c1").execute().await?;

    let mut s = repo.writable_session("main").await?;
    s.add_group(path("/g"), group_meta(&json!({}))).await?;
    write_chunk(&mut s, "/a", &[0, 0], chunk_bytes(100)).await?;
    let c2 = s.commit("c2").execute().await?;

    repo.create_branch("dev", &c1).await?;
    let mut s = repo.writable_session("dev").await?;
    s.add_group(path("/d"), group_meta(&json!({}))).await?;
    let d1 = s.commit("d1").execute().await?;
    repo.create_tag("v1", &c1).await?;
    Ok(Fixture { storage, repo, c1, c2, d1, replaced })
}

fn at(id: &SnapshotId) -> VersionInfo {
    VersionInfo::SnapshotId(id.clone())
}

async fn setting(repo: &Repository, name: &str) -> TestResult<Option<bool>> {
    let flag =
        repo.feature_flags().await?.find(|f| f.name() == name).ok_or(name.to_string())?;
    Ok(flag.setting())
}

#[tokio_test]
async fn every_snapshot_reads_as_before() -> TestResult {
    let f = fixture().await?;
    let ids = snapshot_ids(&f.repo).await?;
    let before = views_at(&f.repo, &ids).await?;
    let tips = refs(&f.repo).await?;
    let repo = upgrade(f.repo, options(CheckScope::All)).await?;
    assert_eq!(views_at(&repo, &ids).await?, before);
    assert_eq!(refs(&repo).await?, tips);
    Ok(())
}

#[tokio_test]
async fn a_commit_on_converted_history() -> TestResult {
    let f = fixture().await?;
    let repo = upgrade(f.repo, options(CheckScope::Tips)).await?;
    let before = view(&repo, &branch("main")).await?;
    let c3 = commit(&repo, "main", async |s| {
        write_chunk(s, "/a", &[2, 2], chunk_bytes(7)).await?;
        Ok(())
    })
    .await?;
    let after = view(&repo, &branch("main")).await?;
    // the converted node keeps its id
    assert!(before["/a"].v2_id.is_some());
    assert_eq!(after["/a"].v2_id, before["/a"].v2_id);
    for (c, r) in &before["/a"].refs {
        assert_eq!(after["/a"].refs.get(c), Some(r), "{c:?}");
    }
    assert_eq!(after["/a"].bytes[&vec![2, 2]], chunk_bytes(7));
    let history = ancestry(&repo, "main").await?;
    assert_eq!(history.len(), 4);
    assert_eq!(history[..3], [c3, f.c2, f.c1]);
    Ok(())
}

#[tokio_test]
async fn diff_across_converted_history() -> TestResult {
    let f = fixture().await?;
    let repo = upgrade(f.repo, options(CheckScope::Tips)).await?;

    let converted = repo.diff(&at(&f.c1), &at(&f.c2)).await?;
    assert_eq!(converted.new_groups, BTreeSet::from([path("/g")]));
    assert!(converted.new_arrays.is_empty());
    assert!(converted.deleted_groups.is_empty() && converted.deleted_arrays.is_empty());
    assert_eq!(
        converted.updated_chunks,
        BTreeMap::from([(path("/a"), BTreeSet::from([coords(&[0, 0])]))])
    );

    // any two snapshots: dev's tip against main's
    let across = repo.diff(&at(&f.d1), &at(&f.c2)).await?;
    assert_eq!(across.new_groups, BTreeSet::from([path("/g")]));
    assert_eq!(across.deleted_groups, BTreeSet::from([path("/d")]));

    // from converted history to a native commit
    let c3 = commit(&repo, "main", async |s| {
        write_chunk(s, "/a", &[2, 2], chunk_bytes(7)).await?;
        Ok(())
    })
    .await?;
    let native = repo.diff(&at(&f.c1), &at(&c3)).await?;
    assert_eq!(native.new_groups, BTreeSet::from([path("/g")]));
    assert_eq!(
        native.updated_chunks,
        BTreeMap::from([(
            path("/a"),
            BTreeSet::from([coords(&[0, 0]), coords(&[2, 2])])
        )])
    );
    assert!(native.updated_arrays.is_empty());
    Ok(())
}

#[tokio_test]
async fn branches_merge_after_the_upgrade() -> TestResult {
    let f = fixture().await?;
    let repo = upgrade(f.repo, options(CheckScope::Tips)).await?;
    commit(&repo, "dev", async |s| {
        write_chunk(s, "/a", &[3, 3], chunk_bytes(33)).await?;
        Ok(())
    })
    .await?;
    let MergeOutcome::Merged(_) = merge(&repo, "dev", "main").await? else {
        panic!("dev has commits main doesn't")
    };
    let main = view(&repo, &branch("main")).await?;
    assert!(main.contains_key("/d") && main.contains_key("/g"));
    assert_eq!(main["/a"].bytes[&vec![3, 3]], chunk_bytes(33));
    assert_eq!(main["/a"].bytes[&vec![0, 0]], chunk_bytes(100));
    Ok(())
}

/// An Icechunk 2 history in which `main` and `other` both start at the initial
/// snapshot, as Icechunk 2 expiration leaves re-attached branches. `main` gets
/// `main_commits` commits, each adding `/m<i>`; `other` one commit adding `/o`.
async fn reattached(main_commits: u32) -> TestResult<Repository> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v2(&storage, RepositoryConfig::default()).await?;
    let initial = repo.lookup_branch("main").await?;
    for i in 0..main_commits {
        commit(&repo, "main", async |s| {
            if i == 0 {
                s.add_group(Path::root(), group_meta(&json!({}))).await?;
            }
            s.add_group(path(&format!("/m{i}")), group_meta(&json!({}))).await?;
            Ok(())
        })
        .await?;
    }
    repo.create_branch("other", &initial).await?;
    commit(&repo, "other", async |s| {
        s.add_group(Path::root(), group_meta(&json!({}))).await?;
        s.add_group(path("/o"), group_meta(&json!({}))).await?;
        Ok(())
    })
    .await?;
    Ok(repo)
}

#[tokio_test]
async fn a_merge_over_missing_history_is_refused() -> TestResult {
    let repo = upgrade(reattached(1).await?, options(CheckScope::Tips)).await?;
    let main = repo.lookup_branch("main").await?;
    let err = merge(&repo, "other", "main").await.expect_err("history may be missing");
    assert!(matches!(err.kind, RepositoryErrorKind::MergeHistoryMissing { .. }), "{err}");
    assert_eq!(repo.lookup_branch("main").await?, main);
    Ok(())
}

#[tokio_test]
async fn a_merge_with_missing_history_on_one_side_goes_ahead() -> TestResult {
    let repo = upgrade(reattached(1).await?, options(CheckScope::Tips)).await?;
    // created after the upgrade: nothing of its history can be missing
    let initial = ancestry(&repo, "main").await?.pop().ok_or("an initial snapshot")?;
    repo.create_branch("fresh", &initial).await?;
    commit(&repo, "fresh", async |s| {
        s.add_group(Path::root(), group_meta(&json!({}))).await?;
        s.add_group(path("/f"), group_meta(&json!({}))).await?;
        Ok(())
    })
    .await?;
    let MergeOutcome::Merged(_) = merge(&repo, "fresh", "main").await? else {
        panic!("fresh has commits main doesn't")
    };
    let main = view(&repo, &branch("main")).await?;
    assert!(main.contains_key("/f") && main.contains_key("/m0"), "{main:?}");

    // and the other way round: the marked side merged into the unmarked one
    let MergeOutcome::Merged(_) = merge(&repo, "other", "fresh").await? else {
        panic!("other has commits fresh doesn't")
    };
    let fresh = view(&repo, &branch("fresh")).await?;
    assert!(fresh.contains_key("/f") && fresh.contains_key("/o"), "{fresh:?}");
    Ok(())
}

#[tokio_test]
async fn a_batch_merge_over_missing_history_is_refused() -> TestResult {
    let repo = upgrade(reattached(1).await?, options(CheckScope::Tips)).await?;
    let initial = ancestry(&repo, "main").await?.pop().ok_or("an initial snapshot")?;
    let main = repo.lookup_branch("main").await?;
    let other = repo.lookup_branch("other").await?;
    let err = repo
        .merge_batch("main", &initial, &[other], &SkipConflicting, Default::default())
        .await
        .expect_err("history may be missing");
    assert!(matches!(err.kind, RepositoryErrorKind::MergeHistoryMissing { .. }), "{err}");
    assert_eq!(repo.lookup_branch("main").await?, main);

    // a source created after the upgrade: nothing of its history can be missing
    repo.create_branch("fresh", &initial).await?;
    commit(&repo, "fresh", async |s| {
        s.add_group(Path::root(), group_meta(&json!({}))).await?;
        s.add_group(path("/f"), group_meta(&json!({}))).await?;
        Ok(())
    })
    .await?;
    let fresh = repo.lookup_branch("fresh").await?;
    let outcome = repo
        .merge_batch(
            "main",
            &initial,
            std::slice::from_ref(&fresh),
            &SkipConflicting,
            Default::default(),
        )
        .await?;
    assert_eq!(outcome.merged, vec![fresh]);
    let main = view(&repo, &branch("main")).await?;
    assert!(main.contains_key("/f") && main.contains_key("/m0"), "{main:?}");
    Ok(())
}

#[tokio_test]
async fn the_merge_refusal_survives_expiration() -> TestResult {
    let repo = upgrade(reattached(3).await?, options(CheckScope::Tips)).await?;
    let before = ancestry(&repo, "main").await?;
    assert_eq!(before.len(), 4);
    // the marked snapshot: main's oldest commit, on the initial snapshot
    let marked = &before[2];
    let cutoff = now_between_commits().await;
    expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    let after = ancestry(&repo, "main").await?;
    assert!(!after.contains(marked), "{after:?}");
    assert_eq!(after.first(), before.first());

    let main = repo.lookup_branch("main").await?;
    let err = merge(&repo, "other", "main").await.expect_err("history may be missing");
    assert!(matches!(err.kind, RepositoryErrorKind::MergeHistoryMissing { .. }), "{err}");
    assert_eq!(repo.lookup_branch("main").await?, main);
    Ok(())
}

#[tokio_test]
async fn expiration_then_gc_deletes_unreferenced_icechunk_2_chunks() -> TestResult {
    let f = fixture().await?;
    let ChunkPayload::Ref(replaced) = &f.replaced else { panic!("a native chunk") };
    let repo = upgrade(f.repo, options(CheckScope::Tips)).await?;
    // nothing but main's tip may keep c1
    repo.delete_tag("v1").await?;
    repo.delete_branch("dev").await?;
    let cutoff = now_between_commits().await;
    expire_before(&repo, cutoff, IGNORE, IGNORE).await?;
    let summary = collect(&repo, cutoff, false).await?;
    assert!(summary.chunks_deleted >= 1, "{summary:?}");

    let stored = listed(&f.storage, "").await?;
    assert!(!stored.contains(&format!("chunks/{}", replaced.id)), "{stored:?}");
    let main = view(&repo, &branch("main")).await?;
    for payload in main["/a"].refs.values() {
        if let ChunkPayload::Ref(r) = payload {
            assert!(stored.contains(&format!("chunks/{}", r.id)), "{} kept", r.id);
        }
    }
    assert_eq!(main["/a"].bytes[&vec![0, 0]], chunk_bytes(100));
    Ok(())
}

#[tokio_test]
async fn cleanup_leaves_a_readable_repository() -> TestResult {
    let f = fixture().await?;
    let storage = Arc::clone(&f.storage);
    let repo = upgrade(f.repo, options(CheckScope::Tips)).await?;
    let tips = refs(&repo).await?;
    let mut before = BTreeMap::new();
    for (name, id) in &tips {
        before.insert(name.clone(), view(&repo, &at(id)).await?);
    }

    let dry = delete_icechunk_2_files(&repo, CleanupOptions::new(true)).await?;
    assert!(dry.dry_run);
    assert!(
        dry.directories
            .iter()
            .any(|d| d.directory.starts_with("manifests") && d.objects > 0),
        "{dry:?}"
    );
    assert!(!listed(&storage, "manifests").await?.is_empty());

    let report = delete_icechunk_2_files(&repo, CleanupOptions::new(false)).await?;
    assert!(report.directories.iter().all(|d| d.failed == 0), "{report:?}");
    let stored = listed(&storage, "").await?;
    for gone in ["manifests/", "transactions/", "overwritten/"] {
        assert!(stored.iter().all(|k| !k.starts_with(gone)), "{gone}: {stored:?}");
    }
    // only converted snapshots remain: snapshots/<xx>/<yy>/<id>
    assert!(
        stored
            .iter()
            .filter(|k| k.starts_with("snapshots/"))
            .all(|k| k.matches('/').count() == 3),
        "{stored:?}"
    );

    let repo = Repository::open(storage).execute().await?;
    assert_eq!(refs(&repo).await?, tips);
    for (name, id) in &tips {
        assert_eq!(view(&repo, &at(id)).await?, before[name], "{name}");
    }
    Ok(())
}

#[tokio_test]
async fn the_ops_log_continues_the_icechunk_2_log() -> TestResult {
    let f = fixture().await?;
    let (ops, _) = f.repo.ops_log().await?;
    let before: Vec<UpdateType> =
        ops.map_ok(|(_, update, _)| update).try_collect().await?;
    let repo = upgrade(f.repo, options(CheckScope::Tips)).await?;
    let (ops, _) = repo.ops_log().await?;
    let after: Vec<UpdateType> =
        ops.map_ok(|(_, update, _)| update).try_collect().await?;
    assert_eq!(
        after[0],
        UpdateType::RepoMigratedUpdate {
            from_version: SpecVersionBin::V2,
            to_version: SpecVersionBin::V3,
        }
    );
    // between the two: the upgrade's own changes to the Icechunk 2 repo info
    assert!(after.ends_with(&before), "{after:?}");
    Ok(())
}

#[tokio_test]
async fn convert_only_keeps_icechunk_2_until_a_second_run() -> TestResult {
    let f = fixture().await?;
    let storage = Arc::clone(&f.storage);
    f.repo.set_feature_flag("expiration", Some(false)).await?;

    let mut convert_only = options(CheckScope::All);
    convert_only.switch = false;
    let first = migrate_2_to_3(f.repo, convert_only).await?;
    assert_eq!(first.outcome, UpgradeOutcome::Converted);
    assert_eq!(first.snapshots_converted, first.snapshots);

    let repo = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V2);
    assert_eq!(setting(&repo, "garbage_collection").await?, Some(false));
    assert_eq!(setting(&repo, "expiration").await?, Some(false));
    assert!(repo.get_metadata().await?.contains_key("icechunk_upgrade"));

    // Icechunk 2 writers carry on
    for name in ["/late", "/later"] {
        commit(&repo, "main", async |s| {
            s.add_group(path(name), group_meta(&json!({}))).await?;
            Ok(())
        })
        .await?;
    }
    let ids = snapshot_ids(&repo).await?;
    let expected = views_at(&repo, &ids).await?;

    let second = migrate_2_to_3(repo, options(CheckScope::All)).await?;
    assert_eq!(second.outcome, UpgradeOutcome::Switched);
    assert_eq!(second.snapshots_already_converted, first.snapshots);
    assert_eq!(second.snapshots_converted, 2);

    let repo = Repository::open(storage).execute().await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V3);
    assert_eq!(views_at(&repo, &ids).await?, expected);
    // restored to what they were before the first run
    assert_eq!(setting(&repo, "garbage_collection").await?, None);
    assert_eq!(setting(&repo, "expiration").await?, Some(false));
    assert!(!repo.get_metadata().await?.contains_key("icechunk_upgrade"));
    Ok(())
}

/// A copy of `icechunk-python/tests/data/<name>` in a temporary directory.
fn fixture_copy(name: &str) -> TestResult<(tempfile::TempDir, std::path::PathBuf)> {
    let dir = tempfile::tempdir()?;
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../icechunk-python/tests/data")
        .join(name);
    fs_extra::copy_items(&[source], dir.path(), &fs_extra::dir::CopyOptions::new())?;
    let at = dir.path().join(name);
    Ok((dir, at))
}

/// Upgrades a copy of the fixture with every snapshot checked; every snapshot and
/// every ref then reads as before.
async fn fixture_upgrades(name: &str) -> TestResult {
    let (_dir, at) = fixture_copy(name)?;
    let storage = new_local_filesystem_storage(&at).await?;
    let repo = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V2, "{name}");
    let ids = snapshot_ids(&repo).await?;
    let expected = views_at(&repo, &ids).await?;
    let tips = refs(&repo).await?;

    let mut upgrade = options(CheckScope::All);
    // the local filesystem backend has no conditional updates
    upgrade.no_other_writers = true;
    let report = migrate_2_to_3(repo, upgrade).await?;
    assert_eq!(report.outcome, UpgradeOutcome::Switched, "{name}");
    assert!(report.snapshots > 0, "{name}");
    assert_eq!(report.snapshots_checked, report.snapshots, "{name}");

    let repo = Repository::open(storage).execute().await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V3, "{name}");
    assert_eq!(views_at(&repo, &ids).await?, expected, "{name}");
    assert_eq!(refs(&repo).await?, tips, "{name}");
    Ok(())
}

#[tokio_test]
async fn fixture_test_repo_v2_upgrades() -> TestResult {
    fixture_upgrades("test-repo-v2").await
}

#[tokio_test]
async fn fixture_split_repo_v2_upgrades() -> TestResult {
    fixture_upgrades("split-repo-v2").await
}

#[tokio_test]
async fn fixture_expired_by_2_0_5_upgrades() -> TestResult {
    fixture_upgrades("expire-repo-v2-by-2.0.5").await
}

#[tokio_test]
async fn fixture_expired_by_working_copy_upgrades() -> TestResult {
    fixture_upgrades("expire-repo-v2-by-working-copy").await
}

#[tokio_test]
async fn fixture_test_repo_v2_migrated_upgrades() -> TestResult {
    fixture_upgrades("test-repo-v2-migrated").await
}

#[tokio_test]
async fn fixture_split_repo_v2_migrated_upgrades() -> TestResult {
    fixture_upgrades("split-repo-v2-migrated").await
}

#[tokio_test]
async fn filesystem_layout_fixtures_are_refused() -> TestResult {
    for name in ["test-repo-v2-fs", "split-repo-v2-fs", "leftovers-repo-v2-fs"] {
        let (_dir, at) = fixture_copy(name)?;
        let storage = icechunk::storage::new_filesystem_storage(&at).await?;
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        let err = migrate_2_to_3(repo, options(CheckScope::Tips)).await.expect_err(name);
        assert!(
            matches!(err.kind, MigrationErrorKind::UnsupportedStorage),
            "{name}: {err}"
        );
        let repo = Repository::open(storage).execute().await?;
        assert_eq!(repo.spec_version(), SpecVersionBin::V2, "{name}");
    }
    Ok(())
}
