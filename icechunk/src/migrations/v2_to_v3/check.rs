//! The check: each target snapshot read through its Icechunk 2 objects and through
//! its converted objects, with none of the converter's code.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    pin::pin,
    sync::Arc,
};

use futures::{StreamExt as _, TryStreamExt as _, stream};
use icechunk_types::error::ICResultCtxExt as _;
use tokio::sync::Semaphore;

use super::{
    CheckScope, Upgrade,
    history::{History, fetch_v2_snapshot, is_missing, missing_object, or_missing},
    other,
};
use crate::{
    compat::maybe_send_boxed,
    format::{
        ChunkIndices, MANIFESTS_FILE_PATH, ManifestId, Path, SNAPSHOTS_FILE_PATH,
        SnapshotId,
        manifest::{ChunkPayload, Manifest, ManifestRef},
        snapshot::{ArrayShape, ManifestFileInfo, NodeData, NodeSnapshot},
        v3::{
            ids::v2_node_id_of,
            keys::chunk_refs_range,
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::{
        V3ResultExt as _,
        read::{existing_chunk_refs, existing_chunks, existing_descendants},
        snapshot::{SnapshotV3, TreeSel},
        tree::TreeReader,
    },
    migrations::{MigrationError, MigrationErrorKind, MigrationResult},
    repository::{VersionInfo, session_to_repository_error},
    session::{Session, SessionError, find_coord},
};

/// Refs looked up in the converted snapshot at once.
const BATCH: usize = 16_384;

fn from_session(err: SessionError) -> MigrationError {
    session_to_repository_error(err).inject()
}

async fn fetch_v2_manifest(
    up: &Upgrade,
    snapshot: &SnapshotId,
    label: &str,
    id: &ManifestId,
    size: Option<u64>,
) -> MigrationResult<Arc<Manifest>> {
    let fetched = match size {
        Some(size) => up.v2.fetch_manifest(label, id, size).await,
        None => up.v2.fetch_manifest_unknown_size(label, id).await,
    };
    or_missing(up, snapshot, || format!("{MANIFESTS_FILE_PATH}/{id}"), fetched).await
}

/// An error of an Icechunk 2 read of `snapshot` through a session, which doesn't
/// name a missing object: the objects the read can use are fetched again to find it.
async fn v2_read_error(
    up: &Upgrade,
    snapshot: &SnapshotId,
    node: Option<&NodeSnapshot>,
    err: SessionError,
) -> MigrationError {
    let err = session_to_repository_error(err);
    if !is_missing(&err) {
        return err.inject();
    }
    if let Some(NodeSnapshot {
        path, node_data: NodeData::Array { manifests, .. }, ..
    }) = node
    {
        let label = path.to_string();
        for mref in manifests {
            if let Err(err) =
                fetch_v2_manifest(up, snapshot, &label, &mref.object_id, None).await
            {
                return err;
            }
        }
    }
    missing_object(up, snapshot, format!("{SNAPSHOTS_FILE_PATH}/{snapshot}")).await
}

fn mismatch(snapshot: &SnapshotId, path: &Path, difference: String) -> MigrationError {
    MigrationError::capture(MigrationErrorKind::CheckMismatch {
        snapshot: snapshot.clone(),
        path: path.to_string(),
        difference,
    })
}

/// Whether an Icechunk 2 reader asks the manifests for `coord` at all. A coordinate
/// with another number of dimensions than the shape counts as outside.
fn inside(shape: &ArrayShape, coord: &ChunkIndices) -> bool {
    coord.0.len() == shape.len() && shape.valid_chunk_coord(coord)
}

/// The manifest an Icechunk 2 point read asks for `coord`.
fn asked(manifests: &[ManifestRef], coord: &ChunkIndices) -> Option<usize> {
    find_coord(manifests.iter().map(|m| &m.extents), coord).map(|(i, _)| i)
}

pub(crate) fn check_targets(
    history: &History,
    scope: CheckScope,
) -> MigrationResult<Vec<SnapshotId>> {
    match scope {
        CheckScope::None => Ok(Vec::new()),
        CheckScope::Tips => history.tips(),
        CheckScope::All => Ok(history.ordered().iter().map(|s| s.id.clone()).collect()),
    }
}

async fn manifest_files(
    up: &Upgrade,
    id: &SnapshotId,
) -> MigrationResult<HashMap<ManifestId, ManifestFileInfo>> {
    let snapshot = fetch_v2_snapshot(up, id).await?;
    snapshot
        .manifest_files()
        .map(|m| m.map(|m| (m.id.clone(), m)))
        .collect::<Result<_, _>>()
        .inject()
}

fn refs_in(files: &HashMap<ManifestId, ManifestFileInfo>) -> u64 {
    files.values().map(|m| u64::from(m.num_chunk_refs)).sum()
}

pub(crate) async fn check_work(
    up: &Upgrade,
    targets: &[SnapshotId],
) -> MigrationResult<u64> {
    let limit = usize::from(up.options.concurrency.get());
    // the stream is boxed: its closure over borrowed items makes the caller's
    // future not `Send`
    let refs = stream::iter(targets)
        .map(|id| async move {
            Ok::<_, MigrationError>(refs_in(&manifest_files(up, id).await?))
        })
        .buffer_unordered(limit);
    maybe_send_boxed!(refs).try_fold(0u64, |total, n| async move { Ok(total + n) }).await
}

pub(crate) async fn check(up: &Upgrade, targets: &[SnapshotId]) -> MigrationResult<()> {
    let limit = usize::from(up.options.concurrency.get());
    let arrays = Semaphore::new(limit);
    // the stream is boxed: its closure over borrowed items makes the caller's
    // future not `Send`
    let checked = stream::iter(targets)
        .map(|id| {
            let arrays = &arrays;
            async move {
                let converted = up.v3.fetch_snapshot_v3(id).await.inject()?;
                compare_snapshot(up, &converted, arrays).await?;
                up.progress.add_snapshots(1);
                Ok::<_, MigrationError>(())
            }
        })
        .buffer_unordered(limit);
    maybe_send_boxed!(checked).try_collect::<()>().await
}

/// Compares the snapshot as Icechunk 2 reads it with `converted`, which carries its id.
pub(super) async fn compare_snapshot(
    up: &Upgrade,
    converted: &SnapshotV3,
    arrays: &Semaphore,
) -> MigrationResult<()> {
    let id = &converted.data.id;
    let session = up.repo.readonly_session(&VersionInfo::SnapshotId(id.clone())).await;
    let session =
        or_missing(up, id, || format!("{SNAPSHOTS_FILE_PATH}/{id}"), session).await?;
    let files = manifest_files(up, id).await?;

    let listed = session.list_nodes(&Path::root()).await.and_then(|nodes| {
        nodes.map(|n| n.map(|n| (n.path.clone(), n))).collect::<Result<_, _>>()
    });
    let old: BTreeMap<Path, NodeSnapshot> = match listed {
        Ok(old) => old,
        Err(err) => return Err(v2_read_error(up, id, None, err).await),
    };
    let mut new = BTreeMap::new();
    for rec in existing_descendants(&up.v3, converted, &Path::root())
        .await
        .map_err(from_session)?
    {
        new.insert(rec.path().or_repo().inject()?, rec);
    }

    let mut pairs = Vec::new();
    for path in old.keys().chain(new.keys()).collect::<BTreeSet<_>>() {
        match (old.get(path), new.get(path)) {
            (Some(node), Some(rec)) => {
                if let Some(meta) = compare_node(id, node, rec)? {
                    pairs.push((node, rec, meta));
                }
            }
            (Some(_), None) => {
                return Err(mismatch(
                    id,
                    path,
                    "the node is missing from the converted snapshot".to_string(),
                ));
            }
            (None, Some(_)) => {
                return Err(mismatch(
                    id,
                    path,
                    "the converted snapshot has a node Icechunk 2 doesn't".to_string(),
                ));
            }
            (None, None) => {}
        }
    }

    let limit = usize::from(up.options.concurrency.get());
    let (session, files) = (&session, &files);
    // the stream is boxed: its closure over borrowed items makes the caller's
    // future not `Send`
    let read = stream::iter(pairs)
        .map(|(node, rec, meta)| async move {
            let _permit = arrays.acquire().await.map_err(|e| other(e.to_string()))?;
            compare_refs(up, session, converted, files, node, rec, meta).await
        })
        .buffer_unordered(limit);
    let read = maybe_send_boxed!(read)
        .try_fold(0u64, |total, n| async move { Ok(total + n) })
        .await?;
    up.progress.add_refs(refs_in(files).saturating_sub(read));
    Ok(())
}

/// Compares everything but the refs. Returns the array metadata of an array.
fn compare_node<'a>(
    snapshot: &SnapshotId,
    node: &NodeSnapshot,
    rec: &'a NodeRecord,
) -> MigrationResult<Option<&'a ArrayMeta>> {
    let differ = |difference: String| mismatch(snapshot, &node.path, difference);
    match (node.id.v2_bytes(), v2_node_id_of(&rec.id)) {
        (Some(old), Some(new)) if old == new => {}
        _ => {
            return Err(differ(format!(
                "the converted node id {} doesn't end with the Icechunk 2 node id {}",
                rec.id, node.id
            )));
        }
    }
    let old_doc = serde_json::from_slice::<serde_json::Value>(&node.user_data);
    let new_doc = serde_json::from_slice::<serde_json::Value>(&rec.zarr_json());
    match (old_doc, new_doc) {
        (Ok(old), Ok(new)) if old == new => {}
        (Ok(_), Ok(_)) => return Err(differ("zarr.json differs".to_string())),
        (Err(e), _) => {
            return Err(differ(format!("the Icechunk 2 zarr.json is not JSON: {e}")));
        }
        (_, Err(e)) => {
            return Err(differ(format!("the converted zarr.json is not JSON: {e}")));
        }
    }
    match (&node.node_data, &rec.body) {
        (NodeData::Group, RecordBody::Group) => Ok(None),
        (NodeData::Array { shape, dimension_names, .. }, RecordBody::Array(meta)) => {
            if *shape != meta.shape {
                return Err(differ(format!(
                    "shapes differ: Icechunk 2 {shape:?}, converted {:?}",
                    meta.shape
                )));
            }
            if *dimension_names != meta.dimension_names {
                return Err(differ(format!(
                    "dimension names differ: Icechunk 2 {dimension_names:?}, converted {:?}",
                    meta.dimension_names
                )));
            }
            Ok(Some(meta))
        }
        (NodeData::Group, RecordBody::Array(_)) => Err(differ(
            "a group in Icechunk 2, an array in the converted snapshot".to_string(),
        )),
        (NodeData::Array { .. }, RecordBody::Group) => Err(differ(
            "an array in Icechunk 2, a group in the converted snapshot".to_string(),
        )),
    }
}

/// Compares the refs of one array. Returns the number of refs read from its
/// manifests.
async fn compare_refs(
    up: &Upgrade,
    session: &Session,
    converted: &SnapshotV3,
    files: &HashMap<ManifestId, ManifestFileInfo>,
    node: &NodeSnapshot,
    rec: &NodeRecord,
    meta: &ArrayMeta,
) -> MigrationResult<u64> {
    let NodeData::Array { shape, manifests, .. } = &node.node_data else {
        return Ok(0);
    };
    let label = node.path.to_string();
    let (mut read, mut reported, mut seen) = (0u64, 0u64, 0u64);
    let mut batch: Vec<(ChunkIndices, ChunkPayload)> = Vec::with_capacity(BATCH);
    for (index, mref) in manifests.iter().enumerate() {
        let size = files.get(&mref.object_id).map(|f| f.size_bytes);
        let manifest =
            fetch_v2_manifest(up, &converted.data.id, &label, &mref.object_id, size)
                .await?;
        for entry in manifest.iter(node.id.clone()).inject()? {
            let (coord, payload) = entry.inject()?;
            read += 1;
            if inside(shape, &coord) && asked(manifests, &coord) == Some(index) {
                batch.push((coord, payload));
            }
            if batch.len() == BATCH {
                seen +=
                    compare_batch(up, session, converted, node, rec, &mut batch).await?;
                up.progress.add_refs(read - reported);
                reported = read;
            }
        }
    }
    if !batch.is_empty() {
        seen += compare_batch(up, session, converted, node, rec, &mut batch).await?;
    }
    up.progress.add_refs(read - reported);

    if matches!(meta.refs, RecordRefs::InTree) {
        // exact from the internal pages, but it also counts keys left outside the grid
        let (lo, hi) = chunk_refs_range(&rec.id);
        let keys = TreeReader::new(Arc::clone(&up.v3), converted)
            .count(TreeSel::ChunkRefs, &lo, Some(&hi))
            .await
            .inject()?;
        if keys == seen {
            return Ok(read);
        }
    }
    let count = existing_chunks(&up.v3, converted, rec.clone())
        .try_fold(0u64, |n, _| async move { Ok::<_, SessionError>(n + 1) })
        .await
        .map_err(from_session)?;
    if count != seen {
        confirm_converted(up, session, converted, node, rec).await?;
    }
    Ok(read)
}

/// Looks the batch up in the converted snapshot and empties it. Returns the number of
/// refs found equal.
async fn compare_batch(
    up: &Upgrade,
    session: &Session,
    converted: &SnapshotV3,
    node: &NodeSnapshot,
    rec: &NodeRecord,
    batch: &mut Vec<(ChunkIndices, ChunkPayload)>,
) -> MigrationResult<u64> {
    let coords: Vec<&ChunkIndices> = batch.iter().map(|(c, _)| c).collect();
    let found = existing_chunk_refs(&up.v3, converted, rec, &coords)
        .await
        .map_err(from_session)?;
    let mut equal = 0;
    for ((coord, old), new) in batch.drain(..).zip(found) {
        if new.as_ref() == Some(&old) {
            equal += 1;
            continue;
        }
        let point = match session.get_chunk_ref(&node.path, &coord).await {
            Ok(point) => point,
            Err(err) => {
                return Err(v2_read_error(up, &converted.data.id, Some(node), err).await);
            }
        };
        if point.as_ref() != Some(&old) {
            // hidden from Icechunk 2 readers
            continue;
        }
        let difference = match new {
            None => format!("chunk {:?} is missing from the converted snapshot", coord.0),
            Some(new) => format!(
                "chunk {:?} differs: Icechunk 2 has {old:?}, the converted snapshot {new:?}",
                coord.0
            ),
        };
        return Err(mismatch(&converted.data.id, &node.path, difference));
    }
    Ok(equal)
}

/// Every ref a reader of the converted snapshot sees in this array must be what the
/// Icechunk 2 point read returns.
async fn confirm_converted(
    up: &Upgrade,
    session: &Session,
    converted: &SnapshotV3,
    node: &NodeSnapshot,
    rec: &NodeRecord,
) -> MigrationResult<()> {
    let mut refs = pin!(existing_chunks(&up.v3, converted, rec.clone()));
    let mut batch = Vec::with_capacity(BATCH);
    loop {
        let next = refs.try_next().await.map_err(from_session)?;
        let done = next.is_none();
        batch.extend(next);
        if batch.len() == BATCH || (done && !batch.is_empty()) {
            let coords: Vec<ChunkIndices> =
                batch.iter().map(|(c, _)| c.clone()).collect();
            let points = match session.get_chunk_refs(&node.path, &coords).await {
                Ok(points) => points,
                Err(err) => {
                    return Err(
                        v2_read_error(up, &converted.data.id, Some(node), err).await
                    );
                }
            };
            for ((coord, new), point) in batch.drain(..).zip(points) {
                let difference = match point {
                    Some(old) if old == new => continue,
                    Some(old) => format!(
                        "chunk {:?} differs: Icechunk 2 readers see {old:?}, the converted snapshot has {new:?}",
                        coord.0
                    ),
                    None => format!(
                        "chunk {:?} is only in the converted snapshot: no Icechunk 2 reader sees it",
                        coord.0
                    ),
                };
                return Err(mismatch(&converted.data.id, &node.path, difference));
            }
        }
        if done {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{pin::pin, sync::Arc};

    use bytes::Bytes;
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;
    use serde_json::json;
    use tokio::sync::Semaphore;

    use super::{check, check_targets, check_work, compare_snapshot};
    use crate::{
        Repository, RepositoryConfig,
        config::Ic3Config,
        format::{
            ChunkIndices, MANIFESTS_FILE_PATH, Path, SnapshotId,
            format_constants::SpecVersionBin,
            manifest::{ChunkPayload, VirtualChunkLocation, VirtualChunkRef},
            snapshot::ArrayShape,
            v3::{
                fields::split_doc,
                keys::{chunk_refs_key, chunk_refs_range, node_key},
                page::{LeafEntries, SnapshotData},
                record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
            },
        },
        ic3::{
            pack::{TreePolicy, build_tree},
            read::existing_record,
            snapshot::{SnapshotV3, TreeSel},
            tree::TreeReader,
        },
        migrations::{
            MigrationErrorKind,
            v2_to_v3::{
                CheckScope, Generations, Upgrade, UpgradeOptions,
                convert::convert_pending, history::History, plan::survey,
                progress::Phase,
            },
        },
        new_in_memory_storage,
        session::Session,
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn p(path: &str) -> Path {
        Path::new(path).expect("a valid path")
    }

    fn grid(lens: &[u64]) -> ArrayShape {
        ArrayShape::new(lens.iter().map(|&n| (n, n as u32))).expect("a shape")
    }

    fn group(attrs: &serde_json::Value) -> Bytes {
        serde_json::to_vec(
            &json!({"zarr_format": 3, "node_type": "group", "attributes": attrs}),
        )
        .expect("JSON")
        .into()
    }

    fn array(lens: &[u64], attrs: &serde_json::Value) -> Bytes {
        serde_json::to_vec(&json!({
            "zarr_format": 3, "node_type": "array", "shape": lens, "data_type": "int32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, 1]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": attrs,
        }))
        .expect("JSON")
        .into()
    }

    async fn write(
        session: &mut Session,
        path: &str,
        c: [u32; 2],
        data: Bytes,
    ) -> TestResult {
        let coords = ChunkIndices(c.to_vec());
        let payload = session.get_chunk_writer(&p(path), &coords)?(data).await?;
        session.set_chunk_ref(p(path), coords, Some(payload)).await?;
        Ok(())
    }

    fn meta(rec: &NodeRecord) -> &ArrayMeta {
        match &rec.body {
            RecordBody::Array(meta) => meta,
            RecordBody::Group => panic!("{:?} is a group", rec.key),
        }
    }

    /// An Icechunk 2 repository. `/g` is a group, `/small` a 2×2 array, `/big` an 8×8
    /// array with rows 0 to 6 written with native, inline and virtual chunks. Returns
    /// `main`'s tip.
    async fn written() -> TestResult<(Repository, SnapshotId)> {
        let storage = new_in_memory_storage().await?;
        let ic3 = Ic3Config {
            in_record_refs_max_bytes: Some(256),
            chunk_refs_leaf_target_bytes: Some(1 << 10),
            internal_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(1 << 10),
            ..Ic3Config::default()
        };
        let repo = Repository::create(storage)
            .spec_version(SpecVersionBin::V2)
            .config(RepositoryConfig { ic3: Some(ic3), ..RepositoryConfig::default() })
            .execute()
            .await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group(&json!({}))).await?;
        session.add_group(p("/g"), group(&json!({"a": 1}))).await?;
        session
            .add_array(p("/small"), grid(&[2, 2]), None, array(&[2, 2], &json!({})))
            .await?;
        session
            .add_array(p("/big"), grid(&[8, 8]), None, array(&[8, 8], &json!({})))
            .await?;
        for i in 0..2u32 {
            for j in 0..2u32 {
                write(
                    &mut session,
                    "/small",
                    [i, j],
                    Bytes::from(vec![(i * 2 + j) as u8; 600]),
                )
                .await?;
            }
        }
        let location = VirtualChunkLocation::from_url("s3://bucket/data/file.nc")?;
        for i in 0..7u32 {
            for j in 0..8u32 {
                let n = i * 8 + j;
                match n % 3 {
                    0 => {
                        write(
                            &mut session,
                            "/big",
                            [i, j],
                            Bytes::from(vec![n as u8; 600]),
                        )
                        .await?;
                    }
                    1 => {
                        write(
                            &mut session,
                            "/big",
                            [i, j],
                            Bytes::from(format!("inline {n}")),
                        )
                        .await?;
                    }
                    _ => {
                        let r = ChunkPayload::Virtual(VirtualChunkRef {
                            location: location.clone(),
                            offset: u64::from(n) * 1000,
                            length: 1000,
                            checksum: None,
                        });
                        session
                            .set_chunk_ref(p("/big"), ChunkIndices(vec![i, j]), Some(r))
                            .await?;
                    }
                }
            }
        }
        let tip = session.commit("data").execute().await?;
        Ok((repo, tip))
    }

    /// Converts every snapshot of `repo`, without the switch.
    async fn convert(repo: Repository) -> TestResult<Upgrade> {
        let up = Upgrade::new(repo, UpgradeOptions::new(false));
        let history = History::read(&up).await?;
        let mut generations = Generations::new();
        let survey = survey(&up, &history, &mut generations).await?;
        convert_pending(&up, &history, &survey, &mut generations).await?;
        Ok(up)
    }

    /// [`written`], converted: `/small` has its refs in its record, `/big` in the
    /// chunk-refs tree. Returns the converted snapshot of `main`'s tip.
    async fn converted() -> TestResult<(Upgrade, Arc<SnapshotV3>)> {
        let (repo, tip) = written().await?;
        let up = convert(repo).await?;
        let snap = up.v3.fetch_snapshot_v3(&tip).await?;
        let small = existing_record(&up.v3, &snap, &p("/small")).await?.expect("/small");
        let big = existing_record(&up.v3, &snap, &p("/big")).await?.expect("/big");
        assert!(
            !matches!(meta(&small).refs, RecordRefs::InTree),
            "/small has its refs in its record"
        );
        assert!(
            matches!(meta(&big).refs, RecordRefs::InTree),
            "/big has its refs in the tree"
        );
        Ok((up, snap))
    }

    /// `snap` with its node records and chunk refs edited and its two trees built
    /// again. The snapshot object is not written: `compare_snapshot` takes it as is.
    async fn damaged(
        up: &Upgrade,
        snap: &SnapshotV3,
        edit_records: impl FnOnce(&mut Vec<NodeRecord>),
        edit_refs: impl FnOnce(&mut Vec<(Vec<u8>, ChunkPayload)>),
    ) -> TestResult<SnapshotV3> {
        let reader = TreeReader::new(Arc::clone(&up.v3), snap);
        let mut records = Vec::new();
        let mut leaves = pin!(reader.scan(TreeSel::Nodes, Vec::new(), None));
        while let Some((leaf, range)) = leaves.try_next().await? {
            for i in range {
                records.push(leaf.node_record(i)?);
            }
        }
        let mut refs = Vec::new();
        let mut leaves = pin!(reader.scan(TreeSel::ChunkRefs, Vec::new(), None));
        while let Some((leaf, range)) = leaves.try_next().await? {
            refs.extend(leaf.chunk_refs_in(range)?);
        }
        edit_records(&mut records);
        edit_refs(&mut refs);
        records.sort_by(|a, b| a.key.cmp(&b.key));
        refs.sort_by(|a, b| a.0.cmp(&b.0));
        let cfg = up.v3.ic3_config();
        let nodes = build_tree(
            &up.v3,
            TreeSel::Nodes,
            LeafEntries::Node(records),
            &TreePolicy::for_tree(cfg, TreeSel::Nodes),
        )
        .await?;
        let chunk_refs = build_tree(
            &up.v3,
            TreeSel::ChunkRefs,
            LeafEntries::ChunkRefs(refs),
            &TreePolicy::for_tree(cfg, TreeSel::ChunkRefs),
        )
        .await?;
        Ok(SnapshotV3::new(SnapshotData { nodes, chunk_refs, ..snap.data.clone() })?)
    }

    /// The path and the difference `compare_snapshot` reports for `snap`.
    async fn difference(up: &Upgrade, snap: &SnapshotV3) -> TestResult<(String, String)> {
        let err = compare_snapshot(up, snap, &Semaphore::new(4))
            .await
            .expect_err("a difference");
        match err.kind {
            MigrationErrorKind::CheckMismatch { snapshot, path, difference } => {
                assert_eq!(snapshot, snap.data.id);
                Ok((path, difference))
            }
            other => panic!("not a check mismatch: {other}"),
        }
    }

    async fn record(
        up: &Upgrade,
        snap: &SnapshotV3,
        path: &str,
    ) -> TestResult<NodeRecord> {
        Ok(existing_record(&up.v3, snap, &p(path)).await?.expect(path))
    }

    fn key(rec: &NodeRecord, c: &[u32]) -> Vec<u8> {
        chunk_refs_key(&rec.id, c, meta(rec).key_order.as_deref()).expect("a key")
    }

    fn at_path<'a>(records: &'a mut [NodeRecord], path: &str) -> &'a mut NodeRecord {
        records.iter_mut().find(|r| r.path().ok() == Some(p(path))).expect(path)
    }

    #[tokio_test]
    async fn a_converted_repository_passes() -> TestResult {
        let (up, _) = converted().await?;
        let history = History::read(&up).await?;
        let all = check_targets(&history, CheckScope::All)?;
        assert_eq!(all.len(), 2);
        assert_eq!(check_targets(&history, CheckScope::Tips)?, history.tips()?);
        assert!(check_targets(&history, CheckScope::None)?.is_empty());

        let work = check_work(&up, &all).await?;
        // 4 refs of /small and 56 of /big, in the tip's manifests; none in the initial snapshot
        assert_eq!(work, 60);
        up.progress.start_phase(Phase::Check, all.len() as u64, work);
        check(&up, &all).await?;
        let now = up.progress.now();
        assert_eq!((now.snapshots_done, now.refs_done), (2, 60));
        Ok(())
    }

    #[tokio_test]
    async fn a_changed_ref_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let big = record(&up, &snap, "/big").await?;
        let k = key(&big, &[0, 1]);
        let bad = damaged(
            &up,
            &snap,
            |_| {},
            |refs| {
                let entry =
                    refs.iter_mut().find(|(key, _)| *key == k).expect("ref [0, 1]");
                entry.1 = ChunkPayload::Inline(Bytes::from_static(b"other"));
            },
        )
        .await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/big");
        assert!(
            difference.contains("[0, 1]") && difference.contains("differs"),
            "{difference}"
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_changed_ref_in_a_record_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let bad = damaged(
            &up,
            &snap,
            |records| {
                let RecordBody::Array(meta) = &mut at_path(records, "/small").body else {
                    panic!("/small is an array")
                };
                let other = ChunkPayload::Inline(Bytes::from_static(b"other"));
                match &mut meta.refs {
                    RecordRefs::Dense(refs) => refs[0] = other,
                    RecordRefs::Sparse(refs) => refs[0].1 = other,
                    RecordRefs::InTree => panic!("/small has its refs in its record"),
                }
            },
            |_| {},
        )
        .await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/small");
        assert!(difference.contains("differs"), "{difference}");
        Ok(())
    }

    #[tokio_test]
    async fn a_missing_ref_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let big = record(&up, &snap, "/big").await?;
        let k = key(&big, &[3, 3]);
        let bad =
            damaged(&up, &snap, |_| {}, |refs| refs.retain(|(key, _)| *key != k)).await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/big");
        assert!(
            difference.contains("[3, 3]") && difference.contains("missing"),
            "{difference}"
        );
        Ok(())
    }

    #[tokio_test]
    async fn an_extra_ref_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let big = record(&up, &snap, "/big").await?;
        // row 7 was never written
        let k = key(&big, &[7, 2]);
        let bad = damaged(
            &up,
            &snap,
            |_| {},
            |refs| {
                refs.push((k, ChunkPayload::Inline(Bytes::from_static(b"extra"))));
            },
        )
        .await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/big");
        assert!(
            difference.contains("[7, 2]") && difference.contains("only"),
            "{difference}"
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_changed_attribute_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let bad = damaged(
            &up,
            &snap,
            |records| {
                let rec = at_path(records, "/g");
                let mut doc: serde_json::Value =
                    serde_json::from_slice(&rec.zarr_json()).expect("JSON");
                doc["attributes"]["a"] = json!(2);
                rec.doc =
                    split_doc(&serde_json::to_vec(&doc).expect("JSON")).expect("a doc");
            },
            |_| {},
        )
        .await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/g");
        assert!(difference.contains("zarr.json"), "{difference}");
        Ok(())
    }

    #[tokio_test]
    async fn a_wrong_shape_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let bad = damaged(
            &up,
            &snap,
            |records| {
                let RecordBody::Array(meta) = &mut at_path(records, "/big").body else {
                    panic!("/big is an array")
                };
                meta.shape = grid(&[8, 9]);
            },
            |_| {},
        )
        .await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/big");
        assert!(difference.contains("shape"), "{difference}");
        Ok(())
    }

    #[tokio_test]
    async fn a_missing_node_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let bad = damaged(
            &up,
            &snap,
            |records| {
                records.retain(|r| r.path().ok() != Some(p("/g")));
            },
            |_| {},
        )
        .await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/g");
        assert!(difference.contains("missing"), "{difference}");
        Ok(())
    }

    #[tokio_test]
    async fn the_snapshot_id_names_the_snapshot() -> TestResult {
        let (up, snap) = converted().await?;
        let bad = damaged(
            &up,
            &snap,
            |records| {
                records.retain(|r| r.path().ok() != Some(p("/g")));
            },
            |_| {},
        )
        .await?;
        let err = compare_snapshot(&up, &bad, &Semaphore::new(1))
            .await
            .expect_err("a difference");
        let text = err.to_string();
        assert!(text.contains(&snap.data.id.to_string()), "{text}");
        assert!(text.contains("`/g`"), "{text}");
        Ok(())
    }

    #[tokio_test]
    async fn refs_left_outside_a_shrunk_array_pass() -> TestResult {
        let (repo, _) = written().await?;
        let mut session = repo.writable_session("main").await?;
        session
            .update_array(&p("/big"), grid(&[4, 8]), None, array(&[4, 8], &json!({})))
            .await?;
        let tip = session.commit("shrink").execute().await?;
        let up = convert(repo).await?;
        let history = History::read(&up).await?;
        let all = check_targets(&history, CheckScope::All)?;
        assert_eq!(all.len(), 3);
        let work = check_work(&up, &all).await?;
        up.progress.start_phase(Phase::Check, all.len() as u64, work);
        check(&up, &all).await?;

        // Neither side keeps refs outside the shape after a shrink: add some to the
        // converted snapshot, which a reader of it doesn't see.
        let snap = up.v3.fetch_snapshot_v3(&tip).await?;
        let big = record(&up, &snap, "/big").await?;
        assert!(
            matches!(meta(&big).refs, RecordRefs::InTree),
            "/big has its refs in the tree"
        );
        let outside = [key(&big, &[5, 0]), key(&big, &[6, 7])];
        let kept = damaged(
            &up,
            &snap,
            |_| {},
            |refs| {
                refs.extend(
                    outside
                        .into_iter()
                        .map(|k| (k, ChunkPayload::Inline(Bytes::from_static(b"left")))),
                );
            },
        )
        .await?;
        let (lo, hi) = chunk_refs_range(&big.id);
        let keys = TreeReader::new(Arc::clone(&up.v3), &kept)
            .count(TreeSel::ChunkRefs, &lo, Some(&hi))
            .await?;
        assert_eq!(keys, 34, "4 rows of 8 and the 2 keys outside");
        compare_snapshot(&up, &kept, &Semaphore::new(4)).await?;
        Ok(())
    }

    #[tokio_test]
    async fn a_missing_icechunk_2_manifest_is_named() -> TestResult {
        let (repo, tip) = written().await?;
        let storage = Arc::clone(repo.storage());
        let up = convert(repo).await?;
        let file = up
            .v2
            .fetch_snapshot(&tip)
            .await?
            .manifest_files()
            .next()
            .ok_or("no manifest")??;
        storage
            .delete_batch(
                &up.repo.storage_context(),
                MANIFESTS_FILE_PATH,
                vec![(file.id.to_string(), 0)],
            )
            .await?;
        // a fresh asset manager: the conversion's cache holds the manifest
        let up = Upgrade::new(
            Repository::open(storage).execute().await?,
            UpgradeOptions::new(false),
        );
        let err =
            check(&up, std::slice::from_ref(&tip)).await.expect_err("a missing manifest");
        match err.kind {
            MigrationErrorKind::MissingObject {
                snapshot,
                object,
                listed,
                repo_replaced: false,
            } => {
                assert_eq!(snapshot, tip);
                assert_eq!(object, format!("{MANIFESTS_FILE_PATH}/{}", file.id));
                assert!(listed);
            }
            other => panic!("not a missing object: {other}"),
        }
        Ok(())
    }

    #[tokio_test]
    async fn an_extra_node_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let bad = damaged(
            &up,
            &snap,
            |records| {
                let mut extra = at_path(records, "/g").clone();
                extra.key = node_key(&p("/h"));
                extra.id.0[15] ^= 1;
                records.push(extra);
            },
            |_| {},
        )
        .await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/h");
        assert!(difference.contains("Icechunk 2 doesn't"), "{difference}");
        Ok(())
    }

    #[tokio_test]
    async fn a_wrong_node_id_is_caught() -> TestResult {
        let (up, snap) = converted().await?;
        let bad =
            damaged(&up, &snap, |records| at_path(records, "/g").id.0[15] ^= 1, |_| {})
                .await?;
        let (path, difference) = difference(&up, &bad).await?;
        assert_eq!(path, "/g");
        assert!(difference.contains("node id"), "{difference}");
        Ok(())
    }
}
