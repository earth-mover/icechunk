//! Bulk builds of the chunk refs of arrays whose refs start empty: their puts arrive
//! in key order, are packed into leaves on blocking threads, many at once, and join
//! the chunk-refs tree as one run per array.

use std::{collections::VecDeque, sync::Arc};

use futures::{StreamExt as _, stream};
use icechunk_types::error::ICResultCtxExt as _;
use tokio::sync::{Semaphore, mpsc::UnboundedSender};

use super::{
    Upgrade, other,
    refs::{GroupRefs, RefChange},
};
use crate::{
    asset_manager::AssetManager,
    format::{
        NodeId,
        manifest::ChunkPayload,
        v3::{keys::chunk_refs_key, page::ChildRef},
    },
    ic3::{
        V3ResultExt as _,
        convert::pack_refs,
        malformed,
        pack::{ClosePolicy, Totals, upload_all},
        pages::PageDir,
    },
    migrations::{MigrationError, MigrationResult},
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    rt::{self, JoinError, JoinHandle},
};

/// Packing jobs of one group in flight.
const JOBS_PER_GROUP: usize = 2;
/// Memory a held ref takes, roughly, to budget the buffers of a group.
const REF_BYTES: u64 = 256;

pub(crate) type Puts = Vec<(Vec<u32>, ChunkPayload)>;

pub(crate) enum Source {
    /// Computed ahead, in coordinate order.
    Ready(Vec<RefChange>),
    /// Groups whose puts ascend across groups, read now.
    Read(Vec<GroupRefs>),
}

pub(crate) struct BulkArray {
    /// Where the writer expects it.
    pub(crate) slot: usize,
    pub(crate) id: NodeId,
    pub(crate) key_order: Option<Vec<u8>>,
    pub(crate) source: Source,
}

pub(crate) enum Built {
    /// At least `chunk` puts, in leaves.
    Leaves(Vec<ChildRef>),
    /// Fewer: for the writer to place. `changed`: some change was read, maybe only
    /// deletes of refs the array doesn't have.
    Small { puts: Puts, changed: bool },
}

/// Whether coordinate order is key order.
pub(crate) fn row_major(key_order: Option<&[u8]>) -> bool {
    key_order.is_none_or(|o| o.iter().enumerate().all(|(i, &d)| usize::from(d) == i))
}

/// Uploaded leaves of consecutive refs, with the first and last key.
struct Leaves {
    leaves: Vec<ChildRef>,
    first_key: Vec<u8>,
    last_key: Vec<u8>,
}

enum Unit {
    Pack(Puts),
    Group(Box<GroupRefs>),
}

enum Part {
    Packed(Leaves),
    Unpacked { puts: Puts, changed: bool },
}

struct Assembly {
    slot: usize,
    id: NodeId,
    key_order: Option<Vec<u8>>,
    /// In key order, as they arrive.
    parts: Vec<Option<Part>>,
    left: usize,
}

/// Builds `arrays`, sending each to `out` once built, in no particular order.
/// `chunk`: refs per packing job, at least that many and under twice as many.
/// `cores`: groups read at once, and packing jobs at once.
pub(crate) async fn build(
    up: &Upgrade,
    arrays: Vec<BulkArray>,
    chunk: usize,
    policy: ClosePolicy,
    cores: usize,
    out: UnboundedSender<(usize, Built)>,
) -> MigrationResult<()> {
    let chunk = chunk.max(1);
    let cores = cores.max(1);
    let packer =
        Packer { am: Arc::clone(&up.v3), policy, cores: Arc::new(Semaphore::new(cores)) };
    let packer = &packer;
    let mut assemblies: Vec<Option<Assembly>> = Vec::with_capacity(arrays.len());
    let mut units: Vec<(usize, usize, Unit)> = Vec::new();
    for array in arrays {
        let BulkArray { slot, id, key_order, source } = array;
        let a = assemblies.len();
        let array_units: Vec<Unit> = match source {
            Source::Ready(changes) => {
                let changed = !changes.is_empty();
                let puts: Puts =
                    changes.into_iter().filter_map(|(c, p)| p.map(|p| (c, p))).collect();
                if puts.len() < chunk {
                    send(&out, slot, Built::Small { puts, changed })?;
                    assemblies.push(None);
                    continue;
                }
                let puts = in_key_order(&id, key_order.as_deref(), puts)?;
                split(puts, chunk).into_iter().map(Unit::Pack).collect()
            }
            Source::Read(groups) => {
                groups.into_iter().map(|g| Unit::Group(Box::new(g))).collect()
            }
        };
        let n = array_units.len();
        units.extend(array_units.into_iter().enumerate().map(|(i, u)| (a, i, u)));
        if n == 0 {
            send(&out, slot, Built::Small { puts: Vec::new(), changed: false })?;
            assemblies.push(None);
            continue;
        }
        assemblies.push(Some(Assembly {
            slot,
            id,
            key_order,
            parts: (0..n).map(|_| None).collect(),
            left: n,
        }));
    }
    let jobs: Vec<_> = units
        .into_iter()
        .map(|(a, i, unit)| {
            let asm = assemblies[a].as_ref();
            let (id, key_order) =
                (asm.map(|x| x.id.clone()), asm.map(|x| x.key_order.clone()));
            async move {
                let (Some(id), Some(key_order)) = (id, key_order) else {
                    return Err(other("a bulk unit of no array".to_string()));
                };
                let part = run_unit(up, id, key_order, unit, chunk, packer).await?;
                Ok::<_, MigrationError>((a, i, part))
            }
        })
        .collect();
    let mut running = stream::iter(jobs).buffer_unordered(cores);
    while let Some(done) = running.next().await {
        let (a, i, part) = done?;
        let asm = assemblies[a]
            .as_mut()
            .ok_or_else(|| other("a bulk part of an array built already".to_string()))?;
        asm.parts[i] = Some(part);
        asm.left -= 1;
        if asm.left == 0
            && let Some(asm) = assemblies[a].take()
        {
            let slot = asm.slot;
            send(&out, slot, assemble(asm, packer).await?)?;
        }
    }
    Ok(())
}

fn send(
    out: &UnboundedSender<(usize, Built)>,
    slot: usize,
    built: Built,
) -> MigrationResult<()> {
    out.send((slot, built))
        .map_err(|_| other("the converted snapshot's writer stopped".to_string()))
}

/// `puts` in coordinate order, sorted into key order.
fn in_key_order(
    id: &NodeId,
    key_order: Option<&[u8]>,
    puts: Puts,
) -> MigrationResult<Puts> {
    if row_major(key_order) {
        return Ok(puts);
    }
    let mut keyed = puts
        .into_iter()
        .map(|(c, p)| Ok((chunk_refs_key(id, &c, key_order)?, (c, p))))
        .collect::<Result<Vec<_>, _>>()
        .or_repo()
        .inject()?;
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(keyed.into_iter().map(|(_, put)| put).collect())
}

/// `puts`, at least `chunk` of them, in pieces of at least `chunk` and under twice
/// as many.
fn split(puts: Puts, chunk: usize) -> Vec<Puts> {
    let pieces = (puts.len() / chunk).max(1);
    let mut rest = puts.len();
    let mut it = puts.into_iter();
    (0..pieces)
        .map(|k| {
            let take = if k + 1 == pieces { rest } else { chunk };
            rest -= take;
            it.by_ref().take(take).collect()
        })
        .collect()
}

async fn run_unit(
    up: &Upgrade,
    id: NodeId,
    key_order: Option<Vec<u8>>,
    unit: Unit,
    chunk: usize,
    packer: &Packer,
) -> MigrationResult<Part> {
    match unit {
        Unit::Pack(puts) => {
            let leaves =
                packer.clone().pack_upload(id, key_order, puts).await.inject()?;
            Ok(Part::Packed(leaves))
        }
        Unit::Group(group) => read_group(up, id, key_order, *group, chunk, packer).await,
    }
}

/// Packs a group's puts by `chunk` while it reads them; fewer than `chunk` in all
/// stay unpacked.
async fn read_group(
    up: &Upgrade,
    id: NodeId,
    key_order: Option<Vec<u8>>,
    mut group: GroupRefs,
    chunk: usize,
    packer: &Packer,
) -> MigrationResult<Part> {
    let buffers = 3 * chunk as u64 * REF_BYTES;
    let _memory = up.read_ahead(group.cost().saturating_add(buffers)).await?;
    let mut jobs = Jobs::default();
    let mut packed = Vec::new();
    let (mut buf, mut changed, mut counted): (Puts, bool, u64) = (Vec::new(), false, 0);
    let spawn = |jobs: &mut Jobs, puts: Puts| {
        let job = packer.clone().pack_upload(id.clone(), key_order.clone(), puts);
        jobs.0.push_back(rt::spawn(job));
    };
    while let Some(slice) = group.next_slice(up).await? {
        up.progress.add_refs(group.read - counted);
        counted = group.read;
        changed = true;
        buf.extend(slice.into_iter().filter_map(|(c, p)| p.map(|p| (c, p))));
        while buf.len() >= 2 * chunk {
            let rest = buf.split_off(chunk);
            spawn(&mut jobs, std::mem::replace(&mut buf, rest));
            while jobs.0.len() > JOBS_PER_GROUP {
                packed.push(jobs.next().await?);
            }
        }
    }
    up.progress.add_refs(group.read - counted);
    if jobs.0.is_empty() && packed.is_empty() && buf.len() < chunk {
        return Ok(Part::Unpacked { puts: buf, changed });
    }
    if !buf.is_empty() {
        spawn(&mut jobs, buf);
    }
    while !jobs.0.is_empty() {
        packed.push(jobs.next().await?);
    }
    Ok(Part::Packed(joined(packed)?))
}

/// Leaves of consecutive refs, joined; their keys must ascend across them.
fn joined(parts: Vec<Leaves>) -> MigrationResult<Leaves> {
    let mut parts = parts.into_iter();
    let Some(mut all) = parts.next() else {
        return Err(other("no leaves to join".to_string()));
    };
    for next in parts {
        if next.first_key <= all.last_key {
            return Err(malformed(format!(
                "chunk refs out of key order at {:?}",
                next.first_key
            )))
            .inject();
        }
        all.leaves.extend(next.leaves);
        all.last_key = next.last_key;
    }
    Ok(all)
}

/// The array's leaves; its puts, if all its parts stayed unpacked.
async fn assemble(asm: Assembly, packer: &Packer) -> MigrationResult<Built> {
    let Assembly { id, key_order, parts, .. } = asm;
    let parts = parts
        .into_iter()
        .map(|p| p.ok_or_else(|| other("a bulk part missing".to_string())))
        .collect::<MigrationResult<Vec<Part>>>()?;
    if parts.iter().all(|p| matches!(p, Part::Unpacked { .. })) {
        let (mut all, mut any) = (Vec::new(), false);
        for part in parts {
            if let Part::Unpacked { puts, changed } = part {
                all.extend(puts);
                any |= changed;
            }
        }
        return Ok(Built::Small { puts: all, changed: any });
    }
    let mut leaves = Vec::with_capacity(parts.len());
    for part in parts {
        match part {
            Part::Packed(l) => leaves.push(l),
            Part::Unpacked { puts, .. } if puts.is_empty() => {}
            Part::Unpacked { puts, .. } => {
                let job = packer.clone().pack_upload(id.clone(), key_order.clone(), puts);
                leaves.push(job.await.inject()?);
            }
        }
    }
    Ok(Built::Leaves(joined(leaves)?.leaves))
}

/// Packs and uploads leaves; packing jobs wait for a core before they take a blocking
/// thread, so jobs waiting don't hold threads.
#[derive(Clone)]
struct Packer {
    am: Arc<AssetManager>,
    policy: ClosePolicy,
    cores: Arc<Semaphore>,
}

impl Packer {
    async fn pack_upload(
        self,
        id: NodeId,
        key_order: Option<Vec<u8>>,
        puts: Puts,
    ) -> RepositoryResult<Leaves> {
        let Packer { am, policy, cores } = self;
        let packed = {
            let _core = cores.acquire_owned().await.map_err(|e| {
                RepositoryError::capture(RepositoryErrorKind::Other(format!(
                    "packing cores: {e}"
                )))
            })?;
            am.run_blocking(move || pack_refs(&id, key_order.as_deref(), puts, policy))
                .await?
        };
        let pages = stream::iter(packed.pages);
        let leaves =
            upload_all(&am, PageDir::ChunkRefs, pages, &mut Totals::default()).await?;
        Ok(Leaves { leaves, first_key: packed.first_key, last_key: packed.last_key })
    }
}

/// Packing jobs in order; the ones left are aborted when dropped.
#[derive(Default)]
struct Jobs(VecDeque<JoinHandle<RepositoryResult<Leaves>>>);

impl Jobs {
    async fn next(&mut self) -> MigrationResult<Leaves> {
        let job =
            self.0.pop_front().ok_or_else(|| other("no packing job".to_string()))?;
        job.await.map_err(join_error)?.inject()
    }
}

impl Drop for Jobs {
    fn drop(&mut self) {
        for job in &self.0 {
            job.abort();
        }
    }
}

fn join_error(e: JoinError) -> MigrationError {
    MigrationError::capture(RepositoryErrorKind::ConcurrencyError(e).into())
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use chrono::Utc;
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;
    use tokio::sync::mpsc;

    use super::{Built, BulkArray, Puts, Source, build, row_major, split};
    use crate::{
        RepositoryConfig,
        format::{
            NodeId, Path, SnapshotId,
            snapshot::SnapshotProperties,
            v3::{
                fields::split_doc,
                ids::converted_node_id,
                record::{ArrayMeta, RecordBody, RecordRefs},
            },
        },
        ic3::{
            convert::{ConvertWriter, ConvertedInfo},
            pack::TreePolicy,
            read::{existing_chunks, existing_record},
            snapshot::{SnapshotV3, TreeSel},
        },
        migrations::v2_to_v3::{
            Upgrade,
            history::fixtures::{TestResult, inline, shape, upgrade, v2_repo},
        },
        new_in_memory_storage,
    };

    fn info(parent: &SnapshotV3) -> ConvertedInfo {
        ConvertedInfo {
            id: SnapshotId::random(),
            parent_id: Some(parent.id().clone()),
            generation: parent.data.generation + 1,
            flushed_at: Utc::now(),
            message: "converted".to_string(),
            metadata: SnapshotProperties::default(),
        }
    }

    async fn built(
        up: &Upgrade,
        id: &NodeId,
        key_order: Option<Vec<u8>>,
        puts: Puts,
        chunk: usize,
    ) -> TestResult<Built> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let changes = puts.into_iter().map(|(c, p)| (c, Some(p))).collect();
        let array = BulkArray {
            slot: 7,
            id: id.clone(),
            key_order,
            source: Source::Ready(changes),
        };
        let policy =
            TreePolicy::for_tree(up.repo.config().ic3(), TreeSel::ChunkRefs).leaf;
        build(up, vec![array], chunk, policy, 4, tx).await?;
        let (slot, built) = rx.recv().await.ok_or("nothing built")?;
        assert_eq!(slot, 7);
        assert!(rx.recv().await.is_none());
        Ok(built)
    }

    #[test]
    fn pieces_hold_a_chunk_and_under_two() {
        for n in [6, 11, 12, 13, 40] {
            let puts: Puts = (0..n).map(|i| (vec![i], inline(i))).collect();
            let pieces = split(puts.clone(), 6);
            assert!(pieces.iter().all(|p| (6..12).contains(&p.len())), "{n}");
            assert_eq!(pieces.concat(), puts);
        }
    }

    #[test]
    fn coordinate_order_is_key_order_without_a_permutation() {
        assert!(row_major(None));
        assert!(row_major(Some(&[0, 1, 2])));
        assert!(!row_major(Some(&[1, 0])));
    }

    #[tokio_test]
    async fn an_array_with_a_key_order_is_built_in_key_order() -> TestResult {
        let ic3 = crate::config::Ic3Config {
            chunk_refs_leaf_target_bytes: Some(256),
            root_budget_bytes: Some(128),
            ..Default::default()
        };
        let config = RepositoryConfig { ic3: Some(ic3), ..Default::default() };
        let up = upgrade(v2_repo(new_in_memory_storage().await?, config).await?);
        let doc = || split_doc(br#"{"zarr_format":3,"node_type":"array"}"#);
        let path = Path::new("/a")?;
        let id = converted_node_id(0, [1; 8])?;
        let order = Some(vec![1u8, 0]);

        // The parent holds the array with its key order and no refs.
        let base = Arc::new(SnapshotV3::new(SnapshotV3::initial())?);
        let mut w = ConvertWriter::new(
            Arc::clone(&up.v3),
            up.repo.config(),
            Arc::clone(&base),
            info(&base),
        )?;
        let empty = ArrayMeta {
            shape: shape(&[20, 30]),
            dimension_names: None,
            key_order: order.clone(),
            refs_stamp: None,
            refs: RecordRefs::Sparse(Vec::new()),
        };
        w.array(path.clone(), id.clone(), doc()?, shape(&[20, 30]), None, Some(empty))
            .finish()
            .await?;
        let s1 = Arc::new(SnapshotV3::new(w.finish().await?)?);
        let old = existing_record(&up.v3, &s1, &path).await?.ok_or("no record")?;
        let RecordBody::Array(old) = old.body else { return Err("a group".into()) };
        assert_eq!(old.key_order, order);

        // Puts in coordinate order, which is not key order.
        let puts: Puts = (0..20u32)
            .flat_map(|r| (0..30u32).map(move |c| (vec![r, c], inline(r * 100 + c))))
            .collect();
        let Built::Leaves(leaves) =
            built(&up, &id, order.clone(), puts.clone(), 50).await?
        else {
            return Err("not built into leaves".into());
        };
        assert!(leaves.len() > 1);
        let mut w = ConvertWriter::new(
            Arc::clone(&up.v3),
            up.repo.config(),
            Arc::clone(&s1),
            info(&s1),
        )?;
        w.put_built_array(
            &path,
            id,
            doc()?,
            shape(&[20, 30]),
            None,
            order.clone(),
            leaves,
        )
        .await?;
        let s2 = Arc::new(SnapshotV3::new(w.finish().await?)?);
        let rec = existing_record(&up.v3, &s2, &path).await?.ok_or("no record")?;
        let RecordBody::Array(meta) = &rec.body else { return Err("a group".into()) };
        assert_eq!(meta.refs, RecordRefs::InTree);
        assert_eq!(meta.key_order, order);
        let got: BTreeMap<Vec<u32>, _> = existing_chunks(&up.v3, &s2, rec)
            .map_ok(|(c, p)| (c.0, p))
            .try_collect()
            .await?;
        assert_eq!(got, puts.into_iter().collect());
        Ok(())
    }

    #[tokio_test]
    async fn fewer_puts_than_a_chunk_are_left_to_the_writer() -> TestResult {
        let up = upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        );
        let id = converted_node_id(0, [1; 8])?;
        let puts: Puts = (0..5).map(|i| (vec![i], inline(i))).collect();
        match built(&up, &id, None, puts.clone(), 6).await? {
            Built::Small { puts: got, changed } => {
                assert_eq!(got, puts);
                assert!(changed);
            }
            Built::Leaves(_) => return Err("built into leaves".into()),
        }
        Ok(())
    }

    #[tokio_test]
    async fn puts_out_of_key_order_are_an_error() -> TestResult {
        let up = upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        );
        let id = converted_node_id(0, [1; 8])?;
        let mut puts: Puts = (0..12).map(|i| (vec![i], inline(i))).collect();
        puts.swap(3, 4);
        let err = built(&up, &id, None, puts, 4).await.err().ok_or("built")?;
        assert!(err.to_string().contains("out of key order"), "{err}");
        // Pieces of 4, each in order: 0 1 2 5 | 3 4 6 7 | 8 9 10 11.
        let puts: Puts = [0, 1, 2, 5, 3, 4, 6, 7, 8, 9, 10, 11]
            .into_iter()
            .map(|i| (vec![i], inline(i)))
            .collect();
        let err = built(&up, &id, None, puts, 4).await.err().ok_or("built")?;
        assert!(err.to_string().contains("out of key order"), "{err}");
        Ok(())
    }
}
