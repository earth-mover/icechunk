//! Comparing the refs of an array between two Icechunk 2 snapshots.

use std::{
    cmp::Reverse,
    collections::{BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque},
    mem::size_of,
    ops::Range,
    sync::Arc,
};

use futures::future::try_join_all;
use icechunk_types::error::ICResultCtxExt as _;

use super::{Upgrade, history::or_missing};
use crate::{
    format::{
        ChunkIndices, IcechunkResult, MANIFESTS_FILE_PATH, ManifestId, NodeId, Path,
        SnapshotId,
        manifest::{ChunkPayload, Manifest, ManifestExtents, ManifestRef},
        snapshot::{ArrayShape, NodeData, NodeSnapshot, Snapshot},
    },
    ic3::{malformed, read::in_grid},
    migrations::{MigrationError, MigrationResult},
    repository::RepositoryResult,
};

/// Changes per slice of a merge.
pub(crate) const SLICE: usize = 65_536;
/// Stored manifest bytes a group reads at once, unless one manifest and the
/// manifests it overlaps need more.
pub(crate) const GROUP_BYTES: u64 = 256 << 20;
/// `GROUP_BYTES` for an array built in bulk: its groups read no other side, and run
/// at once.
pub(crate) const BULK_GROUP_BYTES: u64 = 64 << 20;
/// Counted against `GROUP_BYTES` per manifest a group reads: an open cursor may hold
/// a zstd context and dictionary for virtual refs besides the manifest.
pub(crate) const CURSOR_BYTES: u64 = 256 << 10;

/// One side of an array: its shape and manifest list.
#[derive(Debug, Clone)]
pub(crate) struct Side {
    pub(crate) shape: ArrayShape,
    pub(crate) manifests: Vec<ManifestRef>,
}

pub(crate) fn side(node: &NodeSnapshot) -> Option<Side> {
    match &node.node_data {
        NodeData::Array { shape, manifests, .. } => {
            Some(Side { shape: shape.clone(), manifests: manifests.clone() })
        }
        NodeData::Group => None,
    }
}

/// A change in Icechunk 2 coordinates; `None` deletes.
pub(crate) type RefChange = (Vec<u32>, Option<ChunkPayload>);

/// Memory a held change takes, roughly.
pub(crate) fn change_bytes(change: &RefChange) -> u64 {
    let payload = match &change.1 {
        Some(ChunkPayload::Inline(bytes)) => bytes.len(),
        Some(ChunkPayload::Virtual(v)) => v.location.url().len(),
        _ => 0,
    };
    (size_of::<RefChange>() + 4 * change.0.len() + payload) as u64
}

/// Stored sizes of the manifests the snapshots list.
pub(crate) fn manifest_sizes(
    snapshots: &[&Snapshot],
) -> MigrationResult<HashMap<ManifestId, u64>> {
    let mut sizes = HashMap::new();
    for snapshot in snapshots {
        for file in snapshot.manifest_files() {
            let file = file.inject()?;
            sizes.insert(file.id, file.size_bytes);
        }
    }
    Ok(sizes)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pass {
    /// Driven by S's manifests: refs S shows that P doesn't.
    Puts,
    /// Driven by P's manifests: refs P shows where S shows nothing.
    Deletes,
}

/// Manifests read together. Positions are in the driving side's list (`driving`,
/// `earlier`) or the other side's (`others`, `overlapping`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Group {
    pub(crate) pass: Pass,
    /// In band order: by dimension-0 start.
    pub(crate) driving: Vec<usize>,
    /// Per driving manifest, the earlier manifests of its list that overlap it,
    /// ascending.
    pub(crate) earlier: Vec<Vec<usize>>,
    /// The other side's manifests that overlap a driving one, ascending.
    pub(crate) others: Vec<usize>,
    /// Per driving manifest, the other side's manifests that overlap it, ascending.
    pub(crate) overlapping: Vec<Vec<usize>>,
}

pub(crate) struct Plan {
    /// Listed by both sides and read by neither.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the tests check which manifests are skipped")
    )]
    pub(crate) skipped: HashSet<ManifestId>,
    pub(crate) groups: Vec<Group>,
}

fn range(e: &ManifestExtents, dim: usize) -> Range<u32> {
    e.iter().nth(dim).cloned().unwrap_or(0..0)
}

fn is_empty_box(e: &ManifestExtents) -> bool {
    e.iter().any(|r| r.start >= r.end)
}

fn meet(a: &ManifestExtents, b: &ManifestExtents) -> bool {
    a.iter().zip(b.iter()).all(|(x, y)| x.start < y.end && y.start < x.end)
}

fn inside(e: &ManifestExtents, shape: &ArrayShape) -> bool {
    e.len() == shape.len()
        && e.iter().zip(shape.num_chunks()).all(|(r, n)| r.end <= n.max(1))
}

/// For each box, the boxes it may share a coordinate with. A box whose number of
/// dimensions isn't `rank` meets every box; an empty box meets none of the others.
fn meeting(boxes: &[&ManifestExtents], rank: usize) -> Vec<Vec<usize>> {
    let mut adj = vec![Vec::new(); boxes.len()];
    let mut link = |i: usize, j: usize| {
        adj[i].push(j);
        adj[j].push(i);
    };
    let (wild, normal): (Vec<usize>, Vec<usize>) =
        (0..boxes.len()).partition(|&i| boxes[i].len() != rank);
    for (k, &i) in wild.iter().enumerate() {
        for &j in wild[k + 1..].iter().chain(&normal) {
            link(i, j);
        }
    }
    let mut normal: Vec<usize> =
        normal.into_iter().filter(|&i| !is_empty_box(boxes[i])).collect();
    if rank == 0 {
        for (k, &i) in normal.iter().enumerate() {
            for &j in &normal[k + 1..] {
                link(i, j);
            }
        }
        return adj;
    }
    let dim = (0..rank)
        .max_by_key(|&d| {
            normal.iter().map(|&i| range(boxes[i], d).start).collect::<HashSet<_>>().len()
        })
        .unwrap_or(0);
    normal.sort_by_key(|&i| range(boxes[i], dim).start);
    let mut active: Vec<usize> = Vec::new();
    for i in normal {
        let start = range(boxes[i], dim).start;
        active.retain(|&j| range(boxes[j], dim).end > start);
        for &j in &active {
            if meet(boxes[i], boxes[j]) {
                link(i, j);
            }
        }
        active.push(i);
    }
    adj
}

pub(crate) fn plan(
    p: Option<&Side>,
    s: &Side,
    size: impl Fn(&ManifestId) -> u64,
    budget: u64,
) -> Plan {
    let empty = Side { shape: s.shape.clone(), manifests: Vec::new() };
    let p = p.unwrap_or(&empty);
    let rank = if p.shape.len() == s.shape.len() { s.shape.len() } else { usize::MAX };
    let np = p.manifests.len();
    let all: Vec<&ManifestRef> = p.manifests.iter().chain(&s.manifests).collect();
    let boxes: Vec<&ManifestExtents> = all.iter().map(|m| &m.extents).collect();
    let adj = meeting(&boxes, rank);

    let mut count: HashMap<&ManifestId, (usize, usize)> = HashMap::new();
    for (i, m) in all.iter().enumerate() {
        let c = count.entry(&m.object_id).or_default();
        if i < np { c.0 += 1 } else { c.1 += 1 }
    }
    let p_extents: HashMap<&ManifestId, &ManifestExtents> =
        p.manifests.iter().map(|m| (&m.object_id, &m.extents)).collect();
    let skipped: HashSet<ManifestId> = s
        .manifests
        .iter()
        .enumerate()
        .filter(|(j, m)| {
            count.get(&m.object_id) == Some(&(1, 1))
                && p_extents.get(&m.object_id) == Some(&&m.extents)
                && inside(&m.extents, &p.shape)
                && inside(&m.extents, &s.shape)
                && adj[np + j].iter().all(|&k| all[k].object_id == m.object_id)
        })
        .map(|(_, m)| m.object_id.clone())
        .collect();

    let mut groups = Vec::new();
    for (pass, a_off, a_len, b_off, b_len) in [
        (Pass::Puts, np, s.manifests.len(), 0, np),
        (Pass::Deletes, 0, np, np, s.manifests.len()),
    ] {
        let id_a = |j: usize| &all[a_off + j].object_id;
        let id_b = |k: usize| &all[b_off + k].object_id;
        let mut driving: Vec<usize> =
            (0..a_len).filter(|&j| !skipped.contains(id_a(j))).collect();
        if driving.is_empty() {
            continue;
        }
        let ordered = driving
            .iter()
            .all(|&j| boxes[a_off + j].len() == rank && rank > 0 && rank != usize::MAX);
        let mut bands: Vec<Vec<usize>> = Vec::new();
        if ordered {
            driving.sort_by_key(|&j| (range(boxes[a_off + j], 0).start, j));
            let mut end = 0u32;
            for j in driving {
                let r = range(boxes[a_off + j], 0);
                match bands.last_mut() {
                    Some(band) if r.start < end => band.push(j),
                    _ => bands.push(vec![j]),
                }
                end = if bands.last().map_or(0, Vec::len) == 1 {
                    r.end
                } else {
                    end.max(r.end)
                };
            }
        } else {
            bands.push(driving);
        }
        let mine = |j: usize| -> BTreeSet<usize> {
            adj[a_off + j]
                .iter()
                .filter(|&&k| (b_off..b_off + b_len).contains(&k))
                .map(|&k| k - b_off)
                .collect()
        };
        let cost = |js: &[usize], theirs: &BTreeSet<usize>, others: &BTreeSet<usize>| {
            js.iter().map(|&j| size(id_a(j))).sum::<u64>()
                + theirs.difference(others).map(|&k| size(id_b(k))).sum::<u64>()
        };
        // Whole bands share a group while they fit; a band that alone exceeds the
        // budget is cut between its manifests.
        let mut current: Vec<usize> = Vec::new();
        let mut others: BTreeSet<usize> = BTreeSet::new();
        let mut bytes = 0u64;
        for band in bands {
            let theirs: BTreeSet<usize> = band.iter().flat_map(|&j| mine(j)).collect();
            if !current.is_empty() && bytes + cost(&band, &theirs, &others) > budget {
                groups.push(group(
                    pass,
                    std::mem::take(&mut current),
                    std::mem::take(&mut others),
                    &adj,
                    a_off..a_off + a_len,
                    b_off..b_off + b_len,
                ));
                bytes = 0;
            }
            let whole = cost(&band, &theirs, &others);
            if bytes + whole <= budget {
                bytes += whole;
                current.extend(band);
                others.extend(theirs);
                continue;
            }
            for j in band {
                let theirs = mine(j);
                let c = cost(&[j], &theirs, &others);
                if !current.is_empty() && bytes + c > budget {
                    groups.push(group(
                        pass,
                        std::mem::take(&mut current),
                        std::mem::take(&mut others),
                        &adj,
                        a_off..a_off + a_len,
                        b_off..b_off + b_len,
                    ));
                    bytes = 0;
                }
                bytes += cost(&[j], &theirs, &others);
                current.push(j);
                others.extend(theirs);
            }
        }
        if !current.is_empty() {
            groups.push(group(
                pass,
                current,
                others,
                &adj,
                a_off..a_off + a_len,
                b_off..b_off + b_len,
            ));
        }
    }
    Plan { skipped, groups }
}

/// `a` and `b`: the driving and the other side's positions in `adj`.
fn group(
    pass: Pass,
    driving: Vec<usize>,
    others: BTreeSet<usize>,
    adj: &[Vec<usize>],
    a: Range<usize>,
    b: Range<usize>,
) -> Group {
    let within = |j: usize, side: &Range<usize>, below: usize| -> Vec<usize> {
        let mut e: Vec<usize> = adj[a.start + j]
            .iter()
            .filter(|&&k| side.contains(&k) && k < below)
            .map(|&k| k - side.start)
            .collect();
        e.sort_unstable();
        e.dedup();
        e
    };
    let earlier = driving.iter().map(|&j| within(j, &a, a.start + j)).collect();
    let overlapping = driving.iter().map(|&j| within(j, &b, usize::MAX)).collect();
    Group { pass, driving, earlier, others: others.into_iter().collect(), overlapping }
}

pub(crate) type RefIter =
    Box<dyn Iterator<Item = IcechunkResult<(ChunkIndices, ChunkPayload)>> + Send>;

/// A manifest's refs of one array, read forward.
struct Cursor {
    id: ManifestId,
    refs: RefIter,
    head: Option<(Vec<u32>, ChunkPayload)>,
}

impl Cursor {
    fn new(id: ManifestId, refs: RefIter) -> RepositoryResult<Self> {
        let mut cursor = Cursor { id, refs, head: None };
        cursor.head = cursor.pull(None)?;
        Ok(cursor)
    }

    fn pull(
        &mut self,
        prev: Option<&[u32]>,
    ) -> RepositoryResult<Option<(Vec<u32>, ChunkPayload)>> {
        let Some(next) = self.refs.next() else { return Ok(None) };
        let (coords, payload) = next.map_err(|e| e.inject())?;
        if prev.is_some_and(|prev| coords.0.as_slice() <= prev) {
            return Err(malformed(format!(
                "manifest {}: chunk refs out of order at {:?}",
                self.id, coords.0
            )));
        }
        Ok(Some((coords.0, payload)))
    }

    fn pop(&mut self) -> RepositoryResult<Option<(Vec<u32>, ChunkPayload)>> {
        let head = self.head.take();
        if let Some((coords, _)) = &head {
            self.head = self.pull(Some(coords))?;
        }
        Ok(head)
    }

    /// The ref at `c`, passing refs before it. Calls must not go backward.
    fn at(&mut self, c: &[u32]) -> RepositoryResult<Option<&ChunkPayload>> {
        while self.head.as_ref().is_some_and(|(h, _)| h.as_slice() < c) {
            self.pop()?;
        }
        Ok(self.head.as_ref().filter(|(h, _)| h.as_slice() == c).map(|(_, p)| p))
    }
}

/// A driving manifest of a group.
struct Driving {
    /// In the driving side's list.
    pos: usize,
    /// Earlier overlapping manifests, in the driving side's list.
    earlier: Vec<usize>,
    /// Overlapping manifests of the other side, as indices into `GroupMerge::others`,
    /// in list order.
    overlapping: Vec<usize>,
    cursor: Cursor,
}

/// The changes of one group, in coordinate order.
pub(crate) struct GroupMerge {
    pass: Pass,
    a_shape: ArrayShape,
    b_shape: ArrayShape,
    a_extents: Vec<ManifestExtents>,
    b_extents: Vec<ManifestExtents>,
    driving: Vec<Driving>,
    others: Vec<(usize, Cursor)>,
    heap: BinaryHeap<Reverse<(Vec<u32>, usize)>>,
}

impl GroupMerge {
    pub(crate) fn new(
        group: &Group,
        p: &Side,
        s: &Side,
        mut open: impl FnMut(&ManifestId) -> RepositoryResult<RefIter>,
    ) -> RepositoryResult<Self> {
        let (a, b) = match group.pass {
            Pass::Puts => (s, p),
            Pass::Deletes => (p, s),
        };
        let mut cursor =
            |m: &ManifestRef| Cursor::new(m.object_id.clone(), open(&m.object_id)?);
        let mut driving = Vec::with_capacity(group.driving.len());
        let mut heap = BinaryHeap::new();
        let triples = group.driving.iter().zip(&group.earlier).zip(&group.overlapping);
        for (d, ((&pos, earlier), overlapping)) in triples.enumerate() {
            let c = cursor(&a.manifests[pos])?;
            if let Some((coords, _)) = &c.head {
                heap.push(Reverse((coords.clone(), d)));
            }
            let overlapping = overlapping
                .iter()
                .map(|k| {
                    group.others.binary_search(k).map_err(|_| {
                        malformed(format!("manifest position {k} is not in its group"))
                    })
                })
                .collect::<RepositoryResult<_>>()?;
            driving.push(Driving {
                pos,
                earlier: earlier.clone(),
                overlapping,
                cursor: c,
            });
        }
        let others = group
            .others
            .iter()
            .map(|&k| Ok((k, cursor(&b.manifests[k])?)))
            .collect::<RepositoryResult<_>>()?;
        Ok(GroupMerge {
            pass: group.pass,
            a_shape: a.shape.clone(),
            b_shape: b.shape.clone(),
            a_extents: a.manifests.iter().map(|m| m.extents.clone()).collect(),
            b_extents: b.manifests.iter().map(|m| m.extents.clone()).collect(),
            driving,
            others,
            heap,
        })
    }

    /// Up to `max` changes; empty when the group is done. `read` counts the refs
    /// taken from driving manifests.
    pub(crate) fn next_slice(
        &mut self,
        max: usize,
        read: &mut u64,
    ) -> RepositoryResult<Vec<RefChange>> {
        let mut out = Vec::new();
        while out.len() < max {
            let Some(Reverse((_, d))) = self.heap.pop() else { break };
            let driving = &mut self.driving[d];
            let Some((c, payload)) = driving.cursor.pop()? else { continue };
            if let Some((next, _)) = &driving.cursor.head {
                self.heap.push(Reverse((next.clone(), d)));
            }
            *read += 1;
            let a_extents = &self.a_extents;
            let shown = in_grid(&self.a_shape, &c)
                && a_extents[driving.pos].contains(&c)
                && !driving.earlier.iter().any(|&k| a_extents[k].contains(&c));
            if !shown {
                continue;
            }
            let decider = if in_grid(&self.b_shape, &c) {
                let (b_extents, others) = (&self.b_extents, &self.others);
                driving
                    .overlapping
                    .iter()
                    .copied()
                    .find(|&i| b_extents[others[i].0].contains(&c))
            } else {
                None
            };
            let theirs = match decider {
                Some(i) => self.others[i].1.at(&c)?,
                None => None,
            };
            match self.pass {
                Pass::Puts if theirs != Some(&payload) => out.push((c, Some(payload))),
                Pass::Deletes if theirs.is_none() => out.push((c, None)),
                _ => {}
            }
        }
        Ok(out)
    }
}

/// What the groups of one array read.
struct ArrayCtx {
    snapshot: SnapshotId,
    path: Path,
    /// The Icechunk 2 node id.
    node: NodeId,
    p: Side,
    s: Side,
    sizes: Arc<HashMap<ManifestId, u64>>,
}

/// The changes of one group, read from storage.
pub(crate) struct GroupRefs {
    ctx: Arc<ArrayCtx>,
    group: Group,
    merge: Option<GroupMerge>,
    done: bool,
    /// Refs read so far.
    pub(crate) read: u64,
}

impl GroupRefs {
    /// Stored manifest bytes the group reads, counted as `plan` counts them.
    pub(crate) fn cost(&self) -> u64 {
        let (a, b) = self.ctx.sides(self.group.pass);
        let size = |m: &ManifestRef| {
            self.ctx.sizes.get(&m.object_id).copied().unwrap_or(0) + CURSOR_BYTES
        };
        self.group.driving.iter().map(|&j| size(&a.manifests[j])).sum::<u64>()
            + self.group.others.iter().map(|&k| size(&b.manifests[k])).sum::<u64>()
    }

    /// The next changes, at most `SLICE`, in coordinate order; `None` at the end.
    pub(crate) async fn next_slice(
        &mut self,
        up: &Upgrade,
    ) -> MigrationResult<Option<Vec<RefChange>>> {
        while !self.done {
            let merge = match self.merge.take() {
                Some(merge) => merge,
                None => self.open(up).await?,
            };
            let (merge, slice, read) = up
                .v2
                .run_blocking(move || {
                    let mut merge = merge;
                    let mut read = 0;
                    let slice = merge.next_slice(SLICE, &mut read)?;
                    Ok((merge, slice, read))
                })
                .await
                .inject()?;
            self.read += read;
            if slice.is_empty() {
                self.done = true;
            } else {
                self.merge = Some(merge);
                return Ok(Some(slice));
            }
        }
        Ok(None)
    }

    /// `&mut self`: a shared `GroupRefs` is not `Sync` (its open merge holds a `Send`
    /// iterator), and the upgrade's future must be `Send`.
    async fn open(&mut self, up: &Upgrade) -> MigrationResult<GroupMerge> {
        let ctx = &self.ctx;
        let (snapshot, path, sizes) = (&ctx.snapshot, &ctx.path, &ctx.sizes);
        let (a, b) = ctx.sides(self.group.pass);
        let ids: BTreeSet<&ManifestId> = self
            .group
            .driving
            .iter()
            .map(|&j| &a.manifests[j].object_id)
            .chain(self.group.others.iter().map(|&k| &b.manifests[k].object_id))
            .collect();
        let fetched: HashMap<ManifestId, Arc<Manifest>> =
            try_join_all(ids.into_iter().map(|id| async move {
                let size = sizes.get(id).copied().unwrap_or(0);
                let result = up.v2.fetch_manifest(path.as_str(), id, size).await;
                let manifest = or_missing(
                    up,
                    snapshot,
                    || format!("{MANIFESTS_FILE_PATH}/{id}"),
                    result,
                )
                .await?;
                Ok::<_, MigrationError>((id.clone(), manifest))
            }))
            .await?
            .into_iter()
            .collect();
        GroupMerge::new(&self.group, &ctx.p, &ctx.s, |id| {
            let manifest = fetched
                .get(id)
                .ok_or_else(|| malformed(format!("manifest {id} was not fetched")))?;
            let refs =
                Arc::clone(manifest).iter(ctx.node.clone()).map_err(|e| e.inject())?;
            Ok(Box::new(refs) as RefIter)
        })
        .inject()
    }
}

impl ArrayCtx {
    /// The driving side and the other side of `pass`.
    fn sides(&self, pass: Pass) -> (&Side, &Side) {
        match pass {
            Pass::Puts => (&self.s, &self.p),
            Pass::Deletes => (&self.p, &self.s),
        }
    }
}

/// The changes of one array, group after group, read from storage.
pub(crate) struct ArrayRefs {
    ctx: Arc<ArrayCtx>,
    groups: VecDeque<GroupRefs>,
    /// Refs read so far.
    pub(crate) read: u64,
}

impl ArrayRefs {
    /// `budget`: stored manifest bytes a group reads at once.
    pub(crate) fn new(
        snapshot: SnapshotId,
        path: Path,
        node: NodeId,
        p: Option<Side>,
        s: Side,
        sizes: Arc<HashMap<ManifestId, u64>>,
        budget: u64,
    ) -> Self {
        let p =
            p.unwrap_or_else(|| Side { shape: s.shape.clone(), manifests: Vec::new() });
        let planned = plan(
            Some(&p),
            &s,
            |id| sizes.get(id).copied().unwrap_or(0) + CURSOR_BYTES,
            budget,
        );
        let ctx = Arc::new(ArrayCtx { snapshot, path, node, p, s, sizes });
        let groups = planned
            .groups
            .into_iter()
            .map(|group| GroupRefs {
                ctx: Arc::clone(&ctx),
                group,
                merge: None,
                done: false,
                read: 0,
            })
            .collect();
        ArrayRefs { ctx, groups, read: 0 }
    }

    /// Whether the puts come in coordinate order across groups, not only within
    /// each: the puts groups hold disjoint, ascending dimension-0 ranges.
    pub(crate) fn puts_in_order(&self) -> bool {
        let s = &self.ctx.s;
        let rank = s.shape.len();
        let puts: Vec<&Group> = self
            .groups
            .iter()
            .map(|g| &g.group)
            .filter(|g| g.pass == Pass::Puts)
            .collect();
        if puts.len() <= 1 {
            return true;
        }
        let mut end = 0u32;
        for group in puts {
            let mut span: Option<Range<u32>> = None;
            for &j in &group.driving {
                let e = &s.manifests[j].extents;
                if e.len() != rank || rank == 0 {
                    return false;
                }
                if is_empty_box(e) {
                    continue;
                }
                let r = range(e, 0);
                span = Some(match span {
                    Some(span) => span.start.min(r.start)..span.end.max(r.end),
                    None => r,
                });
            }
            let Some(span) = span else { continue };
            if span.start < end {
                return false;
            }
            end = span.end;
        }
        true
    }

    pub(crate) fn into_groups(self) -> Vec<GroupRefs> {
        self.groups.into()
    }

    /// The next changes, at most `SLICE`; `None` at the end.
    pub(crate) async fn next_slice(
        &mut self,
        up: &Upgrade,
    ) -> MigrationResult<Option<Vec<RefChange>>> {
        while let Some(group) = self.groups.front_mut() {
            let before = group.read;
            let slice = group.next_slice(up).await?;
            self.read += group.read - before;
            match slice {
                Some(slice) => return Ok(Some(slice)),
                None => {
                    self.groups.pop_front();
                }
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet, HashMap},
        ops::Range,
        sync::Arc,
    };

    use bytes::Bytes;
    use icechunk_macros::tokio_test;
    use proptest::prelude::*;

    use super::{
        ArrayRefs, CURSOR_BYTES, GROUP_BYTES, GroupMerge, Pass, RefChange, RefIter, Side,
        manifest_sizes, plan, side,
    };
    use crate::{
        Repository, RepositoryConfig,
        config::{ManifestConfig, ManifestSplittingConfig},
        format::{
            ChunkIndices, ManifestId, NodeId, Path, SnapshotId,
            manifest::{ChunkPayload, ManifestExtents, ManifestRef},
            snapshot::ArrayShape,
        },
        ic3::{
            read::in_grid,
            test_utils::{Req, recorded_storage},
        },
        migrations::v2_to_v3::history::fixtures::{
            TestResult, array_json, inline, shape, upgrade, v2_repo,
        },
    };

    fn mref(k: u8, extents: ManifestExtents) -> ManifestRef {
        ManifestRef { object_id: ManifestId::new([k; 12]), extents }
    }

    fn one_d(chunks: u32, manifests: Vec<ManifestRef>) -> Side {
        Side { shape: shape(&[chunks]), manifests }
    }

    #[test]
    fn an_append_skips_the_manifests_it_keeps() {
        let m0 = mref(0, ManifestExtents::new(&[0], &[2]));
        let m1 = mref(1, ManifestExtents::new(&[2], &[4]));
        let p = one_d(2, vec![m0.clone()]);
        let s = one_d(4, vec![m0.clone(), m1]);
        let planned = plan(Some(&p), &s, |_| 1, 10);
        assert_eq!(planned.skipped, [m0.object_id].into_iter().collect());
        assert_eq!(planned.groups.len(), 1);
        assert_eq!(planned.groups[0].pass, Pass::Puts);
        assert_eq!(planned.groups[0].driving, vec![1]);
        assert!(planned.groups[0].others.is_empty());
    }

    #[test]
    fn a_shrink_reads_the_manifest_it_cuts() {
        let m0 = mref(0, ManifestExtents::new(&[0], &[4]));
        let planned =
            plan(Some(&one_d(4, vec![m0.clone()])), &one_d(3, vec![m0]), |_| 1, 10);
        assert!(planned.skipped.is_empty());
        let passes: Vec<Pass> = planned.groups.iter().map(|g| g.pass).collect();
        assert_eq!(passes, vec![Pass::Puts, Pass::Deletes]);
    }

    #[test]
    fn groups_follow_bands_and_the_budget() {
        let s = one_d(
            9,
            (0..3)
                .map(|k| {
                    mref(
                        k,
                        ManifestExtents::new(
                            &[3 * u32::from(k)],
                            &[3 * u32::from(k) + 3],
                        ),
                    )
                })
                .collect(),
        );
        let planned = plan(None, &s, |_| 1, 1);
        let driving: Vec<Vec<usize>> =
            planned.groups.iter().map(|g| g.driving.clone()).collect();
        assert_eq!(driving, vec![vec![0], vec![1], vec![2]]);
        let planned = plan(None, &s, |_| 1, 10);
        assert_eq!(planned.groups.len(), 1);
    }

    #[test]
    fn puts_are_in_order_unless_a_band_is_cut() {
        let two_d = |k: u8, rows: (u32, u32), cols: (u32, u32)| {
            mref(k, ManifestExtents::new(&[rows.0, cols.0], &[rows.1, cols.1]))
        };
        let refs = |manifests| {
            ArrayRefs::new(
                SnapshotId::random(),
                Path::root(),
                NodeId::random_v2(),
                None,
                Side { shape: shape(&[4, 4]), manifests },
                Arc::new(HashMap::new()),
                // one manifest's cost per group
                CURSOR_BYTES,
            )
        };
        // a band of two manifests, cut between two groups
        let cut = refs(vec![two_d(0, (0, 2), (0, 2)), two_d(1, (0, 2), (2, 4))]);
        assert_eq!(cut.groups.len(), 2);
        assert!(!cut.puts_in_order());
        // two bands, a group each
        let bands = refs(vec![two_d(0, (2, 4), (0, 4)), two_d(1, (0, 2), (0, 4))]);
        assert_eq!(bands.groups.len(), 2);
        assert!(bands.puts_in_order());
        // a group with no manifest of its own rank
        let wild = refs(vec![mref(0, ManifestExtents::ALL), two_d(1, (0, 2), (0, 4))]);
        assert!(wild.groups.len() <= 1 || !wild.puts_in_order());
    }

    #[test]
    fn refs_out_of_order_are_a_format_error() {
        let m0 = mref(0, ManifestExtents::new(&[0], &[4]));
        let s = one_d(4, vec![m0]);
        let planned = plan(None, &s, |_| 1, 10);
        let refs =
            vec![(ChunkIndices(vec![2]), inline(2)), (ChunkIndices(vec![1]), inline(1))];
        let result = GroupMerge::new(&planned.groups[0], &one_d(4, vec![]), &s, |_| {
            Ok(Box::new(refs.clone().into_iter().map(Ok)) as RefIter)
        })
        .and_then(|mut m| m.next_slice(10, &mut 0));
        assert!(result.is_err());
    }

    /// Random manifest lists over a pool of manifests, compared with the refs a point
    /// read sees at every coordinate.
    #[derive(Debug, Clone)]
    struct Case {
        pool: Vec<(ManifestExtents, BTreeMap<Vec<u32>, ChunkPayload>)>,
        p: Vec<usize>,
        s: Vec<usize>,
        p_chunks: Vec<u32>,
        s_chunks: Vec<u32>,
        budget: u64,
    }

    fn extents(rank: usize) -> impl Strategy<Value = ManifestExtents> {
        prop_oneof![
            1 => Just(ManifestExtents::ALL),
            8 => prop::collection::vec((0u32..6, 0u32..4), rank).prop_map(|v| {
                ManifestExtents::from_ranges_iter(v.into_iter().map(|(a, l)| a..a + l))
            }),
        ]
    }

    fn cases() -> impl Strategy<Value = Case> {
        (1usize..=2)
            .prop_flat_map(|rank| {
                let coords = prop::collection::btree_set(
                    prop::collection::vec(0u32..7, rank),
                    0..12,
                );
                (
                    prop::collection::vec((extents(rank), coords), 1..5),
                    prop::collection::vec(0usize..4, 0..4),
                    prop::collection::vec(0usize..4, 0..4),
                    prop::collection::vec(0u32..7, rank),
                    prop::collection::vec(0u32..7, rank),
                    1u64..4,
                )
            })
            .prop_map(|(pool, p, s, p_chunks, s_chunks, budget)| {
                let n = pool.len();
                let pool = pool
                    .into_iter()
                    .enumerate()
                    .map(|(k, (extents, coords))| {
                        let refs = coords
                            .into_iter()
                            .map(|c: Vec<u32>| {
                                // Even manifests share payloads by coordinate: equal refs
                                // in different manifests.
                                let tag = if k % 2 == 0 { 0 } else { k as u8 };
                                let mut bytes: Vec<u8> =
                                    c.iter().map(|&x| x as u8).collect();
                                bytes.push(tag);
                                (c, ChunkPayload::Inline(Bytes::from(bytes)))
                            })
                            .collect();
                        (extents, refs)
                    })
                    .collect();
                let pick = |v: Vec<usize>| v.into_iter().map(|i| i % n).collect();
                Case { pool, p: pick(p), s: pick(s), p_chunks, s_chunks, budget }
            })
    }

    fn sides(case: &Case) -> (Side, Side, HashMap<ManifestId, usize>) {
        let ids: HashMap<ManifestId, usize> =
            (0..case.pool.len()).map(|k| (ManifestId::new([k as u8; 12]), k)).collect();
        let side = |list: &[usize], chunks: &[u32]| Side {
            shape: ArrayShape::new(chunks.iter().map(|&n| (u64::from(n) * 10, n)))
                .unwrap(),
            manifests: list
                .iter()
                .map(|&k| mref(k as u8, case.pool[k].0.clone()))
                .collect(),
        };
        (side(&case.p, &case.p_chunks), side(&case.s, &case.s_chunks), ids)
    }

    fn visible(
        case: &Case,
        side: &Side,
        list: &[usize],
        c: &[u32],
    ) -> Option<ChunkPayload> {
        if !in_grid(&side.shape, c) {
            return None;
        }
        let first = list.iter().find(|&&k| case.pool[k].0.contains(c))?;
        case.pool[*first].1.get(c).cloned()
    }

    fn model(
        case: &Case,
        p: &Side,
        s: &Side,
    ) -> BTreeMap<Vec<u32>, Option<ChunkPayload>> {
        let rank = case.s_chunks.len().max(case.p_chunks.len());
        let universe: BTreeSet<Vec<u32>> = case
            .pool
            .iter()
            .flat_map(|(_, refs)| refs.keys().cloned())
            .filter(|c| c.len() == rank)
            .collect();
        universe
            .into_iter()
            .filter_map(|c| {
                let (vp, vs) =
                    (visible(case, p, &case.p, &c), visible(case, s, &case.s, &c));
                (vp != vs).then_some((c, vs))
            })
            .collect()
    }

    fn converted(
        case: &Case,
        p: &Side,
        s: &Side,
        ids: &HashMap<ManifestId, usize>,
    ) -> Result<BTreeMap<Vec<u32>, Option<ChunkPayload>>, Box<dyn std::error::Error>>
    {
        let planned = plan(Some(p), s, |_| 1, case.budget);
        let mut out = BTreeMap::new();
        for group in &planned.groups {
            for &j in &group.driving {
                let list = match group.pass {
                    Pass::Puts => s,
                    Pass::Deletes => p,
                };
                assert!(!planned.skipped.contains(&list.manifests[j].object_id));
            }
            let mut merge = GroupMerge::new(group, p, s, |id| {
                let refs: Vec<_> = case.pool[ids[id]].1.clone().into_iter().collect();
                Ok(Box::new(refs.into_iter().map(|(c, p)| Ok((ChunkIndices(c), p))))
                    as RefIter)
            })?;
            loop {
                let slice: Vec<RefChange> = merge.next_slice(3, &mut 0)?;
                if slice.is_empty() {
                    break;
                }
                for (c, payload) in slice {
                    assert!(
                        out.insert(c, payload).is_none(),
                        "a coordinate changed twice"
                    );
                }
            }
        }
        Ok(out)
    }

    #[test]
    fn a_group_looks_up_many_manifests_of_the_other_side() -> TestResult {
        // One manifest over 40 chunks against 20 manifests of 2 chunks each.
        let refs = |k: usize, coords: Range<u32>| {
            let tag = if k.is_multiple_of(2) { 0 } else { k as u8 };
            coords
                .filter(|c| !(c + k as u32).is_multiple_of(3))
                .map(|c| (vec![c], ChunkPayload::Inline(Bytes::from(vec![c as u8, tag]))))
                .collect()
        };
        let mut pool = vec![(ManifestExtents::new(&[0], &[40]), refs(0, 0..40))];
        pool.extend((1..=20u32).map(|k| {
            let range = 2 * (k - 1)..2 * k;
            (ManifestExtents::from_ranges_iter([range.clone()]), refs(k as usize, range))
        }));
        let small: Vec<usize> = (1..=20).collect();
        for (p_list, s_list) in [(small.clone(), vec![0]), (vec![0], small)] {
            let case = Case {
                pool: pool.clone(),
                p: p_list,
                s: s_list,
                p_chunks: vec![40],
                s_chunks: vec![40],
                budget: 100,
            };
            let (p, s, ids) = sides(&case);
            let planned = plan(Some(&p), &s, |_| 1, case.budget);
            assert!(planned.groups.iter().any(|g| g.others.len() == 20));
            for g in &planned.groups {
                assert!(g.overlapping.iter().all(|o| o.len() == 1 || o.len() == 20));
            }
            let got = converted(&case, &p, &s, &ids)?;
            let expected = model(&case, &p, &s);
            assert!(!expected.is_empty());
            assert_eq!(got, expected);
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn changes_are_what_a_point_read_sees(case in cases()) {
            let (p, s, ids) = sides(&case);
            let got = converted(&case, &p, &s, &ids).map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(got, model(&case, &p, &s));
        }
    }

    #[tokio_test]
    async fn an_append_reads_only_the_new_manifest_and_a_shrink_deletes() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let config = RepositoryConfig {
            manifest: Some(ManifestConfig {
                splitting: Some(ManifestSplittingConfig::with_size(2)),
                ..Default::default()
            }),
            ..Default::default()
        };
        let repo = v2_repo(Arc::clone(&storage), config).await?;
        let path = Path::new("/a")?;
        let mut session = repo.writable_session("main").await?;
        session.add_array(path.clone(), shape(&[4]), None, array_json()).await?;
        for i in 0..4 {
            session
                .set_chunk_ref(path.clone(), ChunkIndices(vec![i]), Some(inline(i)))
                .await?;
        }
        let c1 = session.commit("c1").execute().await?;
        let mut session = repo.writable_session("main").await?;
        session.update_array(&path, shape(&[6]), None, array_json()).await?;
        for i in 4..6 {
            session
                .set_chunk_ref(path.clone(), ChunkIndices(vec![i]), Some(inline(i)))
                .await?;
        }
        let c2 = session.commit("c2").execute().await?;
        let mut session = repo.writable_session("main").await?;
        session.update_array(&path, shape(&[3]), None, array_json()).await?;
        let c3 = session.commit("c3").execute().await?;
        // A fresh asset manager: `reopen` would share the manifest cache.
        let up = upgrade(Repository::open(storage).execute().await?);

        let changes = async |from, to| -> TestResult<Vec<RefChange>> {
            let (p2, s2) =
                (up.v2.fetch_snapshot(from).await?, up.v2.fetch_snapshot(to).await?);
            let (old, new) = (p2.get_node(&path)?, s2.get_node(&path)?);
            let sizes = Arc::new(manifest_sizes(&[&s2, &p2])?);
            let mut refs = ArrayRefs::new(
                to.clone(),
                path.clone(),
                new.id.clone(),
                side(&old),
                side(&new).ok_or("an array")?,
                sizes,
                GROUP_BYTES,
            );
            let mut out = Vec::new();
            while let Some(slice) = refs.next_slice(&up).await? {
                out.extend(slice);
            }
            out.sort_by(|a, b| a.0.cmp(&b.0));
            Ok(out)
        };
        recorder.take_requests();
        assert_eq!(
            changes(&c1, &c2).await?,
            vec![(vec![4], Some(inline(4))), (vec![5], Some(inline(5)))]
        );
        // The in-memory store splits each read into several ranged GETs.
        let manifests_read: BTreeSet<String> = recorder
            .take_requests()
            .into_iter()
            .filter(|(req, path)| *req == Req::Get && path.starts_with("manifests/"))
            .map(|(_, path)| path)
            .collect();
        let node = up.v2.fetch_snapshot(&c2).await?.get_node(&path)?;
        let after_append = side(&node).ok_or("an array")?;
        let appended = after_append
            .manifests
            .iter()
            .find(|m| m.extents == ManifestExtents::new(&[4], &[6]))
            .ok_or("the appended manifest")?;
        assert_eq!(
            manifests_read,
            BTreeSet::from([format!("manifests/{}", appended.object_id)])
        );
        assert_eq!(
            changes(&c2, &c3).await?,
            vec![(vec![3], None), (vec![4], None), (vec![5], None)]
        );
        Ok(())
    }
}
