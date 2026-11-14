//! Index deltas (N§8.4): newest-wins merges of delta entries, the tier decision of a
//! commit, delta writes, and the entries of an index visible in a snapshot.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BinaryHeap, binary_heap::PeekMut},
    pin::pin,
};

use async_stream::try_stream;
use futures::{Stream, StreamExt as _, TryStreamExt as _, future::try_join_all};
use icechunk_types::error::ICResultCtxExt as _;

use crate::{
    asset_manager::AssetManager,
    format::{
        SnapshotId,
        v3::{
            ids::IndexId,
            page::{DeltaData, DeltaPartData, LeafEntries},
        },
    },
    ic3::{
        invalid, malformed,
        pack::{TreePolicy, build_tree},
        snapshot::TreeSel,
        tree::TreeReader,
    },
    session::SessionResult,
};

/// A delta entry: a put of an index key, or its tombstone.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DeltaEntry {
    pub key: Vec<u8>,
    pub put: bool,
}

/// The current entry of merge input `src`. The heap's greatest is the smallest key,
/// and among equal keys the newest input.
struct Head {
    entry: DeltaEntry,
    src: usize,
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        other.entry.key.cmp(&self.entry.key).then(self.src.cmp(&other.src))
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Head {}

/// Newest wins per key; inputs oldest first, each strictly ascending by key (else a
/// `Malformed` error); keeps tombstones.
pub fn merge_newest_wins(inputs: Vec<Vec<DeltaEntry>>) -> SessionResult<Vec<DeltaEntry>> {
    if inputs.len() == 1 {
        let input = inputs.into_iter().next().unwrap_or_default();
        check_ascending(&input).inject()?;
        return Ok(input);
    }
    let mut out = Vec::with_capacity(inputs.iter().map(Vec::len).sum());
    let mut iters: Vec<_> = inputs.into_iter().map(Vec::into_iter).collect();
    let mut heap = BinaryHeap::with_capacity(iters.len());
    for (src, it) in iters.iter_mut().enumerate() {
        heap.extend(it.next().map(|entry| Head { entry, src }));
    }
    while let Some(Head { entry, src }) = heap.pop() {
        advance(&mut heap, &mut iters, src, &entry.key).inject()?;
        // older entries of the same key lose
        loop {
            let Some(top) = heap.peek_mut() else { break };
            if top.entry.key != entry.key {
                break;
            }
            let Head { entry: old, src } = PeekMut::pop(top);
            advance(&mut heap, &mut iters, src, &old.key).inject()?;
        }
        out.push(entry);
    }
    Ok(out)
}

fn check_ascending(entries: &[DeltaEntry]) -> crate::repository::RepositoryResult<()> {
    match entries.windows(2).position(|w| w[0].key >= w[1].key) {
        Some(i) => Err(malformed(format!("delta entries out of order at {}", i + 1))),
        None => Ok(()),
    }
}

/// Pushes the entry of input `src` that follows `prev`, if any.
fn advance(
    heap: &mut BinaryHeap<Head>,
    iters: &mut [std::vec::IntoIter<DeltaEntry>],
    src: usize,
    prev: &[u8],
) -> crate::repository::RepositoryResult<()> {
    let Some(entry) = iters[src].next() else { return Ok(()) };
    if entry.key.as_slice() <= prev {
        return Err(malformed(format!("delta merge input {src}: keys out of order")));
    }
    heap.push(Head { entry, src });
    Ok(())
}

/// What a commit does to the delta list, decided from the base's list alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TierPlan {
    /// Positions in the base delta list merged into the new delta, ascending (empty:
    /// the commit's entries become a tier-0 delta).
    pub consumed: Vec<usize>,
    /// The new delta's tier.
    pub tier: u8,
}

/// N§8.4: the commit's entries enter tier 0; while a tier below the top would reach
/// `fanout` deltas, its deltas and the entries move up one tier. The top tier
/// (`tiers - 1`) never merges inline.
pub fn tier_plan(base: &[DeltaData], fanout: u8, tiers: u8) -> TierPlan {
    let top = tiers.saturating_sub(1);
    let in_tier = |t: u8| base.iter().enumerate().filter(move |(_, d)| d.tier == t);
    let mut consumed = Vec::new();
    let mut tier = 0u8;
    while tier < top && in_tier(tier).count() + 1 >= usize::from(fanout) {
        consumed.extend(in_tier(tier).map(|(i, _)| i));
        tier += 1;
    }
    consumed.sort_unstable();
    TierPlan { consumed, tier }
}

/// Builds one delta (one part per index with entries) from per-index sorted entries;
/// `None` when no index has entries. Part roots are embedded within `root_budget`.
pub async fn write_delta(
    am: &AssetManager,
    parts: BTreeMap<IndexId, Vec<DeltaEntry>>,
    tier: u8,
    policy: &TreePolicy,
    root_budget: u64,
) -> SessionResult<Option<DeltaData>> {
    let policy = TreePolicy { root_budget, ..*policy };
    let parts = try_join_all(parts.into_iter().filter(|(_, e)| !e.is_empty()).map(
        |(index, entries)| async move {
            let puts = entries.iter().filter(|e| e.put).count() as u64;
            let n = entries.len() as u64;
            let (min_key, max_key) = match (entries.first(), entries.last()) {
                (Some(first), Some(last)) => (first.key.clone(), last.key.clone()),
                _ => return Err(invalid("a delta part without entries")).inject(),
            };
            let leaf =
                LeafEntries::Delta(entries.into_iter().map(|e| (e.key, e.put)).collect());
            let tree = TreeSel::DeltaPart { delta: 0, part: 0 };
            let tree = build_tree(am, tree, leaf, &policy).await.inject()?;
            Ok(DeltaPartData {
                index,
                tree,
                min_key,
                max_key,
                puts,
                tombstones: n - puts,
            })
        },
    ))
    .await?;
    if parts.is_empty() {
        return Ok(None);
    }
    Ok(Some(DeltaData { id: SnapshotId::random(), tier, parts }))
}

/// The entries of delta part `tree` of the reader's snapshot in `[lo, hi)`.
pub(crate) async fn part_entries(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    lo: Vec<u8>,
    hi: Option<Vec<u8>>,
) -> SessionResult<Vec<DeltaEntry>> {
    part_stream(reader, tree, lo, hi).try_collect().await
}

/// The entries of delta part `tree` in `[lo, hi)`, read lazily.
pub(crate) fn part_stream<'a>(
    reader: &'a TreeReader<'a>,
    tree: TreeSel,
    lo: Vec<u8>,
    hi: Option<Vec<u8>>,
) -> impl Stream<Item = SessionResult<DeltaEntry>> + Send + 'a {
    try_stream! {
        let mut leaves = pin!(reader.scan(tree, lo, hi));
        while let Some((leaf, range)) = leaves.try_next().await.inject()? {
            for (key, i) in leaf.keys_iter(range.clone()).zip(range) {
                yield DeltaEntry { key: key.inject()?, put: leaf.delta_put(i).inject()? };
            }
        }
    }
}

/// The delta parts of index `id` overlapping `[lo, hi)`, oldest first.
pub(crate) fn overlapping_parts(
    deltas: &[DeltaData],
    id: &IndexId,
    lo: &[u8],
    hi: Option<&[u8]>,
) -> Vec<TreeSel> {
    let mut out = Vec::new();
    for (delta, d) in deltas.iter().enumerate() {
        for (part, p) in d.parts.iter().enumerate() {
            let outside = p.max_key.as_slice() < lo
                || hi.is_some_and(|hi| p.min_key.as_slice() >= hi);
            if p.index == *id && !outside {
                out.push(TreeSel::DeltaPart { delta, part });
            }
        }
    }
    out
}

/// Entries of an index visible in a snapshot over [lo, hi): index tree merged with
/// every overlapping delta part, newest wins, tombstones removed. The overlapping
/// parts are read in full before the first entry, concurrently with the start of
/// the index-tree scan.
pub fn visible_entries<'a>(
    reader: &'a TreeReader<'a>,
    index: usize,
    lo: Vec<u8>,
    hi: Option<Vec<u8>>,
) -> impl Stream<Item = SessionResult<Vec<u8>>> + 'a {
    try_stream! {
        let data = &reader.snap.data;
        let id = data
            .indexes
            .get(index)
            .map(|(def, _)| def.id)
            .ok_or_else(|| invalid(format!("no index at position {index}")))
            .inject()?;
        let parts = overlapping_parts(&data.deltas, &id, &lo, hi.as_deref());
        let mut leaves =
            pin!(reader.scan(TreeSel::Index(index), lo.clone(), hi.clone()).peekable());
        // peeking starts the scan, whose reads then continue in the background
        let (inputs, _) = futures::join!(
            try_join_all(
                parts
                    .into_iter()
                    .map(|tree| part_entries(reader, tree, lo.clone(), hi.clone())),
            ),
            leaves.as_mut().peek(),
        );
        let mut overlay = merge_newest_wins(inputs?)?.into_iter().peekable();
        while let Some((leaf, range)) = leaves.try_next().await.inject()? {
            for key in leaf.keys_in(range).inject()? {
                while let Some(e) = overlay.next_if(|e| e.key < key) {
                    if e.put {
                        yield e.key;
                    }
                }
                match overlay.next_if(|e| e.key == key) {
                    Some(e) if !e.put => {}
                    _ => yield key,
                }
            }
        }
        for e in overlay {
            if e.put {
                yield e.key;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(k: &str) -> DeltaEntry {
        DeltaEntry { key: k.as_bytes().to_vec(), put: true }
    }

    fn del(k: &str) -> DeltaEntry {
        DeltaEntry { key: k.as_bytes().to_vec(), put: false }
    }

    #[icechunk_macros::test]
    fn newest_wins_on_overlapping_inputs() -> SessionResult<()> {
        let inputs = vec![
            vec![put("a"), put("c"), put("e"), del("g")],
            vec![del("a"), put("b"), put("g")],
            vec![put("a"), del("c"), del("h")],
        ];
        let merged = merge_newest_wins(inputs)?;
        assert_eq!(merged, [put("a"), put("b"), del("c"), put("e"), put("g"), del("h")]);

        assert!(merge_newest_wins(vec![])?.is_empty());
        assert!(merge_newest_wins(vec![vec![], vec![]])?.is_empty());
        assert_eq!(merge_newest_wins(vec![vec![del("x")]])?, [del("x")]);

        let unsorted = vec![vec![put("a"), put("d")], vec![put("b"), put("c"), put("c")]];
        assert!(merge_newest_wins(unsorted).is_err());
        assert!(merge_newest_wins(vec![vec![put("b"), put("a")]]).is_err());
        Ok(())
    }

    fn delta(tier: u8) -> DeltaData {
        DeltaData { id: SnapshotId::random(), tier, parts: Vec::new() }
    }

    /// The deltas per tier after each of `commits` commits that follow their plan.
    fn simulate(commits: usize, fanout: u8, tiers: u8) -> Vec<Vec<usize>> {
        let mut list: Vec<DeltaData> = Vec::new();
        let mut counts = Vec::new();
        for _ in 0..commits {
            let plan = tier_plan(&list, fanout, tiers);
            let mut next: Vec<DeltaData> = list
                .iter()
                .enumerate()
                .filter(|(i, _)| !plan.consumed.contains(i))
                .map(|(_, d)| d.clone())
                .collect();
            next.push(delta(plan.tier));
            list = next;
            let per_tier = |t: u8| list.iter().filter(|d| d.tier == t).count();
            counts.push((0..tiers).map(per_tier).collect());
        }
        counts
    }

    #[icechunk_macros::test]
    fn tier_plans_cascade() {
        // 9 tier-0 deltas + 1 → one tier-1
        let mut base: Vec<DeltaData> = (0..9).map(|_| delta(0)).collect();
        assert_eq!(
            tier_plan(&base, 10, 3),
            TierPlan { consumed: (0..9).collect(), tier: 1 }
        );
        // 9 tier-1 + 9 tier-0 + 1 → one tier-2
        base = (0..9).map(|_| delta(1)).chain((0..9).map(|_| delta(0))).collect();
        assert_eq!(
            tier_plan(&base, 10, 3),
            TierPlan { consumed: (0..18).collect(), tier: 2 }
        );
        // fewer than T − 1 in tier 0: no merge
        base = (0..8).map(|_| delta(0)).collect();
        assert_eq!(tier_plan(&base, 10, 3), TierPlan { consumed: vec![], tier: 0 });
        // the top tier never merges inline
        base = (0..9).map(|_| delta(2)).chain((0..9).map(|_| delta(1))).collect();
        base.extend((0..9).map(|_| delta(0)));
        assert_eq!(
            tier_plan(&base, 10, 3),
            TierPlan { consumed: (9..27).collect(), tier: 2 }
        );
        let single = tier_plan(&(0..20).map(|_| delta(0)).collect::<Vec<_>>(), 2, 1);
        assert_eq!(single, TierPlan { consumed: vec![], tier: 0 });

        let table: Vec<Vec<usize>> = [
            [1, 0],
            [2, 0],
            [0, 1],
            [1, 1],
            [2, 1],
            [0, 2],
            [1, 2],
            [2, 2],
            [0, 3],
            [1, 3],
        ]
        .map(Vec::from)
        .into();
        assert_eq!(simulate(10, 3, 2), table);

        let counts = simulate(1000, 10, 3);
        assert_eq!(counts[98], [9, 9, 0]);
        assert_eq!(counts[99], [0, 0, 1]);
        // the N§8.4 bound before compaction: (L − 1)·(T − 1) below the top tier
        assert!(counts.iter().all(|c| c[0] + c[1] <= 18));
    }
}
