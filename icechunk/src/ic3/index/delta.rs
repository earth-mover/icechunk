//! Index deltas (N§8.4): newest-wins merges of delta entries, the tier decision of a
//! commit, delta writes, and the entries of an index visible in a snapshot.

use std::{
    cmp::Ordering,
    collections::{BinaryHeap, binary_heap::PeekMut},
    pin::pin,
    sync::Arc,
};

use async_stream::try_stream;
use futures::{
    Stream, StreamExt as _, TryStreamExt as _, future::try_join_all, stream::BoxStream,
};
use icechunk_types::error::ICResultCtxExt as _;

use crate::{
    asset_manager::AssetManager,
    format::{
        SnapshotId,
        v3::page::{BTreeDeltaData, LeafEntries},
    },
    ic3::{
        index::btree_data,
        malformed,
        pack::{TreePolicy, build_tree},
        snapshot::TreeSel,
        tree::{KeyRange, TreeReader, one_range},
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

/// A heap with the current entry of each input.
/// It applies the rules of `merge_newest_wins`.
struct NewestWins {
    heap: BinaryHeap<Head>,
}

impl NewestWins {
    fn new(inputs: usize) -> Self {
        Self { heap: BinaryHeap::with_capacity(inputs) }
    }

    /// Pushes the next entry of input `src`; `prev` is the key it follows, if any.
    fn push(
        &mut self,
        src: usize,
        entry: Option<DeltaEntry>,
        prev: Option<&[u8]>,
    ) -> crate::repository::RepositoryResult<()> {
        let Some(entry) = entry else { return Ok(()) };
        if prev.is_some_and(|prev| entry.key.as_slice() <= prev) {
            return Err(malformed(format!("delta merge input {src}: keys out of order")));
        }
        self.heap.push(Head { entry, src });
        Ok(())
    }

    /// The winning entry of the smallest key. `used` gets the inputs whose entry was
    /// used up.
    fn pop(&mut self, used: &mut Vec<usize>) -> Option<DeltaEntry> {
        let Head { entry, src } = self.heap.pop()?;
        used.clear();
        used.push(src);
        // older entries of the same key lose
        while let Some(top) = self.heap.peek_mut() {
            if top.entry.key != entry.key {
                break;
            }
            used.push(PeekMut::pop(top).src);
        }
        Some(entry)
    }
}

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
    let mut merge = NewestWins::new(iters.len());
    for (src, it) in iters.iter_mut().enumerate() {
        merge.push(src, it.next(), None).inject()?;
    }
    let mut used = Vec::with_capacity(iters.len());
    while let Some(entry) = merge.pop(&mut used) {
        for &src in &used {
            merge.push(src, iters[src].next(), Some(&entry.key)).inject()?;
        }
        out.push(entry);
    }
    Ok(out)
}

/// `merge_newest_wins` over streams, lazily.
pub(crate) fn merge_newest_wins_stream<'a>(
    mut inputs: Vec<BoxStream<'a, SessionResult<DeltaEntry>>>,
) -> impl Stream<Item = SessionResult<DeltaEntry>> + Send + 'a {
    try_stream! {
        let mut merge = NewestWins::new(inputs.len());
        let firsts = try_join_all(inputs.iter_mut().map(|s| s.try_next())).await?;
        for (src, first) in firsts.into_iter().enumerate() {
            merge.push(src, first, None).inject()?;
        }
        let mut used = Vec::with_capacity(inputs.len());
        while let Some(entry) = merge.pop(&mut used) {
            for &src in &used {
                let next = inputs[src].try_next().await?;
                merge.push(src, next, Some(&entry.key)).inject()?;
            }
            yield entry;
        }
    }
}

fn check_ascending(entries: &[DeltaEntry]) -> crate::repository::RepositoryResult<()> {
    match entries.windows(2).position(|w| w[0].key >= w[1].key) {
        Some(i) => Err(malformed(format!("delta entries out of order at {}", i + 1))),
        None => Ok(()),
    }
}

/// What a commit does to an index's delta list, decided from the base's list alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TierPlan {
    /// Positions in the index's delta list merged into the new delta, ascending
    /// (empty: the commit's entries become a tier-0 delta).
    pub consumed: Vec<usize>,
    /// The new delta's tier.
    pub tier: u8,
}

/// N§8.4, over one index's deltas, oldest first: the commit's entries enter tier 0;
/// while a tier below the top would reach `fanout` deltas, its deltas and the entries
/// move up one tier. The top tier (`tiers - 1`) never merges inline.
pub fn tier_plan(deltas: &[BTreeDeltaData], fanout: u8, tiers: u8) -> TierPlan {
    let top = tiers.saturating_sub(1);
    let in_tier = |t: u8| deltas.iter().enumerate().filter(move |(_, d)| d.tier == t);
    let mut consumed = Vec::new();
    let mut tier = 0u8;
    while tier < top && in_tier(tier).count() + 1 >= usize::from(fanout) {
        consumed.extend(in_tier(tier).map(|(i, _)| i));
        tier += 1;
    }
    consumed.sort_unstable();
    TierPlan { consumed, tier }
}

/// One delta from one index's sorted entries; `None` when there are none. The root
/// is embedded within `root_budget`.
pub async fn write_delta(
    am: &AssetManager,
    entries: Vec<DeltaEntry>,
    tier: u8,
    policy: &TreePolicy,
    root_budget: u64,
) -> SessionResult<Option<BTreeDeltaData>> {
    let (min_key, max_key) = match (entries.first(), entries.last()) {
        (Some(first), Some(last)) => (first.key.clone(), last.key.clone()),
        _ => return Ok(None),
    };
    let policy = TreePolicy { root_budget, ..*policy };
    let puts = entries.iter().filter(|e| e.put).count() as u64;
    let n = entries.len() as u64;
    let leaf =
        LeafEntries::BTreeDelta(entries.into_iter().map(|e| (e.key, e.put)).collect());
    let tree = TreeSel::Delta { index: 0, delta: 0 };
    let tree = build_tree(am, tree, leaf, &policy).await.inject()?;
    Ok(Some(BTreeDeltaData {
        id: SnapshotId::random(),
        tier,
        tree,
        min_key,
        max_key,
        puts,
        tombstones: n - puts,
    }))
}

/// The entries of delta `tree` of the reader's snapshot in `[lo, hi)`.
pub(crate) async fn delta_entries(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    lo: Vec<u8>,
    hi: Option<Vec<u8>>,
) -> SessionResult<Vec<DeltaEntry>> {
    delta_stream(reader, tree, one_range(lo, hi)).try_collect().await
}

/// The entries of delta `tree` in `ranges`, read lazily.
pub(crate) fn delta_stream<'a>(
    reader: &'a TreeReader<'a>,
    tree: TreeSel,
    ranges: Arc<[KeyRange]>,
) -> impl Stream<Item = SessionResult<DeltaEntry>> + Send + 'a {
    try_stream! {
        let mut leaves = pin!(reader.scan_ranges(tree, ranges));
        while let Some((leaf, range)) = leaves.try_next().await.inject()? {
            for (key, i) in leaf.keys_iter(range.clone()).zip(range) {
                yield DeltaEntry { key: key.inject()?, put: leaf.delta_put(i).inject()? };
            }
        }
    }
}

/// The deltas of the index at position `index` overlapping `[lo, hi)`, oldest first.
pub(crate) fn overlapping_deltas(
    index: usize,
    deltas: &[BTreeDeltaData],
    lo: &[u8],
    hi: Option<&[u8]>,
) -> Vec<TreeSel> {
    deltas
        .iter()
        .enumerate()
        .filter(|(_, d)| {
            d.max_key.as_slice() >= lo && hi.is_none_or(|hi| d.min_key.as_slice() < hi)
        })
        .map(|(delta, _)| TreeSel::Delta { index, delta })
        .collect()
}

/// Entries of an index visible in a snapshot over `ranges`, a `scan_ranges` list: a lazy
/// newest-wins merge of tree and deltas, no tombstones. First reads run together.
pub fn visible_entries<'a>(
    reader: &'a TreeReader<'a>,
    index: usize,
    ranges: Arc<[KeyRange]>,
) -> impl Stream<Item = SessionResult<Vec<u8>>> + 'a {
    try_stream! {
        let btree = btree_data(reader.snapshot().inject()?, index)?;
        // The deltas that meet the span of the ranges. Each delta scan selects its leaves.
        let deltas = match (ranges.first(), ranges.last()) {
            (Some((lo, _)), Some((_, hi))) => {
                overlapping_deltas(index, &btree.deltas, lo, hi.as_deref())
            }
            _ => Vec::new(),
        };
        let deltas = deltas
            .into_iter()
            .map(|tree| delta_stream(reader, tree, Arc::clone(&ranges)).boxed())
            .collect();
        let mut overlay = pin!(merge_newest_wins_stream(deltas).peekable());
        let mut leaves =
            pin!(reader.scan_ranges(TreeSel::Index(index), ranges).peekable());
        // Peek both inputs to start their reads, which then continue in the background.
        // A peeked error stays in the stream.
        futures::join!(overlay.as_mut().peek(), leaves.as_mut().peek());
        while let Some((leaf, range)) = leaves.try_next().await.inject()? {
            for key in leaf.keys_iter(range) {
                let key = key.inject()?;
                // An error matches the predicate, so `?` returns it here.
                while let Some(e) = overlay
                    .as_mut()
                    .next_if(|e| e.as_ref().map_or(true, |e| e.key < key))
                    .await
                {
                    let e = e?;
                    if e.put {
                        yield e.key;
                    }
                }
                match overlay
                    .as_mut()
                    .next_if(|e| e.as_ref().map_or(true, |e| e.key == key))
                    .await
                    .transpose()?
                {
                    Some(e) if !e.put => {}
                    _ => yield key,
                }
            }
        }
        while let Some(e) = overlay.try_next().await? {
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

    fn stream_inputs(
        inputs: Vec<Vec<DeltaEntry>>,
    ) -> Vec<BoxStream<'static, SessionResult<DeltaEntry>>> {
        inputs
            .into_iter()
            .map(|i| futures::stream::iter(i.into_iter().map(Ok)).boxed())
            .collect()
    }

    #[icechunk_macros::tokio_test]
    async fn stream_merge_matches_vec_merge() -> SessionResult<()> {
        let cases = vec![
            vec![
                vec![put("a"), put("c"), put("e"), del("g")],
                vec![del("a"), put("b"), put("g")],
                vec![put("a"), del("c"), del("h")],
            ],
            vec![],
            vec![vec![], vec![]],
            vec![vec![del("x")]],
        ];
        for inputs in cases {
            let expected = merge_newest_wins(inputs.clone())?;
            let merged: Vec<_> =
                merge_newest_wins_stream(stream_inputs(inputs)).try_collect().await?;
            assert_eq!(merged, expected);
        }
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn stream_merge_reports_out_of_order() {
        let unsorted = vec![vec![put("a"), put("d")], vec![put("b"), put("c"), put("c")]];
        let err = merge_newest_wins_stream(stream_inputs(unsorted))
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("keys out of order"), "{err}");
    }

    fn delta(tier: u8) -> BTreeDeltaData {
        BTreeDeltaData {
            id: SnapshotId::random(),
            tier,
            tree: TreeSel::Delta { index: 0, delta: 0 }.empty_root(),
            min_key: Vec::new(),
            max_key: Vec::new(),
            puts: 0,
            tombstones: 0,
        }
    }

    #[icechunk_macros::test]
    fn overlapping_deltas_of_one_index() {
        let ranged = |min: &str, max: &str| BTreeDeltaData {
            min_key: min.as_bytes().to_vec(),
            max_key: max.as_bytes().to_vec(),
            ..delta(0)
        };
        let deltas = [ranged("a", "c"), ranged("d", "f"), ranged("g", "g")];
        let sel = |delta| TreeSel::Delta { index: 4, delta };
        assert_eq!(overlapping_deltas(4, &deltas, b"c", Some(b"g")), [sel(0), sel(1)]);
        assert_eq!(overlapping_deltas(4, &deltas, b"d", None), [sel(1), sel(2)]);
        assert_eq!(overlapping_deltas(4, &deltas, b"c1", Some(b"d")), []);
        assert_eq!(overlapping_deltas(4, &[], b"", None), []);
    }

    /// The deltas per tier after each of `commits` commits that follow their plan.
    fn simulate(commits: usize, fanout: u8, tiers: u8) -> Vec<Vec<usize>> {
        let mut list: Vec<BTreeDeltaData> = Vec::new();
        let mut counts = Vec::new();
        for _ in 0..commits {
            let plan = tier_plan(&list, fanout, tiers);
            let mut next: Vec<BTreeDeltaData> = list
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
        let mut base: Vec<BTreeDeltaData> = (0..9).map(|_| delta(0)).collect();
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
