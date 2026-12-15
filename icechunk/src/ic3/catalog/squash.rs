//! The kept set and the new links of an expiration: entries and seeds in, plan out.
//! No I/O.

use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    ops::Range,
};

use crate::{
    format::{SnapshotId, v3::repo_info::SnapshotEntry},
    ic3::{invalid, malformed},
    repository::RepositoryResult,
};

/// No row.
const NONE: u32 = u32::MAX;

/// Snapshot entries as a scan yields them, in any order.
#[derive(Debug, Default)]
pub(crate) struct Entries {
    ids: Vec<SnapshotId>,
    generation: Vec<u64>,
    parent: Vec<Option<SnapshotId>>,
    /// By scan position; few entries have one.
    merge_source: Vec<(u32, SnapshotId)>,
    merged: Vec<(u32, Vec<SnapshotId>)>,
    /// Scan positions of the entries marked `history_may_be_missing`; few are.
    marked: Vec<u32>,
    seed: Vec<bool>,
}

impl Entries {
    pub(crate) fn push(&mut self, id: SnapshotId, entry: &SnapshotEntry, seed: bool) {
        if entry.history_may_be_missing {
            self.marked.push(self.ids.len() as u32);
        }
        self.push_links(
            id,
            entry.generation,
            entry.parent_id.clone(),
            entry.merge_source.clone(),
            &entry.merged_ancestors,
            seed,
        );
    }

    pub(crate) fn push_links(
        &mut self,
        id: SnapshotId,
        generation: u64,
        parent: Option<SnapshotId>,
        merge_source: Option<SnapshotId>,
        merged_ancestors: &[SnapshotId],
        seed: bool,
    ) {
        let position = self.ids.len() as u32;
        self.ids.push(id);
        self.generation.push(generation);
        self.parent.push(parent);
        if let Some(source) = merge_source {
            self.merge_source.push((position, source));
        }
        if !merged_ancestors.is_empty() {
            self.merged.push((position, merged_ancestors.to_vec()));
        }
        self.seed.push(seed);
    }

    pub(crate) fn len(&self) -> usize {
        self.ids.len()
    }

    /// The entries by ascending id, their links as rows, and the seed flag of each
    /// row. `Malformed` for a snapshot with two entries, a link without an entry and
    /// a link that doesn't go to a lower generation.
    pub(crate) fn resolve(self) -> RepositoryResult<(Graph, Vec<bool>)> {
        let Entries { ids, generation, parent, merge_source, merged, marked, seed } =
            self;
        let n = ids.len();
        if n >= NONE as usize {
            return Err(invalid(format!("{n} snapshot entries")));
        }
        let mut order: Vec<u32> = (0..n as u32).collect();
        order.sort_unstable_by(|a, b| ids[*a as usize].cmp(&ids[*b as usize]));
        // the row of each scan position
        let mut row = vec![0u32; n];
        for (r, position) in order.iter().enumerate() {
            row[*position as usize] = r as u32;
        }
        let sorted_ids: Vec<SnapshotId> =
            order.iter().map(|p| ids[*p as usize].clone()).collect();
        drop(ids);
        if let Some(w) = sorted_ids.windows(2).find(|w| w[0] == w[1]) {
            return Err(malformed(format!("snapshot {} has two entries", w[0])));
        }
        let sorted_generation: Vec<u64> =
            order.iter().map(|p| generation[*p as usize]).collect();
        let sorted_seed: Vec<bool> = order.iter().map(|p| seed[*p as usize]).collect();
        drop((generation, seed, order));
        let mut sorted_marked = vec![false; n];
        for position in &marked {
            sorted_marked[row[*position as usize] as usize] = true;
        }

        let link = |from: u32, to: &SnapshotId| -> RepositoryResult<u32> {
            let source = &sorted_ids[from as usize];
            let Ok(target) = sorted_ids.binary_search(to) else {
                return Err(malformed(format!(
                    "snapshot {source} links to {to}, which is not in the repo info"
                )));
            };
            if sorted_generation[target] >= sorted_generation[from as usize] {
                return Err(malformed(format!(
                    "snapshot {source} links to {to}, which is not at a lower generation"
                )));
            }
            Ok(target as u32)
        };
        let mut parent_rows = vec![NONE; n];
        for (position, p) in parent.iter().enumerate() {
            if let Some(p) = p {
                let from = row[position];
                parent_rows[from as usize] = link(from, p)?;
            }
        }
        drop(parent);
        let mut source_rows = vec![NONE; n];
        for (position, s) in &merge_source {
            let from = row[*position as usize];
            source_rows[from as usize] = link(from, s)?;
        }
        let mut merged_rows = HashMap::with_capacity(merged.len());
        for (position, list) in &merged {
            let from = row[*position as usize];
            let mut rows = list
                .iter()
                .map(|m| link(from, m))
                .collect::<RepositoryResult<Vec<_>>>()?;
            rows.sort_unstable();
            merged_rows.insert(from, rows);
        }
        let graph = Graph {
            ids: sorted_ids,
            generation: sorted_generation,
            parent: parent_rows,
            merge_source: source_rows,
            merged: merged_rows,
            marked: sorted_marked,
        };
        Ok((graph, sorted_seed))
    }
}

/// Every snapshot entry of one repo info version. A row is a snapshot; rows ascend
/// by id.
#[derive(Debug)]
pub(crate) struct Graph {
    ids: Vec<SnapshotId>,
    generation: Vec<u64>,
    /// `NONE` for a snapshot without one.
    parent: Vec<u32>,
    merge_source: Vec<u32>,
    /// Ascending rows.
    merged: HashMap<u32, Vec<u32>>,
    /// Per row, whether the entry is marked `history_may_be_missing`.
    marked: Vec<bool>,
}

impl Graph {
    pub(crate) fn len(&self) -> usize {
        self.ids.len()
    }

    /// Ascending.
    pub(crate) fn ids(&self) -> &[SnapshotId] {
        &self.ids
    }

    #[cfg(test)]
    pub(crate) fn id(&self, row: u32) -> &SnapshotId {
        &self.ids[row as usize]
    }

    pub(crate) fn row_of(&self, id: &SnapshotId) -> Option<u32> {
        self.ids.binary_search(id).ok().map(|row| row as u32)
    }

    /// The parent, the merge source and the merged ancestors of `row`.
    pub(crate) fn links(&self, row: u32) -> impl Iterator<Item = u32> + '_ {
        [self.parent[row as usize], self.merge_source[row as usize]]
            .into_iter()
            .filter(|link| *link != NONE)
            .chain(self.merged.get(&row).into_iter().flatten().copied())
    }

    /// Per row, whether `roots` reach it over the links; a root reaches itself.
    pub(crate) fn reached(&self, roots: impl IntoIterator<Item = u32>) -> Vec<bool> {
        let mut seen = vec![false; self.len()];
        let mut stack: Vec<u32> = Vec::new();
        for root in roots {
            if !std::mem::replace(&mut seen[root as usize], true) {
                stack.push(root);
            }
        }
        while let Some(row) = stack.pop() {
            for link in self.links(row) {
                if !std::mem::replace(&mut seen[link as usize], true) {
                    stack.push(link);
                }
            }
        }
        seen
    }
}

/// The links expiration gives a kept snapshot, and its mark.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NewLinks {
    pub(crate) parent_id: Option<SnapshotId>,
    pub(crate) merge_source: Option<SnapshotId>,
    /// Ascending.
    pub(crate) merged_ancestors: Vec<SnapshotId>,
    /// The entry's mark after the expiration: it had it, or the mark of a released
    /// snapshot reaches it over released snapshots alone.
    pub(crate) history_may_be_missing: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Squashed {
    /// Ascending.
    pub(crate) released: Vec<SnapshotId>,
    /// See [`runs_of`].
    pub(crate) runs: Vec<Range<usize>>,
    /// The kept snapshots whose links change, by ascending id.
    pub(crate) edited: Vec<(SnapshotId, NewLinks)>,
    /// The kept snapshots that are not seeds. Ascending.
    pub(crate) kept_as_merge_base: Vec<SnapshotId>,
}

/// The ids of the rows marked in `removed`, ascending, and the runs of adjacent rows
/// among them, as index ranges of those ids: no other entry of the graph has an id
/// inside a run.
pub(crate) fn runs_of(
    graph: &Graph,
    removed: &[bool],
) -> (Vec<SnapshotId>, Vec<Range<usize>>) {
    let mut ids = Vec::new();
    let mut runs: Vec<Range<usize>> = Vec::new();
    let mut previous: Option<usize> = None;
    for (row, _) in removed.iter().enumerate().filter(|(_, removed)| **removed) {
        match runs.last_mut() {
            Some(run) if previous.is_some_and(|p| p + 1 == row) => run.end += 1,
            _ => runs.push(ids.len()..ids.len() + 1),
        }
        ids.push(graph.ids[row].clone());
        previous = Some(row);
    }
    (ids, runs)
}

/// Per kept snapshot, the kept snapshots directly below it: the first one found,
/// then the others, which few snapshots have.
struct Direct {
    first: Vec<u32>,
    more: HashMap<u32, Vec<u32>>,
}

impl Direct {
    fn new(n: usize) -> Self {
        Direct { first: vec![NONE; n], more: HashMap::new() }
    }

    fn add(&mut self, row: u32, below: u32) {
        let first = &mut self.first[row as usize];
        if *first == NONE {
            *first = below;
        } else {
            self.more.entry(row).or_default().push(below);
        }
    }

    fn below(&self, row: u32) -> impl Iterator<Item = u32> + '_ {
        Some(self.first[row as usize])
            .filter(|first| *first != NONE)
            .into_iter()
            .chain(self.more.get(&row).into_iter().flatten().copied())
    }
}

/// Whether kept `ancestor` is an ancestor of kept `of`: a walk over `direct` from
/// `of` that stops at `ancestor`'s generation.
fn is_kept_ancestor(graph: &Graph, direct: &Direct, ancestor: u32, of: u32) -> bool {
    let floor = graph.generation[ancestor as usize];
    let mut stack = vec![of];
    let mut seen: HashSet<u32> = HashSet::new();
    while let Some(row) = stack.pop() {
        for below in direct.below(row) {
            if below == ancestor {
                return true;
            }
            if graph.generation[below as usize] > floor && seen.insert(below) {
                stack.push(below);
            }
        }
    }
    false
}

/// The candidates that have no other candidate as an ancestor.
fn minimal(
    graph: &Graph,
    direct: &Direct,
    first: u32,
    more: Option<Vec<u32>>,
) -> Vec<u32> {
    if first == NONE {
        return Vec::new();
    }
    let Some(mut all) = more else { return vec![first] };
    all.push(first);
    all.sort_unstable();
    all.dedup();
    if all.len() == 1 {
        return all;
    }
    // an ancestor is at a lower generation, so it is accepted before its descendants
    all.sort_by_key(|c| graph.generation[*c as usize]);
    let mut out: Vec<u32> = Vec::new();
    for candidate in all {
        if !out.iter().any(|a| is_kept_ancestor(graph, direct, *a, candidate)) {
            out.push(candidate);
        }
    }
    out
}

/// The kept set and the new links (the spec's "Kept set and links"). `seed` has one
/// flag per row and must hold every snapshot without a parent.
pub(crate) fn squash(graph: &Graph, seed: &[bool]) -> RepositoryResult<Squashed> {
    let n = graph.len();
    if seed.len() != n {
        return Err(invalid(format!("{} seed flags for {n} snapshots", seed.len())));
    }
    if let Some(row) = (0..n).find(|r| graph.parent[*r] == NONE && !seed[*r]) {
        return Err(invalid(format!(
            "snapshot {} has no parent and is not a seed",
            graph.ids[row]
        )));
    }

    // newest generation first; every link points to a lower generation
    let mut order: Vec<u32> = (0..n as u32).collect();
    order.sort_unstable_by_key(|row| Reverse(graph.generation[*row as usize]));

    let mut kept = vec![false; n];
    // the candidates handed down to each row: the first one, then the others
    let mut first = vec![NONE; n];
    let mut more: HashMap<u32, Vec<u32>> = HashMap::new();
    // direct[c]: the kept snapshots directly below c
    let mut direct = Direct::new(n);

    for &v in &order {
        let below = minimal(graph, &direct, first[v as usize], more.remove(&v));
        let pass_down = if seed[v as usize] || below.len() >= 2 {
            kept[v as usize] = true;
            for c in &below {
                direct.add(*c, v);
            }
            Some(v)
        } else {
            below.first().copied()
        };
        if let Some(candidate) = pass_down {
            for u in graph.links(v) {
                if first[u as usize] == NONE {
                    first[u as usize] = candidate;
                } else if first[u as usize] != candidate {
                    more.entry(u).or_default().push(candidate);
                }
            }
        }
    }
    drop((first, more));

    // oldest generation first: the nearest kept snapshot on each parent chain, and
    // whether the mark of a released snapshot reaches the row over released
    // snapshots alone
    let mut nearest = vec![NONE; n];
    let mut missing = vec![false; n];
    for &v in order.iter().rev() {
        let row = v as usize;
        let parent = graph.parent[row];
        if parent != NONE {
            nearest[row] =
                if kept[parent as usize] { parent } else { nearest[parent as usize] };
        }
        let through_released =
            graph.links(v).any(|u| !kept[u as usize] && missing[u as usize]);
        missing[row] = through_released || (!kept[row] && graph.marked[row]);
    }
    drop(order);

    let mut edited = Vec::new();
    let mut kept_as_merge_base = Vec::new();
    for v in 0..n as u32 {
        let row = v as usize;
        if !kept[row] {
            continue;
        }
        if !seed[row] {
            kept_as_merge_base.push(graph.ids[row].clone());
        }
        let parent = nearest[row];
        let source =
            Some(graph.merge_source[row]).filter(|s| *s != NONE && kept[*s as usize]);
        let mut merged: Vec<u32> = direct
            .below(v)
            .filter(|below| *below != parent && Some(*below) != source)
            .collect();
        merged.sort_unstable();
        let old_merged = graph.merged.get(&v).map_or(&[][..], Vec::as_slice);
        let mark = graph.marked[row] || missing[row];
        if parent != graph.parent[row]
            || source.unwrap_or(NONE) != graph.merge_source[row]
            || merged != old_merged
            || mark != graph.marked[row]
        {
            let id_of = |r: u32| graph.ids[r as usize].clone();
            edited.push((
                graph.ids[row].clone(),
                NewLinks {
                    parent_id: (parent != NONE).then(|| id_of(parent)),
                    merge_source: source.map(id_of),
                    merged_ancestors: merged.into_iter().map(id_of).collect(),
                    history_may_be_missing: mark,
                },
            ));
        }
    }

    let removed: Vec<bool> = kept.iter().map(|k| !k).collect();
    let (released, runs) = runs_of(graph, &removed);
    Ok(Squashed { released, runs, edited, kept_as_merge_base })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
    };

    use icechunk_macros::tokio_test;
    use rand::{RngExt as _, SeedableRng as _, rngs::SmallRng};

    use super::*;
    use crate::{
        asset_manager::AssetManager,
        format::{
            IcechunkFormatErrorKind, repo_info::MergeBase, snapshot::SnapshotProperties,
            v3::V3Error,
        },
        ic3::{
            catalog::snapshots::{
                SnapshotTable, merge_base,
                tests::{at, hand_built, is_malformed},
            },
            test_utils::metered_manager,
        },
        repository::RepositoryErrorKind,
    };

    pub(crate) fn id(i: usize) -> SnapshotId {
        let mut bytes = [0u8; 12];
        bytes[4..].copy_from_slice(&(i as u64).to_be_bytes());
        SnapshotId::new(bytes)
    }

    /// Per snapshot, in id order: parent, merge source and merged ancestors, as
    /// positions of earlier snapshots.
    pub(crate) type Shape = Vec<(Option<usize>, Option<usize>, Vec<usize>)>;

    /// Generations by depth over all links.
    pub(crate) fn generations(shape: &Shape) -> Vec<u64> {
        let mut out: Vec<u64> = Vec::new();
        for (p, m, extra) in shape {
            let g =
                p.iter().chain(m).chain(extra).map(|l| out[*l] + 1).max().unwrap_or(0);
            out.push(g);
        }
        out
    }

    /// Row `i` is position `i`.
    pub(crate) fn graph_of(shape: &Shape, seeds: &[usize]) -> (Graph, Vec<bool>) {
        let generation = generations(shape);
        let mut entries = Entries::default();
        for (i, (p, m, extra)) in shape.iter().enumerate() {
            let merged: Vec<SnapshotId> = extra.iter().map(|e| id(*e)).collect();
            entries.push_links(
                id(i),
                generation[i],
                p.map(id),
                m.map(id),
                &merged,
                seeds.contains(&i),
            );
        }
        entries.resolve().expect("a valid history")
    }

    pub(crate) fn ids(positions: &[usize]) -> Vec<SnapshotId> {
        positions.iter().map(|p| id(*p)).collect()
    }

    pub(crate) fn links(
        parent: Option<usize>,
        merge: Option<usize>,
        merged: &[usize],
    ) -> NewLinks {
        NewLinks {
            parent_id: parent.map(id),
            merge_source: merge.map(id),
            merged_ancestors: ids(merged),
            history_may_be_missing: false,
        }
    }

    fn squashed(shape: &Shape, seeds: &[usize]) -> Squashed {
        let (graph, seed) = graph_of(shape, seeds);
        squash(&graph, &seed).expect("a plan")
    }

    fn plain(parent: Option<usize>) -> (Option<usize>, Option<usize>, Vec<usize>) {
        (parent, None, Vec::new())
    }

    fn merge(parent: usize, source: usize) -> (Option<usize>, Option<usize>, Vec<usize>) {
        (Some(parent), Some(source), Vec::new())
    }

    fn marked_links(
        parent: Option<usize>,
        merge: Option<usize>,
        merged: &[usize],
    ) -> NewLinks {
        NewLinks { history_may_be_missing: true, ..links(parent, merge, merged) }
    }

    /// Like `graph_of`, through `Entries::push`, with the snapshots at `marked`
    /// marked `history_may_be_missing`.
    fn marked_graph_of(
        shape: &Shape,
        seeds: &[usize],
        marked: &[usize],
    ) -> (Graph, Vec<bool>) {
        let generation = generations(shape);
        let mut entries = Entries::default();
        for (i, (p, m, extra)) in shape.iter().enumerate() {
            let entry = SnapshotEntry {
                parent_id: p.map(id),
                merge_source: m.map(id),
                merged_ancestors: ids(extra),
                history_may_be_missing: marked.contains(&i),
                flushed_at: at(0),
                generation: generation[i],
                message: String::new(),
                metadata: SnapshotProperties::new(),
            };
            entries.push(id(i), &entry, seeds.contains(&i));
        }
        entries.resolve().expect("a valid history")
    }

    fn squashed_marked(shape: &Shape, seeds: &[usize], marked: &[usize]) -> Squashed {
        let (graph, seed) = marked_graph_of(shape, seeds, marked);
        squash(&graph, &seed).expect("a plan")
    }

    /// The position of `id(i)`.
    fn position_of(id: &SnapshotId) -> usize {
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&id.0[4..12]);
        u64::from_be_bytes(bytes) as usize
    }

    #[test]
    fn a_released_mark_moves_to_the_kept_snapshot_above_it() {
        let chain: Shape = (0..5usize).map(|i| plain(i.checked_sub(1))).collect();
        let s = squashed_marked(&chain, &[0, 4], &[2]);
        assert_eq!(s.released, ids(&[1, 2, 3]));
        assert_eq!(s.edited, vec![(id(4), marked_links(Some(0), None, &[]))]);

        // a kept marked snapshot keeps its mark and hands it to nothing
        let s = squashed_marked(&chain, &[0, 4], &[0]);
        assert_eq!(s.edited, vec![(id(4), links(Some(0), None, &[]))]);
        let s = squashed_marked(&chain, &[0, 4], &[4]);
        assert_eq!(s.edited, vec![(id(4), marked_links(Some(0), None, &[]))]);
        // nothing released, nothing edited
        let s = squashed_marked(&chain, &[0, 1, 2, 3, 4], &[2]);
        assert!(s.released.is_empty() && s.edited.is_empty());
    }

    #[test]
    fn a_released_run_marks_only_the_kept_snapshot_right_above_it() {
        // 0 ← 1 ← 2 ← 3 ← 4 ← 5 ← 6, kept 0, 3 and 6
        let chain: Shape = (0..7usize).map(|i| plain(i.checked_sub(1))).collect();
        let s = squashed_marked(&chain, &[0, 3, 6], &[1]);
        assert_eq!(s.released, ids(&[1, 2, 4, 5]));
        // 6 reaches the mark through 3, which has it now
        assert_eq!(
            s.edited,
            vec![
                (id(3), marked_links(Some(0), None, &[])),
                (id(6), links(Some(3), None, &[]))
            ]
        );
        let s = squashed_marked(&chain, &[0, 3, 6], &[5]);
        assert_eq!(
            s.edited,
            vec![
                (id(3), links(Some(0), None, &[])),
                (id(6), marked_links(Some(3), None, &[]))
            ]
        );
    }

    #[test]
    fn marks_follow_merges() {
        // main: 0 ← 1 ← 2 ← 4 ← 5; dev: 1 ← 3 ← 6; 4 merges 3 into main
        let shape: Shape = vec![
            plain(None),
            plain(Some(0)),
            plain(Some(1)),
            plain(Some(1)),
            merge(2, 3),
            plain(Some(4)),
            plain(Some(3)),
        ];
        // on main only: through the released merge commit 4
        for marked in [2, 4] {
            let s = squashed_marked(&shape, &[0, 5, 6], &[marked]);
            assert_eq!(s.released, ids(&[1, 2, 4]));
            assert_eq!(
                s.edited,
                vec![
                    (id(3), links(Some(0), None, &[])),
                    (id(5), marked_links(Some(0), None, &[3]))
                ],
                "marked {marked}"
            );
        }
        // below the fork: both sides; 6 reaches it through 3
        let s = squashed_marked(&shape, &[0, 5, 6], &[1]);
        assert_eq!(
            s.edited,
            vec![
                (id(3), marked_links(Some(0), None, &[])),
                (id(5), marked_links(Some(0), None, &[3]))
            ]
        );
    }

    #[test]
    fn re_attached_branches_keep_their_marks() {
        // as the upgrade leaves two branches Icechunk 2 expiration re-attached to
        // the initial snapshot: 0 ← 1 ← 2 and 0 ← 3 ← 4, with 1 and 3 marked
        let shape: Shape = vec![
            plain(None),
            plain(Some(0)),
            plain(Some(1)),
            plain(Some(0)),
            plain(Some(3)),
        ];
        let s = squashed_marked(&shape, &[0, 2, 4], &[1, 3]);
        assert_eq!(s.released, ids(&[1, 3]));
        assert_eq!(
            s.edited,
            vec![
                (id(2), marked_links(Some(0), None, &[])),
                (id(4), marked_links(Some(0), None, &[]))
            ]
        );
        let s = squashed_marked(&shape, &[0, 2, 4], &[1]);
        assert_eq!(
            s.edited,
            vec![
                (id(2), marked_links(Some(0), None, &[])),
                (id(4), links(Some(0), None, &[]))
            ]
        );
    }

    #[test]
    fn a_marked_merge_base_keeps_its_mark() {
        // main: 0 ← 1 ← 2 ← 3; a branch: 1 ← 4 ← 5; 1 is kept as their merge base
        let shape: Shape = vec![
            plain(None),
            plain(Some(0)),
            plain(Some(1)),
            plain(Some(2)),
            plain(Some(1)),
            plain(Some(4)),
        ];
        let s = squashed_marked(&shape, &[0, 3, 5], &[1]);
        assert_eq!(s.released, ids(&[2, 4]));
        assert_eq!(
            s.edited,
            vec![(id(3), links(Some(1), None, &[])), (id(5), links(Some(1), None, &[]))]
        );
    }

    /// Every kept snapshot reaches a marked snapshot over its links after the
    /// expiration exactly when it did before, and no mark is removed.
    #[test]
    fn kept_snapshots_reach_a_mark_as_before() {
        for seed in 0..200 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let n = rng.random_range(1..=24);
            let shape = random_shape(&mut rng, n);
            let mut seeds: Vec<usize> = (1..n).filter(|_| rng.random_bool(0.3)).collect();
            seeds.push(0);
            let marked: Vec<usize> = (0..n).filter(|_| rng.random_bool(0.15)).collect();
            let context =
                format!("seed {seed}, seeds {seeds:?}, marked {marked:?} in {shape:?}");
            let plan = squashed_marked(&shape, &seeds, &marked);
            let released: BTreeSet<usize> =
                plan.released.iter().map(position_of).collect();
            let edited: BTreeMap<usize, &NewLinks> =
                plan.edited.iter().map(|(id, l)| (position_of(id), l)).collect();

            // the links and marks the plan leaves to the kept snapshots
            let mut left: BTreeMap<usize, (Vec<usize>, bool)> = BTreeMap::new();
            for v in (0..n).filter(|v| !released.contains(v)) {
                let was_marked = marked.contains(&v);
                let (links, mark) = match edited.get(&v) {
                    Some(l) => (
                        l.parent_id
                            .iter()
                            .chain(&l.merge_source)
                            .chain(&l.merged_ancestors)
                            .map(position_of)
                            .collect(),
                        l.history_may_be_missing,
                    ),
                    None => {
                        let (p, m, extra) = &shape[v];
                        (p.iter().chain(m).chain(extra).copied().collect(), was_marked)
                    }
                };
                assert!(mark || !was_marked, "{v} lost its mark: {context}");
                left.insert(v, (links, mark));
            }

            let anc = ancestors(&shape);
            for v in left.keys() {
                let before = anc[*v].iter().any(|a| marked.contains(a));
                let mut stack = vec![*v];
                let mut seen = BTreeSet::from([*v]);
                let mut after = false;
                while let Some(u) = stack.pop() {
                    let (links, mark) = &left[&u];
                    after |= *mark;
                    for l in links {
                        if seen.insert(*l) {
                            stack.push(*l);
                        }
                    }
                }
                assert_eq!(after, before, "reach of a mark from {v}: {context}");
            }
        }
    }

    #[test]
    fn a_linear_history() {
        let shape: Shape = (0..5usize).map(|i| plain(i.checked_sub(1))).collect();
        let s = squashed(&shape, &[0, 4]);
        assert_eq!(s.released, ids(&[1, 2, 3]));
        assert_eq!(s.runs, vec![0..3]);
        assert_eq!(s.edited, vec![(id(4), links(Some(0), None, &[]))]);
        assert!(s.kept_as_merge_base.is_empty());
    }

    #[test]
    fn nothing_to_release() {
        let shape: Shape = (0..5usize).map(|i| plain(i.checked_sub(1))).collect();
        let s = squashed(&shape, &[0, 1, 2, 3, 4]);
        assert!(s.released.is_empty() && s.runs.is_empty() && s.edited.is_empty());
        assert!(s.kept_as_merge_base.is_empty());
    }

    #[test]
    fn a_diverged_branch_keeps_its_merge_base() {
        // main: 0 ← 1 ← 2 ← 3; a branch: 1 ← 4 ← 5
        let shape: Shape = vec![
            plain(None),
            plain(Some(0)),
            plain(Some(1)),
            plain(Some(2)),
            plain(Some(1)),
            plain(Some(4)),
        ];
        let s = squashed(&shape, &[0, 3, 5]);
        assert_eq!(s.released, ids(&[2, 4]));
        assert_eq!(s.runs, vec![0..1, 1..2]);
        assert_eq!(
            s.edited,
            vec![(id(3), links(Some(1), None, &[])), (id(5), links(Some(1), None, &[]))]
        );
        assert_eq!(s.kept_as_merge_base, ids(&[1]));
    }

    #[test]
    fn a_released_merge_leaves_a_merged_ancestor() {
        // main: 0 ← 1 ← 2 ← 4 ← 5; dev: 1 ← 3 ← 6; 4 merges 3 into main
        let shape: Shape = vec![
            plain(None),
            plain(Some(0)),
            plain(Some(1)),
            plain(Some(1)),
            merge(2, 3),
            plain(Some(4)),
            plain(Some(3)),
        ];
        let s = squashed(&shape, &[0, 5, 6]);
        assert_eq!(s.released, ids(&[1, 2, 4]));
        assert_eq!(s.runs, vec![0..2, 2..3]);
        assert_eq!(
            s.edited,
            vec![(id(3), links(Some(0), None, &[])), (id(5), links(Some(0), None, &[3]))]
        );
        assert_eq!(s.kept_as_merge_base, ids(&[3]));
    }

    #[test]
    fn a_kept_merge_source_stays_and_a_released_one_is_cleared() {
        // main: 0 ← 1 ← 3; dev: 0 ← 2; 3 merges 2
        let shape: Shape = vec![plain(None), plain(Some(0)), plain(Some(0)), merge(1, 2)];
        let s = squashed(&shape, &[0, 2, 3]);
        assert_eq!(s.released, ids(&[1]));
        assert_eq!(s.edited, vec![(id(3), links(Some(0), Some(2), &[]))]);
        assert!(s.kept_as_merge_base.is_empty());

        let s = squashed(&shape, &[0, 3]);
        assert_eq!(s.released, ids(&[1, 2]));
        assert_eq!(s.runs, vec![0..2]);
        assert_eq!(s.edited, vec![(id(3), links(Some(0), None, &[]))]);
    }

    #[test]
    fn criss_cross_merges_keep_both_bases() {
        // 3 merges 2 into 1's branch, 4 merges 1 into 2's branch
        let shape: Shape = vec![
            plain(None),
            plain(Some(0)),
            plain(Some(0)),
            merge(1, 2),
            merge(2, 1),
            plain(Some(3)),
            plain(Some(4)),
        ];
        let s = squashed(&shape, &[0, 5, 6]);
        assert_eq!(s.released, ids(&[3, 4]));
        assert_eq!(s.runs, vec![0..2]);
        assert_eq!(
            s.edited,
            vec![
                (id(5), links(Some(1), None, &[2])),
                (id(6), links(Some(2), None, &[1]))
            ]
        );
        assert_eq!(s.kept_as_merge_base, ids(&[1, 2]));
    }

    #[test]
    fn merged_ancestors_are_links() {
        // what `a_released_merge_leaves_a_merged_ancestor` leaves: 2 reaches 1 only
        // through its merged ancestors
        let shape: Shape =
            vec![plain(None), plain(Some(0)), (Some(0), None, vec![1]), plain(Some(1))];
        let s = squashed(&shape, &[0, 2, 3]);
        assert!(s.released.is_empty() && s.edited.is_empty());
        assert_eq!(s.kept_as_merge_base, ids(&[1]));

        let s = squashed(&shape, &[0, 2]);
        assert_eq!(s.released, ids(&[1, 3]));
        assert_eq!(s.runs, vec![0..1, 1..2]);
        assert_eq!(s.edited, vec![(id(2), links(Some(0), None, &[]))]);
    }

    #[test]
    fn reached_follows_every_link() {
        let shape: Shape = vec![
            plain(None),
            plain(Some(0)),
            (Some(0), None, vec![1]),
            plain(Some(1)),
            merge(3, 2),
            plain(None),
        ];
        let (graph, _) = graph_of(&shape, &[]);
        assert_eq!(graph.reached([2]), [true, true, true, false, false, false]);
        assert_eq!(graph.reached([4]), [true, true, true, true, true, false]);
        assert_eq!(graph.reached([3, 5]), [true, true, false, true, false, true]);
        assert_eq!(graph.reached([]), [false; 6]);
        assert_eq!(graph.row_of(&id(4)), Some(4));
        assert_eq!(graph.row_of(&id(9)), None);
        assert_eq!(graph.id(3), &id(3));
        assert_eq!(graph.links(4).collect::<Vec<_>>(), [3, 2]);
    }

    #[test]
    fn runs_are_stretches_of_adjacent_rows() {
        let shape: Shape = (0..8usize).map(|i| plain(i.checked_sub(1))).collect();
        let (graph, _) = graph_of(&shape, &[]);
        let removed = [false, true, true, false, true, false, false, true];
        let (removed_ids, runs) = runs_of(&graph, &removed);
        assert_eq!(removed_ids, ids(&[1, 2, 4, 7]));
        assert_eq!(runs, vec![0..2, 2..3, 3..4]);
        assert_eq!(runs_of(&graph, &[false; 8]), (Vec::new(), Vec::new()));
    }

    #[test]
    fn a_snapshot_without_a_parent_must_be_a_seed() {
        let shape: Shape = vec![plain(None), plain(Some(0))];
        let (graph, seed) = graph_of(&shape, &[1]);
        let err = squash(&graph, &seed).expect_err("the root is not a seed");
        assert!(matches!(
            err.kind,
            RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                V3Error::Invalid(_)
            ))
        ));
    }

    #[test]
    fn broken_entries_are_malformed() {
        // two entries of one snapshot
        let mut twice = Entries::default();
        twice.push_links(id(0), 0, None, None, &[], true);
        twice.push_links(id(0), 0, None, None, &[], true);
        assert!(is_malformed(twice.resolve()));

        // a link without an entry, of each kind
        for (parent, source, merged) in [
            (Some(id(7)), None, vec![]),
            (Some(id(0)), Some(id(7)), vec![]),
            (Some(id(0)), None, vec![id(7)]),
        ] {
            let mut missing = Entries::default();
            missing.push_links(id(0), 0, None, None, &[], true);
            missing.push_links(id(1), 1, parent, source, &merged, true);
            assert!(is_malformed(missing.resolve()));
        }

        // a link that doesn't go down a generation
        let mut level = Entries::default();
        level.push_links(id(0), 1, None, None, &[], true);
        level.push_links(id(1), 1, Some(id(0)), None, &[], true);
        assert!(is_malformed(level.resolve()));
    }

    #[test]
    fn entries_resolve_in_any_order() {
        let mut entries = Entries::default();
        entries.push_links(id(2), 2, Some(id(1)), None, &[], true);
        entries.push_links(id(0), 0, None, None, &[], false);
        entries.push_links(id(1), 1, Some(id(0)), None, &[], false);
        assert_eq!(entries.len(), 3);
        let (graph, seed) = entries.resolve().expect("a valid history");
        assert_eq!(graph.ids(), ids(&[0, 1, 2]));
        assert_eq!(seed, [false, false, true]);
        assert_eq!(graph.links(2).collect::<Vec<_>>(), [1]);
        assert_eq!(graph.len(), 3);
    }

    /// A history from one root: mostly chains, with forks and merges.
    fn random_shape(rng: &mut SmallRng, n: usize) -> Shape {
        let mut shape: Shape = vec![plain(None)];
        for i in 1..n {
            let parent =
                if rng.random_bool(0.7) { i - 1 } else { rng.random_range(0..i) };
            let source = rng
                .random_bool(0.25)
                .then(|| rng.random_range(0..i))
                .filter(|s| *s != parent);
            shape.push((Some(parent), source, Vec::new()));
        }
        shape
    }

    /// Per snapshot, the snapshots it reaches over its links, itself included.
    fn ancestors(shape: &Shape) -> Vec<BTreeSet<usize>> {
        let mut out: Vec<BTreeSet<usize>> = Vec::new();
        for (i, (p, m, extra)) in shape.iter().enumerate() {
            let mut set = BTreeSet::from([i]);
            for link in p.iter().chain(m).chain(extra) {
                set.extend(out[*link].iter().copied());
            }
            out.push(set);
        }
        out
    }

    /// The common ancestors of `a` and `b` that no other common ancestor descends
    /// from.
    fn brute_merge_bases(anc: &[BTreeSet<usize>], a: usize, b: usize) -> Vec<usize> {
        let common: Vec<usize> = anc[a].intersection(&anc[b]).copied().collect();
        common
            .iter()
            .copied()
            .filter(|c| !common.iter().any(|d| d != c && anc[*d].contains(c)))
            .collect()
    }

    /// The seeds plus the merge bases of every pair of kept snapshots.
    fn brute_kept(anc: &[BTreeSet<usize>], seeds: &[usize]) -> BTreeSet<usize> {
        let mut kept: BTreeSet<usize> = seeds.iter().copied().collect();
        loop {
            let now: Vec<usize> = kept.iter().copied().collect();
            for (x, a) in now.iter().enumerate() {
                for b in &now[x + 1..] {
                    kept.extend(brute_merge_bases(anc, *a, *b));
                }
            }
            if kept.len() == now.len() {
                return kept;
            }
        }
    }

    /// The spec's "New links" table, read literally.
    fn brute_links(
        shape: &Shape,
        anc: &[BTreeSet<usize>],
        kept: &BTreeSet<usize>,
        v: usize,
    ) -> (Option<usize>, Option<usize>, Vec<usize>) {
        let mut parent = shape[v].0;
        while let Some(p) = parent {
            if kept.contains(&p) {
                break;
            }
            parent = shape[p].0;
        }
        let source = shape[v].1.filter(|s| kept.contains(s));
        let below: Vec<usize> =
            anc[v].iter().copied().filter(|c| *c != v && kept.contains(c)).collect();
        let merged = below
            .iter()
            .copied()
            // directly below: no kept snapshot in between
            .filter(|c| !below.iter().any(|z| z != c && anc[*z].contains(c)))
            .filter(|c| Some(*c) != parent && Some(*c) != source)
            .collect();
        (parent, source, merged)
    }

    /// Entries of `shape`; position `i` is the snapshot `id(names[i])`.
    fn table_entries(shape: &Shape, names: &[usize]) -> Vec<(SnapshotId, SnapshotEntry)> {
        let generation = generations(shape);
        shape
            .iter()
            .enumerate()
            .map(|(i, (p, m, extra))| {
                let entry = SnapshotEntry {
                    parent_id: p.map(|p| id(names[p])),
                    merge_source: m.map(|m| id(names[m])),
                    merged_ancestors: extra.iter().map(|e| id(names[*e])).collect(),
                    history_may_be_missing: false,
                    flushed_at: at(0),
                    generation: generation[i],
                    message: String::new(),
                    metadata: SnapshotProperties::new(),
                };
                (id(names[i]), entry)
            })
            .collect()
    }

    /// Checks the plan for `seeds` against brute force. Returns the history the plan
    /// leaves, renumbered.
    async fn check_plan(
        am: &Arc<AssetManager>,
        shape: &Shape,
        seeds: &[usize],
        context: &str,
    ) -> Result<Shape, Box<dyn std::error::Error>> {
        let anc = ancestors(shape);
        let kept = brute_kept(&anc, seeds);
        let (graph, seed) = graph_of(shape, seeds);
        let plan = squash(&graph, &seed)?;
        let context = format!("{context}, seeds {seeds:?} in {shape:?}");

        let released: Vec<usize> =
            (0..shape.len()).filter(|i| !kept.contains(i)).collect();
        assert_eq!(plan.released, ids(&released), "released: {context}");
        let bases: Vec<usize> =
            kept.iter().copied().filter(|k| !seeds.contains(k)).collect();
        assert_eq!(plan.kept_as_merge_base, ids(&bases), "merge bases: {context}");

        // every kept snapshot has the links of the table; `edited` has the changed ones
        let names: Vec<usize> = kept.iter().copied().collect();
        let position: BTreeMap<usize, usize> =
            names.iter().enumerate().map(|(new, old)| (*old, new)).collect();
        let mut left: Shape = Vec::new();
        let mut edited = Vec::new();
        for v in &names {
            let (parent, source, merged) = brute_links(shape, &anc, &kept, *v);
            if (parent, source, &merged) != (shape[*v].0, shape[*v].1, &shape[*v].2) {
                edited.push((id(*v), links(parent, source, &merged)));
            }
            left.push((
                parent.map(|p| position[&p]),
                source.map(|s| position[&s]),
                merged.iter().map(|m| position[m]).collect(),
            ));
        }
        assert_eq!(plan.edited, edited, "edited: {context}");

        // the runs cover the released ids, and no kept id is inside a run or missing
        // between two runs
        assert_eq!(plan.runs.iter().map(|r| r.len()).sum::<usize>(), released.len());
        assert_eq!(plan.runs.first().map_or(0, |r| r.start), 0, "runs: {context}");
        for run in &plan.runs {
            let (lo, hi) = (released[run.start], released[run.end - 1]);
            assert!(!kept.iter().any(|k| lo < *k && *k < hi), "run {run:?}: {context}");
        }
        for pair in plan.runs.windows(2) {
            assert_eq!(pair[0].end, pair[1].start, "runs: {context}");
            let (lo, hi) = (released[pair[0].end - 1], released[pair[1].start]);
            assert!(kept.iter().any(|k| lo < *k && *k < hi), "runs: {context}");
        }

        // a kept snapshot reaches exactly the kept snapshots it reached before
        let anc_left = ancestors(&left);
        for (new, old) in names.iter().enumerate() {
            let before: BTreeSet<usize> =
                anc[*old].intersection(&kept).map(|k| position[k]).collect();
            assert_eq!(anc_left[new], before, "reach of {old}: {context}");
        }

        // any two remaining snapshots keep their merge base and "already merged"
        let all: Vec<usize> = (0..shape.len()).collect();
        let info_before = hand_built(table_entries(shape, &all));
        let info_after = hand_built(table_entries(&left, &names));
        let mut before = SnapshotTable::new(Arc::clone(am), &info_before.data);
        let mut after = SnapshotTable::new(Arc::clone(am), &info_after.data);
        for a in &names {
            for b in &names {
                let expected: MergeBase =
                    merge_base(&mut before, &id(*a), &id(*b)).await?;
                let got = merge_base(&mut after, &id(*a), &id(*b)).await?;
                assert_eq!(got, expected, "merge base of {a} and {b}: {context}");
            }
        }
        Ok(left)
    }

    #[tokio_test]
    async fn plans_match_brute_force() -> Result<(), Box<dyn std::error::Error>> {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        for seed in 0..100 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let n = rng.random_range(1..=24);
            let mut shape = random_shape(&mut rng, n);
            // the second round squashes a history that has merged ancestors
            for round in 0..2 {
                let mut seeds: Vec<usize> =
                    (1..shape.len()).filter(|_| rng.random_bool(0.3)).collect();
                seeds.push(0);
                let context = format!("seed {seed}, round {round}");
                shape = check_plan(&am, &shape, &seeds, &context).await?;
            }
        }
        Ok(())
    }

    /// A chain of `n` commits where every `every`th commit forks a branch of `len`
    /// commits, merged back `len` commits later when `merged`. The seeds are the
    /// newest 1% of the snapshots, every 1000th one (old tags), the root and, for
    /// unmerged branches, their tips.
    fn synthetic(n: usize, every: usize, len: usize, merged: bool) -> (Graph, Vec<bool>) {
        let mut entries = Entries::default();
        // (generation, position) of the main tip and of the open branch tips
        let mut main: (u64, usize) = (0, 0);
        let mut open: Vec<(u64, usize, usize)> = Vec::new();
        let mut tips: Vec<usize> = Vec::new();
        entries.push_links(id(0), 0, None, None, &[], true);
        let mut next = 1usize;
        let mut step = 0usize;
        while next < n {
            step += 1;
            // one commit on main, merging the branches that are due
            let due = open.iter().position(|(_, _, at)| *at == step).filter(|_| merged);
            let (source, generation) = match due {
                Some(i) => {
                    let (g, tip, _) = open.swap_remove(i);
                    (Some(id(tip)), main.0.max(g) + 1)
                }
                None => (None, main.0 + 1),
            };
            entries.push_links(
                id(next),
                generation,
                Some(id(main.1)),
                source,
                &[],
                false,
            );
            main = (generation, next);
            next += 1;
            if step.is_multiple_of(every) && next + len < n {
                let mut tip = main;
                for _ in 0..len {
                    entries.push_links(
                        id(next),
                        tip.0 + 1,
                        Some(id(tip.1)),
                        None,
                        &[],
                        false,
                    );
                    tip = (tip.0 + 1, next);
                    next += 1;
                }
                if merged {
                    open.push((tip.0, tip.1, step + len));
                } else {
                    tips.push(tip.1);
                }
            }
        }
        let total = entries.len();
        let (graph, mut seed) = entries.resolve().expect("a valid history");
        for (row, s) in seed.iter_mut().enumerate() {
            *s |= row % 1000 == 0 || row + total / 100 >= total;
        }
        for tip in tips {
            seed[tip] = true;
        }
        (graph, seed)
    }

    /// The spec's timing run, outside CI:
    /// `just profile=release test --run-ignored only --no-capture -E 'test(ten_million_entries)'`
    #[test]
    #[ignore = "timing run over 10M entries; needs about 2 GB"]
    fn ten_million_entries() {
        const N: usize = 10_000_000;
        for (name, every, len, merged) in [
            ("a chain", usize::MAX, 0, false),
            ("branches of 20 commits merged back, one per 100 commits", 100, 20, true),
            (
                "about 66k diverged branches of 50 commits, one per 100 commits",
                100,
                50,
                false,
            ),
        ] {
            let built = std::time::Instant::now();
            let (graph, seed) = synthetic(N, every, len, merged);
            let build = built.elapsed();
            let started = std::time::Instant::now();
            let plan = squash(&graph, &seed).expect("a plan");
            println!(
                "{name}: {} entries, build {build:.1?}, squash {:.1?}, {} released, \
                 {} edited, {} kept as merge base",
                graph.len(),
                started.elapsed(),
                plan.released.len(),
                plan.edited.len(),
                plan.kept_as_merge_base.len(),
            );
        }
    }
}
