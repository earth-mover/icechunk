//! Walking a tree into a [`LeafRun`]. Child `i` of an internal page holds only keys
//! `k` with `first_key(i) <= k < first_key(i + 1)`; the last child's bound is its
//! page's own, and the tree's last leaf is unbounded. A leaf is referenced unread only
//! when that interval lies inside the run's range.

use futures::{StreamExt as _, TryStreamExt as _, future::try_join_all, stream};

use super::{
    cow::{CowItem, LeafRun, RunPiece},
    invalid, malformed,
    snapshot::TreeSel,
    tree::{Inner, LeafRef, TreeReader, Visit, key_range},
};
use crate::{format::v3::page::ChildRef, repository::RepositoryResult};

/// A child with the upper bound of its key interval; `None`: unbounded.
struct Bounded {
    child: ChildRef,
    upper: Option<Vec<u8>>,
}

/// A leaf placed from its parent, or read.
enum Placed<'a> {
    Unread(ChildRef),
    Read(ChildRef, LeafRef<'a>),
}

/// The entries of `tree` in `[lo, hi)` as a run. A leaf is a `Leaf` piece when all
/// its keys are in the range and it stores at least `min_stored` bytes; other
/// entries come as `Entries` pieces. Fetches the internal pages over the range and
/// the leaves it can't place from its parent: those under `min_stored`, those whose
/// interval crosses `lo` or `hi`, and the tree's last leaf.
pub(crate) async fn leaf_run<I: CowItem>(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    lo: Vec<u8>,
    hi: Vec<u8>,
    min_stored: u64,
) -> RepositoryResult<LeafRun<I>> {
    if tree.leaf_kind() != I::leaf_kind() {
        return Err(invalid(format!(
            "a run of {:?} entries from the {tree:?} tree",
            I::leaf_kind()
        )));
    }
    let mut pieces = Vec::new();
    if lo < hi {
        match reader.root(tree)? {
            Visit::Leaf(leaf @ LeafRef::Embedded(_)) => {
                let range = key_range(&leaf, &lo, Some(&hi))?;
                if !range.is_empty() {
                    push_entries(&mut pieces, I::decompose(leaf.entries_in(range)?)?);
                }
            }
            Visit::Leaf(LeafRef::Page(_)) => {
                return Err(malformed("a fetched page as a tree root"));
            }
            Visit::Inner(root) => {
                let leaves = leaves_over(reader, tree, root, &lo, &hi).await?;
                let (lo, hi) = (&lo, &hi);
                let placed =
                    stream::iter(leaves).map(|Bounded { child, upper }| async move {
                        let inside =
                            child.first_key >= *lo && upper.is_some_and(|u| u <= *hi);
                        if inside && child.stored_bytes >= min_stored {
                            return Ok(Placed::Unread(child));
                        }
                        match reader.fetch_child(tree, 0, &child.id).await? {
                            Visit::Leaf(leaf) => Ok(Placed::Read(child, leaf)),
                            Visit::Inner(_) => {
                                Err(malformed("an internal page as a leaf"))
                            }
                        }
                    });
                pieces = placed
                    .buffered(reader.am.ic3_config().scan_read_ahead())
                    .try_fold(pieces, |mut pieces, placed| async move {
                        match placed {
                            Placed::Unread(child) => pieces.push(RunPiece::Leaf(child)),
                            Placed::Read(child, leaf) => {
                                let range = key_range(&leaf, lo, Some(hi))?;
                                let whole = range == (0..leaf.len());
                                match range.is_empty() {
                                    true => {}
                                    false
                                        if whole && child.stored_bytes >= min_stored =>
                                    {
                                        pieces.push(RunPiece::Leaf(child));
                                    }
                                    false => {
                                        let entries =
                                            I::decompose(leaf.entries_in(range)?)?;
                                        push_entries(&mut pieces, entries);
                                    }
                                }
                            }
                        }
                        Ok(pieces)
                    })
                    .await?;
            }
        }
    }
    Ok(LeafRun { lo, hi, pieces })
}

/// Joins `entries` to a preceding `Entries` piece.
fn push_entries<I>(pieces: &mut Vec<RunPiece<I>>, entries: Vec<(Vec<u8>, I)>) {
    if entries.is_empty() {
        return;
    }
    match pieces.last_mut() {
        Some(RunPiece::Entries(prev)) => prev.extend(entries),
        _ => pieces.push(RunPiece::Entries(entries)),
    }
}

/// The leaves whose intervals meet `[lo, hi)`, in key order, for `lo < hi`; the
/// internal pages of each level fetched together.
async fn leaves_over(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    root: Inner<'_>,
    lo: &[u8],
    hi: &[u8],
) -> RepositoryResult<Vec<Bounded>> {
    let mut level = root.level();
    let mut pages = vec![(root, None)];
    loop {
        let children: Vec<Bounded> = pages
            .iter()
            .map(|(page, upper)| children_over(page, upper.as_deref(), lo, hi))
            .collect::<RepositoryResult<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();
        if level == 1 {
            return Ok(children);
        }
        level -= 1;
        pages = try_join_all(children.into_iter().map(
            |Bounded { child, upper }| async move {
                match reader.fetch_child(tree, level, &child.id).await? {
                    Visit::Inner(page) => Ok((page, upper)),
                    Visit::Leaf(_) => Err(malformed("a leaf as an internal page")),
                }
            },
        ))
        .await?;
    }
}

/// The children of `page` whose intervals meet `[lo, hi)`, with their upper bounds;
/// `upper` is the page's own.
fn children_over(
    page: &Inner<'_>,
    upper: Option<&[u8]>,
    lo: &[u8],
    hi: &[u8],
) -> RepositoryResult<Vec<Bounded>> {
    let range = page.overlapping(lo, Some(hi))?;
    let last_upper = match range.end < page.len() {
        true => Some(page.child(range.end)?.first_key),
        false => upper.map(<[u8]>::to_vec),
    };
    let children = range.map(|i| page.child(i)).collect::<RepositoryResult<Vec<_>>>()?;
    let uppers: Vec<_> = children
        .iter()
        .skip(1)
        .map(|c| Some(c.first_key.clone()))
        .chain([last_upper])
        .collect();
    children
        .into_iter()
        .zip(uppers)
        .map(|(child, upper)| match &upper {
            Some(u) if child.first_key >= *u => Err(malformed(format!(
                "a child with first key {:?} at or above its bound {u:?}",
                child.first_key
            ))),
            _ => Ok(Bounded { child, upper }),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use proptest::prelude::*;

    use super::*;
    use crate::{
        asset_manager::AssetManager,
        format::{
            manifest::{ChunkPayload, NativeChunkRef},
            v3::{ids::WriterId, page::LeafEntries},
        },
        ic3::{
            pack::build_tree,
            snapshot::SnapshotV3,
            test_utils::{metered_manager, tiny_policy},
        },
        storage::metering::MeteringStorage,
    };

    type Key = Vec<u8>;
    type Model = BTreeMap<Key, ChunkPayload>;
    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const TREE: TreeSel = TreeSel::ChunkRefs;

    fn payload(v: u64) -> ChunkPayload {
        match v % 2 {
            0 => ChunkPayload::Inline(bytes::Bytes::from(v.to_be_bytes().to_vec())),
            _ => ChunkPayload::Native(NativeChunkRef {
                writer: WriterId([7; 16]),
                seq: v,
                offset: v % 1000,
                length: 100,
            }),
        }
    }

    /// 3-byte keys.
    fn key(k: u32) -> Key {
        k.to_be_bytes()[1..].to_vec()
    }

    fn spread_model(n: u32) -> Model {
        (0..n).map(|i| (key(i * 37), payload(u64::from(i)))).collect()
    }

    fn model_range(model: &Model, lo: &[u8], hi: &[u8]) -> Vec<(Key, ChunkPayload)> {
        match lo < hi {
            true => model
                .range(lo.to_vec()..hi.to_vec())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            false => Vec::new(),
        }
    }

    async fn build(am: &AssetManager, model: &Model) -> TestResult<SnapshotV3> {
        let entries = LeafEntries::ChunkRefs(
            model.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        );
        let mut data = SnapshotV3::initial();
        data.chunk_refs =
            build_tree(am, TREE, entries, &tiny_policy(256, 256, 512)).await?;
        Ok(SnapshotV3::new(data)?)
    }

    fn gets(storage: &MeteringStorage) -> u64 {
        storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests)
    }

    fn children(page: &Inner<'_>) -> RepositoryResult<Vec<ChildRef>> {
        (0..page.len()).map(|i| page.child(i)).collect()
    }

    /// The tree's leaves in key order and its height. Leaves the page cache holding
    /// every internal page and no leaf.
    async fn tree_leaves(reader: &TreeReader<'_>) -> TestResult<(Vec<ChildRef>, u8)> {
        reader.am.clear_ic3_page_cache();
        let root = match reader.root(TREE)? {
            Visit::Inner(root) => root,
            Visit::Leaf(_) => return Ok((Vec::new(), 0)),
        };
        let height = root.level();
        let mut level = vec![root];
        loop {
            let at = level[0].level();
            let kids =
                level.iter().map(children).collect::<RepositoryResult<Vec<_>>>()?;
            let kids = kids.concat();
            if at == 1 {
                return Ok((kids, height));
            }
            level = try_join_all(
                kids.iter().map(|c| reader.fetch_child(TREE, at - 1, &c.id)),
            )
            .await?
            .into_iter()
            .map(|v| match v {
                Visit::Inner(p) => Ok(p),
                Visit::Leaf(_) => Err("a leaf above level 0"),
            })
            .collect::<Result<_, _>>()?;
        }
    }

    /// The run's entries, its `Leaf` pieces fetched. Fails when a referenced leaf
    /// holds a key outside the run, a `Leaf` piece stores under `min_stored`, an
    /// `Entries` piece is empty or two `Entries` pieces are adjacent.
    async fn flatten(
        reader: &TreeReader<'_>,
        run: &LeafRun<ChunkPayload>,
        min_stored: u64,
    ) -> TestResult<Vec<(Key, ChunkPayload)>> {
        let mut out = Vec::new();
        let mut after_entries = false;
        for piece in &run.pieces {
            match piece {
                RunPiece::Entries(e) => {
                    if e.is_empty() || after_entries {
                        return Err("an empty or a split Entries piece".into());
                    }
                    after_entries = true;
                    out.extend(e.iter().cloned());
                }
                RunPiece::Leaf(c) => {
                    after_entries = false;
                    if c.stored_bytes < min_stored {
                        return Err(
                            format!("a Leaf piece of {} bytes", c.stored_bytes).into()
                        );
                    }
                    let Visit::Leaf(leaf) = reader.fetch_child(TREE, 0, &c.id).await?
                    else {
                        return Err("a Leaf piece that is not a leaf".into());
                    };
                    let entries = ChunkPayload::decompose(leaf.entries()?)?;
                    if let Some((k, _)) =
                        entries.iter().find(|(k, _)| *k < run.lo || *k >= run.hi)
                    {
                        return Err(format!(
                            "a Leaf piece holds {k:?}, outside {:?}..{:?}",
                            run.lo, run.hi
                        )
                        .into());
                    }
                    if entries.first().map(|(k, _)| k) != Some(&c.first_key)
                        || entries.len() as u64 != c.entries
                    {
                        return Err("a Leaf piece that disagrees with its leaf".into());
                    }
                    out.extend(entries);
                }
            }
        }
        Ok(out)
    }

    fn leaf_pieces(run: &LeafRun<ChunkPayload>) -> Vec<Option<&ChildRef>> {
        run.pieces
            .iter()
            .map(|p| match p {
                RunPiece::Leaf(c) => Some(c),
                RunPiece::Entries(_) => None,
            })
            .collect()
    }

    #[icechunk_macros::tokio_test]
    async fn a_run_over_the_whole_tree() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let model = spread_model(2_000);
        let snap = build(&am, &model).await?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let (leaves, height) = tree_leaves(&reader).await?;
        assert!(height >= 2, "height {height}");

        // Internal pages are cached now: every GET is a leaf's.
        storage.reset();
        let (lo, hi) = (Vec::new(), vec![0xff; 4]);
        let run =
            leaf_run::<ChunkPayload>(&reader, TREE, lo.clone(), hi.clone(), 0).await?;
        assert_eq!(gets(&storage), 1);
        assert_eq!((&run.lo, &run.hi), (&lo, &hi));
        let pieces = leaf_pieces(&run);
        assert_eq!(pieces, leaves.iter().map(Some).collect::<Vec<_>>());
        assert_eq!(flatten(&reader, &run, 0).await?, model_range(&model, &lo, &hi));
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn a_run_inside_the_tree() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let model = spread_model(2_000);
        let snap = build(&am, &model).await?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let (leaves, _) = tree_leaves(&reader).await?;
        let n = leaves.len();
        assert!(n >= 6, "{n} leaves");
        let second_key = |c: &ChildRef| {
            model.range(c.first_key.clone()..).nth(1).map(|(k, _)| k.clone())
        };
        let lo = second_key(&leaves[1]).ok_or("a leaf of one entry")?;
        let hi = second_key(&leaves[n - 2]).ok_or("a leaf of one entry")?;

        storage.reset();
        let run =
            leaf_run::<ChunkPayload>(&reader, TREE, lo.clone(), hi.clone(), 0).await?;
        assert_eq!(gets(&storage), 2);
        let pieces = leaf_pieces(&run);
        assert!(pieces.len() >= 2, "{run:?}");
        assert_eq!(pieces.first(), Some(&None));
        assert_eq!(pieces.last(), Some(&None));
        let middle = &pieces[1..pieces.len() - 1];
        assert_eq!(middle, leaves[2..n - 2].iter().map(Some).collect::<Vec<_>>());
        assert_eq!(flatten(&reader, &run, 0).await?, model_range(&model, &lo, &hi));
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn a_leaf_read_whole_is_referenced() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let model = spread_model(2_000);
        let snap = build(&am, &model).await?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let (leaves, _) = tree_leaves(&reader).await?;
        assert!(leaves.len() >= 5, "{} leaves", leaves.len());
        // Above the last key of leaf 3, below the first of leaf 4: leaf 3's interval
        // crosses `hi`, its keys don't.
        let lo = leaves[1].first_key.clone();
        let mut hi = model
            .range(..leaves[4].first_key.clone())
            .next_back()
            .ok_or("empty")?
            .0
            .clone();
        hi.push(0);

        storage.reset();
        let run =
            leaf_run::<ChunkPayload>(&reader, TREE, lo.clone(), hi.clone(), 0).await?;
        assert_eq!(gets(&storage), 1);
        assert_eq!(leaf_pieces(&run), leaves[1..4].iter().map(Some).collect::<Vec<_>>());
        assert_eq!(flatten(&reader, &run, 0).await?, model_range(&model, &lo, &hi));
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn small_leaves_come_as_entries() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let model = spread_model(2_000);
        let snap = build(&am, &model).await?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let (lo, hi) = (key(100), key(60_000));
        let run =
            leaf_run::<ChunkPayload>(&reader, TREE, lo.clone(), hi.clone(), u64::MAX)
                .await?;
        assert_eq!(leaf_pieces(&run), vec![None]);
        assert_eq!(
            flatten(&reader, &run, u64::MAX).await?,
            model_range(&model, &lo, &hi)
        );
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn an_embedded_root() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let model = spread_model(5);
        let snap = build(&am, &model).await?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        assert!(matches!(reader.root(TREE)?, Visit::Leaf(_)));
        let (lo, hi) = (key(1), key(150));
        let run =
            leaf_run::<ChunkPayload>(&reader, TREE, lo.clone(), hi.clone(), 0).await?;
        assert_eq!(leaf_pieces(&run), vec![None]);
        assert_eq!(flatten(&reader, &run, 0).await?, model_range(&model, &lo, &hi));
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn an_empty_range_and_an_empty_tree() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let model = spread_model(2_000);
        let snap = build(&am, &model).await?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        // Reversed, empty, and between two adjacent keys.
        for (lo, hi) in [(key(500), key(100)), (key(370), key(370)), (key(371), key(374))]
        {
            let run = leaf_run::<ChunkPayload>(&reader, TREE, lo, hi, 0).await?;
            assert!(run.pieces.is_empty(), "{run:?}");
        }

        let empty = SnapshotV3::new(SnapshotV3::initial())?;
        let reader = TreeReader::new(Arc::clone(&am), &empty);
        let run =
            leaf_run::<ChunkPayload>(&reader, TREE, Vec::new(), vec![0xff; 4], 0).await?;
        assert!(run.pieces.is_empty(), "{run:?}");
        Ok(())
    }

    /// A range bound: arbitrary bytes, or a model key (counted from the end of the
    /// tree, so that bounds fall inside its last leaf) or the point just after it.
    #[derive(Clone, Debug)]
    enum Bound {
        Raw(Key),
        Key { pos: KeyPos, after: bool },
    }

    #[derive(Clone, Debug)]
    enum KeyPos {
        Anywhere(prop::sample::Index),
        FromEnd(usize),
    }

    fn bound() -> impl Strategy<Value = Bound> {
        prop_oneof![
            prop::collection::vec(any::<u8>(), 0..4).prop_map(Bound::Raw),
            (any::<prop::sample::Index>(), any::<bool>())
                .prop_map(|(i, after)| Bound::Key { pos: KeyPos::Anywhere(i), after }),
            (0usize..40, any::<bool>())
                .prop_map(|(n, after)| Bound::Key { pos: KeyPos::FromEnd(n), after }),
        ]
    }

    fn resolve(bound: Bound, model: &Model) -> Key {
        let (pos, after) = match bound {
            Bound::Raw(k) => return k,
            Bound::Key { pos, after } => (pos, after),
        };
        let n = match pos {
            KeyPos::Anywhere(i) if !model.is_empty() => i.index(model.len()),
            KeyPos::Anywhere(_) => 0,
            KeyPos::FromEnd(back) => model.len().saturating_sub(1 + back),
        };
        let mut key = model.keys().nth(n).cloned().unwrap_or_default();
        if after {
            key.push(0);
        }
        key
    }

    async fn check_run(
        model: Model,
        lo: Bound,
        hi: Bound,
        min_stored: u64,
    ) -> TestResult<Result<(), TestCaseError>> {
        let (a, b) = (resolve(lo, &model), resolve(hi, &model));
        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let snap = build(&am, &model).await?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let run =
            leaf_run::<ChunkPayload>(&reader, TREE, lo.clone(), hi.clone(), min_stored)
                .await?;
        let flat = flatten(&reader, &run, min_stored).await?;
        Ok((|| {
            prop_assert_eq!(flat, model_range(&model, &lo, &hi));
            Ok(())
        })())
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 256, ..ProptestConfig::default() })]

        #[test]
        fn runs_hold_exactly_their_range(
            model in prop_oneof![
                prop::collection::btree_map(
                    prop::collection::vec(any::<u8>(), 3), any::<u64>(), 0..20),
                prop::collection::btree_map(
                    prop::collection::vec(any::<u8>(), 3), any::<u64>(), 0..400),
                prop::collection::btree_map(
                    prop::collection::vec(any::<u8>(), 3), any::<u64>(), 0..3_000),
            ],
            lo in bound(),
            hi in bound(),
            min_stored in prop_oneof![Just(0u64), Just(150), Just(u64::MAX)],
        ) {
            let model: Model = model.into_iter().map(|(k, v)| (k, payload(v))).collect();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            rt.block_on(check_run(model, lo, hi, min_stored))
                .map_err(|e| TestCaseError::fail(e.to_string()))??;
        }
    }
}
