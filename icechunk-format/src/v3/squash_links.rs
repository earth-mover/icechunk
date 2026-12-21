//! The merge links of the commit that a squash adds (design doc 023).

#[cfg(verus_only)]
use vstd::prelude::*;

use crate::SnapshotId;

/// The merge links of one commit of a series.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
pub struct SeriesLinks {
    pub merge_source: Option<SnapshotId>,
    pub merged_ancestors: Vec<SnapshotId>,
    pub history_may_be_missing: bool,
}

/// The merge links of the commit that replaces a series.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
pub struct SquashedLinks {
    pub merge_source: Option<SnapshotId>,
    pub merged_ancestors: Vec<SnapshotId>,
    pub history_may_be_missing: bool,
}

#[cfg(verus_only)]
verus! {

// The id types are defined outside Verus. These declarations let verified code use them.
#[verifier::reject_recursive_types(T)]
#[verifier::external_type_specification]
#[verifier::external_body]
#[allow(missing_debug_implementations)]
pub struct ExObjectId<const SIZE: usize, T>(crate::ObjectId<SIZE, T>)
where
    T: crate::FileTypeTag;

#[verifier::external_type_specification]
#[allow(missing_debug_implementations)]
pub struct ExSnapshotTag(crate::SnapshotTag);

#[verifier::external_trait_specification]
pub trait ExSealed {
    type ExternalTraitSpecificationFor: icechunk_types::sealed::Sealed;
}

#[verifier::external_trait_specification]
pub trait ExFileTypeTag: icechunk_types::sealed::Sealed {
    type ExternalTraitSpecificationFor: crate::FileTypeTag;
}

/// Trusted: the position of an id in the order of ids.
pub uninterp spec fn key(id: SnapshotId) -> int;

/// Trusted: two ids at the same position are the same id.
#[verifier::external_body]
pub proof fn key_injective(a: SnapshotId, b: SnapshotId)
    ensures
        key(a) == key(b) ==> a == b,
{
}

/// Strictly ascending by id.
pub open spec fn ascends(s: Seq<SnapshotId>) -> bool {
    forall|i: int, j: int| #![trigger s[i], s[j]] 0 <= i < j < s.len() ==> key(s[i]) < key(s[j])
}

/// `source` is the merge source of the first of `series[..n]` that has one.
pub open spec fn is_newest_source(
    series: Seq<SeriesLinks>,
    n: int,
    source: Option<SnapshotId>,
) -> bool {
    match source {
        None => forall|j: int| 0 <= j < n ==> (#[trigger] series[j]).merge_source is None,
        Some(_) => exists|k: int|
            0 <= k < n && (#[trigger] series[k]).merge_source == source && forall|j: int|
                0 <= j < k ==> (#[trigger] series[j]).merge_source is None,
    }
}

/// One of `series[..n]` has the mark.
pub open spec fn any_mark(series: Seq<SeriesLinks>, n: int) -> bool {
    exists|j: int| 0 <= j < n && (#[trigger] series[j]).history_may_be_missing
}

/// `c` links to `id`.
pub open spec fn links_to(c: SeriesLinks, id: SnapshotId) -> bool {
    c.merge_source == Some(id) || c.merged_ancestors@.contains(id)
}

/// One of `series[..n]` links to `id`.
pub open spec fn collected(series: Seq<SeriesLinks>, n: int, id: SnapshotId) -> bool {
    exists|j: int| 0 <= j < n && links_to(#[trigger] series[j], id)
}

/// `id` stays a merged ancestor: it is not `onto` and not the merge source.
pub open spec fn kept(id: SnapshotId, onto: SnapshotId, source: Option<SnapshotId>) -> bool {
    id != onto && source != Some(id)
}

} // verus!

/// Proof blocks are for Verus only. A normal build drops them.
#[cfg(not(verus_only))]
macro_rules! proof {
    ($($t:tt)*) => {};
}

// Trusted: the derived order agrees with `key`.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(r => ensures r == (key(*a) < key(*b))))]
fn id_lt(a: &SnapshotId, b: &SnapshotId) -> bool {
    a < b
}

// Trusted: the derived equality is equality.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(r => ensures r == (*a == *b)))]
fn id_eq(a: &SnapshotId, b: &SnapshotId) -> bool {
    a == b
}

// Trusted: a clone is equal to its source.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(r => ensures r == *a))]
fn id_clone(a: &SnapshotId) -> SnapshotId {
    a.clone()
}

/// Inserts `x` into ascending `v`, unless `v` has it.
#[cfg_attr(verus_only, verus_spec(
    requires
        ascends(old(v)@),
    ensures
        ascends(final(v)@),
        forall|y: SnapshotId| #![trigger final(v)@.contains(y)] final(v)@.contains(y) <==> (old(v)@.contains(y) || y == x),
))]
fn insert_ascending(v: &mut Vec<SnapshotId>, x: SnapshotId) {
    let mut i: usize = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= v.len(),
            v@ == old(v)@,
            forall|k: int| #![trigger v@[k]] 0 <= k < i ==> key(v@[k]) < key(x),
        decreases v.len() - i,
    ))]
    while i < v.len() && id_lt(&v[i], &x) {
        i += 1;
    }
    if i < v.len() && id_eq(&v[i], &x) {
        proof! {
            assert(old(v)@[i as int] == x);
        }
        return;
    }
    proof! {
        if i < v.len() {
            key_injective(v@[i as int], x);
        }
    }
    v.insert(i, x);
    proof! {
        let s = old(v)@;
        let t = v@;
        assert(t == s.insert(i as int, x));
        assert forall|y: SnapshotId| t.contains(y) <==> (s.contains(y) || y == x) by {
            if t.contains(y) {
                let k = choose|k: int| 0 <= k < t.len() && t[k] == y;
                if k < i {
                    assert(s[k] == y);
                } else if k > i {
                    assert(s[k - 1] == y);
                }
            }
            if s.contains(y) {
                let k = choose|k: int| 0 <= k < s.len() && s[k] == y;
                if k < i {
                    assert(t[k] == y);
                } else {
                    assert(t[k + 1] == y);
                }
            }
            if y == x {
                assert(t[i as int] == x);
            }
        }
    }
}

/// Adds `id` to `out`, unless it is `onto` or the merge source.
#[cfg_attr(verus_only, verus_spec(
    requires
        ascends(old(out)@),
    ensures
        ascends(final(out)@),
        forall|y: SnapshotId| #![trigger final(out)@.contains(y)] final(out)@.contains(y) <==> (old(out)@.contains(y)
            || (y == *id && kept(y, *onto, *source))),
))]
#[expect(clippy::collapsible_if, reason = "Verus does not support let chains")]
fn add_link(
    out: &mut Vec<SnapshotId>,
    id: &SnapshotId,
    onto: &SnapshotId,
    source: &Option<SnapshotId>,
) {
    if id_eq(id, onto) {
        return;
    }
    if let Some(s) = source {
        if id_eq(id, s) {
            return;
        }
    }
    insert_ascending(out, id_clone(id));
}

// ic[impl squash.links.merge-source]
// ic[impl squash.links.merged-ancestors]
// ic[impl squash.links.history-mark]
/// The merge links of the commit that replaces `series`. `series` is newest first.
// ic[verify squash.links.merge-source]
// ic[verify squash.links.merged-ancestors]
// ic[verify squash.links.history-mark]
#[cfg_attr(verus_only, verus_spec(r =>
    ensures
        is_newest_source(series@, series@.len() as int, r.merge_source),
        ascends(r.merged_ancestors@),
        forall|y: SnapshotId| #![trigger r.merged_ancestors@.contains(y)] r.merged_ancestors@.contains(y) <==> (collected(
            series@,
            series@.len() as int,
            y,
        ) && kept(y, *onto, r.merge_source)),
        r.history_may_be_missing == any_mark(series@, series@.len() as int),
))]
#[expect(clippy::collapsible_if, reason = "Verus does not support let chains")]
pub fn squashed_links(onto: &SnapshotId, series: &[SeriesLinks]) -> SquashedLinks {
    let mut source: Option<SnapshotId> = None;
    let mut mark = false;
    let mut i: usize = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= series.len(),
            is_newest_source(series@, i as int, source),
            mark == any_mark(series@, i as int),
        decreases series.len() - i,
    ))]
    while i < series.len() {
        if source.is_none() {
            if let Some(s) = &series[i].merge_source {
                source = Some(id_clone(s));
            }
        }
        if series[i].history_may_be_missing {
            mark = true;
        }
        i += 1;
    }

    let mut out: Vec<SnapshotId> = Vec::new();
    let mut i: usize = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= series.len(),
            ascends(out@),
            forall|y: SnapshotId| #![trigger out@.contains(y)] out@.contains(y) <==> (collected(series@, i as int, y)
                && kept(y, *onto, source)),
        decreases series.len() - i,
    ))]
    while i < series.len() {
        if let Some(s) = &series[i].merge_source {
            add_link(&mut out, s, onto, &source);
        }
        let ancestors = &series[i].merged_ancestors;
        let mut j: usize = 0;
        proof! {
            assert forall|y: SnapshotId| #![trigger out@.contains(y)] out@.contains(y) <==> ((collected(series@, i as int, y)
                || series@[i as int].merge_source == Some(y)
                || exists|m: int| 0 <= m < j && ancestors@[m] == y)
                && kept(y, *onto, source)) by {
                if series@[i as int].merge_source == Some(y) {
                    assert(series@[i as int].merge_source is Some);
                }
            }
        }
        #[cfg_attr(verus_only, verus_spec(
            invariant
                i < series.len(),
                j <= ancestors.len(),
                ancestors@ == series@[i as int].merged_ancestors@,
                ascends(out@),
                forall|y: SnapshotId| #![trigger out@.contains(y)] out@.contains(y) <==> ((collected(series@, i as int, y)
                    || series@[i as int].merge_source == Some(y)
                    || exists|m: int| 0 <= m < j && ancestors@[m] == y)
                    && kept(y, *onto, source)),
            decreases ancestors.len() - j,
        ))]
        while j < ancestors.len() {
            add_link(&mut out, &ancestors[j], onto, &source);
            proof! {
                assert forall|y: SnapshotId| #![trigger out@.contains(y)] out@.contains(y) <==> ((collected(series@, i as int, y)
                    || series@[i as int].merge_source == Some(y)
                    || exists|m: int| 0 <= m < j + 1 && ancestors@[m] == y)
                    && kept(y, *onto, source)) by {
                    if exists|m: int| 0 <= m < j + 1 && ancestors@[m] == y {
                        let m = choose|m: int| 0 <= m < j + 1 && ancestors@[m] == y;
                        if m < j {
                            assert(0 <= m < j && ancestors@[m] == y);
                        }
                    }
                    if exists|m: int| 0 <= m < j && ancestors@[m] == y {
                        let m = choose|m: int| 0 <= m < j && ancestors@[m] == y;
                        assert(0 <= m < j + 1 && ancestors@[m] == y);
                    }
                    if y == ancestors@[j as int] {
                        assert(0 <= j < j + 1 && ancestors@[j as int] == y);
                    }
                }
            }
            j += 1;
        }
        proof! {
            assert forall|y: SnapshotId| #![trigger out@.contains(y)] out@.contains(y) <==> (collected(series@, i + 1, y)
                && kept(y, *onto, source)) by {
                if collected(series@, i + 1, y) {
                    let c = choose|c: int| 0 <= c < i + 1 && links_to(#[trigger] series@[c], y);
                    if c < i {
                        assert(collected(series@, i as int, y));
                    } else if series@[i as int].merge_source != Some(y) {
                        let m = choose|m: int| 0 <= m < ancestors@.len() && ancestors@[m] == y;
                        assert(0 <= m < j && ancestors@[m] == y);
                    }
                }
                if collected(series@, i as int, y) {
                    let c = choose|c: int| 0 <= c < i && links_to(#[trigger] series@[c], y);
                    assert(0 <= c < i + 1 && links_to(series@[c], y));
                }
                if series@[i as int].merge_source == Some(y) {
                    assert(links_to(series@[i as int], y));
                }
                if exists|m: int| 0 <= m < j && ancestors@[m] == y {
                    assert(links_to(series@[i as int], y));
                }
            }
        }
        i += 1;
    }
    SquashedLinks {
        merge_source: source,
        merged_ancestors: out,
        history_may_be_missing: mark,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(byte: u8) -> SnapshotId {
        SnapshotId::new([byte; 12])
    }

    fn links(source: Option<u8>, ancestors: &[u8], mark: bool) -> SeriesLinks {
        SeriesLinks {
            merge_source: source.map(id),
            merged_ancestors: ancestors.iter().copied().map(id).collect(),
            history_may_be_missing: mark,
        }
    }

    // ic[verify squash.links.merge-source]
    // ic[verify squash.links.merged-ancestors]
    // ic[verify squash.links.history-mark]
    #[test]
    fn the_newest_merge_source_wins_and_the_other_links_become_merged_ancestors() {
        // newest first; `onto` is 7
        let series = [
            links(Some(5), &[], false),
            links(Some(3), &[1, 9], true),
            links(None, &[5, 7, 9], false),
        ];
        let q = squashed_links(&id(7), &series);
        assert_eq!(q.merge_source, Some(id(5)));
        assert_eq!(q.merged_ancestors, vec![id(1), id(3), id(9)]);
        assert!(q.history_may_be_missing);
    }

    // ic[verify squash.links.merge-source]
    // ic[verify squash.links.history-mark]
    #[test]
    fn a_series_without_links_gives_no_links() {
        let q =
            squashed_links(&id(7), &[links(None, &[], false), links(None, &[], false)]);
        assert_eq!(q.merge_source, None);
        assert!(q.merged_ancestors.is_empty());
        assert!(!q.history_may_be_missing);
    }

    // ic[verify squash.links.merged-ancestors]
    #[test]
    fn a_merge_source_equal_to_onto_is_dropped_from_the_merged_ancestors() {
        // the older commit merged `onto` itself
        let series = [links(Some(5), &[], false), links(Some(7), &[], false)];
        let q = squashed_links(&id(7), &series);
        assert_eq!(q.merge_source, Some(id(5)));
        assert!(q.merged_ancestors.is_empty());
    }
}
