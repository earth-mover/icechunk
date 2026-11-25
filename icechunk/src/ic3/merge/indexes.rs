//! Index definitions in a merge: the source's creates, drops and renames applied to
//! the target's indexes (design doc 021, "Indexes").

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::{
    format::v3::ids::IndexId,
    ic3::{
        index::{IndexDefinition, IndexOp},
        malformed,
        snapshot::SnapshotV3,
    },
    repository::{
        RepositoryError, RepositoryErrorKind, RepositoryResult,
        session_to_repository_error,
    },
};

#[derive(Debug)]
pub(super) struct IndexMerge {
    /// Drops, then renames, by the target's names.
    pub ops: Vec<IndexOp>,
    /// The source's new indexes, with the source's ids (M10).
    pub adopted: Vec<(IndexId, IndexDefinition)>,
    /// `(target id, source id)`: an index both sides created with equal definitions,
    /// kept as on the target under the source's id, so later merges match it.
    pub aliases: Vec<(IndexId, IndexId)>,
}

fn defs_of(snap: &SnapshotV3) -> RepositoryResult<BTreeMap<IndexId, IndexDefinition>> {
    snap.data
        .indexes
        .iter()
        .map(|i| &i.def)
        .map(|d| {
            Ok((
                d.id,
                IndexDefinition::from_data(d).map_err(session_to_repository_error)?,
            ))
        })
        .collect()
}

fn conflict<T>(index: &str, reason: String) -> RepositoryResult<T> {
    Err(RepositoryError::capture(RepositoryErrorKind::MergeIndexConflict {
        index: index.to_string(),
        reason,
    }))
}

/// The index operations that bring the source's definition changes to the target;
/// `MergeIndexConflict` on a collision.
///
/// A name the source's drops and renames free on the target is free for the
/// source's creates and renames.
pub(super) fn merge_index_defs(
    base: &SnapshotV3,
    target: &SnapshotV3,
    source: &SnapshotV3,
) -> RepositoryResult<IndexMerge> {
    let (b, t, s) = (defs_of(base)?, defs_of(target)?, defs_of(source)?);
    let mut drops = Vec::new();
    let mut renames = Vec::new();
    // the target's names after the source's drops and renames
    let mut names: BTreeMap<IndexId, &str> =
        t.iter().map(|(id, d)| (*id, d.name.as_str())).collect();
    for (id, bd) in &b {
        let on_target = t.get(id).map(|d| d.name.as_str());
        match s.get(id).map(|d| d.name.as_str()) {
            None => match on_target {
                Some(name) if name == bd.name => {
                    drops.push(IndexOp::Drop { name: bd.name.clone() });
                    names.remove(id);
                }
                Some(name) => {
                    return conflict(
                        &bd.name,
                        format!(
                            "dropped on the source, renamed to {name:?} on the target"
                        ),
                    );
                }
                None => {}
            },
            Some(to) if to != bd.name => match on_target {
                Some(name) if name == bd.name => {
                    renames.push((*id, bd.name.as_str(), to));
                    names.insert(*id, to);
                }
                Some(name) if name == to => {}
                Some(name) => {
                    return conflict(
                        &bd.name,
                        format!(
                            "renamed to {to:?} on the source and to {name:?} on the target"
                        ),
                    );
                }
                None => {
                    return conflict(
                        &bd.name,
                        format!("renamed to {to:?} on the source, dropped on the target"),
                    );
                }
            },
            Some(_) => {}
        }
    }

    let mut by_name: HashMap<&str, IndexId> = HashMap::new();
    for (id, name) in &names {
        if let Some(other) = by_name.insert(name, *id) {
            let renamed =
                |i: IndexId| renames.iter().find(|(r, _, _)| *r == i).map(|(_, f, _)| *f);
            // the target's own names are distinct: one of the two is a source rename
            return match (renamed(*id), renamed(other)) {
                (Some(from), None) | (None, Some(from)) => conflict(
                    from,
                    format!("renamed to {name:?} on the source, a name the target uses"),
                ),
                (Some(from), Some(also)) => conflict(
                    from,
                    format!("renamed to {name:?} on the source, as was {also:?}"),
                ),
                (None, None) => {
                    Err(malformed(format!("two target indexes named {name:?}")))
                }
            };
        }
    }

    let mut adopted = Vec::new();
    let mut aliases = Vec::new();
    for (id, sd) in s.iter().filter(|(id, _)| !b.contains_key(id) && !t.contains_key(id))
    {
        match by_name.get(sd.name.as_str()).map(|tid| (tid, &t[tid])) {
            // FIXME(ic3): reuse the source's index tree instead of scanning every node
            None => adopted.push((*id, sd.clone())),
            Some((tid, td))
                if IndexDefinition { name: sd.name.clone(), ..td.clone() } == *sd =>
            {
                if !b.contains_key(tid) {
                    aliases.push((*tid, *id));
                }
            }
            Some(_) => {
                return conflict(
                    &sd.name,
                    "created on the source with a definition that differs from the target's"
                        .to_string(),
                );
            }
        }
    }

    let mut ops = drops;
    ops.extend(rename_ops(&names, renames));
    Ok(IndexMerge { ops, adopted, aliases })
}

/// The renames `(id, from, to)` as operations that apply one after the other: each
/// waits until no index has its new name, and a cycle goes through a free name.
/// `names`: the names after every rename, all distinct.
#[expect(clippy::expect_used, reason = "an unbounded range always has a free name")]
fn rename_ops(
    names: &BTreeMap<IndexId, &str>,
    renames: Vec<(IndexId, &str, &str)>,
) -> Vec<IndexOp> {
    let renamed: HashSet<IndexId> = renames.iter().map(|(id, _, _)| *id).collect();
    // the target's names after its drops: the final ones, except for the renamed
    let mut taken: HashSet<String> = names
        .iter()
        .filter(|(id, _)| !renamed.contains(id))
        .map(|(_, n)| n.to_string())
        .chain(renames.iter().map(|(_, from, _)| from.to_string()))
        .collect();
    let mut pending: Vec<(String, String)> = renames
        .into_iter()
        .map(|(_, from, to)| (from.to_string(), to.to_string()))
        .collect();
    let mut ops = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let (from, to) = match pending.iter().position(|(_, to)| !taken.contains(to)) {
            Some(i) => pending.swap_remove(i),
            None => {
                let (from, to) = pending.swap_remove(0);
                let aside = (0u64..)
                    .map(|n| format!("{from} ({n})"))
                    .find(|n| !taken.contains(n) && pending.iter().all(|(_, to)| to != n))
                    .expect("a free name");
                pending.push((aside.clone(), to));
                (from, aside)
            }
        };
        taken.remove(&from);
        taken.insert(to.clone());
        ops.push(IndexOp::Rename { from, to });
    }
    ops
}
