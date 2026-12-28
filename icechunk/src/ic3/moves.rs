//! Moved nodes between two snapshots: records removed at one key and added at another
//! under the same node id.

use std::collections::HashMap;

use super::{V3ResultExt as _, invalid, logical::same_node};
use crate::{
    format::{
        NodeId, Path,
        v3::{
            keys::node_key,
            record::{NodeRecord, RecordBody},
        },
    },
    repository::RepositoryResult,
};

/// A node the new snapshot has at another key than the old one.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MovedNode {
    /// The old snapshot's record, at the old key.
    pub old: NodeRecord,
    /// The new snapshot's record, at the new key.
    pub new: NodeRecord,
    pub from: Path,
    pub to: Path,
    /// False when the parent moved the same way: the node moved with it.
    pub root: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Moves {
    /// In old-key order.
    nodes: Vec<MovedNode>,
    by_new_key: HashMap<Vec<u8>, usize>,
    by_id: HashMap<NodeId, usize>,
}

/// How `Moves::pair` reads two groups with different ids at one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GroupIds {
    /// One group: a group is identified by its path. For diffs.
    ByPath,
    /// The old group removed and the new one added, so a group whose id the new side
    /// has at another key pairs as a move. For merges, which keep ids unique.
    Tracked,
}

/// The removed and the added records that carry one node id.
#[derive(Default)]
struct WithId<'a> {
    removed: Vec<&'a NodeRecord>,
    added: Vec<&'a NodeRecord>,
}

impl WithId<'_> {
    fn paired(self, id: &NodeId) -> RepositoryResult<Option<MovedNode>> {
        for (side, records) in [("removed", &self.removed), ("added", &self.added)] {
            let array = records.iter().any(|r| matches!(r.body, RecordBody::Array(_)));
            if array && records.len() > 1 {
                return Err(invalid(format!(
                    "array id {id} on {} {side} records",
                    records.len()
                )));
            }
        }
        match (self.removed.as_slice(), self.added.as_slice()) {
            ([old], [new]) if old.node_type() == new.node_type() => Ok(Some(MovedNode {
                old: (*old).clone(),
                new: (*new).clone(),
                from: old.path().or_repo()?,
                to: new.path().or_repo()?,
                root: true,
            })),
            _ => Ok(None),
        }
    }
}

impl Moves {
    /// Pairs the records removed and added between two snapshots by node id.
    /// `changes`: the old and the new record at each changed node key, one change per
    /// key.
    pub(crate) fn pair<'a>(
        changes: impl IntoIterator<Item = (Option<&'a NodeRecord>, Option<&'a NodeRecord>)>,
        groups: GroupIds,
    ) -> RepositoryResult<Moves> {
        let mut by_id: HashMap<&'a NodeId, WithId<'a>> = HashMap::new();
        for change in changes {
            let (removed, added) = match change {
                (None, None) => {
                    return Err(invalid("a node change absent on both sides"));
                }
                (Some(o), Some(n))
                    if same_node(o, n)
                        && (groups == GroupIds::ByPath || o.id == n.id) =>
                {
                    continue;
                }
                other => other,
            };
            if let Some(o) = removed {
                by_id.entry(&o.id).or_default().removed.push(o);
            }
            if let Some(n) = added {
                by_id.entry(&n.id).or_default().added.push(n);
            }
        }
        let mut nodes = by_id
            .into_iter()
            .filter_map(|(id, records)| records.paired(id).transpose())
            .collect::<RepositoryResult<Vec<_>>>()?;
        nodes.sort_by(|x, y| x.old.key.cmp(&y.old.key));
        let mut moves = Moves {
            by_new_key: nodes
                .iter()
                .enumerate()
                .map(|(i, m)| (m.new.key.clone(), i))
                .collect(),
            by_id: nodes.iter().enumerate().map(|(i, m)| (m.new.id.clone(), i)).collect(),
            nodes,
        };
        let roots: Vec<bool> =
            moves.nodes.iter().map(|m| moves.parent(m).is_none()).collect();
        moves.nodes.iter_mut().zip(roots).for_each(|(m, root)| m.root = root);
        Ok(moves)
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// In old-key order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &MovedNode> {
        self.nodes.iter()
    }

    pub(crate) fn roots(&self) -> impl Iterator<Item = &MovedNode> {
        self.nodes.iter().filter(|m| m.root)
    }

    #[expect(clippy::wrong_self_convention, reason = "the pair of `to_key`")]
    pub(crate) fn from_key(&self, old_key: &[u8]) -> Option<&MovedNode> {
        let i =
            self.nodes.binary_search_by(|m| m.old.key.as_slice().cmp(old_key)).ok()?;
        self.nodes.get(i)
    }

    pub(crate) fn to_key(&self, new_key: &[u8]) -> Option<&MovedNode> {
        self.by_new_key.get(new_key).and_then(|&i| self.nodes.get(i))
    }

    pub(crate) fn of(&self, id: &NodeId) -> Option<&MovedNode> {
        self.by_id.get(id).and_then(|&i| self.nodes.get(i))
    }

    /// The root that `node` moved with (itself for a root).
    #[cfg(test)]
    pub(crate) fn root_of<'a>(&'a self, node: &'a MovedNode) -> &'a MovedNode {
        let mut node = node;
        while let Some(parent) = self.parent(node) {
            node = parent;
        }
        node
    }

    /// The move of `node`'s parent, when the parent moved the same way.
    pub(crate) fn parent(&self, node: &MovedNode) -> Option<&MovedNode> {
        let parent = self.from_key(&node_key(&node.from.parent()?))?;
        (node.to.parent().as_ref() == Some(&parent.to)).then_some(parent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        format::{
            IcechunkFormatErrorKind, NodeId, Path,
            snapshot::ArrayShape,
            v3::{
                V3Error,
                fields::split_doc,
                keys::node_key,
                record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
            },
        },
        repository::{RepositoryError, RepositoryErrorKind},
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    type Change = (Option<NodeRecord>, Option<NodeRecord>);

    fn group(path: &str, id: &NodeId) -> TestResult<NodeRecord> {
        Ok(NodeRecord {
            key: node_key(&Path::new(path)?),
            id: id.clone(),
            doc: split_doc(br#"{"zarr_format":3}"#)?,
            body: RecordBody::Group,
        })
    }

    fn array_with(path: &str, id: &NodeId, len: u64) -> TestResult<NodeRecord> {
        Ok(NodeRecord {
            key: node_key(&Path::new(path)?),
            id: id.clone(),
            doc: split_doc(br#"{"zarr_format":3}"#)?,
            body: RecordBody::Array(ArrayMeta {
                shape: ArrayShape::new([(len, 1)]).ok_or("shape")?,
                dimension_names: None,
                key_order: None,
                refs_stamp: None,
                refs: RecordRefs::InTree,
            }),
        })
    }

    fn array(path: &str, id: &NodeId) -> TestResult<NodeRecord> {
        array_with(path, id, 2)
    }

    fn pair(changes: &[Change]) -> RepositoryResult<Moves> {
        Moves::pair(
            changes.iter().map(|(o, n)| (o.as_ref(), n.as_ref())),
            GroupIds::ByPath,
        )
    }

    fn tracked(changes: &[Change]) -> RepositoryResult<Moves> {
        Moves::pair(
            changes.iter().map(|(o, n)| (o.as_ref(), n.as_ref())),
            GroupIds::Tracked,
        )
    }

    fn key(path: &str) -> TestResult<Vec<u8>> {
        Ok(node_key(&Path::new(path)?))
    }

    fn invalid_message(e: RepositoryError) -> Option<String> {
        match e.kind {
            RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                V3Error::Invalid(m),
            )) => Some(m),
            _ => None,
        }
    }

    #[test]
    fn a_group_moves_with_its_subtree() -> TestResult {
        let ids: Vec<NodeId> = (0..4).map(|_| NodeId::random()).collect();
        let [a, x, g, y] = ids.as_slice() else { return Err("ids".into()) };
        let changes = vec![
            (Some(group("/a", a)?), None),
            (Some(array("/a/x", x)?), None),
            (Some(group("/a/g", g)?), None),
            (Some(array("/a/g/y", y)?), None),
            (None, Some(group("/b", a)?)),
            (None, Some(array("/b/x", x)?)),
            (None, Some(group("/b/g", g)?)),
            (None, Some(array("/b/g/y", y)?)),
        ];
        let moves = pair(&changes)?;
        assert!(!moves.is_empty());
        assert_eq!(moves.iter().count(), 4);
        let old_keys: Vec<&[u8]> = moves.iter().map(|m| m.old.key.as_slice()).collect();
        assert!(old_keys.windows(2).all(|w| w[0] < w[1]), "not in old-key order");

        let roots: Vec<&MovedNode> = moves.roots().collect();
        let [root] = roots.as_slice() else { return Err("one root".into()) };
        assert_eq!((&root.from, &root.to), (&Path::new("/a")?, &Path::new("/b")?));
        assert!(root.root);
        for m in moves.iter() {
            assert_eq!(moves.root_of(m), *root);
            assert_eq!(m.root, m.from == Path::new("/a")?);
        }

        let at_g = moves.from_key(&key("/a/g")?).ok_or("from /a/g")?;
        assert_eq!((&at_g.to, &at_g.old.id, &at_g.new.id), (&Path::new("/b/g")?, g, g));
        let at_y = moves.to_key(&key("/b/g/y")?).ok_or("to /b/g/y")?;
        assert_eq!(at_y.from, Path::new("/a/g/y")?);
        let of_x = moves.of(x).ok_or("of x")?;
        assert_eq!((&of_x.from, &of_x.to), (&Path::new("/a/x")?, &Path::new("/b/x")?));
        assert!(moves.from_key(&key("/b")?).is_none());
        assert!(moves.to_key(&key("/a")?).is_none());
        assert!(moves.of(&NodeId::random()).is_none());
        Ok(())
    }

    #[test]
    fn a_renamed_array_is_one_root() -> TestResult {
        let id = NodeId::random();
        let (old, new) = (array("/p", &id)?, array("/q", &id)?);
        let moves = pair(&[(Some(old.clone()), None), (None, Some(new.clone()))])?;
        let expected = MovedNode {
            old,
            new,
            from: Path::new("/p")?,
            to: Path::new("/q")?,
            root: true,
        };
        assert_eq!(moves.iter().collect::<Vec<_>>(), [&expected]);
        assert_eq!(moves.roots().collect::<Vec<_>>(), [&expected]);
        assert_eq!(moves.root_of(&expected), &expected);
        Ok(())
    }

    #[test]
    fn a_child_moved_out_of_a_moved_group_is_its_own_root() -> TestResult {
        let (a, x) = (NodeId::random(), NodeId::random());
        let changes = vec![
            (Some(group("/a", &a)?), None),
            (Some(array("/a/x", &x)?), None),
            (None, Some(group("/b", &a)?)),
            (None, Some(array("/c", &x)?)),
        ];
        let moves = pair(&changes)?;
        assert_eq!(moves.iter().count(), 2);
        assert_eq!(moves.roots().count(), 2);
        let moved_x = moves.of(&x).ok_or("of x")?;
        assert!(moved_x.root);
        assert_eq!(moved_x.to, Path::new("/c")?);
        assert_eq!(moves.root_of(moved_x), moved_x);
        Ok(())
    }

    #[test]
    fn swapped_arrays_are_two_roots() -> TestResult {
        let (p, q) = (NodeId::random(), NodeId::random());
        let changes = vec![
            (Some(array("/p", &p)?), Some(array("/p", &q)?)),
            (Some(array("/q", &q)?), Some(array("/q", &p)?)),
        ];
        let moves = pair(&changes)?;
        assert_eq!(moves.roots().count(), 2);
        let moved_p = moves.of(&p).ok_or("of p")?;
        assert_eq!((&moved_p.from, &moved_p.to), (&Path::new("/p")?, &Path::new("/q")?));
        let moved_q = moves.of(&q).ok_or("of q")?;
        assert_eq!((&moved_q.from, &moved_q.to), (&Path::new("/q")?, &Path::new("/p")?));
        Ok(())
    }

    #[test]
    fn different_ids_do_not_pair() -> TestResult {
        let changes = vec![
            (Some(array("/a", &NodeId::random())?), None),
            (None, Some(array("/b", &NodeId::random())?)),
        ];
        assert!(pair(&changes)?.is_empty());
        Ok(())
    }

    #[test]
    fn a_group_with_a_new_id_at_its_path_is_not_moved() -> TestResult {
        let changes = vec![(
            Some(group("/g", &NodeId::random())?),
            Some(group("/g", &NodeId::random())?),
        )];
        assert!(pair(&changes)?.is_empty());
        Ok(())
    }

    #[test]
    fn a_group_moved_and_replaced_pairs_when_tracked() -> TestResult {
        let (a, other) = (NodeId::random(), NodeId::random());
        let changes = vec![
            (Some(group("/a", &a)?), Some(group("/a", &other)?)),
            (None, Some(group("/b", &a)?)),
        ];
        assert!(pair(&changes)?.is_empty());
        let moves = tracked(&changes)?;
        let moved = moves.of(&a).ok_or("of a")?;
        assert_eq!((&moved.from, &moved.to), (&Path::new("/a")?, &Path::new("/b")?));
        assert!(moves.of(&other).is_none());
        assert!(tracked(&changes[..1])?.is_empty());
        Ok(())
    }

    #[test]
    fn an_array_changed_in_place_is_not_moved() -> TestResult {
        let id = NodeId::random();
        let changes =
            vec![(Some(array_with("/a", &id, 2)?), Some(array_with("/a", &id, 3)?))];
        assert!(pair(&changes)?.is_empty());
        Ok(())
    }

    #[test]
    fn an_array_id_added_twice_is_an_error() -> TestResult {
        let id = NodeId::random();
        let changes = vec![
            (Some(array("/a", &id)?), None),
            (None, Some(array("/b", &id)?)),
            (None, Some(array("/c", &id)?)),
        ];
        let err = pair(&changes).err().ok_or("an error")?;
        let msg = invalid_message(err).ok_or("an invalid error")?;
        assert!(msg.contains(&id.to_string()), "{msg}");
        Ok(())
    }

    #[test]
    fn a_group_id_added_twice_is_left_unpaired() -> TestResult {
        let id = NodeId::random();
        let changes = vec![
            (Some(group("/a", &id)?), None),
            (None, Some(group("/b", &id)?)),
            (None, Some(group("/c", &id)?)),
        ];
        assert!(pair(&changes)?.is_empty());
        Ok(())
    }

    #[test]
    fn an_array_and_a_group_with_one_id_do_not_pair() -> TestResult {
        let id = NodeId::random();
        let changes =
            vec![(Some(array("/a", &id)?), None), (None, Some(group("/b", &id)?))];
        assert!(pair(&changes)?.is_empty());
        Ok(())
    }

    #[test]
    fn a_change_absent_on_both_sides_is_an_error() -> TestResult {
        let err = pair(&[(None, None)]).err().ok_or("an error")?;
        invalid_message(err).ok_or("an invalid error")?;
        Ok(())
    }
}
