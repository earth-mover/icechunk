//! Node keys (N§3.4) and chunk-refs keys (N§3.5). `•` is `00 01`, `›` is `00 02`,
//! and a `00` byte of a name is stored as `00 FF`.

use super::{V3Error, V3Result, ids::NODE_ID_LEN};
use crate::{NodeId, Path};

const CHILD: [u8; 2] = [0, 1];
const GROUP: [u8; 2] = [0, 2];
const ESCAPED_NUL: u8 = 0xFF;

/// Appends `name` with every `00` byte stored as `00 FF`.
pub(crate) fn escape_into(out: &mut Vec<u8>, name: &[u8]) {
    for &b in name {
        out.push(b);
        if b == 0 {
            out.push(ESCAPED_NUL);
        }
    }
}

/// Reads an escaped name at `buf[*pos..]` up to its `00 xx` terminator, returning
/// the name and `xx`, with `pos` past the terminator; `None` for `xx` when the
/// name runs to the end of `buf`.
pub(crate) fn unescape(buf: &[u8], pos: &mut usize) -> V3Result<(Vec<u8>, Option<u8>)> {
    let mut name = Vec::new();
    while let Some(&b) = buf.get(*pos) {
        *pos += 1;
        if b != 0 {
            name.push(b);
            continue;
        }
        match buf.get(*pos) {
            Some(&ESCAPED_NUL) => {
                name.push(0);
                *pos += 1;
            }
            Some(&t) => {
                *pos += 1;
                return Ok((name, Some(t)));
            }
            None => {
                return Err(V3Error::Malformed(format!(
                    "escaped name ends in a lone 00 at {}",
                    *pos - 1
                )));
            }
        }
    }
    Ok((name, None))
}

fn segments(path: &Path) -> impl Iterator<Item = &str> {
    path.as_str().split('/').filter(|s| !s.is_empty())
}

/// `E(P)`: each segment of `group` followed by `00 02`. `E(/)` is empty.
pub fn group_prefix(group: &Path) -> Vec<u8> {
    let mut out = Vec::with_capacity(group.as_str().len() + 8);
    for s in segments(group) {
        escape_into(&mut out, s.as_bytes());
        out.extend_from_slice(&GROUP);
    }
    out
}

/// `E(P) ‖ 00 01`: the prefix of the keys of `group`'s children.
pub fn children_prefix(group: &Path) -> Vec<u8> {
    let mut out = group_prefix(group);
    out.extend_from_slice(&CHILD);
    out
}

/// `key(/)` is empty; `key(P/name) = E(P) ‖ 00 01 ‖ name`.
pub fn node_key(path: &Path) -> Vec<u8> {
    let segs: Vec<&str> = segments(path).collect();
    let Some((name, parent)) = segs.split_last() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(path.as_str().len() + 2 * segs.len());
    for s in parent {
        escape_into(&mut out, s.as_bytes());
        out.extend_from_slice(&GROUP);
    }
    out.extend_from_slice(&CHILD);
    escape_into(&mut out, name.as_bytes());
    out
}

pub fn path_from_node_key(key: &[u8]) -> V3Result<Path> {
    if key.is_empty() {
        return Ok(Path::root());
    }
    let bad = |why: &str| V3Error::Malformed(format!("node key {key:02x?}: {why}"));
    let mut path = String::with_capacity(key.len() + 1);
    let mut pos = 0;
    let mut push = |seg: Vec<u8>| -> V3Result<()> {
        let seg = String::from_utf8(seg).map_err(|_| bad("segment is not UTF-8"))?;
        if seg.is_empty() || seg == "." || seg == ".." || seg.contains('/') {
            return Err(bad(&format!("invalid segment {seg:?}")));
        }
        path.push('/');
        path.push_str(&seg);
        Ok(())
    };
    loop {
        let start = pos;
        let (seg, term) = unescape(key, &mut pos)?;
        match term {
            Some(2) => push(seg)?,
            Some(1) if pos == start + 2 => {
                let (name, term) = unescape(key, &mut pos)?;
                if term.is_some() {
                    return Err(bad("separator after the name"));
                }
                push(name)?;
                break;
            }
            _ => return Err(bad("unexpected separator")),
        }
    }
    Path::new(&path).map_err(|e| bad(&e.to_string()))
}

/// The least byte string greater than every string with this prefix; `None` if
/// there is none (`prefix` empty or all `FF`).
pub fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let last = prefix.iter().rposition(|&b| b != 0xFF)?;
    let mut out = prefix[..=last].to_vec();
    out[last] += 1;
    Some(out)
}

fn check_order(order: &[u8], ndim: usize) -> V3Result<()> {
    let mut seen = vec![false; ndim];
    let valid = order.len() == ndim
        && order.iter().all(|&d| {
            seen.get_mut(d as usize).is_some_and(|s| !std::mem::replace(s, true))
        });
    if valid {
        Ok(())
    } else {
        Err(V3Error::Malformed(format!(
            "key order {order:?} is not a permutation of {ndim} dimensions"
        )))
    }
}

/// `id ‖ c[order[0]] ‖ … ‖ c[order[n-1]]`, each coordinate a u32 big-endian; C order
/// when `order` is `None`. Errors if `order` is not a permutation of the dimensions.
pub fn chunk_refs_key(
    id: &NodeId,
    coords: &[u32],
    order: Option<&[u8]>,
) -> V3Result<Vec<u8>> {
    let mut out = Vec::with_capacity(NODE_ID_LEN + 4 * coords.len());
    out.extend_from_slice(&id.0);
    match order {
        None => out.extend(coords.iter().flat_map(|c| c.to_be_bytes())),
        Some(order) => {
            check_order(order, coords.len())?;
            out.extend(order.iter().flat_map(|&d| coords[d as usize].to_be_bytes()));
        }
    }
    Ok(out)
}

/// The key range `[id, id + 1)` of an array's chunk refs. The all-`FF` id is a
/// session handle, never stored in a tree: its range is empty.
pub fn chunk_refs_range(id: &NodeId) -> (Vec<u8>, Vec<u8>) {
    let start = id.0.to_vec();
    let end = prefix_successor(&start).unwrap_or_else(|| start.clone());
    (start, end)
}

/// Inverse of [`chunk_refs_key`] for an array of `ndim` dimensions.
pub fn split_chunk_refs_key(
    key: &[u8],
    ndim: usize,
    order: Option<&[u8]>,
) -> V3Result<(NodeId, Vec<u32>)> {
    let bad = || {
        V3Error::Malformed(format!("chunk-refs key of {} bytes, ndim {ndim}", key.len()))
    };
    let (id, rest) = key.split_first_chunk::<NODE_ID_LEN>().ok_or_else(bad)?;
    if Some(rest.len()) != ndim.checked_mul(4) {
        return Err(bad());
    }
    let stored = rest.as_chunks::<4>().0.iter().map(|c| u32::from_be_bytes(*c));
    let coords = match order {
        None => stored.collect(),
        Some(order) => {
            check_order(order, ndim)?;
            let mut coords = vec![0; ndim];
            for (&d, c) in order.iter().zip(stored) {
                coords[d as usize] = c;
            }
            coords
        }
    };
    Ok((NodeId::new(*id), coords))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// Segments over a small alphabet that includes `\0`, `\u{1}` and `\u{2}`, so
    /// that escapes, separators and shared prefixes are common.
    fn segment() -> impl Strategy<Value = String> {
        prop_oneof!["[ab\\x00\\x01\\x02\u{e9}]{1,3}", "[^/]{1,6}",]
            .prop_filter("not . or ..", |s| s != "." && s != "..")
    }

    fn path() -> impl Strategy<Value = Path> {
        proptest::collection::vec(segment(), 0..4)
            .prop_map(|segs| Path::new(&format!("/{}", segs.join("/"))).unwrap())
    }

    fn segs(p: &Path) -> Vec<Vec<u8>> {
        segments(p).map(|s| s.as_bytes().to_vec()).collect()
    }

    /// The logical order: the root, then (parent segments, name).
    fn logical(p: &Path) -> Option<(Vec<Vec<u8>>, Vec<u8>)> {
        let mut s = segs(p);
        let name = s.pop()?;
        Some((s, name))
    }

    proptest! {
        #[test]
        fn node_keys(p in path(), q in path()) {
            let (kp, kq) = (node_key(&p), node_key(&q));
            prop_assert_eq!(&path_from_node_key(&kp).unwrap(), &p);
            prop_assert_eq!(logical(&p).cmp(&logical(&q)), kp.cmp(&kq));

            let is_child = q.parent().as_ref() == Some(&p);
            let is_descendant = q != p && q.starts_with(&p);
            prop_assert_eq!(kq.starts_with(&children_prefix(&p)), is_child);
            // The root's key is empty, so it trivially has the root's empty prefix.
            let root_itself = p == Path::root() && q == p;
            let in_prefix = kq.starts_with(&group_prefix(&p));
            prop_assert_eq!(in_prefix, is_descendant || root_itself);
            if let Some(end) = prefix_successor(&group_prefix(&p)) {
                prop_assert_eq!(is_descendant, kq >= group_prefix(&p) && kq < end);
            }
        }

        #[test]
        fn chunk_refs_keys(
            (a, b, order) in (0usize..4).prop_flat_map(|n| {
                let coord = prop_oneof![0u32..3, any::<u32>()];
                let coords = proptest::collection::vec(coord, n);
                let id = prop_oneof![Just([0u8; NODE_ID_LEN]), Just([1u8; NODE_ID_LEN]), any::<[u8; NODE_ID_LEN]>()];
                let order = Just((0..n as u8).collect::<Vec<u8>>()).prop_shuffle();
                ((id.clone(), coords.clone()), (id, coords), proptest::option::of(order))
            })
        ) {
            let order = order.as_deref();
            let key = |(id, c): &([u8; NODE_ID_LEN], Vec<u32>)| {
                chunk_refs_key(&NodeId::new(*id), c, order).unwrap()
            };
            let permuted = |(id, c): &([u8; NODE_ID_LEN], Vec<u32>)| -> ([u8; NODE_ID_LEN], Vec<u32>) {
                let c = match order {
                    None => c.clone(),
                    Some(o) => o.iter().map(|&d| c[d as usize]).collect(),
                };
                (*id, c)
            };
            let (ka, kb) = (key(&a), key(&b));
            prop_assert_eq!(permuted(&a).cmp(&permuted(&b)), ka.cmp(&kb));
            let ndim = a.1.len();
            prop_assert_eq!(
                split_chunk_refs_key(&ka, ndim, order).unwrap(),
                (NodeId::new(a.0), a.1.clone())
            );
            prop_assert!(split_chunk_refs_key(&ka, ndim + 1, None).is_err());
            let (start, end) = chunk_refs_range(&NodeId::new(a.0));
            prop_assert!(ka >= start);
            prop_assert_eq!(ka < end, a.0 != [0xFF; NODE_ID_LEN]);
        }
    }

    #[test]
    fn known_keys() {
        let p = |s: &str| Path::new(s).unwrap();
        assert_eq!(node_key(&Path::root()), b"");
        assert_eq!(node_key(&p("/a")), b"\x00\x01a");
        assert_eq!(node_key(&p("/a/b\0c")), b"a\x00\x02\x00\x01b\x00\xffc");
        assert_eq!(group_prefix(&Path::root()), b"");
        assert_eq!(children_prefix(&Path::root()), b"\x00\x01");
        assert_eq!(prefix_successor(b"a\x00\x01"), Some(b"a\x00\x02".to_vec()));
        assert_eq!(prefix_successor(b"a\xff\xff"), Some(b"b".to_vec()));
        assert_eq!(prefix_successor(b"\xff"), None);
        assert_eq!(prefix_successor(b""), None);
        for bad in [
            &b"a"[..],
            b"\x00\x01",
            b"\x00\x01a\x00\x02",
            b"a\x00\x02",
            b"\x00\x01a\x00",
            b"\x00\x03a",
            b"\x00\x01\xff",
            b"\x00\x01..",
        ] {
            assert!(path_from_node_key(bad).is_err(), "{bad:?}");
        }
        assert!(
            chunk_refs_key(&NodeId::new([0; NODE_ID_LEN]), &[1, 2], Some(&[0, 0]))
                .is_err()
        );
        assert!(
            chunk_refs_key(&NodeId::new([0; NODE_ID_LEN]), &[1, 2], Some(&[0])).is_err()
        );
        assert_eq!(
            chunk_refs_key(&NodeId::new([0; NODE_ID_LEN]), &[1, 2], Some(&[1, 0]))
                .unwrap()[NODE_ID_LEN..],
            [0, 0, 0, 2, 0, 0, 0, 1]
        );
    }
}
