//! Front-coded keys (N§4.1). Each entry is `shared varint ‖ unshared varint ‖
//! unshared bytes`: the key is the previous key's first `shared` bytes followed by
//! the unshared bytes. Every 16th key, from the first, is a restart point stored
//! whole (`shared = 0`); `restarts` holds their byte offsets into `entries`.

use super::{
    V3Error, V3Result,
    varint::{get_uvarint_usize, put_uvarint},
};

pub const RESTART_INTERVAL: usize = 16;

/// The `Keys` table of a page.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeysSection {
    pub entries: Vec<u8>,
    pub restarts: Vec<u32>,
    pub count: u32,
}

/// Encodes keys pushed in strictly ascending byte order.
#[derive(Clone, Debug, Default)]
pub struct FcKeyWriter {
    entries: Vec<u8>,
    restarts: Vec<u32>,
    prev: Vec<u8>,
    count: usize,
}

impl FcKeyWriter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Errors on a key not above the previous one, and on sections beyond u32
    /// offsets and counts.
    pub fn push(&mut self, key: &[u8]) -> V3Result<()> {
        if self.count > 0 && key <= self.prev.as_slice() {
            return Err(V3Error::Invalid(format!(
                "key {key:02x?} does not follow {:02x?}",
                self.prev
            )));
        }
        if self.count >= u32::MAX as usize {
            return Err(V3Error::Invalid("more than u32::MAX keys".into()));
        }
        let shared = if self.count.is_multiple_of(RESTART_INTERVAL) {
            let at = u32::try_from(self.entries.len())
                .map_err(|_| V3Error::Invalid("key section exceeds 4 GiB".into()))?;
            self.restarts.push(at);
            0
        } else {
            self.prev.iter().zip(key).take_while(|(a, b)| a == b).count()
        };
        put_uvarint(&mut self.entries, shared as u64);
        put_uvarint(&mut self.entries, (key.len() - shared) as u64);
        self.entries.extend_from_slice(&key[shared..]);
        self.prev.clear();
        self.prev.extend_from_slice(key);
        self.count += 1;
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// The last key pushed.
    pub fn last(&self) -> Option<&[u8]> {
        (self.count > 0).then_some(self.prev.as_slice())
    }

    /// Bytes of the section's contents: entries, restart offsets, count (u32) and
    /// interval (u8).
    pub fn encoded_len(&self) -> usize {
        self.entries.len() + 4 * self.restarts.len() + 5
    }

    pub fn finish(self) -> KeysSection {
        // `push` bounds the count.
        KeysSection {
            entries: self.entries,
            restarts: self.restarts,
            count: self.count as u32,
        }
    }
}

/// A key section whose restart offsets have been checked. Entries are checked as
/// they are decoded.
#[derive(Clone, Copy, Debug)]
pub struct FcKeys<'a> {
    entries: &'a [u8],
    restarts: &'a [u32],
    len: usize,
}

impl<'a> FcKeys<'a> {
    pub fn new(entries: &'a [u8], restarts: &'a [u32], count: u32) -> V3Result<Self> {
        let len = count as usize;
        let bad = |why: String| {
            V3Error::Malformed(format!(
                "key section of {len} keys in {} bytes: {why}",
                entries.len()
            ))
        };
        if restarts.len() != len.div_ceil(RESTART_INTERVAL) {
            return Err(bad(format!("{} restarts", restarts.len())));
        }
        // An entry holds two varints at least.
        if len.saturating_mul(2) > entries.len() || (len == 0 && !entries.is_empty()) {
            return Err(bad("entries too short or too long".into()));
        }
        let mut prev = None;
        for &r in restarts {
            let ok = match prev {
                None => r == 0,
                Some(p) => p < r && (r as usize) < entries.len(),
            };
            if !ok {
                return Err(bad(format!("restart offset {r} after {prev:?}")));
            }
            prev = Some(r);
        }
        Ok(FcKeys { entries, restarts, len })
    }

    /// A section without the checks of [`Self::new`]; it must have passed them.
    pub(crate) fn new_unchecked(
        entries: &'a [u8],
        restarts: &'a [u32],
        count: u32,
    ) -> Self {
        FcKeys { entries, restarts, len: count as usize }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn restart(&self, b: usize) -> usize {
        self.restarts[b] as usize
    }

    /// The key at restart `b`, borrowed: it has no shared prefix.
    fn restart_key(&self, b: usize) -> V3Result<&'a [u8]> {
        let mut pos = self.restart(b);
        if get_uvarint_usize(self.entries, &mut pos)? != 0 {
            return Err(V3Error::Malformed(format!("restart {b} shares a prefix")));
        }
        let n = get_uvarint_usize(self.entries, &mut pos)?;
        pos.checked_add(n)
            .and_then(|end| self.entries.get(pos..end))
            .ok_or_else(|| V3Error::Malformed(format!("restart {b} key past the end")))
    }

    /// A cursor at key `i`; at the end for `i >= len()`.
    fn cursor(&self, i: usize) -> V3Result<Cursor<'a>> {
        let mut c = Cursor { keys: *self, i: self.len, pos: 0, key: Vec::new() };
        if i < self.len {
            c.seek_block(i / RESTART_INTERVAL)?;
            for _ in 0..i % RESTART_INTERVAL {
                c.advance()?;
            }
        }
        Ok(c)
    }

    /// Key `i`; an `i` past the end is `Invalid`.
    pub fn get(&self, i: usize) -> V3Result<Vec<u8>> {
        if i >= self.len {
            return Err(V3Error::Invalid(format!("key {i} of {}", self.len)));
        }
        Ok(self.cursor(i)?.key)
    }

    /// The first index whose key is `>= key`, else `len()`.
    pub fn lower_bound(&self, key: &[u8]) -> V3Result<usize> {
        self.partition_point(|k| k < key)
    }

    /// The first index whose key `pred` rejects, else `len()`; `pred` must hold on a
    /// prefix of the keys.
    pub fn partition_point(&self, pred: impl FnMut(&[u8]) -> bool) -> V3Result<usize> {
        let mut c = self.cursor(0)?;
        c.seek_while(pred)?;
        Ok(c.i)
    }

    pub fn find(&self, key: &[u8]) -> V3Result<Option<usize>> {
        let mut c = self.cursor(0)?;
        c.seek_while(|k| k < key)?;
        Ok((c.key() == Some(key)).then_some(c.i))
    }

    /// The keys from index `i` on.
    pub fn iter_from(&self, i: usize) -> impl Iterator<Item = V3Result<Vec<u8>>> + '_ {
        let mut state = Some(self.cursor(i));
        std::iter::from_fn(move || match state.take()? {
            Err(e) => Some(Err(e)),
            Ok(mut c) => {
                let key = c.key()?.to_vec();
                state = Some(c.advance().map(|()| c));
                Some(Ok(key))
            }
        })
    }
}

/// Reads an [`FcKeys`] forward. Crossing a restart point checks that the entries
/// end where the restart offset says, reaching the end checks that no entry bytes
/// remain, and keys within a block must ascend.
struct Cursor<'a> {
    keys: FcKeys<'a>,
    /// Position of `key`; `keys.len` at the end.
    i: usize,
    /// Offset after the current entry.
    pos: usize,
    key: Vec<u8>,
}

impl Cursor<'_> {
    fn decode(&mut self, restart: bool) -> V3Result<()> {
        let e = self.keys.entries;
        let shared = get_uvarint_usize(e, &mut self.pos)?;
        let unshared = get_uvarint_usize(e, &mut self.pos)?;
        if shared > self.key.len() || (restart && shared != 0) {
            return Err(V3Error::Malformed(format!(
                "key {} shares {shared} bytes of a {}-byte key",
                self.i,
                self.key.len()
            )));
        }
        let suffix = self
            .pos
            .checked_add(unshared)
            .and_then(|end| e.get(self.pos..end))
            .ok_or_else(|| V3Error::Malformed(format!("key {} past the end", self.i)))?;
        if !restart && suffix <= &self.key[shared..] {
            return Err(V3Error::Malformed(format!("key {} does not ascend", self.i)));
        }
        self.key.truncate(shared);
        self.key.extend_from_slice(suffix);
        self.pos += unshared;
        Ok(())
    }

    fn seek_block(&mut self, b: usize) -> V3Result<()> {
        self.i = b * RESTART_INTERVAL;
        self.pos = self.keys.restart(b);
        self.key.clear();
        self.decode(true)
    }

    fn key(&self) -> Option<&[u8]> {
        (self.i < self.keys.len).then_some(self.key.as_slice())
    }

    /// Moves to the next key; at the end, stays there.
    fn advance(&mut self) -> V3Result<()> {
        let len = self.keys.len;
        if self.i >= len {
            return Ok(());
        }
        self.i += 1;
        if self.i == len {
            if self.pos != self.keys.entries.len() {
                return Err(V3Error::Malformed(format!(
                    "{} bytes after the last key",
                    self.keys.entries.len() - self.pos
                )));
            }
            return Ok(());
        }
        let restart = self.i.is_multiple_of(RESTART_INTERVAL);
        if restart {
            let b = self.i / RESTART_INTERVAL;
            if self.pos != self.keys.restart(b) {
                return Err(V3Error::Malformed(format!(
                    "restart {b} at {}, its block ends at {}",
                    self.keys.restart(b),
                    self.pos
                )));
            }
            self.key.clear();
        }
        self.decode(restart)
    }

    /// Moves forward to the first key at or after the current one that `pred`
    /// rejects, else to the end; `pred` holds on a prefix of the keys. Binary-searches
    /// the restart keys ahead, then scans one block.
    fn seek_while(&mut self, mut pred: impl FnMut(&[u8]) -> bool) -> V3Result<()> {
        let len = self.keys.len;
        while self.i < len && !self.i.is_multiple_of(RESTART_INTERVAL) {
            if !pred(&self.key) {
                return Ok(());
            }
            self.advance()?;
        }
        if self.i >= len || !pred(&self.key) {
            return Ok(());
        }
        // At a restart whose key `pred` accepts: find the last such restart.
        let first = self.i / RESTART_INTERVAL;
        let (mut lo, mut up) = (first, len.div_ceil(RESTART_INTERVAL));
        while up - lo > 1 {
            let mid = lo + (up - lo) / 2;
            if pred(self.keys.restart_key(mid)?) {
                lo = mid;
            } else {
                up = mid;
            }
        }
        if lo != first {
            self.seek_block(lo)?;
        }
        loop {
            self.advance()?;
            if self.i >= len || !pred(&self.key) {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use proptest::{collection::vec, prelude::*};

    use super::*;

    /// Sorted, distinct keys: a few long prefixes (beyond one varint byte of shared
    /// length) with short suffixes over a small alphabet, so equal prefixes, empty
    /// keys and keys that prefix others are common.
    fn key_set() -> impl Strategy<Value = Vec<Vec<u8>>> {
        let prefix =
            prop_oneof![Just(Vec::new()), vec(any::<u8>(), 0..8), vec(0u8..2, 120..300),];
        let prefixes = vec(prefix, 1..4);
        prefixes.prop_flat_map(|prefixes| {
            let n = prefixes.len();
            let key = (0..n, vec(0u8..3, 0..4));
            proptest::collection::btree_set(key, 0..300).prop_map(move |set| {
                let keys: BTreeSet<Vec<u8>> = set
                    .into_iter()
                    .map(|(p, s)| [prefixes[p].as_slice(), &s].concat())
                    .collect();
                keys.into_iter().collect()
            })
        })
    }

    fn encode(keys: &[Vec<u8>]) -> KeysSection {
        let mut w = FcKeyWriter::new();
        for k in keys {
            w.push(k).unwrap();
        }
        assert_eq!(w.len(), keys.len());
        let expected = w.encoded_len();
        let s = w.finish();
        assert_eq!(s.entries.len() + 4 * s.restarts.len() + 5, expected);
        s
    }

    proptest! {
        #[test]
        fn round_trip(
            keys in key_set(),
            extra in vec(vec(0u8..3, 0..5), 0..8),
            from in 0usize..310,
        ) {
            let s = encode(&keys);
            let fc = FcKeys::new(&s.entries, &s.restarts, s.count).unwrap();
            prop_assert_eq!(fc.len(), keys.len());
            let all: Vec<Vec<u8>> = fc.iter_from(0).collect::<V3Result<_>>().unwrap();
            prop_assert_eq!(&all, &keys);
            for (i, k) in keys.iter().enumerate() {
                prop_assert_eq!(&fc.get(i).unwrap(), k);
            }
            prop_assert!(fc.get(keys.len()).is_err());
            let tail: Vec<Vec<u8>> = fc.iter_from(from).collect::<V3Result<_>>().unwrap();
            prop_assert_eq!(&tail[..], keys.get(from..).unwrap_or_default());

            let set: BTreeSet<&Vec<u8>> = keys.iter().collect();
            let below = |p: &Vec<u8>| set.range::<Vec<u8>, _>(..p).count();
            let mut probes = extra;
            for k in &keys {
                probes.push(k.clone());
                probes.push([k.as_slice(), &[0]].concat());
                if let Some((_, init)) = k.split_last() {
                    probes.push(init.to_vec());
                }
            }
            for p in probes {
                prop_assert_eq!(fc.lower_bound(&p).unwrap(), below(&p));
                let found = set.contains(&p).then(|| below(&p));
                prop_assert_eq!(fc.find(&p).unwrap(), found);
            }
        }
    }

    #[test]
    fn writer_rejects_unordered_keys() {
        let mut w = FcKeyWriter::new();
        w.push(b"").unwrap();
        w.push(b"b").unwrap();
        for k in [&b"b"[..], b"a", b""] {
            assert!(matches!(w.push(k), Err(V3Error::Invalid(_))), "{k:?}");
        }
        let empty = FcKeyWriter::new().finish();
        let fc = FcKeys::new(&empty.entries, &empty.restarts, empty.count).unwrap();
        assert!(fc.is_empty());
        assert_eq!(fc.lower_bound(b"x").unwrap(), 0);
        assert_eq!(fc.iter_from(0).count(), 0);
    }

    #[test]
    fn malformed_sections() {
        let keys: Vec<Vec<u8>> = (0u8..20).map(|i| vec![b'k', i]).collect();
        let s = encode(&keys);
        assert!(FcKeys::new(&s.entries, &s.restarts, 33).is_err());
        // A count the restarts allow but the entries don't hold.
        let fc = FcKeys::new(&s.entries, &s.restarts, 21).unwrap();
        assert!(fc.iter_from(0).any(|k| k.is_err()));
        assert!(fc.get(20).is_err());
        assert!(FcKeys::new(&s.entries, &s.restarts[..1], s.count).is_err());
        assert!(FcKeys::new(&s.entries, &[0, 0], s.count).is_err());
        assert!(FcKeys::new(&[], &[], 1).is_err());
        // Non-minimal varint: shared 0 as 80 00.
        let fc = FcKeys::new(&[0x80, 0x00, 0x00], &[0], 1).unwrap();
        assert!(fc.get(0).is_err());
        // Descending keys within a block.
        let fc = FcKeys::new(&[0, 1, b'b', 0, 1, b'a'], &[0], 2).unwrap();
        assert!(fc.get(1).is_err());
        // Trailing bytes after the last key.
        let fc = FcKeys::new(&[0, 1, b'b', 7], &[0], 1).unwrap();
        assert!(fc.iter_from(0).any(|k| k.is_err()));
    }
}
