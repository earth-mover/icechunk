//! Minimal unsigned LEB128 varints and zigzag encoding (N§3.2).

use super::{V3Error, V3Result};

const MAX_LEN: usize = 10;

pub fn put_uvarint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// The encoded size of `v`.
pub fn uvarint_len(v: u64) -> usize {
    (64 - v.max(1).leading_zeros() as usize).div_ceil(7)
}

/// Reads the varint at `buf[*pos..]` and advances `pos` past it. Rejects
/// truncated, longer than 10 bytes, non-minimal and overflowing encodings.
pub fn get_uvarint(buf: &[u8], pos: &mut usize) -> V3Result<u64> {
    let start = *pos;
    let mut v = 0u64;
    for i in 0..MAX_LEN {
        let &b = buf.get(start + i).ok_or_else(|| {
            V3Error::Malformed(format!("varint at {start} ends past {}", buf.len()))
        })?;
        let low = u64::from(b & 0x7f);
        if i == MAX_LEN - 1 && b > 1 {
            return Err(V3Error::Malformed(format!("varint at {start} overflows u64")));
        }
        v |= low << (7 * i);
        if b < 0x80 {
            if b == 0 && i > 0 {
                return Err(V3Error::Malformed(format!("non-minimal varint at {start}")));
            }
            *pos = start + i + 1;
            return Ok(v);
        }
    }
    Err(V3Error::Malformed(format!("varint at {start} longer than {MAX_LEN} bytes")))
}

/// [`get_uvarint`] as a `usize`.
pub fn get_uvarint_usize(buf: &[u8], pos: &mut usize) -> V3Result<usize> {
    let v = get_uvarint(buf, pos)?;
    usize::try_from(v)
        .map_err(|_| V3Error::Malformed(format!("varint {v} exceeds usize")))
}

/// 0, −1, 1, −2, … → 0, 1, 2, 3, …
pub fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

pub fn unzigzag(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn round_trip(v: u64) -> Vec<u8> {
        let mut buf = Vec::new();
        put_uvarint(&mut buf, v);
        assert_eq!(buf.len(), uvarint_len(v));
        let mut pos = 0;
        assert_eq!(get_uvarint(&buf, &mut pos).unwrap(), v);
        assert_eq!(pos, buf.len());
        buf
    }

    #[test]
    fn known_values() {
        assert_eq!(round_trip(0), [0]);
        assert_eq!(round_trip(127), [0x7f]);
        assert_eq!(round_trip(128), [0x80, 0x01]);
        assert_eq!(round_trip(u64::MAX).len(), 10);
    }

    #[test]
    fn rejects_bad_encodings() {
        let bad: [&[u8]; 6] = [
            &[],
            &[0x80],
            &[0x80, 0x00],
            &[0xff, 0x80, 0x00],
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02],
            &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
        ];
        for b in bad {
            let mut pos = 0;
            assert!(
                matches!(get_uvarint(b, &mut pos), Err(V3Error::Malformed(_))),
                "{b:?}"
            );
            assert_eq!(pos, 0);
        }
    }

    #[test]
    fn zigzag_known_values() {
        for (v, z) in [(0i64, 0u64), (-1, 1), (1, 2), (-2, 3)] {
            assert_eq!(zigzag(v), z);
        }
        for v in [i64::MIN, i64::MAX, -1, 0] {
            assert_eq!(unzigzag(zigzag(v)), v);
        }
    }

    proptest! {
        #[test]
        fn varint_round_trip(v: u64, w: i64) {
            round_trip(v);
            prop_assert_eq!(unzigzag(zigzag(w)), w);
        }
    }
}
