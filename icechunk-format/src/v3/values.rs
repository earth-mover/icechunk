//! Memcomparable index value encodings and index keys (N§3.5).

use serde::{Deserialize, Serialize};

use super::{
    V3Error, V3Result,
    keys::{escape_into, unescape},
};

const SIGN: u64 = 1 << 63;
const CANONICAL_NAN: u64 = 0x7FF8_0000_0000_0000;
const STRING_END: u8 = 1;
const MISSING_TAG: u8 = 0;
const PRESENT_TAG: u8 = 1;

/// The key prefix of the missing entries of an index.
pub const MISSING_PREFIX: [u8; 1] = [MISSING_TAG];
/// The key prefix of the entries with a value.
pub const PRESENT_PREFIX: [u8; 1] = [PRESENT_TAG];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueType {
    Int64,
    Float64,
    Timestamp,
    Bool,
    String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum IndexValue {
    Int64(i64),
    Float64(f64),
    /// Seconds since the epoch and nanoseconds, UTC.
    Timestamp {
        secs: i64,
        nanos: u32,
    },
    Bool(bool),
    String(String),
}

fn enc_i64(v: i64) -> [u8; 8] {
    ((v as u64) ^ SIGN).to_be_bytes()
}

fn dec_i64(b: [u8; 8]) -> i64 {
    (u64::from_be_bytes(b) ^ SIGN) as i64
}

fn enc_f64(v: f64) -> [u8; 8] {
    let bits = if v.is_nan() {
        CANONICAL_NAN
    } else if v == 0.0 {
        0
    } else {
        v.to_bits()
    };
    let bits = if bits & SIGN != 0 { !bits } else { bits ^ SIGN };
    bits.to_be_bytes()
}

fn dec_f64(b: [u8; 8]) -> f64 {
    let bits = u64::from_be_bytes(b);
    f64::from_bits(if bits & SIGN != 0 { bits ^ SIGN } else { !bits })
}

impl IndexValue {
    pub fn value_type(&self) -> ValueType {
        match self {
            IndexValue::Int64(_) => ValueType::Int64,
            IndexValue::Float64(_) => ValueType::Float64,
            IndexValue::Timestamp { .. } => ValueType::Timestamp,
            IndexValue::Bool(_) => ValueType::Bool,
            IndexValue::String(_) => ValueType::String,
        }
    }

    /// Appends the self-delimiting, memcomparable encoding. Floats are canonical:
    /// −0.0 is stored as +0.0 and every NaN as `7FF8 0000 0000 0000`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            IndexValue::Int64(v) => out.extend_from_slice(&enc_i64(*v)),
            IndexValue::Float64(v) => out.extend_from_slice(&enc_f64(*v)),
            IndexValue::Timestamp { secs, nanos } => {
                out.extend_from_slice(&enc_i64(*secs));
                out.extend_from_slice(&nanos.to_be_bytes());
            }
            IndexValue::Bool(v) => out.push(u8::from(*v)),
            IndexValue::String(s) => {
                escape_into(out, s.as_bytes());
                out.extend_from_slice(&[0, STRING_END]);
            }
        }
    }
}

fn fixed<const N: usize>(buf: &[u8], vt: ValueType) -> V3Result<[u8; N]> {
    buf.first_chunk::<N>().copied().ok_or_else(|| {
        V3Error::Malformed(format!("{vt:?} value of {} bytes, needs {N}", buf.len()))
    })
}

/// Decodes the value of type `vt` at the start of `buf`; returns it and the bytes
/// it used. Non-canonical encodings are malformed.
pub fn decode_value(vt: ValueType, buf: &[u8]) -> V3Result<(IndexValue, usize)> {
    let (value, used) = match vt {
        ValueType::Int64 => (IndexValue::Int64(dec_i64(fixed(buf, vt)?)), 8),
        ValueType::Float64 => {
            let b = fixed(buf, vt)?;
            let v = dec_f64(b);
            if enc_f64(v) != b {
                return Err(V3Error::Malformed(format!(
                    "non-canonical float64 {b:02x?}"
                )));
            }
            (IndexValue::Float64(v), 8)
        }
        ValueType::Timestamp => {
            let [secs @ .., n0, n1, n2, n3] = fixed::<12>(buf, vt)?;
            let (secs, nanos) = (dec_i64(secs), u32::from_be_bytes([n0, n1, n2, n3]));
            if nanos >= 1_000_000_000 {
                return Err(V3Error::Malformed(format!("timestamp nanos {nanos}")));
            }
            (IndexValue::Timestamp { secs, nanos }, 12)
        }
        ValueType::Bool => match fixed::<1>(buf, vt)? {
            [0] => (IndexValue::Bool(false), 1),
            [1] => (IndexValue::Bool(true), 1),
            [b] => return Err(V3Error::Malformed(format!("bool value {b}"))),
        },
        ValueType::String => {
            let mut pos = 0;
            let (bytes, term) = unescape(buf, &mut pos)?;
            if term != Some(STRING_END) {
                return Err(V3Error::Malformed(format!(
                    "string value ends with {term:?}, not 00 01"
                )));
            }
            let s = String::from_utf8(bytes)
                .map_err(|_| V3Error::Malformed("string value is not UTF-8".into()))?;
            (IndexValue::String(s), pos)
        }
    };
    Ok((value, used))
}

/// `01 ‖ enc(value)`: the key prefix of the entries with `value`.
pub fn value_prefix(value: &IndexValue) -> Vec<u8> {
    let mut out = Vec::with_capacity(17);
    out.push(PRESENT_TAG);
    value.encode(&mut out);
    out
}

/// `01 ‖ enc(value) ‖ node_key`, or `00 ‖ node_key` for a node without values.
pub fn index_key(value: Option<&IndexValue>, node_key: &[u8]) -> Vec<u8> {
    let mut out = match value {
        Some(v) => value_prefix(v),
        None => MISSING_PREFIX.to_vec(),
    };
    out.extend_from_slice(node_key);
    out
}

/// Splits an index key into its value (`None` for a missing entry) and node key.
pub fn split_index_key(
    vt: ValueType,
    key: &[u8],
) -> V3Result<(Option<IndexValue>, &[u8])> {
    match key.split_first() {
        Some((&MISSING_TAG, node_key)) => Ok((None, node_key)),
        Some((&PRESENT_TAG, rest)) => {
            let (value, used) = decode_value(vt, rest)?;
            Ok((Some(value), &rest[used..]))
        }
        Some((tag, _)) => Err(V3Error::Malformed(format!("index key tag {tag}"))),
        None => Err(V3Error::Malformed("empty index key".into())),
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use proptest::prelude::*;

    use super::*;

    fn enc(v: &IndexValue) -> Vec<u8> {
        let mut out = Vec::new();
        v.encode(&mut out);
        out
    }

    /// Total order with −0.0 equal to +0.0 and every NaN equal and last.
    fn float_cmp(a: f64, b: f64) -> Ordering {
        match (a.is_nan(), b.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
        }
    }

    fn check_order(a: &IndexValue, b: &IndexValue, logical: Ordering) {
        assert_eq!(enc(a).cmp(&enc(b)), logical, "{a:?} {b:?}");
    }

    /// `decode_value` inverts `encode` (up to float canonicalization), consumes
    /// exactly its bytes, and `split_index_key` returns the node key.
    fn check_decode(v: &IndexValue, node_key: &[u8]) {
        let vt = v.value_type();
        let e = enc(v);
        let mut buf = e.clone();
        buf.extend_from_slice(b"\x00\x01tail");
        let (back, used) = decode_value(vt, &buf).unwrap();
        assert_eq!(used, e.len());
        assert_eq!(enc(&back), e);
        match (v, &back) {
            (IndexValue::Float64(a), IndexValue::Float64(b)) => {
                assert_eq!(float_cmp(*a, *b), Ordering::Equal);
                assert!(!b.is_sign_negative() || *b != 0.0);
            }
            _ => assert_eq!(&back, v),
        }
        let key = index_key(Some(v), node_key);
        let (value, rest) = split_index_key(vt, &key).unwrap();
        assert_eq!(value.as_ref().map(enc), Some(e));
        assert_eq!(rest, node_key);
    }

    fn float() -> impl Strategy<Value = f64> {
        prop_oneof![
            Just(0.0),
            Just(-0.0),
            Just(f64::NAN),
            Just(-f64::NAN),
            Just(f64::from_bits(0x7FF0_0000_0000_0001)),
            Just(f64::from_bits(0xFFF8_0000_0000_0042)),
            Just(f64::INFINITY),
            Just(f64::NEG_INFINITY),
            Just(f64::MIN_POSITIVE),
            Just(-f64::MIN_POSITIVE),
            Just(f64::from_bits(1)),
            any::<f64>(),
            (-3i32..3).prop_map(f64::from),
        ]
    }

    fn timestamp_parts() -> impl Strategy<Value = (i64, u32)> {
        let secs = prop_oneof![-2i64..2, any::<i64>()];
        let nanos = prop_oneof![0u32..3, 0u32..1_000_000_000];
        (secs, nanos)
    }

    fn string() -> impl Strategy<Value = String> {
        prop_oneof!["[a\\x00\\x01\\x02\u{e9}]{0,4}", ".{0,8}"]
    }

    fn node_key() -> impl Strategy<Value = Vec<u8>> {
        proptest::collection::vec(prop_oneof![0u8..3, any::<u8>()], 0..6)
    }

    proptest! {
        #[test]
        fn int64(a in prop_oneof![-2i64..2, any::<i64>()], b: i64, k in node_key()) {
            check_order(&IndexValue::Int64(a), &IndexValue::Int64(b), a.cmp(&b));
            check_decode(&IndexValue::Int64(a), &k);
        }

        #[test]
        fn float64(a in float(), b in float(), k in node_key()) {
            let (va, vb) = (IndexValue::Float64(a), IndexValue::Float64(b));
            check_order(&va, &vb, float_cmp(a, b));
            check_decode(&IndexValue::Float64(a), &k);
        }

        #[test]
        fn timestamp(
            a in timestamp_parts(),
            b in timestamp_parts(),
            k in node_key(),
        ) {
            let ts = |(secs, nanos): (i64, u32)| IndexValue::Timestamp { secs, nanos };
            check_order(&ts(a), &ts(b), a.cmp(&b));
            check_decode(&ts(a), &k);
        }

        #[test]
        fn bool(a: bool, b: bool, k in node_key()) {
            check_order(&IndexValue::Bool(a), &IndexValue::Bool(b), a.cmp(&b));
            check_decode(&IndexValue::Bool(a), &k);
        }

        #[test]
        fn string_values(a in string(), b in string(), k in node_key()) {
            let (va, vb) = (IndexValue::String(a.clone()), IndexValue::String(b.clone()));
            check_order(&va, &vb, a.as_bytes().cmp(b.as_bytes()));
            check_decode(&va, &k);
        }

        /// Index keys order by value, then node key.
        #[test]
        fn index_key_order(
            a in string(), b in string(), ka in node_key(), kb in node_key()
        ) {
            let (va, vb) = (IndexValue::String(a.clone()), IndexValue::String(b.clone()));
            let logical = (a.as_bytes(), &ka).cmp(&(b.as_bytes(), &kb));
            prop_assert_eq!(
                index_key(Some(&va), &ka).cmp(&index_key(Some(&vb), &kb)),
                logical
            );
        }
    }

    #[test]
    fn canonical_floats() {
        assert_eq!(enc(&IndexValue::Float64(-0.0)), enc(&IndexValue::Float64(0.0)));
        assert_eq!(
            enc(&IndexValue::Float64(-f64::NAN)),
            (CANONICAL_NAN ^ SIGN).to_be_bytes()
        );
        // A stored −0.0 or non-canonical NaN is malformed.
        for bits in [(-0.0f64).to_bits(), 0x7FF8_0000_0000_0001, 0xFFF8_0000_0000_0000] {
            let b = if bits & SIGN != 0 { !bits } else { bits ^ SIGN };
            assert!(decode_value(ValueType::Float64, &b.to_be_bytes()).is_err());
        }
    }

    #[test]
    fn malformed_values() {
        assert!(decode_value(ValueType::Int64, &[0; 7]).is_err());
        assert!(decode_value(ValueType::Timestamp, &[0; 11]).is_err());
        let ts = IndexValue::Timestamp { secs: 0, nanos: 1_000_000_000 };
        assert!(
            split_index_key(ValueType::Timestamp, &index_key(Some(&ts), b"")).is_err()
        );
        assert!(decode_value(ValueType::Bool, &[2]).is_err());
        assert!(decode_value(ValueType::String, b"ab").is_err());
        assert!(decode_value(ValueType::String, b"ab\x00\x02").is_err());
        assert!(decode_value(ValueType::String, b"\xff\x00\x01").is_err());
        assert_eq!(
            decode_value(ValueType::String, b"a\x00\xffb\x00\x01").unwrap(),
            (IndexValue::String("a\0b".into()), 6)
        );
    }

    /// Missing entries sort before every value and split back to `None`.
    #[test]
    fn missing_entries() {
        let missing = index_key(None, b"\xffnode");
        assert_eq!(missing, b"\x00\xffnode");
        assert!(missing.starts_with(&MISSING_PREFIX));
        assert!(MISSING_PREFIX < PRESENT_PREFIX);
        for v in [
            IndexValue::Int64(i64::MIN),
            IndexValue::Float64(f64::NEG_INFINITY),
            IndexValue::Timestamp { secs: i64::MIN, nanos: 0 },
            IndexValue::Bool(false),
            IndexValue::String(String::new()),
        ] {
            let key = index_key(Some(&v), b"");
            assert!(missing < key, "{v:?}");
            assert!(key.starts_with(&value_prefix(&v)));
            assert!(value_prefix(&v).starts_with(&PRESENT_PREFIX));
            assert_eq!(
                split_index_key(v.value_type(), &missing).unwrap(),
                (None, &b"\xffnode"[..])
            );
        }
    }

    #[test]
    fn malformed_tags() {
        assert!(split_index_key(ValueType::Bool, b"").is_err());
        assert!(split_index_key(ValueType::Bool, b"\x02\x01").is_err());
        assert!(split_index_key(ValueType::Bool, b"\x01").is_err());
    }
}
