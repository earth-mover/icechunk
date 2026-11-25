//! The value pipeline (N§8.2): selector, lossless default conversions, transforms.

use chrono::{
    DateTime, FixedOffset, NaiveDate, NaiveDateTime, Offset as _, TimeZone, Utc,
    format::{Fixed, Item, Parsed, StrftimeItems},
};
use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};

use super::{
    attr_value, check_pointer, doc_field, invalid_def,
    spatial::{DEFAULT_EXTENT, DEFAULT_LEVELS, Xz2, parse_box},
};
use crate::{
    format::{
        snapshot::DimensionName,
        v3::{
            record::{NodeRecord, RecordBody},
            values::{IndexValue, ValueType},
        },
    },
    session::SessionResult,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    pub selector: Selector,
    /// At most one of each kind; they act on different value types, so their
    /// order doesn't matter.
    #[serde(default)]
    pub transforms: Vec<Transform>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Selector {
    /// JSON Pointer into the attributes.
    Attr(String),
    Meta(MetaField),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetaField {
    Dtype,
    Shape,
    DimensionNames,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Transform {
    /// `"UTC"` or `±HH:MM`; the zone of naive timestamps.
    AssumeTz(String),
    /// A chrono `strftime` format, replacing the default string formats for
    /// record values; query values may also be RFC 3339.
    ParseTimestamp(String),
    /// Float to int64.
    Round(RoundMode),
    /// A box to its XZ2 code (design doc 022), on an int64 index. It takes the whole
    /// selected value: 4 or 6 numbers, or a `GeoJSON` geometry.
    Xz2 {
        /// Quadtree depth, 1 to 31.
        #[serde(default = "default_levels")]
        levels: u32,
        #[serde(default)]
        extent: Extent,
    },
}

fn default_levels() -> u32 {
    DEFAULT_LEVELS
}

/// `[xmin, ymin, xmax, ymax]` of an `xz2` grid; `[-180, -90, 180, 90]` by default.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Extent(pub [f64; 4]);

impl Default for Extent {
    fn default() -> Self {
        Self(DEFAULT_EXTENT)
    }
}

// JSON numbers are finite, so equality is reflexive.
impl Eq for Extent {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundMode {
    Floor,
    Ceil,
    /// Ties to even.
    Nearest,
}

/// The values of one record. List elements convert on their own: the
/// unconvertible ones are counted in `skipped` (a strict index fails on any).
#[derive(Clone, Debug, PartialEq)]
pub struct Extracted {
    /// Sorted by encoding and distinct.
    pub values: Vec<IndexValue>,
    pub skipped: usize,
}

struct Steps<'a> {
    tz: FixedOffset,
    format: Option<&'a str>,
    round: Option<RoundMode>,
    xz2: Option<Xz2>,
}

const TWO_63: f64 = 9_223_372_036_854_775_808.0;

impl RoundMode {
    fn apply(self, f: f64) -> f64 {
        match self {
            RoundMode::Floor => f.floor(),
            RoundMode::Ceil => f.ceil(),
            RoundMode::Nearest => f.round_ties_even(),
        }
    }
}

fn parse_tz(tz: &str) -> Option<FixedOffset> {
    if tz == "UTC" {
        return Some(Utc.fix());
    }
    let b = tz.as_bytes();
    let digit =
        |i: usize| b.get(i).filter(|c| c.is_ascii_digit()).map(|c| i32::from(c - b'0'));
    let sign = match b.first() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return None,
    };
    if b.len() != 6 || b[3] != b':' {
        return None;
    }
    let (hh, mm) = (digit(1)? * 10 + digit(2)?, digit(4)? * 10 + digit(5)?);
    if hh > 23 || mm > 59 {
        return None;
    }
    FixedOffset::east_opt(sign * (hh * 3600 + mm * 60))
}

impl Pipeline {
    pub fn validate(&self, vt: ValueType) -> SessionResult<()> {
        match (&self.selector, vt) {
            (Selector::Attr(pointer), _) => check_pointer(pointer)?,
            (
                Selector::Meta(MetaField::Dtype | MetaField::DimensionNames),
                ValueType::String,
            )
            | (Selector::Meta(MetaField::Shape), ValueType::Int64) => {}
            (Selector::Meta(field), _) => {
                return invalid_def(format!(
                    "meta selector {field:?} never gives a {vt:?} value"
                ));
            }
        }
        self.steps(vt).map(|_| ())
    }

    fn steps(&self, vt: ValueType) -> SessionResult<Steps<'_>> {
        let mut tz = None;
        let mut format = None;
        let mut round = None;
        let mut xz2 = None;
        for t in &self.transforms {
            let (seen, needs) = match t {
                Transform::AssumeTz(s) => {
                    let Some(offset) = parse_tz(s) else {
                        return invalid_def(format!(
                            "assume_tz {s:?}: expected \"UTC\" or ±HH:MM"
                        ));
                    };
                    (tz.replace(offset).is_some(), ValueType::Timestamp)
                }
                Transform::ParseTimestamp(f) => {
                    if StrftimeItems::new(f).any(|i| {
                        matches!(i, Item::Error | Item::Fixed(Fixed::TimezoneName))
                    }) {
                        return invalid_def(format!("parse_timestamp format {f:?}"));
                    }
                    (format.replace(f.as_str()).is_some(), ValueType::Timestamp)
                }
                Transform::Round(mode) => {
                    (round.replace(*mode).is_some(), ValueType::Int64)
                }
                Transform::Xz2 { levels, extent } => {
                    let grid = match Xz2::new(*levels, extent.0) {
                        Ok(grid) => grid,
                        Err(m) => return invalid_def(m),
                    };
                    (xz2.replace(grid).is_some(), ValueType::Int64)
                }
            };
            if seen {
                return invalid_def(format!("transform {t:?} given twice"));
            }
            if vt != needs {
                return invalid_def(format!("transform {t:?} needs a {needs:?} index"));
            }
        }
        if round.is_some() && xz2.is_some() {
            return invalid_def("xz2 can't be combined with round");
        }
        Ok(Steps { tz: tz.unwrap_or_else(|| Utc.fix()), format, round, xz2 })
    }

    /// The grid of an `xz2` transform.
    pub(crate) fn xz2(&self, vt: ValueType) -> SessionResult<Option<Xz2>> {
        Ok(self.steps(vt)?.xz2)
    }

    /// Values of a record (lists are multi-valued, except under `xz2`; missing/null →
    /// empty Values).
    pub fn extract(&self, vt: ValueType, rec: &NodeRecord) -> SessionResult<Extracted> {
        let steps = self.steps(vt)?;
        let value = self.select(rec)?;
        if steps.xz2.is_some() {
            return Ok(match value.filter(|v| !v.is_null()) {
                None => Extracted { values: Vec::new(), skipped: 0 },
                Some(v) => match convert_scalar(vt, &v, &steps, false) {
                    Some(code) => Extracted { values: vec![code], skipped: 0 },
                    None => Extracted { values: Vec::new(), skipped: 1 },
                },
            });
        }
        let items = match &value {
            None | Some(Value::Null) => &[][..],
            Some(Value::Array(items)) => items.as_slice(),
            Some(v) => std::slice::from_ref(v),
        };
        let mut keyed = Vec::with_capacity(items.len());
        let mut skipped = 0;
        for item in items.iter().filter(|v| !v.is_null()) {
            match convert_scalar(vt, item, &steps, false) {
                Some(v) => {
                    let mut enc = Vec::new();
                    v.encode(&mut enc);
                    keyed.push((enc, v));
                }
                None => skipped += 1,
            }
        }
        keyed.sort_by(|a, b| a.0.cmp(&b.0));
        keyed.dedup_by(|a, b| a.0 == b.0);
        Ok(Extracted { values: keyed.into_iter().map(|(_, v)| v).collect(), skipped })
    }

    /// The selected value of a record, before conversion.
    pub(crate) fn select(&self, rec: &NodeRecord) -> SessionResult<Option<Value>> {
        Ok(match (&self.selector, &rec.body) {
            (Selector::Attr(pointer), _) => attr_value(rec, pointer)?,
            (Selector::Meta(_), RecordBody::Group) => None,
            (Selector::Meta(MetaField::Dtype), RecordBody::Array(_)) => {
                doc_field(rec, "data_type")?
            }
            (Selector::Meta(MetaField::Shape), RecordBody::Array(meta)) => {
                Some(Value::Array(
                    meta.shape.iter().map(|d| Value::from(d.array_length())).collect(),
                ))
            }
            (Selector::Meta(MetaField::DimensionNames), RecordBody::Array(meta)) => {
                meta.dimension_names.as_ref().map(|names| {
                    names
                        .iter()
                        .map(|n| match n {
                            DimensionName::NotSpecified => Value::Null,
                            DimensionName::Name(s) => Value::String(s.clone()),
                        })
                        .collect()
                })
            }
        })
    }

    /// Converts a query value with the same transforms and defaults; with
    /// `parse_timestamp`, RFC 3339 is accepted too, so clients can pass typed
    /// datetimes.
    pub fn convert(&self, vt: ValueType, v: &Value) -> SessionResult<Option<IndexValue>> {
        let steps = self.steps(vt)?;
        Ok(convert_scalar(vt, v, &steps, true))
    }
}

fn convert_scalar(
    vt: ValueType,
    v: &Value,
    steps: &Steps<'_>,
    query: bool,
) -> Option<IndexValue> {
    if let Some(grid) = &steps.xz2 {
        return parse_box(v).map(|b| IndexValue::Int64(grid.code(&b)));
    }
    match (vt, v) {
        (ValueType::Int64, Value::Number(n)) => {
            to_i64(n, steps.round).map(IndexValue::Int64)
        }
        (ValueType::Int64, Value::String(s)) => s.parse().ok().map(IndexValue::Int64),
        (ValueType::Float64, Value::Number(n)) => to_f64(n).map(IndexValue::Float64),
        // FIXME(ic3): N§3.5 leaves open whether "NaN"/"Infinity" strings convert;
        // only finite numeric strings do.
        (ValueType::Float64, Value::String(s)) => {
            s.parse::<f64>().ok().filter(|f| f.is_finite()).map(IndexValue::Float64)
        }
        (ValueType::Timestamp, Value::String(s)) => match steps.format {
            None => default_timestamp(s, steps.tz),
            Some(f) => parse_with_format(s, f, steps.tz).or_else(|| {
                query
                    .then(|| DateTime::parse_from_rfc3339(s).ok())
                    .flatten()
                    .and_then(|dt| timestamp(&dt))
            }),
        },
        (ValueType::Bool, Value::Bool(b)) => Some(IndexValue::Bool(*b)),
        (ValueType::String, Value::String(s)) => Some(IndexValue::String(s.clone())),
        _ => None,
    }
}

fn to_i64(n: &Number, round: Option<RoundMode>) -> Option<i64> {
    if let Some(i) = n.as_i64() {
        return Some(i);
    }
    if n.is_u64() {
        return None;
    }
    let f = n.as_f64()?;
    let f = round.map_or(f, |m| m.apply(f));
    (f.fract() == 0.0 && (-TWO_63..TWO_63).contains(&f)).then_some(f as i64)
}

/// Integers convert only when the float holds them exactly.
fn to_f64(n: &Number) -> Option<f64> {
    let exact = |i: i128| {
        let f = i as f64;
        ((f as i128) == i).then_some(f)
    };
    match (n.as_i64(), n.as_u64()) {
        (Some(i), _) => exact(i.into()),
        (None, Some(u)) => exact(u.into()),
        (None, None) => n.as_f64(),
    }
}

/// Seconds and nanoseconds, nanoseconds below 10⁹ (a leap second rolls over).
fn timestamp<Tz: TimeZone>(dt: &DateTime<Tz>) -> Option<IndexValue> {
    let (secs, nanos) = (dt.timestamp(), dt.timestamp_subsec_nanos());
    let (secs, nanos) = if nanos >= 1_000_000_000 {
        (secs.checked_add(1)?, nanos - 1_000_000_000)
    } else {
        (secs, nanos)
    };
    Some(IndexValue::Timestamp { secs, nanos })
}

fn local(naive: &NaiveDateTime, tz: FixedOffset) -> Option<IndexValue> {
    timestamp(&tz.from_local_datetime(naive).single()?)
}

/// `pattern` with `d` standing for an ASCII digit.
fn shaped(s: &[u8], pattern: &[u8]) -> bool {
    s.len() == pattern.len()
        && s.iter()
            .zip(pattern)
            .all(|(&c, &p)| if p == b'd' { c.is_ascii_digit() } else { c == p })
}

/// RFC 3339 with its offset, `YYYY-MM-DD` as midnight UTC, or a naive
/// `YYYY-MM-DDTHH:MM:SS[.f]` in `tz`; fractions finer than nanoseconds are truncated.
fn default_timestamp(s: &str, tz: FixedOffset) -> Option<IndexValue> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return timestamp(&dt);
    }
    let b = s.as_bytes();
    if shaped(b, b"dddd-dd-dd") {
        let date = NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?;
        return timestamp(&date.and_hms_opt(0, 0, 0)?.and_utc());
    }
    let (head, frac) = b.split_at_checked(19)?;
    let frac_ok = frac.is_empty()
        || (frac.len() > 1
            && frac[0] == b'.'
            && frac[1..].iter().all(u8::is_ascii_digit));
    if !shaped(head, b"dddd-dd-ddTdd:dd:dd") || !frac_ok {
        return None;
    }
    local(&NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f").ok()?, tz)
}

/// Parses with a chrono `strftime` format. Without an offset the result is read
/// in `tz` (a `%s` timestamp is UTC); without hours it is midnight.
fn parse_with_format(s: &str, format: &str, tz: FixedOffset) -> Option<IndexValue> {
    let mut parsed = Parsed::new();
    chrono::format::parse(&mut parsed, s, StrftimeItems::new(format)).ok()?;
    if parsed.offset().is_some() {
        return timestamp(&parsed.to_datetime().ok()?);
    }
    if parsed.timestamp().is_some() {
        return timestamp(&parsed.to_datetime_with_timezone(&Utc).ok()?);
    }
    let naive = if parsed.hour_div_12().is_none() && parsed.hour_mod_12().is_none() {
        parsed.to_naive_date().ok()?.and_hms_opt(0, 0, 0)?
    } else {
        parsed.to_naive_datetime_with_offset(0).ok()?
    };
    local(&naive, tz)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::ic3::index::test_utils::{array, group};

    fn pipeline(v: &Value) -> Pipeline {
        let p = Pipeline::deserialize(v).unwrap();
        assert_eq!(&serde_json::to_value(&p).unwrap(), v);
        p
    }

    fn attr(transforms: &Value) -> Pipeline {
        pipeline(&json!({"selector": {"attr": "/x"}, "transforms": transforms}))
    }

    const SKIPPED: Extracted = Extracted { values: Vec::new(), skipped: 1 };

    fn vals(values: Vec<IndexValue>) -> Extracted {
        Extracted { values, skipped: 0 }
    }

    fn has_format(p: &Pipeline) -> bool {
        p.transforms.iter().any(|t| matches!(t, Transform::ParseTimestamp(_)))
    }

    fn extract(p: &Pipeline, vt: ValueType, x: &Value) -> Extracted {
        p.validate(vt).unwrap();
        let out = p.extract(vt, &group("/g", json!({ "x": x }))).unwrap();
        // Query values convert like record values; with a format, query values
        // may also be RFC 3339.
        if !x.is_array() && !x.is_null() {
            let conv = p.convert(vt, x).unwrap();
            if out.skipped == 0 || !has_format(p) {
                assert_eq!(out.values.as_slice(), conv.as_slice(), "{x}");
            }
        }
        out
    }

    fn one(p: &Pipeline, vt: ValueType, x: &Value) -> IndexValue {
        match extract(p, vt, x) {
            Extracted { mut values, skipped: 0 } if values.len() == 1 => values.remove(0),
            other => panic!("{x} gave {other:?}"),
        }
    }

    fn ts(secs: i64, nanos: u32) -> IndexValue {
        IndexValue::Timestamp { secs, nanos }
    }

    const T: i64 = 1_752_575_400; // 2025-07-15T10:30:00Z
    const DAY: i64 = 1_752_537_600; // 2025-07-15T00:00:00Z

    #[test]
    fn json_forms() {
        let p = pipeline(&json!({
            "selector": {"attr": "/datatake_start"},
            "transforms": [{"parse_timestamp": "%Y%jT%H%M%S"}, {"assume_tz": "+00:00"}],
        }));
        p.validate(ValueType::Timestamp).unwrap();
        assert_eq!(
            p.transforms,
            vec![
                Transform::ParseTimestamp("%Y%jT%H%M%S".into()),
                Transform::AssumeTz("+00:00".into())
            ]
        );
        let p = pipeline(
            &json!({"selector": {"attr": "/c"}, "transforms": [{"round": "floor"}]}),
        );
        assert_eq!(p.transforms, vec![Transform::Round(RoundMode::Floor)]);
        let p: Pipeline =
            serde_json::from_value(json!({"selector": {"meta": "dtype"}})).unwrap();
        assert_eq!(p.selector, Selector::Meta(MetaField::Dtype));
        assert!(p.transforms.is_empty());
        pipeline(&json!({"selector": {"meta": "dimension_names"}, "transforms": []}));
        pipeline(
            &json!({"selector": {"meta": "shape"}, "transforms": [{"round": "nearest"}]}),
        );
        pipeline(&json!({"selector": {"attr": "/a"}, "transforms": [{"round": "ceil"}]}));

        for bad in [
            json!({"selector": {"meta": "chunks"}}),
            json!({"selector": {"attr": "/a"}, "transforms": [{"cover": 1}]}),
            json!({"selector": {"attr": "/a"}, "transforms": [{"round": "up"}]}),
        ] {
            assert!(serde_json::from_value::<Pipeline>(bad.clone()).is_err(), "{bad}");
        }
        for (bad, vt) in [
            (json!([{"assume_tz": "Europe/Paris"}]), ValueType::Timestamp),
            (json!([{"assume_tz": "+2:00"}]), ValueType::Timestamp),
            (json!([{"assume_tz": "+24:00"}]), ValueType::Timestamp),
            (json!([{"parse_timestamp": "%Q"}]), ValueType::Timestamp),
            (json!([{"parse_timestamp": "%Y-%m-%d %Z"}]), ValueType::Timestamp),
            (json!([{"round": "floor"}]), ValueType::Float64),
            (json!([{"assume_tz": "UTC"}]), ValueType::String),
            (json!([{"round": "floor"}, {"round": "ceil"}]), ValueType::Int64),
        ] {
            assert!(attr(&bad).validate(vt).is_err(), "{bad}");
        }
        let meta =
            |f: &str| pipeline(&json!({"selector": {"meta": f}, "transforms": []}));
        for (f, ok) in [
            ("dtype", ValueType::String),
            ("shape", ValueType::Int64),
            ("dimension_names", ValueType::String),
        ] {
            for vt in [
                ValueType::Int64,
                ValueType::Float64,
                ValueType::Timestamp,
                ValueType::Bool,
                ValueType::String,
            ] {
                assert_eq!(meta(f).validate(vt).is_ok(), vt == ok, "{f} {vt:?}");
            }
        }
        assert!(
            pipeline(&json!({"selector": {"attr": "x"}, "transforms": []}))
                .validate(ValueType::String)
                .is_err()
        );
    }

    #[test]
    fn timestamps() {
        let p = attr(&json!([]));
        let vt = ValueType::Timestamp;
        for s in
            ["2025-07-15T10:30:00Z", "2025-07-15T12:30:00+02:00", "2025-07-15T10:30:00"]
        {
            assert_eq!(one(&p, vt, &json!(s)), ts(T, 0), "{s}");
        }
        assert_eq!(one(&p, vt, &json!("2025-07-15")), ts(DAY, 0));
        assert_eq!(
            one(&p, vt, &json!("2025-07-15T10:30:00.123456789123Z")),
            ts(T, 123_456_789)
        );
        assert_eq!(one(&p, vt, &json!("2025-07-15T10:30:00.5")), ts(T, 500_000_000));
        assert_eq!(one(&p, vt, &json!("1969-12-31T23:59:59.25Z")), ts(-1, 250_000_000));
        // A leap second rolls over into the next second.
        assert_eq!(
            one(&p, vt, &json!("2016-12-31T23:59:60.5Z")),
            ts(1_483_228_800, 500_000_000)
        );

        let shifted = attr(&json!([{"assume_tz": "+02:00"}]));
        assert_eq!(one(&shifted, vt, &json!("2025-07-15T12:30:00")), ts(T, 0));
        assert_eq!(one(&shifted, vt, &json!("2025-07-15T10:30:00Z")), ts(T, 0));
        assert_eq!(one(&shifted, vt, &json!("2025-07-15")), ts(DAY, 0));
        let west = attr(&json!([{"assume_tz": "-01:30"}]));
        assert_eq!(one(&west, vt, &json!("2025-07-15T09:00:00")), ts(T, 0));
        assert_eq!(
            one(&attr(&json!([{"assume_tz": "UTC"}])), vt, &json!("2025-07-15T10:30:00")),
            ts(T, 0)
        );

        for bad in [
            json!("2025-7-15"),
            json!("2025-07-15 10:30:00"),
            json!("2025-07-15T10:30:00."),
            json!("2025-13-01"),
            json!("15/07/2025"),
            json!(1_752_575_400),
            json!(true),
        ] {
            assert_eq!(extract(&p, vt, &bad), SKIPPED, "{bad}");
        }
    }

    #[test]
    fn parse_timestamp_formats() {
        let vt = ValueType::Timestamp;
        // Day of year 196 of 2025 is July 15.
        let doy =
            attr(&json!([{"parse_timestamp": "%Y%jT%H%M%S"}, {"assume_tz": "+00:00"}]));
        assert_eq!(one(&doy, vt, &json!("2025196T103000")), ts(T, 0));
        // Record values must match the format; query values may also be RFC 3339.
        let rfc = json!("2025-07-15T10:30:00Z");
        assert_eq!(extract(&doy, vt, &rfc), SKIPPED);
        assert_eq!(doy.convert(vt, &rfc).unwrap(), Some(ts(T, 0)));
        assert_eq!(doy.convert(vt, &json!("2025-07-15T10:30:00")).unwrap(), None);
        assert_eq!(doy.convert(vt, &json!("2025-07-15")).unwrap(), None);
        let shifted =
            attr(&json!([{"assume_tz": "+02:00"}, {"parse_timestamp": "%Y%jT%H%M%S"}]));
        assert_eq!(one(&shifted, vt, &json!("2025196T123000")), ts(T, 0));
        let with_offset = attr(&json!([{"parse_timestamp": "%d/%m/%Y %H:%M %z"}]));
        assert_eq!(one(&with_offset, vt, &json!("15/07/2025 12:30 +0200")), ts(T, 0));
        let date_only = attr(&json!([{"parse_timestamp": "%d/%m/%Y"}]));
        assert_eq!(one(&date_only, vt, &json!("15/07/2025")), ts(DAY, 0));
        let epoch = attr(&json!([{"parse_timestamp": "%s"}, {"assume_tz": "+02:00"}]));
        assert_eq!(one(&epoch, vt, &json!("1752575400")), ts(T, 0));
        // The format replaces the default formats.
        let swapped = attr(&json!([{"parse_timestamp": "%Y-%d-%m"}]));
        assert_eq!(one(&swapped, vt, &json!("2025-15-07")), ts(DAY, 0));
        assert_eq!(
            one(&swapped, vt, &json!("2025-01-02")),
            one(&p_default(), vt, &json!("2025-02-01"))
        );
        assert_eq!(extract(&swapped, vt, &json!("2025-07-15")), SKIPPED);
        assert_eq!(swapped.convert(vt, &json!("2025-07-15")).unwrap(), None);
        let hour_no_minute = attr(&json!([{"parse_timestamp": "%Y-%m-%d %H"}]));
        assert_eq!(extract(&hour_no_minute, vt, &json!("2025-07-15 10")), SKIPPED);
        assert_eq!(extract(&doy, vt, &json!("2025196")), SKIPPED);
    }

    fn p_default() -> Pipeline {
        attr(&json!([]))
    }

    #[test]
    fn numbers() {
        let p = p_default();
        let (i, f) = (ValueType::Int64, ValueType::Float64);
        assert_eq!(one(&p, i, &json!(12.0)), IndexValue::Int64(12));
        assert_eq!(one(&p, i, &json!(-12)), IndexValue::Int64(-12));
        assert_eq!(extract(&p, i, &json!(12.5)), SKIPPED);
        assert_eq!(extract(&p, i, &json!(u64::MAX)), SKIPPED);
        assert_eq!(extract(&p, i, &json!(1e19)), SKIPPED);
        assert_eq!(one(&p, i, &json!(-(2f64.powi(63)))), IndexValue::Int64(i64::MIN));
        assert_eq!(one(&p, i, &json!("7")), IndexValue::Int64(7));
        assert_eq!(one(&p, i, &json!("-7")), IndexValue::Int64(-7));
        assert_eq!(extract(&p, i, &json!("7.0")), SKIPPED);
        assert_eq!(extract(&p, i, &json!(true)), SKIPPED);

        let round = |mode: &str| attr(&json!([{ "round": mode }]));
        assert_eq!(one(&round("floor"), i, &json!(12.5)), IndexValue::Int64(12));
        assert_eq!(one(&round("floor"), i, &json!(-12.5)), IndexValue::Int64(-13));
        assert_eq!(one(&round("ceil"), i, &json!(12.1)), IndexValue::Int64(13));
        assert_eq!(one(&round("nearest"), i, &json!(12.5)), IndexValue::Int64(12));
        assert_eq!(one(&round("nearest"), i, &json!(13.5)), IndexValue::Int64(14));
        assert_eq!(one(&round("nearest"), i, &json!(12.4)), IndexValue::Int64(12));
        assert_eq!(one(&round("floor"), i, &json!(12)), IndexValue::Int64(12));
        assert_eq!(extract(&round("floor"), i, &json!(1e19)), SKIPPED);

        assert_eq!(one(&p, f, &json!("7")), IndexValue::Float64(7.0));
        assert_eq!(one(&p, f, &json!(7)), IndexValue::Float64(7.0));
        assert_eq!(one(&p, f, &json!("-2.5e3")), IndexValue::Float64(-2500.0));
        assert_eq!(one(&p, f, &json!(0.1)), IndexValue::Float64(0.1));
        // The record goes through JSON text (split_doc, then the attribute), so this
        // needs a correctly rounded parser (serde_json `float_roundtrip`).
        let IndexValue::Float64(lat) = one(&p, f, &json!(38.936333999245676)) else {
            panic!("not a float")
        };
        assert_eq!(lat.to_bits(), 38.936333999245676_f64.to_bits());
        // 2^53 + 1 has no exact float64.
        assert_eq!(extract(&p, f, &json!(9_007_199_254_740_993_i64)), SKIPPED);
        assert_eq!(
            one(&p, f, &json!(9_007_199_254_740_992_i64)),
            IndexValue::Float64(9.007_199_254_740_992e15)
        );
        for bad in [
            json!("NaN"),
            json!("inf"),
            json!("x"),
            json!(""),
            json!(false),
            json!({"a": 1}),
        ] {
            assert_eq!(extract(&p, f, &bad), SKIPPED, "{bad}");
        }
    }

    #[test]
    fn strings_bools_lists_and_missing() {
        let p = p_default();
        let s = ValueType::String;
        assert_eq!(one(&p, s, &json!("a")), IndexValue::String("a".into()));
        assert_eq!(extract(&p, s, &json!(true)), SKIPPED);
        assert_eq!(extract(&p, s, &json!(7)), SKIPPED);
        assert_eq!(one(&p, ValueType::Bool, &json!(true)), IndexValue::Bool(true));
        assert_eq!(extract(&p, ValueType::Bool, &json!("true")), SKIPPED);

        let ints = |v: &[i64]| vals(v.iter().copied().map(IndexValue::Int64).collect());
        assert_eq!(extract(&p, ValueType::Int64, &json!([1, 2, 3])), ints(&[1, 2, 3]));
        assert_eq!(
            extract(&p, ValueType::Int64, &json!([3, 1, 3.0, null, "2"])),
            ints(&[1, 2, 3])
        );
        // Elements convert on their own; the others are counted.
        let partial = |v: &[i64], skipped| Extracted { skipped, ..ints(v) };
        assert_eq!(extract(&p, ValueType::Int64, &json!([1, 2.5])), partial(&[1], 1));
        assert_eq!(
            extract(&p, ValueType::Int64, &json!([3, [2], "x", 1, {"a": 1}])),
            partial(&[1, 3], 3)
        );
        assert_eq!(extract(&p, ValueType::Int64, &json!([true, null])), SKIPPED);
        assert_eq!(extract(&p, ValueType::Int64, &json!([])), ints(&[]));
        assert_eq!(extract(&p, ValueType::Int64, &json!(null)), ints(&[]));
        assert_eq!(p.convert(ValueType::Int64, &json!(null)).unwrap(), None);
        assert_eq!(p.convert(ValueType::Int64, &json!([1])).unwrap(), None);

        let missing =
            pipeline(&json!({"selector": {"attr": "/nope/deeper"}, "transforms": []}));
        assert_eq!(
            missing.extract(s, &group("/g", json!({"x": 1}))).unwrap(),
            vals(vec![])
        );
        let nested =
            pipeline(&json!({"selector": {"attr": "/proj/epsg"}, "transforms": []}));
        let rec = group("/g", json!({"proj": {"epsg": 32610}}));
        assert_eq!(nested.extract(ValueType::Int64, &rec).unwrap(), ints(&[32610]));
        let escaped =
            pipeline(&json!({"selector": {"attr": "/a~1b/c~0d"}, "transforms": []}));
        let rec = group("/g", json!({"a/b": {"c~d": "v"}}));
        assert_eq!(
            escaped.extract(s, &rec).unwrap(),
            vals(vec![IndexValue::String("v".into())])
        );
        let colon =
            pipeline(&json!({"selector": {"attr": "/eo:cloud_cover"}, "transforms": []}));
        let rec = group("/g", json!({"eo:cloud_cover": 12.0}));
        assert_eq!(colon.extract(ValueType::Int64, &rec).unwrap(), ints(&[12]));
    }

    #[test]
    fn xz2_transform() {
        let world = [-180.0, -90.0, 180.0, 90.0];
        let p = attr(&json!([{"xz2": {"levels": 20, "extent": world}}]));
        assert_eq!(
            p.transforms,
            vec![Transform::Xz2 { levels: 20, extent: Extent(world) }]
        );
        // defaults
        let bare: Pipeline = serde_json::from_value(
            json!({"selector": {"attr": "/x"}, "transforms": [{"xz2": {}}]}),
        )
        .unwrap();
        assert_eq!(bare, p);
        let levels: Pipeline = serde_json::from_value(
            json!({"selector": {"attr": "/x"}, "transforms": [{"xz2": {"levels": 20}}]}),
        )
        .unwrap();
        assert_eq!(levels, p);
        for bad in [
            json!([{"xz2": {"level": 20}}]),
            json!([{"xz2": {"levels": -1}}]),
            json!([{"xz2": {"extent": [0, 0, 1]}}]),
            json!([{"xz2": 20}]),
        ] {
            let v = json!({"selector": {"attr": "/x"}, "transforms": bad});
            assert!(serde_json::from_value::<Pipeline>(v).is_err(), "{bad}");
        }

        let i = ValueType::Int64;
        p.validate(i).unwrap();
        attr(&json!([{"xz2": {"levels": 1, "extent": world}}])).validate(i).unwrap();
        attr(&json!([{"xz2": {"levels": 31, "extent": [0.0, 0.0, 1.0, 1.0]}}]))
            .validate(i)
            .unwrap();
        for (bad, vt) in [
            (json!([{"xz2": {"levels": 20, "extent": world}}]), ValueType::Float64),
            (json!([{"xz2": {"levels": 20, "extent": world}}]), ValueType::String),
            (json!([{"xz2": {"levels": 0, "extent": world}}]), i),
            (json!([{"xz2": {"levels": 32, "extent": world}}]), i),
            (json!([{"xz2": {"levels": 20, "extent": [1.0, 0.0, 1.0, 1.0]}}]), i),
            (json!([{"xz2": {"levels": 20, "extent": [0.0, 2.0, 1.0, 1.0]}}]), i),
            (json!([{"xz2": {"levels": 20, "extent": world}}, {"round": "floor"}]), i),
            (
                json!([
                    {"xz2": {"levels": 20, "extent": world}},
                    {"xz2": {"levels": 10, "extent": world}},
                ]),
                i,
            ),
        ] {
            assert!(attr(&bad).validate(vt).is_err(), "{bad} {vt:?}");
        }

        let grid = p.xz2(i).unwrap().unwrap();
        assert_eq!(p_default().xz2(i).unwrap(), None);
        let code = |b: [f64; 4]| {
            vals(vec![IndexValue::Int64(grid.code(
                &super::super::spatial::BBox::new(b[0], b[1], b[2], b[3]).unwrap(),
            ))])
        };
        // the whole value is one box, not a list of values
        assert_eq!(extract(&p, i, &json!([1, 2, 3, 4])), code([1.0, 2.0, 3.0, 4.0]));
        assert_eq!(
            extract(&p, i, &json!([1, 2, 0, 3, 4, 10])),
            code([1.0, 2.0, 3.0, 4.0])
        );
        assert_eq!(
            extract(&p, i, &json!([170, -5, -170, 5])),
            code([170.0, -5.0, -170.0, 5.0])
        );
        let polygon =
            json!({"type": "Polygon", "coordinates": [[[0, 0], [3, 1], [1, 4], [0, 0]]]});
        assert_eq!(extract(&p, i, &polygon), code([0.0, 0.0, 3.0, 4.0]));
        let with_bbox =
            json!({"type": "Point", "bbox": [5, 6, 7, 8], "coordinates": [0, 0]});
        assert_eq!(extract(&p, i, &with_bbox), code([5.0, 6.0, 7.0, 8.0]));
        assert_eq!(
            p.convert(i, &json!([1, 2, 3, 4])).unwrap(),
            code([1.0, 2.0, 3.0, 4.0]).values.first().cloned()
        );
        for bad in [
            json!(5),
            json!("1,2,3,4"),
            json!([1, 2, 3]),
            json!([[1, 2, 3, 4]]),
            json!([1, 4, 3, 2]),
            json!({"type": "Point"}),
            json!(true),
        ] {
            assert_eq!(extract(&p, i, &bad), SKIPPED, "{bad}");
        }
        assert_eq!(extract(&p, i, &json!(null)), vals(vec![]));
        let missing = pipeline(&json!({
            "selector": {"attr": "/nope"},
            "transforms": [{"xz2": {"levels": 20, "extent": world}}],
        }));
        assert_eq!(
            missing.extract(i, &group("/g", json!({"x": 1}))).unwrap(),
            vals(vec![])
        );
    }

    #[test]
    fn meta_selectors() {
        let a = array("/a", "uint8", &[10, 20], Some(vec![Some("y"), None]), json!({}));
        let g = group("/g", json!({}));
        let meta =
            |f: &str| pipeline(&json!({"selector": {"meta": f}, "transforms": []}));
        let strs = |v: &[&str]| {
            vals(v.iter().map(|s| IndexValue::String((*s).into())).collect())
        };
        assert_eq!(
            meta("dtype").extract(ValueType::String, &a).unwrap(),
            strs(&["uint8"])
        );
        assert_eq!(meta("dtype").extract(ValueType::String, &g).unwrap(), strs(&[]));
        assert_eq!(
            meta("shape").extract(ValueType::Int64, &a).unwrap(),
            vals(vec![IndexValue::Int64(10), IndexValue::Int64(20)])
        );
        assert_eq!(meta("shape").extract(ValueType::Int64, &g).unwrap(), strs(&[]));
        assert_eq!(
            meta("dimension_names").extract(ValueType::String, &a).unwrap(),
            strs(&["y"])
        );
        let unnamed = array("/b", "int16", &[3], None, json!({}));
        assert_eq!(
            meta("dimension_names").extract(ValueType::String, &unnamed).unwrap(),
            strs(&[])
        );
    }
}
