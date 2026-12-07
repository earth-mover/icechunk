//! The where predicate (N§8.1): declarative, evaluated on the node record only.

use std::cmp::Ordering;

use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};

use super::{attr_value, check_pointer, doc_field, invalid_def};
use crate::{
    format::{
        NodeType, Path,
        v3::record::{NodeRecord, RecordBody},
    },
    session::SessionResult,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Predicate {
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Not(Box<Predicate>),
    /// `*` matches within one segment, `**` any number of whole segments.
    PathGlob(String),
    NodeType(#[serde(with = "node_type_name")] NodeType),
    /// The `data_type` of an array.
    Dtype(String),
    Ndim(u32),
    Attr(Box<AttrTest>),
}

/// Every given condition must hold. `exists` is JSON Pointer resolution, so an
/// attribute set to `null` exists. `eq` and `lo ≤ v < hi` compare numbers
/// numerically and strings by bytes; other mixed types don't match.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttrTest {
    pub pointer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exists: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eq: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lo: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hi: Option<Value>,
}

mod node_type_name {
    use serde::{Deserialize, Deserializer, Serializer};

    use crate::format::NodeType;

    #[derive(Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Name {
        Group,
        Array,
    }

    pub(super) fn serialize<S: Serializer>(
        t: &NodeType,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        s.serialize_str(match t {
            NodeType::Group => "group",
            NodeType::Array => "array",
        })
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<NodeType, D::Error> {
        Ok(match Name::deserialize(d)? {
            Name::Group => NodeType::Group,
            Name::Array => NodeType::Array,
        })
    }
}

impl Predicate {
    pub fn validate(&self) -> SessionResult<()> {
        match self {
            Predicate::And(ps) | Predicate::Or(ps) => {
                ps.iter().try_for_each(Self::validate)
            }
            Predicate::Not(p) => p.validate(),
            Predicate::PathGlob(glob)
                if glob != "/"
                    && !glob.strip_prefix('/').is_some_and(|rest| {
                        rest.split('/').all(|seg| !seg.is_empty())
                    }) =>
            {
                invalid_def(format!(
                    "path_glob {glob:?} must start with `/` and have no empty segments"
                ))
            }
            Predicate::Attr(test) => test.validate(),
            Predicate::PathGlob(_)
            | Predicate::NodeType(_)
            | Predicate::Dtype(_)
            | Predicate::Ndim(_) => Ok(()),
        }
    }

    pub fn eval(&self, rec: &NodeRecord, path: &Path) -> SessionResult<bool> {
        Ok(match self {
            Predicate::And(ps) => {
                for p in ps {
                    if !p.eval(rec, path)? {
                        return Ok(false);
                    }
                }
                true
            }
            Predicate::Or(ps) => {
                for p in ps {
                    if p.eval(rec, path)? {
                        return Ok(true);
                    }
                }
                false
            }
            Predicate::Not(p) => !p.eval(rec, path)?,
            Predicate::PathGlob(glob) => glob_match(glob, path.as_str()),
            Predicate::NodeType(t) => rec.node_type() == *t,
            Predicate::Dtype(dtype) => match rec.body {
                RecordBody::Group => false,
                RecordBody::Array(_) => {
                    doc_field(rec, "data_type")?.as_ref().and_then(Value::as_str)
                        == Some(dtype.as_str())
                }
            },
            Predicate::Ndim(n) => match &rec.body {
                RecordBody::Group => false,
                RecordBody::Array(meta) => u32::try_from(meta.shape.len()) == Ok(*n),
            },
            Predicate::Attr(test) => test.eval(attr_value(rec, &test.pointer)?.as_ref()),
        })
    }
}

impl AttrTest {
    fn validate(&self) -> SessionResult<()> {
        check_pointer(&self.pointer)?;
        if self.exists.is_none()
            && self.eq.is_none()
            && self.lo.is_none()
            && self.hi.is_none()
        {
            return invalid_def(format!(
                "attr test on {:?} needs one of exists, eq, lo, hi",
                self.pointer
            ));
        }
        for bound in [&self.lo, &self.hi].into_iter().flatten() {
            if !matches!(bound, Value::Number(_) | Value::String(_)) {
                return invalid_def(format!(
                    "attr range bound {bound} is not a number or string"
                ));
            }
        }
        Ok(())
    }

    fn eval(&self, value: Option<&Value>) -> bool {
        if let Some(exists) = self.exists
            && exists != value.is_some()
        {
            return false;
        }
        let needs_value = self.eq.is_some() || self.lo.is_some() || self.hi.is_some();
        let Some(v) = value else {
            return !needs_value;
        };
        let eq_ok = self.eq.as_ref().is_none_or(|eq| match (v, eq) {
            (Value::Number(a), Value::Number(b)) => {
                num_cmp(a, b) == Some(Ordering::Equal)
            }
            _ => v == eq,
        });
        let lo_ok = self.lo.as_ref().is_none_or(|lo| {
            matches!(json_cmp(v, lo), Some(Ordering::Greater | Ordering::Equal))
        });
        let hi_ok =
            self.hi.as_ref().is_none_or(|hi| json_cmp(v, hi) == Some(Ordering::Less));
        eq_ok && lo_ok && hi_ok
    }
}

fn json_cmp(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => num_cmp(a, b),
        (Value::String(a), Value::String(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        _ => None,
    }
}

enum Num {
    Int(i128),
    Float(f64),
}

fn num(n: &Number) -> Option<Num> {
    n.as_i64()
        .map(|i| Num::Int(i.into()))
        .or_else(|| n.as_u64().map(|u| Num::Int(u.into())))
        .or_else(|| n.as_f64().map(Num::Float))
}

/// Exact comparison of JSON numbers, integers against floats included.
pub(crate) fn num_cmp(a: &Number, b: &Number) -> Option<Ordering> {
    match (num(a)?, num(b)?) {
        (Num::Int(a), Num::Int(b)) => Some(a.cmp(&b)),
        (Num::Float(a), Num::Float(b)) => a.partial_cmp(&b),
        (Num::Int(a), Num::Float(b)) => int_float_cmp(a, b),
        (Num::Float(a), Num::Int(b)) => int_float_cmp(b, a).map(Ordering::reverse),
    }
}

fn int_float_cmp(i: i128, f: f64) -> Option<Ordering> {
    const LIMIT: f64 = 1.7014118346046923e38; // 2^127
    if f.is_nan() {
        None
    } else if f >= LIMIT {
        Some(Ordering::Less)
    } else if f < -LIMIT {
        Some(Ordering::Greater)
    } else {
        let floor = f.floor();
        // `floor` is integral and within i128, so the cast is exact.
        let fi = floor as i128;
        Some(i.cmp(&fi).then(if f > floor { Ordering::Less } else { Ordering::Equal }))
    }
}

/// `*` matches any characters within one segment, `**` (a whole segment) any
/// number of whole segments.
pub(crate) fn glob_match(glob: &str, path: &str) -> bool {
    fn segments(s: &str) -> Vec<&str> {
        s.split('/').filter(|seg| !seg.is_empty()).collect()
    }
    let (pat, segs) = (segments(glob), segments(path));
    // reach[j]: the first i pattern segments match the first j path segments.
    let mut reach = vec![false; segs.len() + 1];
    reach[0] = true;
    for p in &pat {
        reach = if *p == "**" {
            let mut next = reach.clone();
            for j in 1..next.len() {
                next[j] = next[j] || next[j - 1];
            }
            next
        } else {
            let mut next = vec![false; segs.len() + 1];
            for j in 1..next.len() {
                next[j] =
                    reach[j - 1] && segment_match(p.as_bytes(), segs[j - 1].as_bytes());
            }
            next
        };
    }
    reach[segs.len()]
}

/// Wildcard match within one segment: `*` matches any bytes.
fn segment_match(pat: &[u8], s: &[u8]) -> bool {
    let (mut p, mut i) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while i < s.len() {
        if p < pat.len() && pat[p] == b'*' {
            star = Some((p, i));
            p += 1;
        } else if p < pat.len() && pat[p] == s[i] {
            p += 1;
            i += 1;
        } else if let Some((sp, si)) = star {
            p = sp + 1;
            i = si + 1;
            star = Some((sp, si + 1));
        } else {
            return false;
        }
    }
    pat[p..].iter().all(|&c| c == b'*')
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::ic3::index::test_utils::{array, group};

    fn parse(v: &Value) -> Predicate {
        let p = Predicate::deserialize(v).unwrap();
        p.validate().unwrap();
        assert_eq!(&serde_json::to_value(&p).unwrap(), v);
        p
    }

    fn eval(p: &Predicate, rec: &NodeRecord) -> bool {
        p.eval(rec, &rec.path().unwrap()).unwrap()
    }

    #[test]
    fn json_forms() {
        assert_eq!(
            parse(&json!({"path_glob": "/2025/**/B0*"})),
            Predicate::PathGlob("/2025/**/B0*".into())
        );
        assert_eq!(
            parse(&json!({"node_type": "array"})),
            Predicate::NodeType(NodeType::Array)
        );
        assert_eq!(
            parse(&json!({"node_type": "group"})),
            Predicate::NodeType(NodeType::Group)
        );
        assert_eq!(parse(&json!({"dtype": "int16"})), Predicate::Dtype("int16".into()));
        assert_eq!(parse(&json!({"ndim": 2})), Predicate::Ndim(2));
        parse(&json!({"path_glob": "/"}));
        parse(&json!({"path_glob": "/**"}));
        let attr: Predicate = serde_json::from_value(
            json!({"attr": {"pointer": "/proj/epsg", "exists": true}}),
        )
        .unwrap();
        assert_eq!(
            attr,
            Predicate::Attr(Box::new(AttrTest {
                pointer: "/proj/epsg".into(),
                exists: Some(true),
                eq: None,
                lo: None,
                hi: None
            }))
        );
        let granule =
            parse(&json!({"and": [{"node_type": "group"}, {"path_glob": "/*/*/*/*"}]}));
        assert!(matches!(granule, Predicate::And(ps) if ps.len() == 2));
        parse(&json!({"or": [{"not": {"ndim": 1}}, {"dtype": "uint8"}]}));

        for bad in [
            json!({"node_type": "Group"}),
            json!({"glob": "/a"}),
            json!({"attr": {"pointer": "/a", "bogus": 1}}),
        ] {
            assert!(serde_json::from_value::<Predicate>(bad.clone()).is_err(), "{bad}");
        }
        for bad in [
            json!({"path_glob": "a/*"}),
            json!({"path_glob": ""}),
            json!({"path_glob": "/a//b"}),
            json!({"path_glob": "/a/"}),
            json!({"path_glob": "//"}),
            json!({"attr": {"pointer": "a"}}),
            json!({"attr": {"pointer": "/a"}}),
            json!({"attr": {"pointer": "/a~2", "exists": true}}),
            json!({"not": {"attr": {"pointer": "/a", "lo": true}}}),
        ] {
            let p: Predicate = serde_json::from_value(bad.clone()).unwrap();
            assert!(p.validate().is_err(), "{bad}");
        }
    }

    #[test]
    fn globs() {
        let p = parse(&json!({"path_glob": "/2025/**/B0*"}));
        assert!(eval(&p, &group("/2025/07/15/G1/B01", json!({}))));
        assert!(!eval(&p, &group("/2025/07/15/G1/QA", json!({}))));
        assert!(eval(&p, &group("/2025/B0", json!({}))));
        assert!(!eval(&p, &group("/2024/07/B01", json!({}))));

        assert!(glob_match("/*/*/*/*", "/2025/07/15/G1"));
        assert!(!glob_match("/*/*/*/*", "/2025/07/15/G1/B01"));
        assert!(!glob_match("/*/*/*/*", "/2025/07/15"));
        assert!(glob_match("/*/*/*/*/B*", "/2025/07/15/G1/B8A"));
        assert!(glob_match("/**", "/"));
        assert!(glob_match("/**", "/a/b"));
        assert!(glob_match("/", "/"));
        assert!(!glob_match("/", "/a"));
        assert!(glob_match("/a/**/b/**/c", "/a/b/c"));
        assert!(glob_match("/a/**/b/**/c", "/a/x/b/y/z/c"));
        assert!(!glob_match("/a/**/b/**/c", "/a/x/c"));
        assert!(glob_match("/*a*b*", "/xxaybz"));
        assert!(!glob_match("/*a*b*", "/xxbya"));
        assert!(glob_match("/x\u{e9}*", "/x\u{e9}\u{e9}"));
    }

    #[test]
    fn records() {
        let g =
            group("/g", json!({"proj": {"epsg": 32610}, "name": "tile-b", "n": null}));
        let a2 =
            array("/g/a", "int16", &[10, 20], None, json!({"proj": {"epsg": 4326.0}}));
        let a1 = array("/g/b", "float32", &[5], None, json!({}));

        let is_array = parse(&json!({"node_type": "array"}));
        assert!(!eval(&is_array, &g) && eval(&is_array, &a2));
        let is_group = parse(&json!({"node_type": "group"}));
        assert!(eval(&is_group, &g) && !eval(&is_group, &a2));

        let int16 = parse(&json!({"dtype": "int16"}));
        assert!(eval(&int16, &a2) && !eval(&int16, &a1) && !eval(&int16, &g));
        let ndim2 = parse(&json!({"ndim": 2}));
        assert!(eval(&ndim2, &a2) && !eval(&ndim2, &a1) && !eval(&ndim2, &g));

        let attr = |test: Value| parse(&json!({ "attr": test }));
        let exists = attr(json!({"pointer": "/proj/epsg", "exists": true}));
        assert!(eval(&exists, &g) && eval(&exists, &a2) && !eval(&exists, &a1));
        let missing = attr(json!({"pointer": "/proj/epsg", "exists": false}));
        assert!(!eval(&missing, &g) && eval(&missing, &a1));
        assert!(eval(&attr(json!({"pointer": "/n", "exists": true})), &g));

        // Numbers compare numerically, 4326 == 4326.0.
        let eq = attr(json!({"pointer": "/proj/epsg", "eq": 4326}));
        assert!(eval(&eq, &a2) && !eval(&eq, &g) && !eval(&eq, &a1));
        let range = attr(json!({"pointer": "/proj/epsg", "lo": 4326, "hi": 32610}));
        assert!(eval(&range, &a2) && !eval(&range, &g));
        let open = attr(json!({"pointer": "/proj/epsg", "lo": 4326.5}));
        assert!(eval(&open, &g) && !eval(&open, &a2) && !eval(&open, &a1));

        let s_eq = attr(json!({"pointer": "/name", "eq": "tile-b"}));
        assert!(eval(&s_eq, &g) && !eval(&s_eq, &a2));
        let s_range = attr(json!({"pointer": "/name", "lo": "tile-a", "hi": "tile-c"}));
        assert!(eval(&s_range, &g));
        assert!(!eval(&attr(json!({"pointer": "/name", "hi": "tile-b"})), &g));
        // Mixed types never match.
        assert!(!eval(&attr(json!({"pointer": "/name", "lo": 0})), &g));
        assert!(!eval(&attr(json!({"pointer": "/proj/epsg", "eq": "4326"})), &a2));

        let combined = parse(&json!({"and": [
            {"node_type": "array"},
            {"or": [{"ndim": 1}, {"dtype": "int16"}]},
            {"not": {"path_glob": "/g/b"}},
        ]}));
        assert!(eval(&combined, &a2) && !eval(&combined, &a1) && !eval(&combined, &g));
        assert!(eval(&parse(&json!({"and": []})), &g));
        assert!(!eval(&parse(&json!({"or": []})), &g));
    }

    #[test]
    fn number_comparison() {
        let n = |v: Value| match v {
            Value::Number(n) => n,
            _ => unreachable!(),
        };
        let c = |a: Value, b: Value| num_cmp(&n(a), &n(b));
        assert_eq!(c(json!(1), json!(1.0)), Some(Ordering::Equal));
        assert_eq!(c(json!(1), json!(1.5)), Some(Ordering::Less));
        assert_eq!(c(json!(-2), json!(-1.5)), Some(Ordering::Less));
        assert_eq!(c(json!(u64::MAX), json!(i64::MIN)), Some(Ordering::Greater));
        // 2^63 as a float is above i64::MAX.
        assert_eq!(
            c(json!(i64::MAX), json!(9223372036854775808.0)),
            Some(Ordering::Less)
        );
        assert_eq!(c(json!(1e300), json!(u64::MAX)), Some(Ordering::Greater));
    }
}
