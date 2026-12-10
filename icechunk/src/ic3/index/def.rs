//! Index definitions (N§8.1) and the index operations of a change set.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use serde_json::{Map, Value, error::Category};

use super::{invalid_def, malformed_err, pipeline::Pipeline, predicate::Predicate};
use crate::{
    format::v3::{
        ids::IndexId,
        page::{BTREE_KIND, BTREE_KIND_VERSION, IndexData, IndexDefData, IndexEntryData},
        values::ValueType,
    },
    session::{SessionError, SessionErrorKind, SessionResult},
};

/// Why this client doesn't know the kind and kind version of `d`; `None` when it does.
pub(crate) fn unknown_kind(d: &IndexDefData) -> Option<&'static str> {
    match (d.kind.as_str(), d.kind_version) {
        (BTREE_KIND, BTREE_KIND_VERSION) => None,
        (BTREE_KIND, _) => Some("unknown kind version"),
        _ => Some("unknown kind"),
    }
}

/// The `UnsupportedIndex` error of the index `d`.
pub(crate) fn unsupported_index(
    d: &IndexDefData,
    reason: impl Into<Box<str>>,
) -> SessionError {
    SessionError::capture(SessionErrorKind::UnsupportedIndex {
        name: d.name.clone(),
        kind: d.kind.as_str().into(),
        kind_version: d.kind_version,
        reason: reason.into(),
    })
}

/// The `UnsupportedIndex` error of an index of `d` whose data wasn't decoded.
pub(crate) fn undecoded(d: &IndexDefData) -> SessionError {
    unsupported_index(d, unknown_kind(d).unwrap_or("index data not decoded"))
}

/// An index as [`Session::list_indexes`](crate::session::Session::list_indexes)
/// reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexListing {
    Supported(Box<IndexDefinition>),
    /// An index this client doesn't understand, with its stored definition.
    Unsupported {
        name: String,
        kind: String,
        kind_version: u8,
        definition: Vec<u8>,
        reason: String,
    },
}

impl IndexListing {
    pub fn name(&self) -> &str {
        match self {
            Self::Supported(def) => &def.name,
            Self::Unsupported { name, .. } => name,
        }
    }

    /// `Unsupported` exactly when [`IndexDefinition::from_entry`] is `UnsupportedIndex`;
    /// its other errors propagate.
    pub fn from_entry(entry: &IndexEntryData) -> SessionResult<Self> {
        match IndexDefinition::from_entry(entry) {
            Ok(def) => Ok(Self::Supported(Box::new(def))),
            Err(e) => match e.kind() {
                SessionErrorKind::UnsupportedIndex { reason, .. } => {
                    Ok(Self::Unsupported {
                        name: entry.def.name.clone(),
                        kind: entry.def.kind.clone(),
                        kind_version: entry.def.kind_version,
                        definition: entry.def.definition.clone(),
                        reason: reason.to_string(),
                    })
                }
                _ => Err(e),
            },
        }
    }
}

/// As JSON, one flat object: `name`, `kind` (`"btree"` when absent on input),
/// then the kind's own fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexDefinition {
    pub name: String,
    pub kind: IndexKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexKind {
    BTree(BTreeDefinition),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BTreeDefinition {
    pub value_type: ValueType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#where: Option<Predicate>,
    pub pipeline: Pipeline,
    #[serde(default)]
    pub strict: bool,
    /// A node `where` accepts that has no values gets a missing entry.
    #[serde(default)]
    pub index_missing: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexOp {
    Create(Box<IndexDefinition>),
    Drop { name: String },
    Rename { from: String, to: String },
}

impl IndexKind {
    pub fn name(&self) -> &'static str {
        match self {
            Self::BTree(_) => BTREE_KIND,
        }
    }

    pub fn version(&self) -> u8 {
        match self {
            Self::BTree(_) => BTREE_KIND_VERSION,
        }
    }
}

impl IndexDefinition {
    pub fn btree(name: impl Into<String>, def: BTreeDefinition) -> Self {
        Self { name: name.into(), kind: IndexKind::BTree(def) }
    }

    /// Unknown selectors, transforms and predicates fail to deserialize; this checks
    /// the name, pointers, globs, transform parameters and their value types.
    pub fn validate(&self) -> SessionResult<()> {
        if self.name.is_empty() {
            return invalid_def("empty index name");
        }
        let IndexKind::BTree(b) = &self.kind;
        if b.index_missing && b.r#where.is_none() {
            return invalid_def("index_missing needs a where");
        }
        if let Some(w) = &b.r#where {
            w.validate()?;
        }
        b.pipeline.validate(b.value_type)
    }

    #[expect(
        clippy::expect_used,
        reason = "strings, numbers, JSON values and unit variants always serialize"
    )]
    pub fn to_data(&self, id: IndexId) -> IndexDefData {
        let IndexKind::BTree(b) = &self.kind;
        IndexDefData {
            id,
            name: self.name.clone(),
            kind: self.kind.name().to_string(),
            kind_version: self.kind.version(),
            definition: serde_json::to_vec(b).expect("definition serializes"),
        }
    }

    /// A kind, version or definition this client doesn't understand is
    /// `UnsupportedIndex`; a definition that isn't JSON is a format error.
    pub fn from_data(d: &IndexDefData) -> SessionResult<Self> {
        if let Some(reason) = unknown_kind(d) {
            return Err(unsupported_index(d, reason));
        }
        let def =
            serde_json::from_slice(&d.definition).map_err(|e| match e.classify() {
                Category::Data => unsupported_index(d, e.to_string()),
                Category::Syntax | Category::Eof | Category::Io => {
                    malformed_err(format!("index {:?} definition: {e}", d.name))
                }
            })?;
        Ok(Self::btree(d.name.clone(), def))
    }

    /// [`Self::from_data`] of an index's definition; also `UnsupportedIndex` when its
    /// data wasn't decoded.
    pub fn from_entry(entry: &IndexEntryData) -> SessionResult<Self> {
        let def = Self::from_data(&entry.def)?;
        match entry.data {
            IndexData::BTree(_) => Ok(def),
            IndexData::Unsupported => Err(undecoded(&entry.def)),
        }
    }
}

impl Serialize for IndexDefinition {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Flat<'a, D> {
            name: &'a str,
            kind: &'static str,
            #[serde(flatten)]
            def: &'a D,
        }
        match &self.kind {
            IndexKind::BTree(b) => {
                Flat { name: &self.name, kind: self.kind.name(), def: b }.serialize(s)
            }
        }
    }
}

impl<'de> Deserialize<'de> for IndexDefinition {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let mut fields = Map::<String, Value>::deserialize(d)?;
        let name = match fields.remove("name") {
            Some(Value::String(name)) => name,
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "index name {other} is not a string"
                )));
            }
            None => return Err(D::Error::missing_field("name")),
        };
        let kind = match fields.remove("kind") {
            None => BTREE_KIND.to_string(),
            Some(Value::String(kind)) => kind,
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "index kind {other} is not a string"
                )));
            }
        };
        match kind.as_str() {
            BTREE_KIND => BTreeDefinition::deserialize(Value::Object(fields))
                .map(|b| Self::btree(name, b))
                .map_err(D::Error::custom),
            other => Err(D::Error::unknown_variant(other, &[BTREE_KIND])),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::format::v3::ids::CommitStamp;

    fn def(v: Value) -> IndexDefinition {
        serde_json::from_value(v).unwrap()
    }

    fn id() -> IndexId {
        IndexId::new(&CommitStamp::new(5, 1).unwrap(), 2)
    }

    #[test]
    fn api_json_is_flat_and_kind_defaults_to_btree() {
        let implicit = def(json!({
            "name": "cloud", "value_type": "int64",
            "pipeline": {"selector": {"attr": "/eo:cloud_cover"}},
        }));
        let explicit = def(json!({
            "name": "cloud", "kind": "btree", "value_type": "int64",
            "pipeline": {"selector": {"attr": "/eo:cloud_cover"}},
        }));
        assert_eq!(implicit, explicit);
        let IndexKind::BTree(b) = &implicit.kind;
        assert_eq!(b.value_type, ValueType::Int64);
        assert!(!b.strict && !b.index_missing && b.r#where.is_none());
        let out = serde_json::to_value(&implicit).unwrap();
        assert_eq!(out["kind"], "btree");
        assert_eq!(out["name"], "cloud");
        assert_eq!(out["value_type"], "int64");
        assert_eq!(out["index_missing"], false);
        assert_eq!(serde_json::from_value::<IndexDefinition>(out).unwrap(), implicit);

        let err = |v| serde_json::from_value::<IndexDefinition>(v).is_err();
        assert!(err(json!({"name": "x", "kind": "ivf", "value_type": "int64",
            "pipeline": {"selector": {"attr": "/x"}}})));
        assert!(err(json!({"name": "x", "value_type": "int64", "whree": {},
            "pipeline": {"selector": {"attr": "/x"}}})));
    }

    #[test]
    fn stored_form_round_trips() {
        let d = def(json!({
            "name": "datatake_start", "value_type": "timestamp",
            "where": {"and": [{"node_type": "group"}, {"path_glob": "/*/*/*/*"}]},
            "pipeline": {
                "selector": {"attr": "/datatake_start"},
                "transforms": [{"parse_timestamp": "%Y%jT%H%M%S"}, {"assume_tz": "+00:00"}],
            },
        }));
        let data = d.to_data(id());
        assert_eq!((data.id, data.name.as_str()), (id(), "datatake_start"));
        assert_eq!((data.kind.as_str(), data.kind_version), ("btree", 1));
        let stored: Value = serde_json::from_slice(&data.definition).unwrap();
        assert_eq!(stored["value_type"], "timestamp");
        assert!(stored.get("name").is_none() && stored.get("kind").is_none());
        assert_eq!(IndexDefinition::from_data(&data).unwrap(), d);
    }

    #[test]
    fn definitions_that_are_not_understood() {
        let good = def(json!({
            "name": "x", "value_type": "int64", "pipeline": {"selector": {"attr": "/x"}},
        }))
        .to_data(id());
        let unsupported = |d: &IndexDefData| {
            matches!(
                IndexDefinition::from_data(d).unwrap_err().kind(),
                SessionErrorKind::UnsupportedIndex { name, .. } if name == "x"
            )
        };
        let with = |f: &dyn Fn(&mut IndexDefData)| {
            let mut d = good.clone();
            f(&mut d);
            d
        };
        assert!(unsupported(&with(&|d| d.kind = "ivf_rq".into())));
        assert!(unsupported(&with(&|d| d.kind_version = 2)));
        for definition in [
            json!({"value_type": "int64", "pipeline": {"selector": {"attr": "/x"}, "transforms": [{"frobnicate": 1}]}}),
            json!({"value_type": "decimal", "pipeline": {"selector": {"attr": "/x"}}}),
            json!({"value_type": "int64", "pipeline": {"selector": {"attr": "/x"}}, "nulls": true}),
            json!({"value_type": "int64", "where": {"bogus": 1}, "pipeline": {"selector": {"attr": "/x"}}}),
        ] {
            assert!(unsupported(&with(
                &|d| d.definition = serde_json::to_vec(&definition).unwrap()
            )));
        }
        let broken = with(&|d| d.definition = b"{".to_vec());
        assert!(matches!(
            IndexDefinition::from_data(&broken).unwrap_err().kind(),
            SessionErrorKind::FormatError(_)
        ));
    }

    #[test]
    fn index_ops_json() {
        let d = def(json!({
            "name": "dtype", "value_type": "string",
            "pipeline": {"selector": {"meta": "dtype"}}, "strict": true,
        }));
        let ops = vec![
            IndexOp::Create(Box::new(d)),
            IndexOp::Drop { name: "a".into() },
            IndexOp::Rename { from: "a".into(), to: "b".into() },
        ];
        assert_eq!(
            serde_json::to_value(&ops[1..]).unwrap(),
            json!([{"drop": {"name": "a"}}, {"rename": {"from": "a", "to": "b"}}])
        );
        let back: Vec<IndexOp> =
            serde_json::from_slice(&serde_json::to_vec(&ops).unwrap()).unwrap();
        assert_eq!(back, ops);
    }

    #[test]
    fn validation() {
        let base = json!({
            "name": "cloud", "value_type": "int64",
            "pipeline": {"selector": {"attr": "/eo:cloud_cover"}, "transforms": [{"round": "floor"}]},
        });
        def(base.clone()).validate().unwrap();
        let with = |k: &str, v: Value| {
            let mut b = base.clone();
            b[k] = v;
            def(b)
        };
        assert!(with("name", json!("")).validate().is_err());
        assert!(with("value_type", json!("float64")).validate().is_err());
        assert!(with("where", json!({"path_glob": "*"})).validate().is_err());
        assert!(
            with("pipeline", json!({"selector": {"meta": "dtype"}})).validate().is_err()
        );
        let mut typo = base.clone();
        typo["whree"] = json!({"node_type": "group"});
        assert!(serde_json::from_value::<IndexDefinition>(typo).is_err());
        assert!(serde_json::from_value::<IndexDefinition>(json!({
            "name": "x", "value_type": "cell", "pipeline": {"selector": {"attr": "/x"}},
        }))
        .is_err());

        assert!(with("index_missing", json!(true)).validate().is_err());
        let mut missing = base.clone();
        missing["index_missing"] = json!(true);
        missing["where"] = json!({"node_type": "group"});
        let missing = def(missing);
        missing.validate().unwrap();
        let IndexKind::BTree(b) = &missing.kind;
        assert!(b.index_missing);
        assert_eq!(IndexDefinition::from_data(&missing.to_data(id())).unwrap(), missing);
    }
}
