//! Index definitions (N§8.1) and the index operations of a change set.

use serde::{Deserialize, Serialize};

use super::{invalid_def, malformed_err, pipeline::Pipeline, predicate::Predicate};
use crate::{
    format::v3::{ids::IndexId, page::IndexDefData, values::ValueType},
    session::SessionResult,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexDefinition {
    pub name: String,
    pub value_type: ValueType,
    #[serde(default)]
    pub r#where: Option<Predicate>,
    pub pipeline: Pipeline,
    #[serde(default)]
    pub strict: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexOp {
    Create(IndexDefinition),
    Drop { name: String },
    Rename { from: String, to: String },
}

impl IndexDefinition {
    /// Unknown selectors, transforms and predicates fail to deserialize; this checks
    /// the name, pointers, globs, transform parameters and their value types.
    pub fn validate(&self) -> SessionResult<()> {
        if self.name.is_empty() {
            return invalid_def("empty index name");
        }
        if let Some(w) = &self.r#where {
            w.validate()?;
        }
        self.pipeline.validate(self.value_type)
    }

    /// `where` and `pipeline` as JSON; no predicate is stored as empty bytes.
    #[expect(
        clippy::expect_used,
        reason = "strings, numbers, JSON values and unit variants always serialize"
    )]
    pub fn to_data(&self, id: IndexId) -> IndexDefData {
        let where_json = self.r#where.as_ref().map_or_else(Vec::new, |w| {
            serde_json::to_vec(w).expect("predicate serializes")
        });
        IndexDefData {
            id,
            name: self.name.clone(),
            value_type: self.value_type,
            where_json,
            pipeline_json: serde_json::to_vec(&self.pipeline)
                .expect("pipeline serializes"),
            strict: self.strict,
        }
    }

    pub fn from_data(d: &IndexDefData) -> SessionResult<Self> {
        let r#where = if d.where_json.is_empty() {
            None
        } else {
            serde_json::from_slice(&d.where_json).map_err(|e| {
                malformed_err(format!("index {:?} where predicate: {e}", d.name))
            })?
        };
        let pipeline = serde_json::from_slice(&d.pipeline_json)
            .map_err(|e| malformed_err(format!("index {:?} pipeline: {e}", d.name)))?;
        Ok(Self {
            name: d.name.clone(),
            value_type: d.value_type,
            r#where,
            pipeline,
            strict: d.strict,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::format::v3::ids::CommitStamp;

    fn def(v: serde_json::Value) -> IndexDefinition {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn json_and_data_round_trip() {
        let d = def(json!({
            "name": "datatake_start",
            "value_type": "timestamp",
            "where": {"and": [{"node_type": "group"}, {"path_glob": "/*/*/*/*"}]},
            "pipeline": {
                "selector": {"attr": "/datatake_start"},
                "transforms": [{"parse_timestamp": "%Y%jT%H%M%S"}, {"assume_tz": "+00:00"}],
            },
        }));
        d.validate().unwrap();
        assert!(!d.strict);
        assert_eq!(
            serde_json::from_value::<IndexDefinition>(serde_json::to_value(&d).unwrap())
                .unwrap(),
            d
        );
        let id = IndexId::new(&CommitStamp::new(5, 1).unwrap(), 2);
        let data = d.to_data(id);
        assert_eq!(
            (data.id, data.name.as_str(), data.strict),
            (id, "datatake_start", false)
        );
        assert_eq!(IndexDefinition::from_data(&data).unwrap(), d);

        let bare = def(json!({
            "name": "dtype", "value_type": "string",
            "pipeline": {"selector": {"meta": "dtype"}}, "strict": true,
        }));
        bare.validate().unwrap();
        let data = bare.to_data(id);
        assert!(data.where_json.is_empty());
        assert_eq!(IndexDefinition::from_data(&data).unwrap(), bare);

        let mut broken = bare.to_data(id);
        broken.pipeline_json = b"{".to_vec();
        assert!(IndexDefinition::from_data(&broken).is_err());
        broken = bare.to_data(id);
        broken.where_json = br#"{"bogus": 1}"#.to_vec();
        assert!(IndexDefinition::from_data(&broken).is_err());

        let ops = vec![
            IndexOp::Create(d),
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
        let with = |k: &str, v: serde_json::Value| {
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
        typo["wher"] = json!({"node_type": "group"});
        assert!(serde_json::from_value::<IndexDefinition>(typo).is_err());
        assert!(serde_json::from_value::<IndexDefinition>(json!({
            "name": "x", "value_type": "cell", "pipeline": {"selector": {"attr": "/x"}},
        }))
        .is_err());
    }
}
