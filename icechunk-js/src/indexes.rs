//! Indexes and queries of spec version 3 repositories, as JSON.
//!
//! Both bindings hand JS values over as `JSON.stringify` text, so a `Date` in a
//! query arrives as its RFC 3339 string, and return the `serde_json::Value`s built
//! here. The JS shapes are the hand-written types in `index-types.d.ts`.

use icechunk::{
    format::v3::page::{IndexData, IndexEntryData, TreeRootData},
    ic3::{
        compact::CompactionScope,
        index::{IndexDefinition, IndexKind, IndexListing, Selector},
        query::{QueryExpr, QueryOutput, QueryResult},
        snapshot::SnapshotV3,
    },
};
use serde_json::{Map, Value, json};

pub(crate) fn parse_query(json: &str) -> Result<QueryExpr, String> {
    serde_json::from_str(json).map_err(|e| format!("invalid query: {e}"))
}

/// The JS `IndexDefinition` (`{ name, valueType, selector, kind?, where?,
/// transforms?, strict?, indexMissing? }`) as the core's definition.
pub(crate) fn parse_definition(json: &str) -> Result<IndexDefinition, String> {
    let invalid = |e: &dyn std::fmt::Display| format!("invalid index definition: {e}");
    let mut js: Map<String, Value> =
        serde_json::from_str(json).map_err(|e| invalid(&e))?;
    let mut take = |key: &str| js.remove(key);
    let selector = match take("selector") {
        Some(Value::String(pointer)) => json!({ "attr": pointer }),
        Some(other) => other,
        None => return Err(invalid(&"missing field `selector`")),
    };
    let mut def = Map::new();
    for (key, field) in [("name", "name"), ("kind", "kind"), ("valueType", "value_type")]
    {
        if let Some(v) = take(key) {
            def.insert(field.into(), v);
        }
    }
    let transforms = take("transforms").unwrap_or_else(|| json!([]));
    def.insert(
        "pipeline".into(),
        json!({ "selector": selector, "transforms": transforms }),
    );
    for (key, field) in
        [("where", "where"), ("strict", "strict"), ("indexMissing", "index_missing")]
    {
        if let Some(v) = take(key) {
            def.insert(field.into(), v);
        }
    }
    if let Some(unknown) = js.keys().next() {
        return Err(invalid(&format!("unknown field `{unknown}`")));
    }
    serde_json::from_value(Value::Object(def)).map_err(|e| invalid(&e))
}

/// One `listIndexes` entry: the JS `IndexDefinition` plus `id` and `unsupported:
/// false`, or an `UnsupportedIndex`.
pub(crate) fn listing_to_js(id: &[u8], listing: IndexListing) -> Result<Value, String> {
    let id = hex(id);
    match listing {
        IndexListing::Supported(def) => {
            let IndexKind::BTree(b) = &def.kind;
            let selector = match &b.pipeline.selector {
                Selector::Attr(pointer) => Value::from(pointer.as_str()),
                meta => serde_json::to_value(meta).map_err(|e| e.to_string())?,
            };
            let mut out = json!({
                "id": id,
                "unsupported": false,
                "name": def.name,
                "kind": def.kind.name(),
                "valueType": b.value_type,
                "selector": selector,
                "transforms": b.pipeline.transforms,
                "strict": b.strict,
                "indexMissing": b.index_missing,
            });
            if let Some(w) = &b.r#where {
                out["where"] = serde_json::to_value(w).map_err(|e| e.to_string())?;
            }
            Ok(out)
        }
        IndexListing::Unsupported { name, kind, kind_version, definition, reason } => {
            Ok(json!({
                "id": id,
                "unsupported": true,
                "name": name,
                "kind": kind,
                "kindVersion": kind_version,
                "definition": String::from_utf8_lossy(&definition),
                "reason": reason,
            }))
        }
    }
}

/// `{ indexes: [...] }`, the JS `IndexStats`.
pub(crate) fn stats_to_js(snap: &SnapshotV3) -> Result<Value, String> {
    let indexes = snap
        .data
        .indexes
        .iter()
        .map(|entry| {
            let IndexEntryData { def, data } = entry;
            let mut d = match data {
                IndexData::BTree(btree) => {
                    let mut d = tree_stats(&btree.tree);
                    let deltas: Vec<Value> = btree
                        .deltas
                        .iter()
                        .map(|delta| {
                            let mut s = tree_stats(&delta.tree);
                            s.insert("id".into(), delta.id.to_string().into());
                            s.insert("tier".into(), delta.tier.into());
                            s.insert("puts".into(), delta.puts.into());
                            s.insert("tombstones".into(), delta.tombstones.into());
                            Value::Object(s)
                        })
                        .collect();
                    d.insert("deltas".into(), deltas.into());
                    d
                }
                IndexData::Unsupported => Map::new(),
            };
            d.insert("name".into(), def.name.clone().into());
            d.insert("id".into(), hex(&def.id.0).into());
            d.insert("kind".into(), def.kind.clone().into());
            d.insert("kindVersion".into(), def.kind_version.into());
            match IndexListing::from_entry(entry).map_err(|e| e.to_string())? {
                IndexListing::Supported(def) => {
                    let IndexKind::BTree(b) = def.kind;
                    d.insert("unsupported".into(), false.into());
                    d.insert(
                        "valueType".into(),
                        serde_json::to_value(b.value_type).map_err(|e| e.to_string())?,
                    );
                }
                IndexListing::Unsupported { .. } => {
                    d.insert("unsupported".into(), true.into());
                }
            }
            Ok(Value::Object(d))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(json!({ "indexes": indexes }))
}

fn tree_stats(t: &TreeRootData) -> Map<String, Value> {
    let mut d = Map::new();
    d.insert("entries".into(), t.entry_count.into());
    d.insert("height".into(), t.height.into());
    d.insert("objects".into(), t.object_count.into());
    d.insert("storedBytes".into(), t.stored_bytes.into());
    d
}

pub(crate) fn query_paths(res: QueryResult) -> Result<Vec<String>, String> {
    match res {
        QueryResult::Paths(paths) => {
            Ok(paths.into_iter().map(|p| p.to_string()).collect())
        }
        other => Err(unexpected(QueryOutput::Paths, &other)),
    }
}

pub(crate) fn query_count(res: QueryResult) -> Result<u64, String> {
    match res {
        QueryResult::Count(n) => Ok(n),
        other => Err(unexpected(QueryOutput::Count, &other)),
    }
}

/// `[{ path, zarrJson }]`, the JS `QueryRecord`s.
pub(crate) fn query_records(res: QueryResult) -> Result<Value, String> {
    match res {
        QueryResult::Records(records) => records
            .into_iter()
            .map(|(path, doc)| {
                let zarr_json: Value = serde_json::from_slice(&doc)
                    .map_err(|e| format!("zarr.json of {path} is not JSON: {e}"))?;
                Ok(json!({ "path": path.to_string(), "zarrJson": zarr_json }))
            })
            .collect::<Result<Vec<_>, String>>()
            .map(Value::Array),
        other => Err(unexpected(QueryOutput::Records, &other)),
    }
}

fn unexpected(asked: QueryOutput, got: &QueryResult) -> String {
    format!("query for {asked:?} returned {got:?}")
}

pub(crate) fn parse_compaction_scope(
    scope: Option<&str>,
) -> Result<CompactionScope, String> {
    match scope {
        None | Some("all") => Ok(CompactionScope::All),
        Some("top_tier") => Ok(CompactionScope::TopTier),
        Some(other) => {
            Err(format!("scope must be \"all\" or \"top_tier\", not {other:?}"))
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
