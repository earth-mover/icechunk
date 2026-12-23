//! Index maintenance (N§8.3, N§8.7, N§11.1): the index entries of a record, index
//! builds, and the index operations of a commit applied to its base definitions.

use std::pin::pin;

use futures::{TryStreamExt as _, future::try_join_all};
use icechunk_types::error::ICResultCtxExt as _;

use super::{Extracted, IndexDefinition, IndexKind, IndexOp, invalid_def};
use crate::ic3::{InvalidInput, invalid_input};
use crate::{
    asset_manager::AssetManager,
    format::{
        Path,
        v3::{
            ids::IndexId,
            page::{LeafEntries, TreeRootData},
            record::NodeRecord,
            values::index_key,
        },
    },
    ic3::{
        V3ResultExt as _, invalid, malformed,
        pack::{TreePolicy, build_tree},
        snapshot::TreeSel,
        tree::TreeReader,
    },
    session::SessionResult,
};

/// Index entries of one record for every definition: (index id, key) pairs. Values the
/// pipeline can't convert are skipped; under a `strict` definition they are an error
/// naming the index and the node path.
pub fn record_entries(
    defs: &[(IndexId, IndexDefinition)],
    rec: &NodeRecord,
) -> SessionResult<Vec<(IndexId, Vec<u8>)>> {
    let path = rec.path().or_repo().inject()?;
    let mut out = Vec::new();
    for (id, def) in defs {
        def_entries(def, rec, &path, true, |key| out.push((*id, key)))?;
    }
    Ok(out)
}

/// The keys of `rec` in the index of `def`; `enforce_strict` = false skips silently.
/// With `index_missing`, a record `where` accepts that yields no values has the
/// missing key.
pub(crate) fn def_entries(
    def: &IndexDefinition,
    rec: &NodeRecord,
    path: &Path,
    enforce_strict: bool,
    mut out: impl FnMut(Vec<u8>),
) -> SessionResult<()> {
    let IndexKind::BTree(b) = &def.kind;
    if let Some(w) = &b.r#where
        && !w.eval(rec, path)?
    {
        return Ok(());
    }
    let Extracted { values, skipped } = b.pipeline.extract(b.value_type, rec)?;
    if enforce_strict && b.strict && skipped > 0 {
        return invalid_input(InvalidInput::StrictIndex(format!(
            "index {:?}: {skipped} value(s) of node {path} don't convert to {:?}",
            def.name, b.value_type
        )));
    }
    values.iter().for_each(|v| out(index_key(Some(v), &rec.key)));
    if b.index_missing && values.is_empty() {
        out(index_key(None, &rec.key));
    }
    Ok(())
}

/// Builds a new index tree from every record of the base node tree (scan, evaluate,
/// sort, pack).
pub async fn build_index(
    reader: &TreeReader<'_>,
    am: &AssetManager,
    id: IndexId,
    def: &IndexDefinition,
    policy: &TreePolicy,
) -> SessionResult<TreeRootData> {
    build_indexes_except(reader, am, &[(id, def)], policy, &[])
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| invalid("an index build returned no tree"))
        .inject()
}

/// Builds one index tree per definition, in `defs` order, from a single scan of the
/// base node tree, without enforcing `strict` on the records under `replaced` (sorted
/// node keys): the commit replaces or deletes them.
// FIXME(ic3): holds every key in memory before packing; an external sort would bound it.
pub(crate) async fn build_indexes_except(
    reader: &TreeReader<'_>,
    am: &AssetManager,
    defs: &[(IndexId, &IndexDefinition)],
    policy: &TreePolicy,
    replaced: &[Vec<u8>],
) -> SessionResult<Vec<TreeRootData>> {
    let mut keys: Vec<Vec<Vec<u8>>> = vec![Vec::new(); defs.len()];
    if !defs.is_empty() {
        let mut leaves = pin!(reader.scan(TreeSel::Nodes, Vec::new(), None));
        while let Some((leaf, range)) = leaves.try_next().await.inject()? {
            let records = match leaf.entries().inject()? {
                LeafEntries::Node(records) => records,
                other => {
                    return Err(malformed(format!(
                        "a {:?} in a node scan",
                        other.kind()
                    )))
                    .inject();
                }
            };
            for rec in records.iter().take(range.end).skip(range.start) {
                let path = rec.path().or_repo().inject()?;
                let strict = replaced.binary_search(&rec.key).is_err();
                for ((_, def), out) in defs.iter().zip(keys.iter_mut()) {
                    def_entries(def, rec, &path, strict, |key| out.push(key))?;
                }
            }
        }
    }
    try_join_all(defs.iter().zip(keys).map(|((id, _), mut keys)| async move {
        keys.sort_unstable();
        keys.dedup();
        tracing::debug!(index = ?id, entries = keys.len(), "building an index tree");
        build_tree(am, TreeSel::Index(0), LeafEntries::BTree(keys), policy).await.inject()
    }))
    .await
}

/// Where an index of [`plan_index_ops`] comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexOrigin {
    Existing(IndexId),
    /// The `n`-th create of the operations (from 0, counting creates that a later
    /// operation drops).
    Created(u32),
}

/// The definitions after `ops`, applied in order to `base`: a create needs a free
/// name and a valid definition, a drop or rename an existing index, a rename a free
/// target name. Existing indexes come first, in `base` order, then the created ones.
pub fn plan_index_ops(
    base: &[(IndexId, IndexDefinition)],
    ops: &[IndexOp],
) -> SessionResult<Vec<(IndexOrigin, IndexDefinition)>> {
    let mut out: Vec<(IndexOrigin, IndexDefinition)> =
        base.iter().map(|(id, def)| (IndexOrigin::Existing(*id), def.clone())).collect();
    let position = |out: &[(IndexOrigin, IndexDefinition)], name: &str| {
        out.iter().position(|(_, def)| def.name == name)
    };
    let mut creates = 0u32;
    for op in ops {
        match op {
            IndexOp::Create(def) => {
                def.validate()?;
                if position(&out, &def.name).is_some() {
                    return invalid_def(format!("an index named {:?} exists", def.name));
                }
                out.push((IndexOrigin::Created(creates), def.as_ref().clone()));
                creates = creates
                    .checked_add(1)
                    .ok_or_else(|| invalid("too many indexes created in one commit"))
                    .inject()?;
            }
            IndexOp::Drop { name } => match position(&out, name) {
                Some(i) => {
                    out.remove(i);
                }
                None => return invalid_def(format!("no index named {name:?}")),
            },
            IndexOp::Rename { from, to } => {
                let Some(i) = position(&out, from) else {
                    return invalid_def(format!("no index named {from:?}"));
                };
                if to.is_empty() {
                    return invalid_def("empty index name");
                }
                if position(&out, to).is_some_and(|j| j != i) {
                    return invalid_def(format!("an index named {to:?} exists"));
                }
                out[i].1.name.clone_from(to);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{super::test_utils::group, *};
    use crate::format::v3::{ids::CommitStamp, values::IndexValue};

    fn def(name: &str, pointer: &str, strict: bool) -> IndexDefinition {
        serde_json::from_value(json!({
            "name": name, "value_type": "int64", "strict": strict,
            "where": {"node_type": "group"},
            "pipeline": {"selector": {"attr": pointer}},
        }))
        .unwrap()
    }

    fn id(n: u32) -> IndexId {
        IndexId::new(&CommitStamp::new(1, 1).unwrap(), n)
    }

    #[icechunk_macros::test]
    fn entries_of_records() -> SessionResult<()> {
        let defs = vec![(id(0), def("a", "/a", false)), (id(1), def("b", "/b", true))];
        let rec = group("/g", json!({"a": [3, 1, "x"], "b": 7}));
        let got = record_entries(&defs, &rec)?;
        let key = |v: i64| index_key(Some(&IndexValue::Int64(v)), &rec.key);
        assert_eq!(got, vec![(id(0), key(1)), (id(0), key(3)), (id(1), key(7))]);

        let bad = group("/a/bad", json!({"b": "nope"}));
        let err = record_entries(&defs, &bad).unwrap_err().to_string();
        assert!(err.contains("\"b\"") && err.contains("/a/bad"), "{err}");
        assert!(record_entries(&defs[..1], &bad)?.is_empty());
        Ok(())
    }

    #[icechunk_macros::test]
    fn missing_entries_of_records() -> SessionResult<()> {
        let with_missing = |strict: bool| -> IndexDefinition {
            serde_json::from_value(json!({
                "name": "m", "value_type": "int64", "strict": strict,
                "index_missing": true,
                "where": {"path_glob": "/in/*"},
                "pipeline": {"selector": {"attr": "/v"}},
            }))
            .unwrap()
        };
        let defs = vec![(id(0), with_missing(false))];
        let keys = |attrs: serde_json::Value| -> SessionResult<Vec<Vec<u8>>> {
            let rec = group("/in/g", attrs);
            Ok(record_entries(&defs, &rec)?.into_iter().map(|(_, k)| k).collect())
        };
        let node = group("/in/g", json!({})).key;
        let missing = index_key(None, &node);
        let value = |v: i64| index_key(Some(&IndexValue::Int64(v)), &node);

        for attrs in [
            json!({}),
            json!({"v": null}),
            json!({"v": []}),
            json!({"v": [null]}),
            json!({"v": "x"}),
            json!({"v": ["x", null]}),
        ] {
            assert_eq!(keys(attrs.clone())?, vec![missing.clone()], "{attrs}");
        }
        assert_eq!(keys(json!({"v": 3}))?, vec![value(3)]);
        assert_eq!(keys(json!({"v": [3, "x"]}))?, vec![value(3)]);
        // outside the population
        assert!(record_entries(&defs, &group("/out/g", json!({})))?.is_empty());

        // strict: an unconvertible value fails instead of counting as missing
        let strict = vec![(id(0), with_missing(true))];
        assert!(record_entries(&strict, &group("/in/g", json!({"v": "x"}))).is_err());
        assert_eq!(
            record_entries(&strict, &group("/in/g", json!({})))?,
            vec![(id(0), missing)]
        );
        Ok(())
    }

    #[icechunk_macros::test]
    fn ops_need_free_and_existing_names() -> SessionResult<()> {
        let base = vec![(id(0), def("a", "/a", false)), (id(1), def("b", "/b", false))];
        let create = |n: &str| IndexOp::Create(Box::new(def(n, "/x", false)));
        let drop = |n: &str| IndexOp::Drop { name: n.into() };
        let rename = |f: &str, t: &str| IndexOp::Rename { from: f.into(), to: t.into() };
        let names = |ops: &[IndexOp]| -> SessionResult<Vec<(IndexOrigin, String)>> {
            Ok(plan_index_ops(&base, ops)?
                .into_iter()
                .map(|(o, d)| (o, d.name))
                .collect())
        };
        use IndexOrigin::{Created, Existing};

        assert!(names(&[create("a")]).is_err());
        assert!(names(&[drop("c")]).is_err());
        assert!(names(&[rename("c", "d")]).is_err());
        assert!(names(&[rename("a", "b")]).is_err());
        assert!(names(&[rename("a", "")]).is_err());
        assert!(names(&[create("")]).is_err());
        assert!(names(&[create("c"), drop("c"), drop("c")]).is_err());

        assert_eq!(
            names(&[
                drop("a"),
                create("a"),
                rename("b", "c"),
                create("d"),
                rename("d", "e")
            ])?,
            vec![
                (Existing(id(1)), "c".into()),
                (Created(0), "a".into()),
                (Created(1), "e".into())
            ]
        );
        assert_eq!(
            names(&[create("c"), drop("c"), create("c"), rename("a", "a")])?,
            vec![
                (Existing(id(0)), "a".into()),
                (Existing(id(1)), "b".into()),
                (Created(1), "c".into())
            ]
        );
        Ok(())
    }
}
