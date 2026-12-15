//! `zarr.json` as fields (N§5.2). A document splits into its top-level members,
//! except that a non-empty `attributes` object contributes its members instead. A
//! field is `(scope, name, value)` with name and value JSON-encoded. A leaf stores
//! each distinct field once; a record is a varint list of field ids.

use std::{collections::HashMap, sync::Arc};

use serde_json::Value;

use super::{
    V3Error, V3Result,
    varint::{get_uvarint_usize, put_uvarint},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Scope {
    Document,
    Attributes,
}

impl Scope {
    fn code(self) -> u8 {
        match self {
            Scope::Document => 0,
            Scope::Attributes => 1,
        }
    }

    fn from_code(c: u8) -> V3Result<Self> {
        match c {
            0 => Ok(Scope::Document),
            1 => Ok(Scope::Attributes),
            c => Err(V3Error::Malformed(format!("field scope {c}"))),
        }
    }
}

/// A member of a document, or of its `attributes`; name and value are JSON-encoded.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Field {
    pub scope: Scope,
    pub name: Arc<[u8]>,
    pub value: Arc<[u8]>,
}

pub type Doc = Arc<[Field]>;

const ATTRIBUTES: &str = "attributes";

fn json<T: serde::Serialize + ?Sized>(v: &T) -> V3Result<Arc<[u8]>> {
    serde_json::to_vec(v)
        .map(Arc::from)
        .map_err(|e| V3Error::Invalid(format!("zarr.json: {e}")))
}

/// Parses `zarr_json` once and splits it into fields. Documents are normalized:
/// members (and attributes) come out sorted by name.
pub fn split_doc(zarr_json: &[u8]) -> V3Result<Doc> {
    let mut doc: Value = serde_json::from_slice(zarr_json)
        .map_err(|e| V3Error::Invalid(format!("zarr.json: {e}")))?;
    // maps keep insertion order if any crate in the build enables `preserve_order`
    doc.sort_all_objects();
    let Value::Object(top) = doc else {
        return Err(V3Error::Invalid("zarr.json is not a JSON object".into()));
    };
    let field = |scope, name: &String, value: &Value| -> V3Result<Field> {
        Ok(Field { scope, name: json(name)?, value: json(value)? })
    };
    let mut out = Vec::with_capacity(top.len());
    for (name, value) in &top {
        match value {
            Value::Object(attrs) if name == ATTRIBUTES && !attrs.is_empty() => {
                for (n, v) in attrs {
                    out.push(field(Scope::Attributes, n, v)?);
                }
            }
            _ => out.push(field(Scope::Document, name, value)?),
        }
    }
    Ok(out.into())
}

/// Writes fields as one JSON object without parsing them: `"attributes":{` opens at
/// the first attributes-scope field and closes at the next document-scope field.
fn reassemble_into(doc: &[Field], out: &mut Vec<u8>) {
    out.push(b'{');
    let mut in_attrs = false;
    for (i, f) in doc.iter().enumerate() {
        match f.scope {
            Scope::Attributes if in_attrs => out.push(b','),
            Scope::Attributes => {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(b"\"attributes\":{");
                in_attrs = true;
            }
            Scope::Document => {
                if in_attrs {
                    out.push(b'}');
                    in_attrs = false;
                }
                if i > 0 {
                    out.push(b',');
                }
            }
        }
        out.extend_from_slice(&f.name);
        out.push(b':');
        out.extend_from_slice(&f.value);
    }
    if in_attrs {
        out.push(b'}');
    }
    out.push(b'}');
}

pub fn reassemble(doc: &[Field]) -> Vec<u8> {
    let len: usize = doc.iter().map(|f| f.name.len() + f.value.len() + 2).sum();
    let mut out = Vec::with_capacity(len + 16);
    reassemble_into(doc, &mut out);
    out
}

/// The JSON-encoded value of attribute `name`.
pub fn attribute<'a>(doc: &'a [Field], name: &str) -> Option<&'a [u8]> {
    let encoded = serde_json::to_vec(name).ok()?;
    doc.iter()
        .find(|f| f.scope == Scope::Attributes && *f.name == *encoded)
        .map(|f| &*f.value)
}

/// Checks that a record's attributes-scope fields are one run and don't come with a
/// document-scope `attributes`.
fn check_doc(doc: &[Field]) -> V3Result<()> {
    let attr = |f: &Field| f.scope == Scope::Attributes;
    let runs = doc
        .iter()
        .enumerate()
        .filter(|&(i, f)| attr(f) && (i == 0 || !attr(&doc[i - 1])))
        .count();
    let doc_attributes =
        doc.iter().any(|f| f.scope == Scope::Document && *f.name == *b"\"attributes\"");
    if runs > 1 || (runs > 0 && doc_attributes) {
        return Err(V3Error::Malformed("zarr.json fields: attributes twice".into()));
    }
    Ok(())
}

/// The fields section of a leaf. Field `i` has scope `scopes[i]`, and its name and
/// value are item `i` of `names` and `values`, split by the `*_ends` offsets. Record
/// `r`'s field ids are varints, item `r` of `record_ids` split by `record_ends`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FieldsSection {
    pub scopes: Vec<u8>,
    pub names: Vec<u8>,
    pub name_ends: Vec<u32>,
    pub values: Vec<u8>,
    pub value_ends: Vec<u32>,
    pub record_ids: Vec<u8>,
    pub record_ends: Vec<u32>,
}

impl FieldsSection {
    pub fn view(&self) -> V3Result<FieldsView<'_>> {
        FieldsView::new(FieldsSlices {
            scopes: &self.scopes,
            names: &self.names,
            name_ends: &self.name_ends,
            values: &self.values,
            value_ends: &self.value_ends,
            record_ids: &self.record_ids,
            record_ends: &self.record_ends,
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct FieldsWriter {
    section: FieldsSection,
    ids: HashMap<Field, u32>,
}

fn end_u32(len: usize) -> u32 {
    // FIXME(ic3): a leaf's fields section is bounded far below 4 GiB by the leaf
    // target size; sections beyond it would need an error here.
    len as u32
}

impl FieldsWriter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a record. `doc` must come from [`split_doc`] or [`FieldsView::doc`].
    pub fn push_record(&mut self, doc: &[Field]) {
        let s = &mut self.section;
        for f in doc {
            let next = self.ids.len() as u32;
            let id = *self.ids.entry(f.clone()).or_insert_with(|| {
                s.scopes.push(f.scope.code());
                s.names.extend_from_slice(&f.name);
                s.name_ends.push(end_u32(s.names.len()));
                s.values.extend_from_slice(&f.value);
                s.value_ends.push(end_u32(s.values.len()));
                next
            });
            put_uvarint(&mut s.record_ids, id.into());
        }
        s.record_ends.push(end_u32(s.record_ids.len()));
    }

    pub fn records(&self) -> usize {
        self.section.record_ends.len()
    }

    pub fn finish(self) -> FieldsSection {
        self.section
    }
}

/// The borrowed parts of a [`FieldsSection`], as a page stores them.
#[derive(Clone, Copy, Debug)]
pub struct FieldsSlices<'a> {
    pub scopes: &'a [u8],
    pub names: &'a [u8],
    pub name_ends: &'a [u32],
    pub values: &'a [u8],
    pub value_ends: &'a [u32],
    pub record_ids: &'a [u8],
    pub record_ends: &'a [u32],
}

/// A fields section whose lengths, offsets and scopes have been checked. Field ids
/// are checked as records are read.
#[derive(Clone, Copy, Debug)]
pub struct FieldsView<'a> {
    s: FieldsSlices<'a>,
}

fn check_ends(ends: &[u32], blob_len: usize, what: &str) -> V3Result<()> {
    let ascending = ends.is_sorted();
    let last = ends.last().map_or(0, |&e| e as usize);
    if !ascending || last != blob_len {
        return Err(V3Error::Malformed(format!(
            "zarr.json fields: {what} offsets end at {last} of {blob_len}"
        )));
    }
    Ok(())
}

fn item<'a>(blob: &'a [u8], ends: &[u32], i: usize) -> &'a [u8] {
    // `check_ends` makes every item a valid range of `blob`.
    let start = if i == 0 { 0 } else { ends[i - 1] as usize };
    &blob[start..ends[i] as usize]
}

impl<'a> FieldsView<'a> {
    pub fn new(s: FieldsSlices<'a>) -> V3Result<Self> {
        let n = s.scopes.len();
        if s.name_ends.len() != n || s.value_ends.len() != n {
            return Err(V3Error::Malformed(format!(
                "zarr.json fields: {n} scopes, {} names, {} values",
                s.name_ends.len(),
                s.value_ends.len()
            )));
        }
        check_ends(s.name_ends, s.names.len(), "name")?;
        check_ends(s.value_ends, s.values.len(), "value")?;
        check_ends(s.record_ends, s.record_ids.len(), "record")?;
        for &c in s.scopes {
            Scope::from_code(c)?;
        }
        Ok(FieldsView { s })
    }

    /// A view of `s` without the checks of [`Self::new`]; `s` must have passed them.
    pub(crate) fn new_unchecked(s: FieldsSlices<'a>) -> Self {
        FieldsView { s }
    }

    pub fn records(&self) -> usize {
        self.s.record_ends.len()
    }

    fn for_each_field(
        &self,
        record: usize,
        mut f: impl FnMut(Scope, &'a [u8], &'a [u8]),
    ) -> V3Result<()> {
        if record >= self.records() {
            return Err(V3Error::Invalid(format!(
                "record {record} of {}",
                self.records()
            )));
        }
        let ids = item(self.s.record_ids, self.s.record_ends, record);
        let mut pos = 0;
        while pos < ids.len() {
            let id = get_uvarint_usize(ids, &mut pos)?;
            let Some(&scope) = self.s.scopes.get(id) else {
                return Err(V3Error::Malformed(format!(
                    "zarr.json field {id} of {}",
                    self.s.scopes.len()
                )));
            };
            f(
                Scope::from_code(scope)?,
                item(self.s.names, self.s.name_ends, id),
                item(self.s.values, self.s.value_ends, id),
            );
        }
        Ok(())
    }

    pub fn doc(&self, record: usize) -> V3Result<Doc> {
        let mut out = Vec::new();
        self.for_each_field(record, |scope, name, value| {
            out.push(Field { scope, name: name.into(), value: value.into() });
        })?;
        check_doc(&out)?;
        Ok(out.into())
    }

    /// Record `record`'s reassembled `zarr.json`.
    pub fn json(&self, record: usize) -> V3Result<Vec<u8>> {
        Ok(reassemble(&self.doc(record)?))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn parse(b: &[u8]) -> Value {
        serde_json::from_slice(b).unwrap()
    }

    fn band(name: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "attributes": {"band": name, "datetime": "2025-07-15T10:30:00Z", "eo:cloud_cover": 12},
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [3660, 3660]}},
            "chunk_key_encoding": {"name": "default"},
            "codecs": [{"name": "bytes"}, {"name": "zstd"}],
            "data_type": "int16", "fill_value": -9999, "node_type": "array",
            "shape": [3660, 3660], "zarr_format": 3
        }))
        .unwrap()
    }

    fn record_ids(s: &FieldsSection, r: usize) -> Vec<usize> {
        let start = if r == 0 { 0 } else { s.record_ends[r - 1] as usize };
        let ids = &s.record_ids[start..s.record_ends[r] as usize];
        let mut pos = 0;
        let mut out = Vec::new();
        while pos < ids.len() {
            out.push(get_uvarint_usize(ids, &mut pos).unwrap());
        }
        out
    }

    #[test]
    fn two_bands() {
        let (b01, b02) =
            (split_doc(&band("B01")).unwrap(), split_doc(&band("B02")).unwrap());
        let mut w = FieldsWriter::new();
        w.push_record(&b01);
        w.push_record(&b02);
        let s = w.finish();
        assert_eq!(s.scopes.len(), 12);
        assert_eq!(record_ids(&s, 0), (0..=10).collect::<Vec<_>>());
        assert_eq!(record_ids(&s, 1), [11, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        assert_eq!(&s.scopes[..4], &[1, 1, 1, 0]);
        assert_eq!(s.scopes[11], 1);

        let view = s.view().unwrap();
        assert_eq!(view.doc(1).unwrap(), b02);
        assert_eq!(parse(&view.json(0).unwrap()), parse(&band("B01")));
        let mut normalized = parse(&band("B02"));
        normalized.sort_all_objects();
        assert_eq!(view.json(1).unwrap(), serde_json::to_vec(&normalized).unwrap());
        assert_eq!(attribute(&b02, "band"), Some(&b"\"B02\""[..]));
        assert_eq!(attribute(&b02, "eo:cloud_cover"), Some(&b"12"[..]));
        assert_eq!(attribute(&b02, "shape"), None);
        assert!(view.doc(2).is_err());
    }

    #[test]
    fn reassemble_round_trips() {
        let docs = [
            json!({"zarr_format": 3, "node_type": "group",
                   "attributes": {"a": [1, 2], "b\"\u{e9}": {"c": null}, "": "x"}}),
            json!({"zarr_format": 3, "node_type": "array", "shape": [],
                   "data_type": "float64", "fill_value": "NaN",
                   "codecs": [{"name": "bytes"}]}),
            json!({"zarr_format": 3, "node_type": "group", "attributes": {}}),
            json!({"zarr_format": 3, "attributes": "not an object"}),
            json!({}),
        ];
        let mut w = FieldsWriter::new();
        for d in &docs {
            let fields = split_doc(&serde_json::to_vec(d).unwrap()).unwrap();
            assert_eq!(&parse(&reassemble(&fields)), d);
            w.push_record(&fields);
        }
        let s = w.finish();
        let view = s.view().unwrap();
        for (i, d) in docs.iter().enumerate() {
            assert_eq!(&parse(&view.json(i).unwrap()), d);
        }
        let empty_attrs = split_doc(br#"{"attributes":{}}"#).unwrap();
        assert_eq!(empty_attrs[0].scope, Scope::Document);
        assert_eq!(attribute(&empty_attrs, "attributes"), None);

        assert!(matches!(split_doc(b"[1]"), Err(V3Error::Invalid(_))));
        assert!(matches!(split_doc(b"{"), Err(V3Error::Invalid(_))));
    }

    /// Shortest-form doubles survive split and reassembly unchanged (needs
    /// `serde_json`'s correctly rounded `float_roundtrip` parser).
    #[test]
    fn floats_round_trip_exactly() {
        let text = br#"{"attributes":{"lat":38.936333999245676,"x":[0.1,5e-324,1.7976931348623157e+308]}}"#;
        let fields = split_doc(text).unwrap();
        assert_eq!(reassemble(&fields), text);
        assert_eq!(attribute(&fields, "lat"), Some(&b"38.936333999245676"[..]));
    }

    #[test]
    fn malformed_sections() {
        let attr = |n: &str| Field {
            scope: Scope::Attributes,
            name: serde_json::to_vec(n).unwrap().into(),
            value: b"1".to_vec().into(),
        };
        let doc_field = Field {
            scope: Scope::Document,
            name: b"\"zarr_format\"".to_vec().into(),
            value: b"3".to_vec().into(),
        };
        // Two runs of attributes-scope fields.
        let mut w = FieldsWriter::new();
        w.push_record(&[attr("a"), doc_field, attr("b")]);
        let s = w.finish();
        assert!(s.view().unwrap().doc(0).is_err());

        let mut w = FieldsWriter::new();
        w.push_record(&[attr("a")]);
        let mut s = w.finish();
        s.record_ids = vec![5];
        assert!(s.view().unwrap().doc(0).is_err());
        s.scopes = vec![2];
        assert!(s.view().is_err());
        s.scopes = vec![1];
        s.name_ends = vec![99];
        assert!(s.view().is_err());
    }
}
