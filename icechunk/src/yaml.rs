use serde::{
    Serialize, Serializer,
    de::DeserializeOwned,
    ser::{
        SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
        SerializeTuple, SerializeTupleStruct, SerializeTupleVariant,
    },
};
use serde_saphyr::{
    DuplicateKeyPolicy, MergeKeyPolicy, Tagged, from_slice_with_options, options,
    ser::Error as SerError, ser_options, to_string_with_options,
};

pub(crate) fn from_slice<T: DeserializeOwned>(
    bytes: &[u8],
) -> Result<T, serde_saphyr::Error> {
    from_slice_with_options(
        bytes,
        options! {
            duplicate_keys: DuplicateKeyPolicy::PassThrough,
            merge_keys: MergeKeyPolicy::AsOrdinary,
            leading_zero_numbers_as_strings: true,
            allow_numeric_underscores: false,
            lowercase_radix_prefixes_only: true,
            strict_booleans: true,
            null_as_string: true,
            with_snippet: false,
        },
    )
}

pub(crate) fn to_string<T: Serialize>(value: &T) -> Result<String, SerError> {
    to_string_with_options(
        &value.serialize(NodeSerializer)?,
        ser_options! { prefer_block_scalars: false },
    )
}

// Released Icechunk versions read enum data only as `!variant data`. serde-saphyr writes a map.
// See https://github.com/bourumir-wyngs/serde-saphyr#nested-enums
enum Node {
    Null,
    Bool(bool),
    Signed(i64),
    Unsigned(u64),
    Float(f64),
    Text(String),
    Seq(Vec<Node>),
    Map(Vec<(Node, Node)>),
    Variant(&'static str, Box<Node>),
}

impl Node {
    fn in_variant(self, variant: Option<&'static str>) -> Self {
        match variant {
            Some(name) => Self::Variant(name, Box::new(self)),
            None => self,
        }
    }
}

impl Serialize for Node {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Null => serializer.serialize_none(),
            Self::Bool(value) => serializer.serialize_bool(*value),
            Self::Signed(value) => serializer.serialize_i64(*value),
            Self::Unsigned(value) => serializer.serialize_u64(*value),
            Self::Float(value) => serializer.serialize_f64(*value),
            Self::Text(value) => serializer.serialize_str(value),
            Self::Seq(items) => serializer.collect_seq(items),
            Self::Map(entries) => {
                serializer.collect_map(entries.iter().map(|(key, value)| (key, value)))
            }
            Self::Variant(name, value) => {
                Tagged(value, Some(format!("!{name}"))).serialize(serializer)
            }
        }
    }
}

struct NodeSerializer;

struct SeqNode {
    variant: Option<&'static str>,
    items: Vec<Node>,
}

struct MapNode {
    variant: Option<&'static str>,
    key: Option<Node>,
    entries: Vec<(Node, Node)>,
}

impl SeqNode {
    fn new(variant: Option<&'static str>) -> Self {
        Self { variant, items: Vec::new() }
    }

    fn push<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
        self.items.push(value.serialize(NodeSerializer)?);
        Ok(())
    }

    fn finish(self) -> Result<Node, SerError> {
        Ok(Node::Seq(self.items).in_variant(self.variant))
    }
}

impl MapNode {
    fn new(variant: Option<&'static str>) -> Self {
        Self { variant, key: None, entries: Vec::new() }
    }

    fn push<T: ?Sized + Serialize>(
        &mut self,
        key: Node,
        value: &T,
    ) -> Result<(), SerError> {
        self.entries.push((key, value.serialize(NodeSerializer)?));
        Ok(())
    }

    fn finish(self) -> Result<Node, SerError> {
        Ok(Node::Map(self.entries).in_variant(self.variant))
    }
}

macro_rules! serialize_scalars {
    ($($method:ident($ty:ty) => $node:expr;)*) => {
        $(fn $method(self, value: $ty) -> Result<Node, SerError> {
            Ok($node(value.into()))
        })*
    };
}

impl Serializer for NodeSerializer {
    type Ok = Node;
    type Error = SerError;
    type SerializeSeq = SeqNode;
    type SerializeTuple = SeqNode;
    type SerializeTupleStruct = SeqNode;
    type SerializeTupleVariant = SeqNode;
    type SerializeMap = MapNode;
    type SerializeStruct = MapNode;
    type SerializeStructVariant = MapNode;

    serialize_scalars! {
        serialize_bool(bool) => Node::Bool;
        serialize_i8(i8) => Node::Signed;
        serialize_i16(i16) => Node::Signed;
        serialize_i32(i32) => Node::Signed;
        serialize_i64(i64) => Node::Signed;
        serialize_u8(u8) => Node::Unsigned;
        serialize_u16(u16) => Node::Unsigned;
        serialize_u32(u32) => Node::Unsigned;
        serialize_u64(u64) => Node::Unsigned;
        serialize_f32(f32) => Node::Float;
        serialize_f64(f64) => Node::Float;
        serialize_char(char) => Node::Text;
        serialize_str(&str) => Node::Text;
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<Node, SerError> {
        self.collect_seq(value)
    }

    fn serialize_none(self) -> Result<Node, SerError> {
        Ok(Node::Null)
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Node, SerError> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<Node, SerError> {
        Ok(Node::Null)
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<Node, SerError> {
        Ok(Node::Null)
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Node, SerError> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Node, SerError> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Node, SerError> {
        Ok(value.serialize(self)?.in_variant(Some(variant)))
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<SeqNode, SerError> {
        Ok(SeqNode::new(None))
    }

    fn serialize_tuple(self, _: usize) -> Result<SeqNode, SerError> {
        Ok(SeqNode::new(None))
    }

    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<SeqNode, SerError> {
        Ok(SeqNode::new(None))
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<SeqNode, SerError> {
        Ok(SeqNode::new(Some(variant)))
    }

    fn serialize_map(self, _: Option<usize>) -> Result<MapNode, SerError> {
        Ok(MapNode::new(None))
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<MapNode, SerError> {
        Ok(MapNode::new(None))
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<MapNode, SerError> {
        Ok(MapNode::new(Some(variant)))
    }
}

macro_rules! serialize_items {
    ($($compound:ident::$method:ident),*) => {
        $(impl $compound for SeqNode {
            type Ok = Node;
            type Error = SerError;

            fn $method<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), SerError> {
                self.push(value)
            }

            fn end(self) -> Result<Node, SerError> {
                self.finish()
            }
        })*
    };
}

serialize_items!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field
);

macro_rules! serialize_fields {
    ($($compound:ident),*) => {
        $(impl $compound for MapNode {
            type Ok = Node;
            type Error = SerError;

            fn serialize_field<T: ?Sized + Serialize>(
                &mut self,
                key: &'static str,
                value: &T,
            ) -> Result<(), SerError> {
                self.push(Node::Text(key.to_owned()), value)
            }

            fn end(self) -> Result<Node, SerError> {
                self.finish()
            }
        })*
    };
}

serialize_fields!(SerializeStruct, SerializeStructVariant);

impl SerializeMap for MapNode {
    type Ok = Node;
    type Error = SerError;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), SerError> {
        self.key = Some(key.serialize(NodeSerializer)?);
        Ok(())
    }

    fn serialize_value<T: ?Sized + Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), SerError> {
        let key = self.key.take().unwrap_or(Node::Null);
        self.push(key, value)
    }

    fn end(self) -> Result<Node, SerError> {
        self.finish()
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, ops::Bound};

    use pretty_assertions::assert_eq;
    use proptest::prelude::*;

    use super::*;
    use crate::{
        config::{
            HttpConfig, ManifestConfig, ManifestPreloadCondition, ManifestPreloadConfig,
            ManifestSplitCondition, ManifestSplitDim, ManifestSplitDimCondition,
            ManifestSplittingConfig, ObjectStoreConfig, RepositoryConfig, S3Options,
        },
        storage::Settings,
        strategies::repository_config,
    };

    fn options(key: &str, value: &str) -> HashMap<String, String> {
        HashMap::from([(key.to_string(), value.to_string())])
    }

    fn assert_yaml<T>(value: &T, written_by_2_6_1: &str, written_now: &str)
    where
        T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        assert_eq!(&from_slice::<T>(written_by_2_6_1.as_bytes()).unwrap(), value);
        assert_eq!(&from_slice::<T>(written_now.as_bytes()).unwrap(), value);
        assert_eq!(to_string(value).unwrap(), written_now);
    }

    #[icechunk_macros::test]
    fn test_object_store_yaml() {
        assert_yaml(&ObjectStoreConfig::InMemory, "in_memory\n", "in_memory\n");
        assert_yaml(
            &ObjectStoreConfig::Http(HttpConfig::default()),
            "!http {}\n",
            "!http\n{}\n",
        );
        assert_yaml(
            &ObjectStoreConfig::Http(HttpConfig {
                opts: options("allow_http", "yes"),
                headers: options("x-version", "1_000"),
            }),
            "!http\nallow_http: yes\nheaders:\n  x-version: 1_000\n",
            "!http\nallow_http: \"yes\"\nheaders:\n  x-version: \"1_000\"\n",
        );
        assert_yaml(
            &ObjectStoreConfig::Http(HttpConfig {
                opts: options("timeout", "0X1F"),
                headers: HashMap::new(),
            }),
            "!http\ntimeout: 0X1F\n",
            "!http\ntimeout: \"0X1F\"\n",
        );
        assert_yaml(
            &ObjectStoreConfig::S3(S3Options::default().with_region("us-east-1")),
            "!s3\nregion: us-east-1\nendpoint_url: null\nanonymous: false\nallow_http: false\nforce_path_style: false\nnetwork_stream_timeout_seconds: null\nrequester_pays: false\nchecksum_algorithm: null\n",
            "!s3\nregion: us-east-1\nendpoint_url: null\nanonymous: false\nallow_http: false\nforce_path_style: false\nnetwork_stream_timeout_seconds: null\nrequester_pays: false\nchecksum_algorithm: null\n",
        );
        #[cfg(feature = "object-store-fs")]
        assert_yaml(
            &ObjectStoreConfig::LocalFileSystem("/tmp/a b".into()),
            "!local_file_system /tmp/a b\n",
            "!local_file_system /tmp/a b\n",
        );
        #[cfg(feature = "object-store-gcs")]
        assert_yaml(
            &ObjectStoreConfig::Gcs(options("<<", "~")),
            "!gcs\n<<: '~'\n",
            "!gcs\n\"<<\": \"~\"\n",
        );
    }

    #[icechunk_macros::test]
    fn test_storage_settings_yaml() {
        let settings = Settings {
            unsafe_use_conditional_update: Some(true),
            storage_class: Some("null".to_string()),
            metadata_storage_class: Some(String::new()),
            chunks_storage_class: Some("é\n\"0755\"".to_string()),
            minimum_size_for_multipart_upload: Some(u64::MAX),
            ..Default::default()
        };
        assert_yaml(
            &settings,
            r#"concurrency: null
retries: null
timeouts: null
unsafe_use_conditional_update: true
unsafe_use_conditional_create: null
unsafe_use_metadata: null
storage_class: 'null'
metadata_storage_class: ''
chunks_storage_class: |-
  é
  "0755"
minimum_size_for_multipart_upload: 18446744073709551615
"#,
            r#"concurrency: null
retries: null
timeouts: null
unsafe_use_conditional_update: true
unsafe_use_conditional_create: null
unsafe_use_metadata: null
storage_class: "null"
metadata_storage_class: ""
chunks_storage_class: "é\n\"0755\""
minimum_size_for_multipart_upload: 18446744073709551615
"#,
        );
    }

    #[icechunk_macros::test]
    fn test_manifest_config_yaml() {
        use ManifestPreloadCondition as Preload;
        use ManifestSplitCondition as Split;
        use ManifestSplitDimCondition as Dim;

        let dim = |condition, num_chunks| ManifestSplitDim { condition, num_chunks };
        let config = ManifestConfig {
            preload: Some(ManifestPreloadConfig {
                max_total_refs: Some(u32::MAX),
                preload_if: Some(Preload::Or(vec![
                    Preload::True,
                    Preload::And(vec![
                        Preload::PathMatches { regex: r"^/\d+\.x$".to_string() },
                        Preload::NumRefs {
                            from: Bound::Included(1),
                            to: Bound::Excluded(7),
                        },
                    ]),
                    Preload::NameMatches { regex: "[a-z]: *".to_string() },
                    Preload::And(vec![]),
                ])),
                max_arrays_to_scan: None,
            }),
            splitting: Some(ManifestSplittingConfig {
                split_sizes: Some(vec![
                    (Split::AnyArray, vec![dim(Dim::Any, 1)]),
                    (
                        Split::Or(vec![Split::NameMatches { regex: "~".to_string() }]),
                        vec![
                            dim(Dim::Axis(0), 2),
                            dim(Dim::DimensionName("on".to_string()), 3),
                        ],
                    ),
                ]),
            }),
            ..Default::default()
        };
        assert_yaml(
            &config,
            r#"preload:
  max_total_refs: 4294967295
  preload_if: !or
  - 'true'
  - !and
    - !path_matches
      regex: ^/\d+\.x$
    - !num_refs
      from: !Included 1
      to: !Excluded 7
  - !name_matches
    regex: '[a-z]: *'
  - !and []
  max_arrays_to_scan: null
splitting:
  split_sizes:
  - - any_array
    - - condition: Any
        num_chunks: 1
  - - !or
      - !name_matches
        regex: '~'
    - - condition: !Axis 0
        num_chunks: 2
      - condition: !DimensionName on
        num_chunks: 3
virtual_chunk_location_compression: null
max_concurrent_manifest_fetches_during_commit: null
"#,
            r#"preload:
  max_total_refs: 4294967295
  preload_if: !or
    - "true"
    - !and
      - !path_matches
        regex: ^/\d+\.x$
      - !num_refs
        from: !Included 1
        to: !Excluded 7
    - !name_matches
      regex: "[a-z]: *"
    - !and
      []
  max_arrays_to_scan: null
splitting:
  split_sizes:
  - - any_array
    - - condition: Any
        num_chunks: 1
  - - !or
      - !name_matches
        regex: "~"
    - - condition: !Axis 0
        num_chunks: 2
      - condition: !DimensionName "on"
        num_chunks: 3
virtual_chunk_location_compression: null
max_concurrent_manifest_fetches_during_commit: null
"#,
        );
    }

    proptest! {
        #[icechunk_macros::test]
        fn test_repository_config_yaml_roundtrip(config in repository_config()) {
            let yaml = to_string(&config).unwrap();
            prop_assert_eq!(from_slice::<RepositoryConfig>(yaml.as_bytes()).unwrap(), config);
        }
    }
}
