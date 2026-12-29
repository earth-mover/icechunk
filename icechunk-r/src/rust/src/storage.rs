//! Storage construction from a JSON spec built on the R side.
//!
//! The spec is this binding's own format (typed structs below, tagged by `type`), mapped to
//! icechunk's types here; R never builds icechunk's serde representation. Credentials
//! refreshed by an R function (`refreshable`) refer to a callback registered with
//! `ic_callback_register` (see `callbacks.rs`).

use std::{collections::HashMap, path::PathBuf, sync::Arc};

use chrono::{DateTime, Utc};
use extendr_api::prelude::*;
use icechunk::{
    Storage,
    config::{
        GcsBearerCredential, GcsCredentials, GcsStaticCredentials, S3Credentials,
        S3Options, S3StaticCredentials,
    },
    storage::{
        new_gcs_storage, new_in_memory_storage, new_local_filesystem_storage,
        new_s3_storage,
    },
};
use serde::Deserialize;

use crate::{
    callbacks::{RGcsCredentialsFetcher, RS3CredentialsFetcher},
    error::{IcError, IcResult, guard},
    handle::{self, HandleKind},
    runtime::block_on,
};

pub type StorageArc = Arc<dyn Storage + Send + Sync>;

#[derive(Clone)]
pub struct StorageHandle(pub StorageArc);

impl HandleKind for StorageHandle {
    const NAME: &'static str = "storage";
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum StorageSpec {
    InMemory,
    LocalFilesystem {
        path: PathBuf,
    },
    S3 {
        bucket: String,
        prefix: Option<String>,
        region: Option<String>,
        endpoint_url: Option<String>,
        allow_http: bool,
        anonymous: bool,
        force_path_style: bool,
        requester_pays: bool,
        credentials: S3CredentialsSpec,
    },
    Gcs {
        bucket: String,
        prefix: Option<String>,
        credentials: GcsCredentialsSpec,
        config: Option<HashMap<String, String>>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Keys {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
    expires_after: Option<DateTime<Utc>>,
}

impl From<S3Keys> for S3StaticCredentials {
    fn from(k: S3Keys) -> Self {
        S3StaticCredentials {
            access_key_id: k.access_key_id,
            secret_access_key: k.secret_access_key,
            session_token: k.session_token,
            expires_after: k.expires_after,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum S3CredentialsSpec {
    FromEnv,
    Anonymous,
    Static { keys: S3Keys },
    Refreshable { callback_id: u64, initial: Option<S3Keys> },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GcsBearer {
    bearer: String,
    expires_after: Option<DateTime<Utc>>,
}

impl From<GcsBearer> for GcsBearerCredential {
    fn from(b: GcsBearer) -> Self {
        GcsBearerCredential { bearer: b.bearer, expires_after: b.expires_after }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum GcsCredentialsSpec {
    FromEnv,
    Anonymous,
    ServiceAccountFile { path: PathBuf },
    ServiceAccountKey { key: String },
    ApplicationCredentials { path: PathBuf },
    BearerToken { token: GcsBearer },
    Refreshable { callback_id: u64, initial: Option<GcsBearer> },
}

impl From<S3CredentialsSpec> for S3Credentials {
    fn from(spec: S3CredentialsSpec) -> Self {
        match spec {
            S3CredentialsSpec::FromEnv => S3Credentials::FromEnv,
            S3CredentialsSpec::Anonymous => S3Credentials::Anonymous,
            S3CredentialsSpec::Static { keys } => S3Credentials::Static(keys.into()),
            S3CredentialsSpec::Refreshable { callback_id, initial } => {
                let initial = initial.map(S3StaticCredentials::from);
                S3Credentials::Refreshable(Arc::new(RS3CredentialsFetcher::new(
                    callback_id,
                    initial,
                )))
            }
        }
    }
}

impl From<GcsCredentialsSpec> for GcsCredentials {
    fn from(spec: GcsCredentialsSpec) -> Self {
        use GcsStaticCredentials as S;
        match spec {
            GcsCredentialsSpec::FromEnv => GcsCredentials::FromEnv,
            GcsCredentialsSpec::Anonymous => GcsCredentials::Anonymous,
            GcsCredentialsSpec::ServiceAccountFile { path } => {
                GcsCredentials::Static(S::ServiceAccount(path))
            }
            GcsCredentialsSpec::ServiceAccountKey { key } => {
                GcsCredentials::Static(S::ServiceAccountKey(key))
            }
            GcsCredentialsSpec::ApplicationCredentials { path } => {
                GcsCredentials::Static(S::ApplicationCredentials(path))
            }
            GcsCredentialsSpec::BearerToken { token } => {
                GcsCredentials::Static(S::BearerToken(token.into()))
            }
            GcsCredentialsSpec::Refreshable { callback_id, initial } => {
                let initial = initial.map(GcsBearerCredential::from);
                GcsCredentials::Refreshable(Arc::new(RGcsCredentialsFetcher::new(
                    callback_id,
                    initial,
                )))
            }
        }
    }
}

pub fn parse_spec(json: &str) -> IcResult<StorageSpec> {
    serde_json::from_str(json).map_err(|e| IcError::invalid_json("storage spec", e))
}

pub fn build_storage(spec: StorageSpec) -> IcResult<StorageArc> {
    let storage = match spec {
        StorageSpec::InMemory => block_on(new_in_memory_storage())??,
        StorageSpec::LocalFilesystem { path } => {
            block_on(new_local_filesystem_storage(&path))??
        }
        StorageSpec::S3 {
            bucket,
            prefix,
            region,
            endpoint_url,
            allow_http,
            anonymous,
            force_path_style,
            requester_pays,
            credentials,
        } => {
            let mut options = S3Options::default();
            options.region = region;
            options.endpoint_url = endpoint_url;
            options.allow_http = allow_http;
            options.anonymous = anonymous;
            options.force_path_style = force_path_style;
            options.requester_pays = requester_pays;
            let credentials = Some(credentials.into());
            new_s3_storage(options, bucket, prefix, credentials, vec![], vec![], None)?
        }
        StorageSpec::Gcs { bucket, prefix, credentials, config } => {
            let credentials = Some(credentials.into());
            new_gcs_storage(bucket, prefix, credentials, config, vec![], vec![])?
        }
    };
    Ok(storage)
}

/// Build a storage backend from a JSON spec.
/// @noRd
#[extendr]
fn ic_storage_new(spec_json: &str) -> Robj {
    guard(|| {
        let storage = build_storage(parse_spec(spec_json)?)?;
        Ok(handle::new_handle(StorageHandle(storage)))
    })
}

/// A one-line description of the storage backend.
/// @noRd
#[extendr]
fn ic_storage_describe(storage: Robj) -> Robj {
    guard(|| {
        let StorageHandle(s) = handle::get::<StorageHandle>(&storage)?;
        Ok(s.to_string().into())
    })
}

#[extendr]
fn ic_storage_close(storage: Robj) -> Robj {
    guard(|| handle::close::<StorageHandle>(&storage).map(|_| ().into()))
}

#[extendr]
fn ic_storage_is_open(storage: Robj) -> bool {
    handle::is_open::<StorageHandle>(&storage)
}

extendr_module! {
    mod storage;
    fn ic_storage_new;
    fn ic_storage_describe;
    fn ic_storage_close;
    fn ic_storage_is_open;
}

#[cfg(test)]
mod tests {
    use super::*;

    const S3: &str = r#""bucket":"b","prefix":"p","region":"us-west-2","endpoint_url":null,
        "allow_http":false,"anonymous":false,"force_path_style":true,"requester_pays":false"#;

    fn s3_credentials(json: &str) -> S3Credentials {
        match parse_spec(&format!(r#"{{"type":"s3",{S3},"credentials":{json}}}"#))
            .unwrap()
        {
            StorageSpec::S3 { credentials, .. } => credentials.into(),
            other => panic!("unexpected spec {other:?}"),
        }
    }

    fn gcs_credentials(json: &str) -> GcsCredentials {
        let spec = format!(
            r#"{{"type":"gcs","bucket":"b","prefix":null,"config":null,"credentials":{json}}}"#
        );
        match parse_spec(&spec).unwrap() {
            StorageSpec::Gcs { credentials, .. } => credentials.into(),
            other => panic!("unexpected spec {other:?}"),
        }
    }

    #[test]
    fn parses_memory_and_local() {
        assert!(matches!(
            parse_spec(r#"{"type":"in_memory"}"#).unwrap(),
            StorageSpec::InMemory
        ));
        assert!(matches!(
            parse_spec(r#"{"type":"local_filesystem","path":"/tmp/x"}"#).unwrap(),
            StorageSpec::LocalFilesystem { .. }
        ));
    }

    #[test]
    fn maps_s3_credentials() {
        assert!(matches!(
            s3_credentials(r#"{"type":"from_env"}"#),
            S3Credentials::FromEnv
        ));
        assert!(matches!(
            s3_credentials(r#"{"type":"anonymous"}"#),
            S3Credentials::Anonymous
        ));
        let keys = r#"{"access_key_id":"a","secret_access_key":"s","session_token":null,
            "expires_after":"2030-01-01T00:00:00Z"}"#;
        match s3_credentials(&format!(r#"{{"type":"static","keys":{keys}}}"#)) {
            S3Credentials::Static(c) => {
                assert_eq!(c.access_key_id, "a");
                assert!(c.expires_after.is_some());
            }
            other => panic!("unexpected {other:?}"),
        }
        let refreshable =
            format!(r#"{{"type":"refreshable","callback_id":7,"initial":{keys}}}"#);
        assert!(matches!(s3_credentials(&refreshable), S3Credentials::Refreshable(_)));
    }

    #[test]
    fn maps_gcs_credentials() {
        use GcsStaticCredentials as S;
        assert!(matches!(
            gcs_credentials(r#"{"type":"from_env"}"#),
            GcsCredentials::FromEnv
        ));
        assert!(matches!(
            gcs_credentials(r#"{"type":"anonymous"}"#),
            GcsCredentials::Anonymous
        ));
        assert!(matches!(
            gcs_credentials(r#"{"type":"service_account_file","path":"/k.json"}"#),
            GcsCredentials::Static(S::ServiceAccount(_))
        ));
        assert!(matches!(
            gcs_credentials(r#"{"type":"service_account_key","key":"{}"}"#),
            GcsCredentials::Static(S::ServiceAccountKey(_))
        ));
        assert!(matches!(
            gcs_credentials(r#"{"type":"application_credentials","path":"/a.json"}"#),
            GcsCredentials::Static(S::ApplicationCredentials(_))
        ));
        let token = r#"{"bearer":"t","expires_after":null}"#;
        assert!(matches!(
            gcs_credentials(&format!(r#"{{"type":"bearer_token","token":{token}}}"#)),
            GcsCredentials::Static(S::BearerToken(_))
        ));
        assert!(matches!(
            gcs_credentials(&format!(
                r#"{{"type":"refreshable","callback_id":8,"initial":{token}}}"#
            )),
            GcsCredentials::Refreshable(_)
        ));
    }

    #[test]
    fn rejects_unknown_fields_and_types() {
        assert!(
            parse_spec(r#"{"type":"local_filesystem","path":"/x","bogus":1}"#).is_err()
        );
        assert!(parse_spec(r#"{"type":"azure"}"#).is_err());
        assert!(parse_spec(&format!(r#"{{"type":"s3",{S3}}}"#)).is_err());
    }
}
