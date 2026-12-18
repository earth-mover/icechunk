//! `S3Options::requester_pays` sends `x-amz-request-payer: requester` on every
//! request of the native and `object_store` S3 storages (#1011). Virtual chunk
//! reads send it only when the reader opts in with
//! `Credentials::S3RequesterPays`, and bill `Credentials::GcsRequesterPays`'s
//! project with `x-goog-user-project` (#2319). The fake store records the
//! headers, and refuses requests without them only when a test asks it to.

use std::collections::HashMap;

use crate::common::capture::{CapturedRequest, FakeStore, RequesterPays};
use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk::{
    ObjectStoreConfig, Storage,
    config::{Credentials, S3Credentials, S3Options, S3StaticCredentials},
    format::manifest::{VirtualReferenceError, VirtualReferenceErrorKind},
    new_s3_object_store_storage, new_s3_storage,
    storage::{RequestAttribution, Settings, StorageContext, UNATTRIBUTED_LABELS},
    virtual_chunks::{VirtualChunkContainer, VirtualChunkResolver},
};
#[cfg(feature = "object-store-gcs")]
use icechunk::{
    config::{GcsCredentials, GcsStaticCredentials},
    storage::new_gcs_storage,
    virtual_chunks::GCS_REQUESTER_PAYS_OPTION,
};
use icechunk_macros::tokio_test;

fn s3_options(store: &FakeStore, requester_pays: bool) -> S3Options {
    S3Options::default()
        .with_region("us-east-1")
        .with_endpoint_url(store.endpoint())
        .with_allow_http(true)
        .with_force_path_style(true)
        .with_requester_pays(requester_pays)
}

fn static_creds() -> S3Credentials {
    S3Credentials::Static(S3StaticCredentials {
        access_key_id: "k".into(),
        secret_access_key: "s".into(),
        session_token: None,
        expires_after: None,
    })
}

fn assert_request_payer(requests: &[CapturedRequest], requester_pays: bool) {
    assert!(!requests.is_empty());
    let expected = requester_pays.then(|| "requester".to_string());
    for r in requests {
        assert_eq!(
            r.request_payer, expected,
            "requester_pays={requester_pays}: {} {}",
            r.method, r.path
        );
    }
}

/// Puts two objects, the second with a one-byte multipart threshold, then
/// reads, HEADs, lists and deletes them. `object_store` puts both in one part.
async fn exercise_storage(storage: &(dyn Storage + Send + Sync)) {
    let settings = storage.default_settings().await.unwrap();
    let mut multipart = storage.default_settings().await.unwrap();
    multipart.minimum_size_for_multipart_upload = Some(1);
    let ctx = StorageContext::unattributed(&settings);

    storage
        .put_object(
            &ctx,
            "chunks/single",
            Bytes::from_static(b"single"),
            None,
            Vec::new(),
            None,
        )
        .await
        .unwrap()
        .must_write()
        .unwrap();
    storage
        .put_object(
            &StorageContext::unattributed(&multipart),
            "chunks/multi",
            Bytes::from_static(b"multi"),
            None,
            Vec::new(),
            None,
        )
        .await
        .unwrap()
        .must_write()
        .unwrap();

    let (mut reader, _) =
        storage.get_object(&ctx, "chunks/single", Some(&(0..3))).await.unwrap();
    let mut buf = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut buf).await.unwrap();
    assert_eq!(buf, b"sin");
    storage.get_object_last_modified(&ctx, "chunks/multi").await.unwrap();
    let listed: Vec<_> =
        storage.list_objects(&ctx, "chunks").await.unwrap().try_collect().await.unwrap();
    assert_eq!(listed.len(), 2);
    storage
        .delete_batch(
            &ctx,
            "chunks",
            vec![("single".to_string(), 6), ("multi".to_string(), 5)],
        )
        .await
        .unwrap();
}

#[tokio_test]
async fn native_s3_storage_sends_request_payer() {
    for requester_pays in [true, false] {
        let store = FakeStore::start().await;
        let storage = new_s3_storage(
            s3_options(&store, requester_pays),
            "bucket".to_string(),
            Some("prefix".to_string()),
            Some(static_creds()),
            Vec::new(),
            Vec::new(),
            Some(false),
        )
        .unwrap();
        exercise_storage(storage.as_ref()).await;

        let requests = store.requests();
        // create, one part, complete
        let multipart: Vec<_> = requests
            .iter()
            .filter(|r| r.path.ends_with("/chunks/multi") && r.method != "HEAD")
            .map(|r| r.method.as_str())
            .collect();
        assert_eq!(multipart, ["POST", "PUT", "POST"], "{requests:#?}");
        assert_request_payer(&requests, requester_pays);
    }
}

#[tokio_test]
async fn object_store_s3_storage_sends_request_payer() {
    for requester_pays in [true, false] {
        let store = FakeStore::start().await;
        let storage = new_s3_object_store_storage(
            s3_options(&store, requester_pays),
            "bucket".to_string(),
            Some("prefix".to_string()),
            Some(static_creds()),
            Vec::new(),
            Vec::new(),
        )
        .await
        .unwrap();
        exercise_storage(storage.as_ref()).await;
        assert_request_payer(&store.requests(), requester_pays);
    }
}

/// Stores `some/file.nc` in `virtual-bucket`, then forgets the requests.
async fn put_virtual_object(store: &FakeStore) {
    let external = new_s3_storage(
        s3_options(store, false),
        "virtual-bucket".to_string(),
        None,
        Some(static_creds()),
        Vec::new(),
        Vec::new(),
        Some(false),
    )
    .unwrap();
    let settings = external.default_settings().await.unwrap();
    external
        .put_object(
            &StorageContext::unattributed(&settings),
            "some/file.nc",
            Bytes::from_static(b"0123456789"),
            None,
            Vec::new(),
            None,
        )
        .await
        .unwrap()
        .must_write()
        .unwrap();
    store.clear();
}

async fn read_virtual_chunk(
    store: ObjectStoreConfig,
    prefix: &str,
    credentials: Credentials,
) -> Result<Bytes, VirtualReferenceError> {
    let container = VirtualChunkContainer::new(prefix.to_string(), store).unwrap();
    let resolver = VirtualChunkResolver::new(
        [container].into_iter(),
        HashMap::from([(prefix.to_string(), Some(credentials))]),
        Settings::default(),
    );
    resolver
        .fetch_chunk(
            &format!("{prefix}some/file.nc"),
            &(0..4),
            None,
            RequestAttribution::without_node(&UNATTRIBUTED_LABELS),
        )
        .await
}

/// A service account key that points `object_store`'s GCS client at the fake,
/// without OAuth.
#[cfg(feature = "object-store-gcs")]
fn fake_gcs_credentials(store: &FakeStore) -> GcsCredentials {
    let key = format!(
        r#"{{"private_key": "", "private_key_id": "", "client_email": "", "disable_oauth": true, "gcs_base_url": "{}"}}"#,
        store.endpoint()
    );
    GcsCredentials::Static(GcsStaticCredentials::ServiceAccountKey(key))
}

#[cfg(feature = "object-store-gcs")]
fn fake_gcs_config(requester_pays: bool) -> ObjectStoreConfig {
    ObjectStoreConfig::Gcs(HashMap::from([
        ("allow_http".to_string(), "true".to_string()),
        (GCS_REQUESTER_PAYS_OPTION.to_string(), requester_pays.to_string()),
    ]))
}

/// Requester pays takes both sides: the container declares it and the reader
/// agrees. Either one alone is refused before any request is sent.
#[tokio_test]
async fn virtual_chunk_reads_need_the_container_and_the_reader() {
    for (saved_flag, opt_in) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let store = FakeStore::start().await;
        put_virtual_object(&store).await;

        let credentials = if opt_in {
            Credentials::S3RequesterPays(static_creds())
        } else {
            Credentials::S3(static_creds())
        };
        let res = read_virtual_chunk(
            ObjectStoreConfig::S3Compatible(s3_options(&store, saved_flag)),
            "s3://virtual-bucket/",
            credentials,
        )
        .await;
        if saved_flag == opt_in {
            assert_eq!(res.unwrap().as_ref(), b"0123");
            assert_request_payer(&store.requests(), opt_in);
        } else {
            let err = res.unwrap_err();
            assert!(
                matches!(err.kind, VirtualReferenceErrorKind::RequesterPays(_)),
                "{err}"
            );
            assert!(store.requests().is_empty());
        }
    }
}

#[cfg(feature = "object-store-gcs")]
#[tokio_test]
async fn gcs_virtual_chunk_reads_bill_the_readers_project() {
    for billing_project in [None, Some("reader-project")] {
        let store = FakeStore::start().await;
        put_virtual_object(&store).await;

        let gcs = fake_gcs_credentials(&store);
        let credentials = match billing_project {
            Some(project) => Credentials::GcsRequesterPays {
                credentials: gcs,
                billing_project: project.to_string(),
            },
            None => Credentials::Gcs(gcs),
        };
        let bytes = read_virtual_chunk(
            fake_gcs_config(billing_project.is_some()),
            "gs://virtual-bucket/",
            credentials,
        )
        .await
        .unwrap();
        assert_eq!(bytes.as_ref(), b"0123");

        let requests = store.requests();
        assert!(!requests.is_empty());
        for r in &requests {
            assert_eq!(
                r.user_project.as_deref(),
                billing_project,
                "{} {}",
                r.method,
                r.path
            );
        }
    }
}

/// A requester-pays bucket whose container doesn't say so refuses the read. S3
/// only says 403, so the error stays a plain fetch error. Once the container
/// declares it, a reader who agrees can read.
#[tokio_test]
async fn s3_requester_pays_bucket_reads_only_after_agreeing() {
    let store = FakeStore::start().await;
    put_virtual_object(&store).await;
    store.require_requester_pays(RequesterPays::S3);
    let config = ObjectStoreConfig::S3(s3_options(&store, false));

    let err = read_virtual_chunk(
        config,
        "s3://virtual-bucket/",
        Credentials::S3(static_creds()),
    )
    .await
    .unwrap_err();
    assert!(matches!(err.kind, VirtualReferenceErrorKind::FetchError(_)), "{err}");

    let bytes = read_virtual_chunk(
        ObjectStoreConfig::S3(s3_options(&store, true)),
        "s3://virtual-bucket/",
        Credentials::S3RequesterPays(static_creds()),
    )
    .await
    .unwrap();
    assert_eq!(bytes.as_ref(), b"0123");
}

#[cfg(feature = "object-store-gcs")]
#[tokio_test]
async fn gcs_refusal_says_how_to_set_up_requester_pays() {
    let store = FakeStore::start().await;
    put_virtual_object(&store).await;
    store.require_requester_pays(RequesterPays::Gcs);

    let err = read_virtual_chunk(
        fake_gcs_config(false),
        "gs://virtual-bucket/",
        Credentials::Gcs(fake_gcs_credentials(&store)),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err.kind, VirtualReferenceErrorKind::GcsRequesterPaysBucket { .. }),
        "{err}"
    );

    let bytes = read_virtual_chunk(
        fake_gcs_config(true),
        "gs://virtual-bucket/",
        Credentials::GcsRequesterPays {
            credentials: fake_gcs_credentials(&store),
            billing_project: "reader-project".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(bytes.as_ref(), b"0123");
}

/// What a repository or session goes through when it's pickled, e.g. for a
/// dask worker.
fn pickled(resolver: &VirtualChunkResolver) -> VirtualChunkResolver {
    rmp_serde::from_slice(&rmp_serde::to_vec(resolver).unwrap()).unwrap()
}

/// The reader's agreement to pay survives pickling.
#[tokio_test]
async fn requester_pays_survives_pickling() {
    let store = FakeStore::start().await;
    put_virtual_object(&store).await;
    let s3_prefix = "s3://virtual-bucket/".to_string();
    let s3 = VirtualChunkContainer::new(
        s3_prefix.clone(),
        ObjectStoreConfig::S3Compatible(s3_options(&store, true)),
    )
    .unwrap();
    let resolver = pickled(&VirtualChunkResolver::new(
        [s3].into_iter(),
        HashMap::from([(s3_prefix, Some(Credentials::S3RequesterPays(static_creds())))]),
        Settings::default(),
    ));
    resolver
        .fetch_chunk(
            "s3://virtual-bucket/some/file.nc",
            &(0..4),
            None,
            RequestAttribution::without_node(&UNATTRIBUTED_LABELS),
        )
        .await
        .unwrap();
    assert_request_payer(&store.requests(), true);
}

#[cfg(feature = "object-store-gcs")]
#[tokio_test]
async fn gcs_requester_pays_survives_pickling() {
    let store = FakeStore::start().await;
    put_virtual_object(&store).await;
    let prefix = "gs://virtual-bucket/".to_string();
    let gcs = VirtualChunkContainer::new(prefix.clone(), fake_gcs_config(true)).unwrap();
    let credentials = Credentials::GcsRequesterPays {
        credentials: fake_gcs_credentials(&store),
        billing_project: "reader-project".to_string(),
    };
    let resolver = pickled(&VirtualChunkResolver::new(
        [gcs].into_iter(),
        HashMap::from([(prefix, Some(credentials))]),
        Settings::default(),
    ));
    resolver
        .fetch_chunk(
            "gs://virtual-bucket/some/file.nc",
            &(0..4),
            None,
            RequestAttribution::without_node(&UNATTRIBUTED_LABELS),
        )
        .await
        .unwrap();
    let requests = store.requests();
    assert!(!requests.is_empty());
    for r in &requests {
        assert_eq!(
            r.user_project.as_deref(),
            Some("reader-project"),
            "{} {}",
            r.method,
            r.path
        );
    }
}

/// A GCS repository's own storage bills its project on reads and writes, as
/// Python's `gcs_storage(billing_project=...)` sets it up.
#[cfg(feature = "object-store-gcs")]
#[tokio_test]
async fn gcs_storage_bills_its_project() {
    let store = FakeStore::start().await;
    let billing = vec![("x-goog-user-project".to_string(), "reader-project".to_string())];
    let storage = new_gcs_storage(
        "bucket".to_string(),
        Some("prefix".to_string()),
        Some(fake_gcs_credentials(&store)),
        Some(HashMap::from([("allow_http".to_string(), "true".to_string())])),
        billing.clone(),
        billing,
    )
    .unwrap();
    let settings = storage.default_settings().await.unwrap();
    let ctx = StorageContext::unattributed(&settings);
    storage
        .put_object(
            &ctx,
            "chunks/c",
            Bytes::from_static(b"chunk"),
            None,
            Vec::new(),
            None,
        )
        .await
        .unwrap()
        .must_write()
        .unwrap();
    let (mut reader, _) =
        storage.get_object(&ctx, "chunks/c", Some(&(0..3))).await.unwrap();
    let mut buf = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut buf).await.unwrap();
    assert_eq!(buf, b"chu");

    let requests = store.requests();
    let methods: Vec<_> = requests.iter().map(|r| r.method.as_str()).collect();
    assert!(methods.contains(&"PUT") && methods.contains(&"GET"), "{requests:#?}");
    for r in &requests {
        assert_eq!(
            r.user_project.as_deref(),
            Some("reader-project"),
            "{} {}",
            r.method,
            r.path
        );
    }
}
