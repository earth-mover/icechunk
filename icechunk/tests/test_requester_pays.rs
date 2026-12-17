//! `S3Options::requester_pays` sends `x-amz-request-payer: requester` on every
//! request of the native and `object_store` S3 storages and of virtual chunk
//! reads (#1011). The fake store records the header; it doesn't enforce it.

use std::collections::HashMap;

use crate::common::capture::{CapturedRequest, FakeStore};
use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk::{
    ObjectStoreConfig, Storage,
    config::{Credentials, S3Credentials, S3Options, S3StaticCredentials},
    new_s3_object_store_storage, new_s3_storage,
    storage::{RequestAttribution, Settings, StorageContext, UNATTRIBUTED_LABELS},
    virtual_chunks::{VirtualChunkContainer, VirtualChunkResolver},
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

#[tokio_test]
async fn virtual_chunk_reads_send_request_payer() {
    for requester_pays in [true, false] {
        let store = FakeStore::start().await;
        let external = new_s3_storage(
            s3_options(&store, false),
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

        let prefix = "s3://virtual-bucket/".to_string();
        let container = VirtualChunkContainer::new(
            prefix.clone(),
            ObjectStoreConfig::S3Compatible(s3_options(&store, requester_pays)),
        )
        .unwrap();
        let resolver = VirtualChunkResolver::new(
            [container].into_iter(),
            HashMap::from([(prefix, Some(Credentials::S3(static_creds())))]),
            Settings::default(),
        );
        let bytes = resolver
            .fetch_chunk(
                "s3://virtual-bucket/some/file.nc",
                &(0..4),
                None,
                RequestAttribution::without_node(&UNATTRIBUTED_LABELS),
            )
            .await
            .unwrap();
        assert_eq!(bytes.as_ref(), b"0123");
        assert_request_payer(&store.requests(), requester_pays);
    }
}
