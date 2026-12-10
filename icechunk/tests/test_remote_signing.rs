//! S3 storage with remote signing against the compose `RustFS`, which checks
//! each signature the local signer produced.

use std::{ops::Range, sync::Arc};

use bytes::Bytes;
use icechunk::{
    Storage,
    storage::{GetModifiedResult, StorageContext, VersionInfo, VersionedUpdateResult},
};
use icechunk_macros::tokio_test;
use tokio::io::AsyncReadExt as _;

use crate::common::remote_signer::{RemoteSigner, single_try};

async fn read(
    storage: &Arc<dyn Storage + Send + Sync>,
    ctx: &StorageContext<'_>,
    path: &str,
    range: Option<&Range<u64>>,
) -> Vec<u8> {
    let (mut reader, _) = storage.get_object(ctx, path, range).await.unwrap();
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes).await.unwrap();
    bytes
}

async fn put(
    storage: &Arc<dyn Storage + Send + Sync>,
    ctx: &StorageContext<'_>,
    path: &str,
    bytes: &'static [u8],
    previous: Option<&VersionInfo>,
) -> VersionedUpdateResult {
    storage
        .put_object(ctx, path, Bytes::from_static(bytes), None, vec![], previous)
        .await
        .unwrap()
}

#[tokio_test]
async fn conditional_writes_and_reads_go_through_the_signer() {
    let signer = RemoteSigner::start(None, None).await;
    let storage = signer.storage("conditional");
    let settings = single_try();
    let ctx = StorageContext::unattributed(&settings);
    let creation = VersionInfo::for_creation();

    // If-None-Match: *
    let v1 = put(&storage, &ctx, "refs/main", b"0123456789", Some(&creation))
        .await
        .must_write()
        .unwrap();
    let again = put(&storage, &ctx, "refs/main", b"0123456789", Some(&creation)).await;
    assert!(matches!(again, VersionedUpdateResult::NotOnLatestVersion));

    // If-Match
    let v2 = put(&storage, &ctx, "refs/main", b"abcdefghij", Some(&v1))
        .await
        .must_write()
        .unwrap();
    let stale = put(&storage, &ctx, "refs/main", b"klmnopqrst", Some(&v1)).await;
    assert!(matches!(stale, VersionedUpdateResult::NotOnLatestVersion));

    // Range
    assert_eq!(read(&storage, &ctx, "refs/main", Some(&(2..5))).await, b"cde");
    assert_eq!(read(&storage, &ctx, "refs/main", None).await, b"abcdefghij");

    // If-None-Match on a read
    let current =
        storage.get_object_conditional(&ctx, "refs/main", Some(&v2)).await.unwrap();
    assert!(matches!(current, GetModifiedResult::OnLatestVersion));
    let old = storage.get_object_conditional(&ctx, "refs/main", Some(&v1)).await.unwrap();
    assert!(matches!(old, GetModifiedResult::Modified { .. }));

    assert!(signer.signed() >= 8, "{} signed", signer.signed());
}

#[tokio_test]
async fn batch_deletes_go_through_the_signer() {
    let signer = RemoteSigner::start(None, None).await;
    let storage = signer.storage("delete");
    let settings = single_try();
    let ctx = StorageContext::unattributed(&settings);
    for id in ["a", "b"] {
        put(&storage, &ctx, &format!("chunks/{id}"), b"chunk", None)
            .await
            .must_write()
            .unwrap();
    }

    let batch = vec![("a".to_string(), 5), ("b".to_string(), 5)];
    let deleted = storage.delete_batch(&ctx, "chunks", batch).await.unwrap();

    assert_eq!(deleted.deleted_objects, 2);
    assert!(storage.get_object(&ctx, "chunks/a", None).await.is_err());
}

#[tokio_test]
async fn a_header_the_signer_signed_but_dropped_fails_the_request() {
    let signer = RemoteSigner::start(Some("x-amz-date"), None).await;
    let storage = signer.storage("dropped_header");
    let settings = single_try();
    let ctx = StorageContext::unattributed(&settings);

    let result = storage
        .put_object(&ctx, "refs/main", Bytes::from_static(b"x"), None, vec![], None)
        .await;

    assert!(result.is_err(), "{result:?}");
    assert_eq!(signer.signed(), 1);
}
