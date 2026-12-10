//! Remote signing honours `ICECHUNK_TLS_CA_FILE`: the signer's certificate is
//! signed by a test CA that only the bundle trusts. Its own binary, because
//! the test sets that process-wide variable.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

#[path = "common/remote_signer.rs"]
mod remote_signer;

use std::{path::PathBuf, sync::Arc};

use bytes::Bytes;
use icechunk::storage::{StorageContext, tls::TLS_CA_FILE_ENV};
use icechunk_macros::tokio_test;
use remote_signer::{RemoteSigner, single_try};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, crypto::aws_lc_rs},
};

fn tls_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../icechunk-python/tests/data/tls")
}

/// Serves the localhost certificate that the test CA signed.
fn tls_acceptor() -> TlsAcceptor {
    let certs = CertificateDer::pem_file_iter(tls_dir().join("server.pem"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(tls_dir().join("server.key")).unwrap();
    let config =
        ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

#[tokio_test]
#[expect(unsafe_code, reason = "sets ICECHUNK_TLS_CA_FILE for the client")]
async fn the_signer_is_reached_with_the_ca_bundle() {
    let signer = RemoteSigner::start(None, Some(tls_acceptor())).await;
    let settings = single_try();
    let ctx = StorageContext::unattributed(&settings);
    let put = |storage: Arc<dyn icechunk::Storage + Send + Sync>| async move {
        storage
            .put_object(&ctx, "refs/main", Bytes::from_static(b"x"), None, vec![], None)
            .await
    };

    let untrusted = put(signer.storage("ca_untrusted")).await;
    assert!(untrusted.is_err(), "the system roots trusted the test CA: {untrusted:?}");
    assert_eq!(signer.signed(), 0);

    // SAFETY: this binary's only test, and no other thread is running storage
    // code while it is set.
    unsafe { std::env::set_var(TLS_CA_FILE_ENV, tls_dir().join("ca.pem")) };
    put(signer.storage("ca_trusted")).await.unwrap().must_write().unwrap();
    assert_eq!(signer.signed(), 1);
}
