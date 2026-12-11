//! A remote signer like Lakekeeper's for the compose `RustFS`: it holds the
//! storage keys and signs each request a client sends it, following the
//! Iceberg REST S3 signer protocol. `RustFS` then checks the real `SigV4`.

use std::{
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::SystemTime,
};

use aws_credential_types::Credentials;
use aws_sigv4::{
    http_request::{
        PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
        UriPathNormalizationMode, sign,
    },
    sign::v4,
};
use aws_smithy_runtime_api::client::identity::Identity;
use icechunk::{
    Storage,
    config::{S3Credentials, S3Options, S3RemoteSigningConfig},
    new_s3_storage,
    storage::{RetriesSettings, Settings},
};
use serde_json::{Map, Value, json};
use tokio::{
    io::{
        AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, AsyncWrite,
        AsyncWriteExt as _, BufReader,
    },
    net::TcpListener,
};
use tokio_rustls::TlsAcceptor;

const TOKEN: &str = "signer-token";

pub(crate) struct RemoteSigner {
    url: String,
    signed: Arc<AtomicUsize>,
}

impl RemoteSigner {
    /// Serves on a free localhost port, over TLS when given an acceptor.
    /// `drops` names a header the signer signs but leaves out of its answer.
    pub(crate) async fn start(
        drops: Option<&'static str>,
        tls: Option<TlsAcceptor>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let scheme = if tls.is_some() { "https" } else { "http" };
        let signed = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&signed);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let (tls, counter) = (tls.clone(), Arc::clone(&counter));
                tokio::spawn(async move {
                    match tls {
                        Some(tls) => {
                            if let Ok(stream) = tls.accept(stream).await {
                                serve(stream, drops, &counter).await;
                            }
                        }
                        None => serve(stream, drops, &counter).await,
                    }
                });
            }
        });
        Self { url: format!("{scheme}://localhost:{port}/sign"), signed }
    }

    /// How many requests it has signed.
    pub(crate) fn signed(&self) -> usize {
        self.signed.load(Ordering::SeqCst)
    }

    /// `RustFS` storage under a fresh prefix, signed by this signer.
    pub(crate) fn storage(&self, test: &str) -> Arc<dyn Storage + Send + Sync> {
        let nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap();
        new_s3_storage(
            S3Options::default()
                .with_region("us-east-1")
                .with_endpoint_url("http://localhost:4200")
                .with_allow_http(true)
                .with_force_path_style(true),
            "testbucket".to_string(),
            Some(format!("remote_signing/{test}_{nanos}")),
            Some(S3Credentials::RemoteSigning(S3RemoteSigningConfig {
                signer_url: self.url.clone(),
                token: Some(TOKEN.to_string()),
                token_fetcher: None,
                headers: vec![],
            })),
            vec![],
            vec![],
            None,
        )
        .unwrap()
    }
}

/// No retries, so a refused request fails at once.
pub(crate) fn single_try() -> Settings {
    Settings {
        retries: Some(RetriesSettings {
            max_tries: NonZeroU16::new(1),
            initial_backoff_ms: None,
            max_backoff_ms: None,
        }),
        ..Default::default()
    }
}

/// Answers one HTTP/1.1 request, then closes the connection.
async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    drops: Option<&str>,
    signed: &AtomicUsize,
) {
    let mut reader = BufReader::new(stream);
    let (mut length, mut authorized) = (0, false);
    let mut line = String::new();
    // The request line, then headers up to a blank line.
    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
        return;
    }
    loop {
        line.clear();
        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
            return;
        }
        let Some((name, value)) = line.trim_end().split_once(':') else {
            break;
        };
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.trim().parse().unwrap(),
            "authorization" => authorized = value.trim() == format!("Bearer {TOKEN}"),
            _ => {}
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await.unwrap();

    let request: Value =
        if authorized { serde_json::from_slice(&body).unwrap() } else { Value::Null };
    let (status, body) = if !authorized {
        ("401 Unauthorized", json!({"error": "unknown token"}))
    } else if let Some(header) = unsignable_header(&request) {
        ("403 Forbidden", json!({"error": format!("cannot sign `{header}`")}))
    } else {
        signed.fetch_add(1, Ordering::SeqCst);
        ("200 OK", sign_request(&request, drops))
    };
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = reader.into_inner();
    stream.write_all(response.as_bytes()).await.unwrap();
    let _ = stream.shutdown().await;
}

/// The `x-` headers Lakekeeper signs since 0.13.9. It refuses any other, so a
/// request carrying one (`x-amz-user-agent`, `x-amz-copy-source`) fails here too.
const SIGNABLE_X_HEADERS: &[&str] = &[
    "x-amz-content-sha256",
    "x-amz-date",
    "x-amz-security-token",
    "x-amzn-trace-id",
    "x-amz-decoded-content-length",
    "x-amz-mp-object-size",
    "x-amz-sdk-checksum-algorithm",
    "x-amz-te",
    "x-amz-trailer",
    "x-amz-expected-bucket-owner",
    "x-amz-if-match-initiated-time",
    "x-amz-if-match-last-modified-time",
    "x-amz-if-match-size",
    "x-amz-max-parts",
    "x-amz-object-attributes",
    "x-amz-part-number-marker",
    "x-amz-request-payer",
    "x-amz-write-offset-bytes",
    "x-amz-storage-class",
];

fn unsignable_header(request: &Value) -> Option<String> {
    request["headers"].as_object().unwrap().keys().map(|k| k.to_ascii_lowercase()).find(
        |name| {
            name.starts_with("x-")
                && !SIGNABLE_X_HEADERS.contains(&name.as_str())
                && !name.starts_with("x-amz-checksum-")
                && !name.starts_with("x-amz-meta-")
        },
    )
}

fn sign_request(request: &Value, drops: Option<&str>) -> Value {
    let field = |name: &str| request[name].as_str().unwrap();
    let headers: Vec<(&str, &str)> = request["headers"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(name, values)| {
            values
                .as_array()
                .unwrap()
                .iter()
                .map(move |v| (name.as_str(), v.as_str().unwrap()))
        })
        .collect();

    // RustFS's read-write test user, as in `Permission::Modify`.
    let identity: Identity =
        Credentials::new("modify", "modifydata", None, None, "remote-signer").into();
    let mut settings = SigningSettings::default();
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(field("region"))
        .name("s3")
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .unwrap()
        .into();
    let signable = SignableRequest::new(
        field("method"),
        field("uri"),
        headers.into_iter(),
        SignableBody::UnsignedPayload,
    )
    .unwrap();
    let (instructions, _) = sign(signable, &params).unwrap().into_parts();

    let headers: Map<String, Value> = instructions
        .headers()
        .filter(|(name, _)| Some(*name) != drops)
        .map(|(name, value)| (name.to_string(), json!([value])))
        .collect();
    json!({"uri": field("uri"), "headers": headers})
}
