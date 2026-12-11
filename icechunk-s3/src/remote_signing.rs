//! Remote request signing, following the Iceberg REST catalog S3 signer protocol.
//!
//! With remote signing the client holds no S3 credentials. The AWS SDK is configured
//! without credentials (so it sends unsigned requests), and the HTTP connector is
//! wrapped: right before each request attempt is transmitted, the wrapper asks the
//! remote signer (e.g. Lakekeeper) to sign it, applies the returned headers/URI, and
//! then hands the request to the real connector.
//!
//! This is done at the connector level because it's the only async hook in the SDK
//! request pipeline; interceptors and signers are synchronous. Since retries call the
//! connector again, every attempt gets a fresh signature.
//!
//! Protocol (see `s3-signer-open-api.yaml` in the Iceberg repository):
//!
//! ```text
//! POST <signer_url>
//! Authorization: Bearer <token>
//! {"region": "...", "uri": "...", "method": "PUT", "headers": {"name": ["value"]}, "body": "..."}
//!
//! 200 OK
//! {"uri": "...", "headers": {"Authorization": ["AWS4-HMAC-SHA256 ..."], "x-amz-date": ["..."]}}
//! ```

use std::{collections::HashMap, sync::Arc};

use aws_sdk_s3::primitives::ByteStream;
use aws_smithy_runtime_api::{
    client::{
        http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpClient, SharedHttpConnector,
        },
        orchestrator::HttpRequest,
        result::ConnectorError,
        runtime_components::{RuntimeComponents, RuntimeComponentsBuilder},
        runtime_plugin::RuntimePlugin as _,
    },
    http::Request,
};
use aws_smithy_types::{body::SdkBody, retry::ErrorKind};
use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use icechunk_storage::s3_config::{S3RemoteSigningConfig, S3SignerToken};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

/// The SDK doesn't compute a payload hash for unsigned (anonymous) requests, but
/// `SigV4` needs one. We don't send the body to the signer, so we use the S3
/// `UNSIGNED-PAYLOAD` convention, like the Iceberg clients do.
const CONTENT_SHA256_HEADER: &str = "x-amz-content-sha256";
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

/// Dropped before signing. Signers that only sign listed `x-` headers refuse it
/// (Lakekeeper from 0.13.9), and S3 requires every `x-amz-` header to be signed.
/// The `user-agent` header carries the same information.
const SDK_USER_AGENT_HEADER: &str = "x-amz-user-agent";

#[derive(Debug, Serialize)]
struct SignRequest<'a> {
    region: &'a str,
    uri: &'a str,
    method: &'a str,
    headers: HashMap<String, Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    body: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
struct SignResponse {
    uri: String,
    #[serde(default)]
    headers: HashMap<String, Vec<String>>,
}

/// The HTTP client the SDK would use by default.
pub(crate) fn default_http_client() -> Option<SharedHttpClient> {
    let plugin = aws_smithy_runtime::client::defaults::default_http_client_plugin_v2(
        aws_config::BehaviorVersion::v2026_11_17(),
    )?;
    plugin
        .runtime_components(&RuntimeComponentsBuilder::new("icechunk_remote_signing"))
        .http_client()
}

/// How long before expiration a fetched token is considered stale.
const TOKEN_EXPIRY_BUFFER: TimeDelta = TimeDelta::seconds(60);

/// State shared by all connectors of one S3 client.
#[derive(Debug)]
struct Signer {
    config: S3RemoteSigningConfig,
    region: String,
    /// Last token returned by `config.token_fetcher`. The async mutex makes
    /// concurrent requests wait for a single refresh.
    cached_token: Mutex<Option<S3SignerToken>>,
}

impl Signer {
    /// The bearer token to use, fetching a new one if needed. `stale` is a token
    /// the signer just rejected.
    async fn token(&self, stale: Option<&str>) -> Result<Option<String>, ConnectorError> {
        let Some(fetcher) = &self.config.token_fetcher else {
            return Ok(self.config.token.clone());
        };
        let mut cached = self.cached_token.lock().await;
        let usable = cached.as_ref().is_some_and(|t| {
            Some(t.token.as_str()) != stale
                && t.expires_after
                    .is_none_or(|exp| exp > Utc::now() + TOKEN_EXPIRY_BUFFER)
        });
        if !usable {
            let token = fetcher.get().await.map_err(|e| {
                ConnectorError::other(
                    format!("cannot fetch remote signer token: {e}").into(),
                    None,
                )
            })?;
            *cached = Some(token);
        }
        Ok(cached.as_ref().map(|t| t.token.clone()))
    }
}

/// Wraps the SDK's default [`HttpClient`] so that every request is remotely signed.
#[derive(Debug)]
pub(crate) struct RemoteSigningHttpClient {
    inner: SharedHttpClient,
    signer: Arc<Signer>,
}

impl RemoteSigningHttpClient {
    pub(crate) fn new(
        inner: SharedHttpClient,
        config: S3RemoteSigningConfig,
        region: String,
    ) -> Self {
        let signer = Signer { config, region, cached_token: Mutex::new(None) };
        Self { inner, signer: Arc::new(signer) }
    }
}

impl HttpClient for RemoteSigningHttpClient {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        SharedHttpConnector::new(RemoteSigningConnector {
            inner: self.inner.http_connector(settings, components),
            signer: Arc::clone(&self.signer),
        })
    }

    fn connector_metadata(
        &self,
    ) -> Option<aws_smithy_runtime_api::client::connector_metadata::ConnectorMetadata>
    {
        self.inner.connector_metadata()
    }
}

#[derive(Debug)]
struct RemoteSigningConnector {
    inner: SharedHttpConnector,
    signer: Arc<Signer>,
}

impl HttpConnector for RemoteSigningConnector {
    fn call(&self, mut request: HttpRequest) -> HttpConnectorFuture {
        let inner = self.inner.clone();
        let signer = Arc::clone(&self.signer);
        HttpConnectorFuture::new(async move {
            sign_request(&inner, &signer, &mut request).await?;
            inner.call(request).await
        })
    }
}

async fn sign_request(
    connector: &SharedHttpConnector,
    signer: &Signer,
    request: &mut HttpRequest,
) -> Result<(), ConnectorError> {
    if !request.headers().contains_key(CONTENT_SHA256_HEADER) {
        request.headers_mut().insert(CONTENT_SHA256_HEADER, UNSIGNED_PAYLOAD);
    }
    request.headers_mut().remove(SDK_USER_AGENT_HEADER);

    let mut headers: HashMap<String, Vec<String>> = HashMap::new();
    for (name, value) in request.headers() {
        headers.entry(name.to_string()).or_default().push(value.to_string());
    }

    // Per the protocol, the body is only sent for requests whose semantics are not
    // fully described by the URI, e.g. `DeleteObjects` (POST ?delete), so the signer
    // can authorize every key being deleted.
    let body = if request.method() == "POST" {
        request.body().bytes().and_then(|b| std::str::from_utf8(b).ok())
    } else {
        None
    };

    let payload = Bytes::from(
        serde_json::to_vec(&SignRequest {
            region: &signer.region,
            uri: request.uri(),
            method: request.method(),
            headers,
            body,
        })
        .map_err(|e| ConnectorError::other(e.into(), None))?,
    );

    let token = signer.token(None).await?;
    let (mut status, mut body) =
        call_signer(connector, &signer.config, token.as_deref(), payload.clone()).await?;
    // A rejected token that came from a fetcher may have been revoked or expired
    // early: fetch a new one and try once more.
    if matches!(status, 401 | 403) && signer.config.token_fetcher.is_some() {
        let fresh = signer.token(token.as_deref()).await?;
        (status, body) =
            call_signer(connector, &signer.config, fresh.as_deref(), payload).await?;
    }

    if !(200..300).contains(&status) {
        let kind = (status >= 500 || status == 429).then_some(ErrorKind::TransientError);
        let msg = format!(
            "remote signer returned HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        );
        return Err(ConnectorError::other(msg.into(), kind));
    }

    let signed: SignResponse = serde_json::from_slice(&body).map_err(|e| {
        ConnectorError::other(format!("invalid remote signer response: {e}").into(), None)
    })?;

    if signed.uri != request.uri() {
        request.set_uri(signed.uri).map_err(|e| ConnectorError::other(e.into(), None))?;
    }
    let out_headers = request.headers_mut();
    for (name, values) in signed.headers {
        out_headers.remove(&name);
        for value in values {
            out_headers.append(name.clone(), value);
        }
    }
    Ok(())
}

/// Sends one signing request, returning the HTTP status and response body.
async fn call_signer(
    connector: &SharedHttpConnector,
    config: &S3RemoteSigningConfig,
    token: Option<&str>,
    payload: Bytes,
) -> Result<(u16, Bytes), ConnectorError> {
    let mut sign_req = Request::new(SdkBody::from(payload));
    sign_req.set_method("POST").map_err(|e| ConnectorError::other(e.into(), None))?;
    sign_req
        .set_uri(config.signer_url.as_str())
        .map_err(|e| ConnectorError::other(e.into(), None))?;
    let sign_headers = sign_req.headers_mut();
    sign_headers.insert("content-type", "application/json");
    sign_headers.insert("accept", "application/json");
    if let Some(token) = token {
        sign_headers.insert("authorization", format!("Bearer {token}"));
    }
    for (name, value) in &config.headers {
        sign_headers.insert(name.clone(), value.clone());
    }

    let response = connector.call(sign_req).await?;
    let status = response.status().as_u16();
    let body = ByteStream::new(response.into_body())
        .collect()
        .await
        .map_err(|e| ConnectorError::io(e.into()))?
        .into_bytes();
    Ok((status, body))
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Mutex as StdMutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use async_trait::async_trait;
    use aws_sdk_s3::{
        Client,
        config::{Region, retry::RetryConfig},
        types::{Delete, ObjectIdentifier},
    };
    use aws_smithy_types::error::display::DisplayErrorContext;
    use icechunk_macros::tokio_test;
    use icechunk_storage::s3_config::S3SignerTokenFetcher;
    use serde_json::{Value, json};

    use super::*;

    const SIGNER_URL: &str = "http://signer.test/sign";

    /// A request the fake transport received.
    #[derive(Clone, Debug)]
    struct Seen {
        uri: String,
        headers: Vec<(String, String)>,
        body: String,
    }

    impl Seen {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
        }

        fn json(&self) -> Value {
            serde_json::from_str(&self.body).unwrap()
        }
    }

    /// Answers the `n`th (0-based) request to one side of the fake.
    type Responder = fn(usize, &Seen) -> (u16, String);

    #[derive(Debug, Default)]
    struct Log {
        signer: Vec<Seen>,
        s3: Vec<Seen>,
    }

    /// One fake transport for both the signer (requests to `SIGNER_URL`) and S3.
    fn transport(
        signer: Responder,
        s3: Responder,
    ) -> (SharedHttpClient, Arc<StdMutex<Log>>) {
        let log = Arc::new(StdMutex::new(Log::default()));
        let shared = Arc::clone(&log);
        let http = aws_smithy_http_client::test_util::infallible_client_fn(move |req| {
            let seen = Seen {
                uri: req.uri().to_string(),
                headers: req
                    .headers()
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_str().unwrap().to_string()))
                    .collect(),
                body: req
                    .body()
                    .bytes()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .unwrap_or_default(),
            };
            let mut log = shared.lock().unwrap();
            let (status, body) = if seen.uri == SIGNER_URL {
                log.signer.push(seen.clone());
                signer(log.signer.len() - 1, &seen)
            } else {
                log.s3.push(seen.clone());
                s3(log.s3.len() - 1, &seen)
            };
            http::Response::builder().status(status).body(body).unwrap()
        });
        (http, log)
    }

    /// Signs by echoing the URI and adding `authorization: signed-<n>`.
    fn signs(n: usize, req: &Seen) -> (u16, String) {
        let uri = req.json()["uri"].clone();
        let signed =
            json!({"uri": uri, "headers": {"authorization": [format!("signed-{n}")]}});
        (200, signed.to_string())
    }

    fn s3_ok(_: usize, _: &Seen) -> (u16, String) {
        (200, "<DeleteResult></DeleteResult>".to_string())
    }

    fn static_token() -> S3RemoteSigningConfig {
        S3RemoteSigningConfig {
            signer_url: SIGNER_URL.to_string(),
            token: Some("static-token".to_string()),
            token_fetcher: None,
            headers: vec![("x-warehouse".to_string(), "wh-1".to_string())],
        }
    }

    fn fetched_token(fetcher: CountingFetcher) -> S3RemoteSigningConfig {
        S3RemoteSigningConfig {
            token: None,
            token_fetcher: Some(Arc::new(fetcher)),
            headers: vec![],
            ..static_token()
        }
    }

    fn client(http: SharedHttpClient, config: S3RemoteSigningConfig) -> Client {
        let conf = aws_sdk_s3::Config::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(Region::new("nl-ams"))
            .endpoint_url("http://s3.test")
            .force_path_style(true)
            .allow_no_auth()
            .retry_config(
                RetryConfig::standard()
                    .with_max_attempts(3)
                    .with_initial_backoff(Duration::from_millis(1)),
            )
            .http_client(RemoteSigningHttpClient::new(http, config, "nl-ams".to_string()))
            .build();
        Client::from_conf(conf)
    }

    async fn get(client: &Client) -> Result<(), String> {
        client
            .get_object()
            .bucket("bucket")
            .key("repo/refs/main")
            .send()
            .await
            .map(|_| ())
            .map_err(|e| DisplayErrorContext(&e).to_string())
    }

    /// Hands out `token-0`, `token-1`, ..., each expiring `expires_in` from now.
    #[derive(Debug, Default, Serialize, Deserialize)]
    struct CountingFetcher {
        #[serde(skip)]
        fetches: Arc<AtomicUsize>,
        expires_in: Option<i64>,
        fails: bool,
    }

    #[async_trait]
    #[typetag::serde]
    impl S3SignerTokenFetcher for CountingFetcher {
        async fn get(&self) -> Result<S3SignerToken, String> {
            let n = self.fetches.fetch_add(1, Ordering::SeqCst);
            // Lets other requests run mid-fetch, as a network call would.
            tokio::task::yield_now().await;
            if self.fails {
                return Err("identity provider unreachable".to_string());
            }
            Ok(S3SignerToken {
                token: format!("token-{n}"),
                expires_after: self
                    .expires_in
                    .map(|s| Utc::now() + TimeDelta::seconds(s)),
            })
        }
    }

    fn counting(fetcher: CountingFetcher) -> (Arc<AtomicUsize>, CountingFetcher) {
        (Arc::clone(&fetcher.fetches), fetcher)
    }

    #[tokio_test]
    async fn sends_the_request_to_the_signer_and_applies_its_headers() {
        let (http, log) = transport(signs, s3_ok);
        get(&client(http, static_token())).await.unwrap();

        let log = log.lock().unwrap();
        let ([sign], [s3]) = (&log.signer[..], &log.s3[..]) else {
            panic!("expected one signer and one S3 call: {log:?}");
        };
        assert_eq!(sign.header("authorization"), Some("Bearer static-token"));
        assert_eq!(sign.header("x-warehouse"), Some("wh-1"));
        assert_eq!(sign.header("content-type"), Some("application/json"));
        let payload = sign.json();
        assert_eq!(payload["region"], "nl-ams");
        assert_eq!(payload["method"], "GET");
        assert_eq!(payload["uri"], s3.uri.as_str());
        assert_eq!(
            payload["headers"]["x-amz-content-sha256"],
            json!(["UNSIGNED-PAYLOAD"])
        );
        assert!(payload.get("body").is_none());

        assert!(s3.uri.starts_with("http://s3.test/bucket/repo/refs/main"));
        assert_eq!(s3.header("authorization"), Some("signed-0"));
        assert_eq!(s3.header("x-amz-content-sha256"), Some("UNSIGNED-PAYLOAD"));
        assert_eq!(s3.header("x-warehouse"), None);
    }

    #[tokio_test]
    async fn the_sdk_user_agent_header_is_neither_signed_nor_sent() {
        let (http, log) = transport(signs, s3_ok);
        get(&client(http, static_token())).await.unwrap();

        let log = log.lock().unwrap();
        assert!(log.signer[0].json()["headers"].get("x-amz-user-agent").is_none());
        assert_eq!(log.s3[0].header("x-amz-user-agent"), None);
        assert!(log.s3[0].header("user-agent").is_some());
    }

    #[tokio_test]
    async fn uses_the_uri_the_signer_returns() {
        fn redirects(_: usize, _: &Seen) -> (u16, String) {
            let uri = "http://s3.test/bucket/repo/refs/main?X-Signed=1";
            (200, json!({"uri": uri, "headers": {}}).to_string())
        }
        let (http, log) = transport(redirects, s3_ok);
        get(&client(http, static_token())).await.unwrap();

        let log = log.lock().unwrap();
        assert_eq!(log.s3[0].uri, "http://s3.test/bucket/repo/refs/main?X-Signed=1");
    }

    #[tokio_test]
    async fn sends_the_body_for_post_requests_only() {
        let (http, log) = transport(signs, s3_ok);
        let client = client(http, static_token());
        client
            .put_object()
            .bucket("bucket")
            .key("repo/chunks/a")
            .body("chunk bytes".as_bytes().to_vec().into())
            .send()
            .await
            .unwrap();
        let key = ObjectIdentifier::builder().key("repo/chunks/a").build().unwrap();
        client
            .delete_objects()
            .bucket("bucket")
            .delete(Delete::builder().objects(key).build().unwrap())
            .send()
            .await
            .unwrap();

        let log = log.lock().unwrap();
        let (put, delete) = (log.signer[0].json(), log.signer[1].json());
        assert_eq!(put["method"], "PUT");
        assert!(put.get("body").is_none());
        assert_eq!(delete["method"], "POST");
        assert!(delete["body"].as_str().unwrap().contains("<Key>repo/chunks/a</Key>"));
    }

    #[tokio_test]
    async fn conditional_and_range_headers_reach_the_signer_and_s3() {
        let (http, log) = transport(signs, s3_ok);
        let client = client(http, static_token());
        client
            .get_object()
            .bucket("bucket")
            .key("repo/chunks/a")
            .range("bytes=2-4")
            .if_none_match("etag-1")
            .send()
            .await
            .unwrap();
        client
            .put_object()
            .bucket("bucket")
            .key("repo/refs/main")
            .if_match("etag-2")
            .body(b"ref".to_vec().into())
            .send()
            .await
            .unwrap();
        client
            .put_object()
            .bucket("bucket")
            .key("repo/refs/new")
            .if_none_match("*")
            .body(b"ref".to_vec().into())
            .send()
            .await
            .unwrap();

        let log = log.lock().unwrap();
        // (request, header, value): the GET, then the two PUTs.
        let expected = [
            (0, "range", "bytes=2-4"),
            (0, "if-none-match", "etag-1"),
            (1, "if-match", "etag-2"),
            (2, "if-none-match", "*"),
        ];
        for (i, name, value) in expected {
            assert_eq!(log.signer[i].json()["headers"][name], json!([value]), "{name}");
            assert_eq!(log.s3[i].header(name), Some(value), "{name}");
        }
    }

    #[tokio_test]
    async fn signs_every_retry_afresh() {
        fn fails_once(n: usize, _: &Seen) -> (u16, String) {
            if n == 0 {
                (500, "<Error><Code>InternalError</Code></Error>".to_string())
            } else {
                (200, String::new())
            }
        }
        let (http, log) = transport(signs, fails_once);
        get(&client(http, static_token())).await.unwrap();

        let log = log.lock().unwrap();
        assert_eq!(log.signer.len(), 2);
        let auth: Vec<_> = log.s3.iter().map(|s| s.header("authorization")).collect();
        assert_eq!(auth, [Some("signed-0"), Some("signed-1")]);
    }

    #[tokio_test]
    async fn retries_when_the_signer_is_unavailable() {
        fn unavailable_once(n: usize, req: &Seen) -> (u16, String) {
            if n == 0 { (503, "busy".to_string()) } else { signs(n, req) }
        }
        let (http, log) = transport(unavailable_once, s3_ok);
        get(&client(http, static_token())).await.unwrap();

        let log = log.lock().unwrap();
        assert_eq!((log.signer.len(), log.s3.len()), (2, 1));
    }

    #[tokio_test]
    async fn a_refusal_fails_without_reaching_s3() {
        fn refuses(_: usize, _: &Seen) -> (u16, String) {
            (403, "no write_data on this table".to_string())
        }
        let (http, log) = transport(refuses, s3_ok);
        let err = get(&client(http, static_token())).await.unwrap_err();

        assert!(err.contains("remote signer returned HTTP 403: no write_data"), "{err}");
        let log = log.lock().unwrap();
        assert_eq!((log.signer.len(), log.s3.len()), (1, 0));
    }

    #[tokio_test]
    async fn an_invalid_signer_response_fails() {
        fn garbled(_: usize, _: &Seen) -> (u16, String) {
            (200, "<html>login</html>".to_string())
        }
        let (http, log) = transport(garbled, s3_ok);
        let err = get(&client(http, static_token())).await.unwrap_err();

        assert!(err.contains("invalid remote signer response"), "{err}");
        assert!(log.lock().unwrap().s3.is_empty());
    }

    #[tokio_test]
    async fn reuses_a_fetched_token() {
        let (fetches, fetcher) = counting(CountingFetcher::default());
        let (http, log) = transport(signs, s3_ok);
        let client = client(http, fetched_token(fetcher));
        get(&client).await.unwrap();
        get(&client).await.unwrap();

        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        let log = log.lock().unwrap();
        let tokens: Vec<_> =
            log.signer.iter().map(|s| s.header("authorization")).collect();
        assert_eq!(tokens, [Some("Bearer token-0"); 2]);
    }

    #[tokio_test]
    async fn concurrent_requests_share_one_token_fetch() {
        let (fetches, fetcher) = counting(CountingFetcher::default());
        let (http, _) = transport(signs, s3_ok);
        let client = client(http, fetched_token(fetcher));
        let results = futures::future::join_all((0..8).map(|_| get(&client))).await;

        assert!(results.iter().all(Result::is_ok), "{results:?}");
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
    }

    #[tokio_test]
    async fn refetches_a_token_about_to_expire() {
        // Inside TOKEN_EXPIRY_BUFFER, so every request needs a new one.
        let (fetches, fetcher) =
            counting(CountingFetcher { expires_in: Some(30), ..Default::default() });
        let (http, _) = transport(signs, s3_ok);
        let client = client(http, fetched_token(fetcher));
        get(&client).await.unwrap();
        get(&client).await.unwrap();

        assert_eq!(fetches.load(Ordering::SeqCst), 2);
    }

    #[tokio_test]
    async fn refetches_a_rejected_token_once() {
        fn rejects_first_token(n: usize, req: &Seen) -> (u16, String) {
            if req.header("authorization") == Some("Bearer token-0") {
                (401, "expired".to_string())
            } else {
                signs(n, req)
            }
        }
        let (fetches, fetcher) = counting(CountingFetcher::default());
        let (http, log) = transport(rejects_first_token, s3_ok);
        get(&client(http, fetched_token(fetcher))).await.unwrap();

        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        let log = log.lock().unwrap();
        let tokens: Vec<_> =
            log.signer.iter().map(|s| s.header("authorization")).collect();
        assert_eq!(tokens, [Some("Bearer token-0"), Some("Bearer token-1")]);
        assert_eq!(log.s3.len(), 1);
    }

    #[tokio_test]
    async fn gives_up_when_the_fresh_token_is_rejected_too() {
        fn rejects(_: usize, _: &Seen) -> (u16, String) {
            (401, "unknown token".to_string())
        }
        let (fetches, fetcher) = counting(CountingFetcher::default());
        let (http, log) = transport(rejects, s3_ok);
        let err = get(&client(http, fetched_token(fetcher))).await.unwrap_err();

        assert!(err.contains("remote signer returned HTTP 401"), "{err}");
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        let log = log.lock().unwrap();
        assert_eq!((log.signer.len(), log.s3.len()), (2, 0));
    }

    #[tokio_test]
    async fn a_static_token_is_not_retried_after_a_rejection() {
        fn rejects(_: usize, _: &Seen) -> (u16, String) {
            (401, "unknown token".to_string())
        }
        let (http, log) = transport(rejects, s3_ok);
        get(&client(http, static_token())).await.unwrap_err();

        assert_eq!(log.lock().unwrap().signer.len(), 1);
    }

    #[tokio_test]
    async fn a_failed_token_fetch_fails_the_request() {
        let (_, fetcher) =
            counting(CountingFetcher { fails: true, ..Default::default() });
        let (http, log) = transport(signs, s3_ok);
        let err = get(&client(http, fetched_token(fetcher))).await.unwrap_err();

        assert!(
            err.contains(
                "cannot fetch remote signer token: identity provider unreachable"
            ),
            "{err}"
        );
        let log = log.lock().unwrap();
        assert_eq!((log.signer.len(), log.s3.len()), (0, 0));
    }
}
