//! `User-Agent` attribution for `object_store` clients.
//!
//! `object_store` clients are frozen at construction, so the per-request
//! fragment travels as a typed [`http::Extensions`] value on `GetOptions`,
//! `PutOptions` and `CopyOptions`. `object_store` copies request extensions
//! into the outgoing HTTP request, where the service installed by
//! [`AttributedHttpConnector`] reads it and writes the whole `user-agent`
//! header. Requests without the extension (list and delete, whose `object_store`
//! methods take no options) get only the icechunk product token. A user agent
//! configured through `ClientOptions` is kept as a prefix.
//!
//! The same service fills a [`ServerDate`] extension, when a request carries
//! one, with the time in the response's `Date` header.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use icechunk_storage::parse_http_date;
use object_store::{
    Certificate, ClientConfigKey, ClientOptions,
    client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
        ReqwestConnector,
    },
};

/// The icechunk part of the header for one request, as rendered by
/// `RequestAttribution::user_agent_fragment`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserAgentFragment(pub String);

/// Request extensions carrying `fragment` as the request's `user-agent`.
pub fn extensions_for(fragment: String) -> http::Extensions {
    let mut ext = http::Extensions::new();
    ext.insert(UserAgentFragment(fragment));
    ext
}

/// Request extension receiving the time in the response's `Date` header, whatever
/// the response's status.
#[derive(Debug, Clone, Default)]
pub struct ServerDate(pub Arc<Mutex<Option<DateTime<Utc>>>>);

impl ServerDate {
    pub fn get(&self) -> Option<DateTime<Utc>> {
        self.0.lock().map_or(None, |date| *date)
    }

    fn record(&self, response: &HttpResponse) {
        let date = response
            .headers()
            .get(http::header::DATE)
            .and_then(|value| value.to_str().ok())
            .and_then(parse_http_date);
        if let Ok(mut slot) = self.0.lock() {
            *slot = date;
        }
    }
}

/// [`HttpConnector`] wrapping [`ReqwestConnector`] so every built client
/// writes the attribution into `user-agent`.
#[derive(Debug, Default)]
pub struct AttributedHttpConnector {
    inner: ReqwestConnector,
}

impl HttpConnector for AttributedHttpConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let bundle = icechunk_storage::tls::tls_ca_bundle().map_err(|e| {
            object_store::Error::Generic { store: "icechunk", source: Box::new(e) }
        })?;
        let inner = match bundle {
            Some(pem) => {
                self.inner.connect(&client_options_with_roots(options, &pem)?)?
            }
            None => self.inner.connect(options)?,
        };
        // icechunk sets no user agent of its own, so any value is the user's
        let user_prefix = options.get_config_value(&ClientConfigKey::UserAgent);
        Ok(HttpClient::new(AttributedHttpService { inner, user_prefix }))
    }
}

/// `options` with the certificates in `pem` as the only trust roots.
fn client_options_with_roots(
    options: &ClientOptions,
    pem: &[u8],
) -> object_store::Result<ClientOptions> {
    Ok(Certificate::from_pem_bundle(pem)?
        .into_iter()
        .fold(options.clone(), |opts, cert| opts.with_root_certificate(cert))
        .with_no_system_certificates(true))
}

#[derive(Debug)]
struct AttributedHttpService {
    inner: HttpClient,
    user_prefix: Option<String>,
}

impl AttributedHttpService {
    fn user_agent_for(&self, req: &HttpRequest) -> String {
        let fragment = match req.extensions().get::<UserAgentFragment>() {
            Some(UserAgentFragment(fragment)) => fragment.as_str(),
            None => icechunk_types::user_agent_product(),
        };
        match &self.user_prefix {
            Some(prefix) => format!("{prefix} {fragment}"),
            None => fragment.to_string(),
        }
    }
}

#[async_trait]
impl HttpService for AttributedHttpService {
    async fn call(&self, mut req: HttpRequest) -> Result<HttpResponse, HttpError> {
        // the fragment is ASCII by construction; a failure here can only come
        // from a caller-built extension, and then the header is left alone
        if let Ok(value) = http::HeaderValue::from_str(&self.user_agent_for(&req)) {
            req.headers_mut().insert(http::header::USER_AGENT, value);
        }
        let server_date = req.extensions().get::<ServerDate>().cloned();
        let response = self.inner.execute(req).await?;
        if let Some(server_date) = server_date {
            server_date.record(&response);
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use object_store::client::{HttpRequestBody, HttpResponseBody};

    use super::*;

    /// Inner service recording the `user-agent` it receives.
    #[derive(Debug)]
    struct Recording(Arc<Mutex<Vec<Option<String>>>>);

    #[async_trait]
    impl HttpService for Recording {
        async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
            let ua = req
                .headers()
                .get(http::header::USER_AGENT)
                .map(|v| v.to_str().unwrap().to_string());
            self.0.lock().unwrap().push(ua);
            Ok(http::Response::builder()
                .status(200)
                .body(HttpResponseBody::from(Vec::new()))
                .unwrap())
        }
    }

    fn request(fragment: Option<&str>) -> HttpRequest {
        let mut req = http::Request::builder()
            .method(http::Method::GET)
            .uri("http://store.example/object")
            .body(HttpRequestBody::empty())
            .unwrap();
        if let Some(f) = fragment {
            req.extensions_mut().insert(UserAgentFragment(f.to_string()));
        }
        req
    }

    #[icechunk_macros::tokio_test]
    async fn fragment_becomes_the_user_agent() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let service = AttributedHttpService {
            inner: HttpClient::new(Recording(Arc::clone(&seen))),
            user_prefix: None,
        };
        service.call(request(Some("icechunk/9 (array=a)"))).await.unwrap();
        service.call(request(None)).await.unwrap();
        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            seen,
            vec![
                Some("icechunk/9 (array=a)".to_string()),
                Some(icechunk_types::user_agent_product().to_string()),
            ]
        );
    }

    #[icechunk_macros::tokio_test]
    async fn user_agent_option_is_kept_as_prefix() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let service = AttributedHttpService {
            inner: HttpClient::new(Recording(Arc::clone(&seen))),
            user_prefix: Some("myapp/2".to_string()),
        };
        service.call(request(Some("icechunk/9 (array=a)"))).await.unwrap();
        service.call(request(None)).await.unwrap();
        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            seen,
            vec![
                Some("myapp/2 icechunk/9 (array=a)".to_string()),
                Some(format!("myapp/2 {}", icechunk_types::user_agent_product())),
            ]
        );
    }

    #[test]
    fn connector_reads_the_user_agent_option() {
        let options =
            ClientOptions::new().with_config(ClientConfigKey::UserAgent, "myapp/2");
        assert_eq!(
            options.get_config_value(&ClientConfigKey::UserAgent).as_deref(),
            Some("myapp/2")
        );
        assert_eq!(
            ClientOptions::new().get_config_value(&ClientConfigKey::UserAgent),
            None
        );
    }

    const TEST_CA: &[u8] = include_bytes!("../../icechunk-python/tests/data/tls/ca.pem");

    #[test]
    fn roots_replace_system_certificates() {
        let options =
            ClientOptions::new().with_config(ClientConfigKey::UserAgent, "myapp/2");
        let opts = client_options_with_roots(&options, TEST_CA).unwrap();
        let value = |key| opts.get_config_value(&key);
        assert_eq!(value(ClientConfigKey::NoSystemCertificates).as_deref(), Some("true"));
        assert_eq!(value(ClientConfigKey::UserAgent).as_deref(), Some("myapp/2"));
        assert!(AttributedHttpConnector::default().connect(&opts).is_ok());
    }
}
