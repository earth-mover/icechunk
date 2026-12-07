//! Toxiproxy REST API client for the tests, the benches and the `gc_bench` example.
//! API reference: <https://github.com/Shopify/toxiproxy#http-api>

use std::{collections::HashMap, fmt};

use serde::Deserialize;
use serde_json::{Value, json};

/// Toxiproxy API address that `compose.yaml` exposes.
const API_URL: &str = "http://localhost:8474";

/// A failed Toxiproxy API call. A concrete type lets `?` convert it into any boxed error.
#[derive(Debug)]
pub(crate) struct Error(String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "toxiproxy: {}", self.0)
    }
}

impl std::error::Error for Error {}

impl From<reqwest::Error> for Error {
    fn from(err: reqwest::Error) -> Self {
        Self(err.to_string())
    }
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Deserialize)]
pub(crate) struct Proxy {
    pub(crate) name: String,
    pub(crate) listen: String,
}

pub(crate) async fn create_proxy(name: &str, listen: &str, upstream: &str) -> Result<()> {
    let resp = reqwest::Client::new()
        .post(format!("{API_URL}/proxies"))
        .json(&json!({ "name": name, "listen": listen, "upstream": upstream, "enabled": true }))
        .send()
        .await?;
    check(resp, &format!("create proxy {name}")).await
}

/// Deletes the proxy and its toxics. A missing proxy is not an error.
pub(crate) async fn delete_proxy(name: &str) -> Result<()> {
    let resp =
        reqwest::Client::new().delete(format!("{API_URL}/proxies/{name}")).send().await?;
    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(());
    }
    check(resp, &format!("delete proxy {name}")).await
}

pub(crate) async fn proxies() -> Result<Vec<Proxy>> {
    let resp = reqwest::Client::new()
        .get(format!("{API_URL}/proxies"))
        .send()
        .await?
        .error_for_status()?;
    let proxies: HashMap<String, Proxy> = resp.json().await?;
    Ok(proxies.into_values().collect())
}

/// Adds a toxic with toxicity 1.0. `stream` is `upstream` or `downstream`.
/// `kind` and `attributes` use the Toxiproxy toxic names and fields.
pub(crate) async fn add_toxic(
    proxy: &str,
    name: &str,
    kind: &str,
    stream: &str,
    attributes: Value,
) -> Result<()> {
    let resp = reqwest::Client::new()
        .post(format!("{API_URL}/proxies/{proxy}/toxics"))
        .json(&json!({
            "name": name,
            "type": kind,
            "stream": stream,
            "toxicity": 1.0,
            "attributes": attributes,
        }))
        .send()
        .await?;
    check(resp, &format!("add toxic {name} to {proxy}")).await
}

pub(crate) async fn remove_toxic(proxy: &str, name: &str) -> Result<()> {
    let resp = reqwest::Client::new()
        .delete(format!("{API_URL}/proxies/{proxy}/toxics/{name}"))
        .send()
        .await?;
    check(resp, &format!("remove toxic {name} from {proxy}")).await
}

async fn check(resp: reqwest::Response, action: &str) -> Result<()> {
    let status = resp.status();
    if status.is_success() {
        return Ok(());
    }
    let text = resp.text().await?;
    Err(Error(format!("{action} failed with {status}: {text}")))
}
