//! Toxiproxy control: one proxy in front of `RustFS` with optional latency and bandwidth toxics.

use serde_json::json;

use crate::{BoxError, cli::NetArgs, storage::TOXIPROXY_PORT};

#[path = "../../tests/common/toxiproxy.rs"]
#[expect(dead_code, reason = "only the tests remove toxics")]
mod api;

const PROXY_NAME: &str = "gc_bench";
/// `RustFS` as seen from inside the toxiproxy container.
const UPSTREAM: &str = "rustfs:9000";

pub(crate) fn enabled(net: &NetArgs) -> bool {
    net.latency_ms.is_some() || net.bandwidth_kbps.is_some()
}

/// Create (or recreate) the proxy and add the requested toxics in both directions.
pub(crate) async fn setup(net: &NetArgs) -> Result<(), BoxError> {
    let listen_suffix = format!(":{TOXIPROXY_PORT}");
    if let Ok(proxies) = api::proxies().await {
        for proxy in proxies {
            if proxy.name == PROXY_NAME || proxy.listen.ends_with(&listen_suffix) {
                api::delete_proxy(&proxy.name).await?;
            }
        }
    }
    let listen = format!("0.0.0.0:{TOXIPROXY_PORT}");
    api::create_proxy(PROXY_NAME, &listen, UPSTREAM).await?;
    for dir in ["upstream", "downstream"] {
        if let Some(latency) = net.latency_ms {
            let attributes = json!({ "latency": latency, "jitter": 0 });
            api::add_toxic(
                PROXY_NAME,
                &format!("latency-{dir}"),
                "latency",
                dir,
                attributes,
            )
            .await?;
        }
        if let Some(rate) = net.bandwidth_kbps {
            let attributes = json!({ "rate": rate });
            api::add_toxic(
                PROXY_NAME,
                &format!("bandwidth-{dir}"),
                "bandwidth",
                dir,
                attributes,
            )
            .await?;
        }
    }
    println!(
        "toxiproxy: {PROXY_NAME} (localhost:{TOXIPROXY_PORT} -> {UPSTREAM}) latency={:?}ms bandwidth={:?}KiB/s",
        net.latency_ms, net.bandwidth_kbps
    );
    Ok(())
}

/// Remove the proxy. Errors are ignored: the run already produced its report.
pub(crate) async fn teardown() {
    let _ = api::delete_proxy(PROXY_NAME).await;
}
