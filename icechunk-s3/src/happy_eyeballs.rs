//! A DNS resolver for the S3 HTTP client that puts a reachable address first.
//!
//! hyper-util's connector tries the resolved addresses of one IP family one after
//! another, with no timeout per address. When the first address is unreachable
//! (packets are dropped), the attempt hangs until the SDK connect timeout fires,
//! and the retry resolves the same order and hangs again. Its own Happy Eyeballs
//! fallback only helps when the dead addresses and a live one are in different
//! families (GH2442).
//!
//! `aws-smithy-http-client` does not let us configure the TCP connector, but it
//! does accept a DNS resolver. This one resolves the name, races TCP connections
//! to the addresses as RFC 8305 describes (families interleaved, a new attempt
//! every [`ATTEMPT_DELAY`] or as soon as one fails), and returns the address that
//! connected first, followed by the rest. hyper then connects to that address. The
//! cost is one extra TCP handshake per new pooled connection.
//!
//! If no address connects, the addresses are returned unchanged so the connector
//! reports its own error. The whole lookup runs inside the SDK connect timeout.
//!
//! With a proxy configured through the environment the resolver looks up the
//! proxy, whose port it does not know, and direct connections may be blocked, so
//! it does not race and keeps the plain lookup order.

use std::{
    fmt,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use aws_smithy_runtime_api::client::dns::{DnsFuture, ResolveDns, ResolveDnsError};
use futures::{StreamExt as _, stream::FuturesUnordered};
use tokio::net::TcpStream;

/// RFC 8305 recommends 250 ms between connection attempts.
const ATTEMPT_DELAY: Duration = Duration::from_millis(250);

#[derive(Clone)]
pub(crate) struct HappyEyeballsResolver {
    /// Port the probe connections use. The resolver only receives the host name,
    /// so this is the port of the endpoint the client talks to.
    port: u16,
    /// Off when a proxy is configured, see the module docs.
    race: bool,
    attempt_delay: Duration,
    #[cfg(test)]
    static_addrs: Option<Vec<IpAddr>>,
}

impl fmt::Debug for HappyEyeballsResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HappyEyeballsResolver")
            .field("port", &self.port)
            .field("race", &self.race)
            .finish()
    }
}

impl HappyEyeballsResolver {
    pub(crate) fn new(port: u16) -> Self {
        Self {
            port,
            race: true,
            attempt_delay: ATTEMPT_DELAY,
            #[cfg(test)]
            static_addrs: None,
        }
    }

    /// The probe port for a client with this endpoint URL: its explicit port, or
    /// the scheme's default. Real S3 (no endpoint) is HTTPS.
    pub(crate) fn for_endpoint(endpoint_url: Option<&str>) -> Self {
        let port = endpoint_url
            .and_then(|url| url.parse::<http::Uri>().ok())
            .and_then(|uri| {
                uri.port_u16().or(match uri.scheme_str() {
                    Some("http") => Some(80),
                    _ => None,
                })
            })
            .unwrap_or(443);
        Self { race: !proxy_env_set(), ..Self::new(port) }
    }

    /// A resolver that answers every name with `addrs`, for tests.
    #[cfg(test)]
    pub(crate) fn with_static_addrs(port: u16, addrs: Vec<IpAddr>) -> Self {
        Self { static_addrs: Some(addrs), ..Self::new(port) }
    }

    async fn lookup(&self, name: &str) -> Result<Vec<IpAddr>, ResolveDnsError> {
        #[cfg(test)]
        if let Some(addrs) = &self.static_addrs {
            return Ok(addrs.clone());
        }
        let addrs = tokio::net::lookup_host((name, self.port))
            .await
            .map_err(ResolveDnsError::new)?
            .map(|addr| addr.ip())
            .collect();
        Ok(addrs)
    }
}

impl ResolveDns for HappyEyeballsResolver {
    fn resolve_dns<'a>(&'a self, name: &'a str) -> DnsFuture<'a> {
        DnsFuture::new(async move {
            let addrs = interleave_families(self.lookup(name).await?);
            if !self.race || addrs.len() < 2 {
                return Ok(addrs);
            }
            let sockets: Vec<_> =
                addrs.iter().map(|ip| SocketAddr::new(*ip, self.port)).collect();
            match first_to_connect(&sockets, self.attempt_delay).await {
                Some(winner) => {
                    tracing::trace!(host = name, addr = %addrs[winner], "connected first");
                    Ok(move_to_front(addrs, winner))
                }
                None => Ok(addrs),
            }
        })
    }
}

/// Whether any variable `aws_smithy_http_client::proxy::ProxyConfig::from_env` reads is set.
fn proxy_env_set() -> bool {
    ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
        .iter()
        .any(|var| std::env::var_os(var).is_some_and(|value| !value.is_empty()))
}

/// Reorders `addrs` so the families alternate, starting with the family of the
/// first address, keeping the resolver's order within each family (RFC 8305 §4).
fn interleave_families(addrs: Vec<IpAddr>) -> Vec<IpAddr> {
    let Some(first) = addrs.first() else { return addrs };
    let first_is_v6 = first.is_ipv6();
    let (mut primary, mut secondary): (Vec<_>, Vec<_>) =
        addrs.into_iter().partition(|ip| ip.is_ipv6() == first_is_v6);
    let mut out = Vec::with_capacity(primary.len() + secondary.len());
    let mut primary = primary.drain(..);
    let mut secondary = secondary.drain(..);
    loop {
        match (primary.next(), secondary.next()) {
            (None, None) => return out,
            (a, b) => out.extend(a.into_iter().chain(b)),
        }
    }
}

fn move_to_front(mut addrs: Vec<IpAddr>, index: usize) -> Vec<IpAddr> {
    let winner = addrs.remove(index);
    addrs.insert(0, winner);
    addrs
}

/// Races TCP connections to `addrs` in order, starting the next attempt when the
/// previous one fails or `delay` passes, and returns the index of the first
/// address that connects. `None` when every attempt fails.
async fn first_to_connect(addrs: &[SocketAddr], delay: Duration) -> Option<usize> {
    let mut pending = FuturesUnordered::new();
    let mut next = 0;
    loop {
        if let Some(addr) = addrs.get(next) {
            let (index, addr) = (next, *addr);
            pending.push(async move { (index, TcpStream::connect(addr).await) });
            next += 1;
        }
        if pending.is_empty() {
            return None;
        }
        // Wait for an attempt to finish, or for the delay if more addresses remain.
        let wait = tokio::time::sleep(delay);
        tokio::select! {
            Some((index, result)) = pending.next() => match result {
                Ok(_) => return Some(index),
                Err(err) => tracing::trace!(addr = %addrs[index], %err, "connect failed"),
            },
            () = wait, if next < addrs.len() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::{Ipv4Addr, Ipv6Addr},
        time::Instant,
    };

    use icechunk_macros::tokio_test;
    use tokio::net::TcpListener;

    use super::*;

    /// RFC 5737 TEST-NET-1: never assigned, so with a default route the SYN is
    /// dropped and the connect hangs, like the dead S3 addresses in GH2442.
    const BLACKHOLE: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
    const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    #[test]
    fn interleaves_starting_with_first_family() {
        let v4 = |n| IpAddr::V4(Ipv4Addr::new(10, 0, 0, n));
        let v6 = |n| IpAddr::V6(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, n));
        assert_eq!(
            interleave_families(vec![v6(1), v6(2), v6(3), v4(1), v4(2)]),
            vec![v6(1), v4(1), v6(2), v4(2), v6(3)]
        );
        assert_eq!(interleave_families(vec![v4(1), v4(2)]), vec![v4(1), v4(2)]);
        assert_eq!(interleave_families(vec![]), Vec::<IpAddr>::new());
    }

    #[tokio_test]
    async fn live_address_moves_ahead_of_unreachable_ones() {
        let listener = TcpListener::bind((LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let resolver = HappyEyeballsResolver::with_static_addrs(
            port,
            vec![BLACKHOLE, IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2)), LOCALHOST],
        );
        let start = Instant::now();
        let addrs = resolver.resolve_dns("example.invalid").await.unwrap();
        assert_eq!(addrs[0], LOCALHOST);
        assert_eq!(addrs.len(), 3);
        // Two staggered attempts before localhost, not a hang on the blackhole.
        assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    }

    #[tokio_test]
    async fn refused_attempt_starts_the_next_one_at_once() {
        // The listener is dropped at once, so the port refuses connections.
        let closed =
            TcpListener::bind((LOCALHOST, 0)).await.unwrap().local_addr().unwrap();
        let live_listener = TcpListener::bind((LOCALHOST, 0)).await.unwrap();
        let live = live_listener.local_addr().unwrap();
        let start = Instant::now();
        let winner = first_to_connect(&[closed, live], Duration::from_secs(30)).await;
        assert_eq!(winner, Some(1));
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio_test]
    async fn all_failing_keeps_resolver_order() {
        let closed =
            TcpListener::bind((LOCALHOST, 0)).await.unwrap().local_addr().unwrap();
        let resolver = HappyEyeballsResolver::with_static_addrs(
            closed.port(),
            vec![LOCALHOST, IpAddr::V6(Ipv6Addr::LOCALHOST)],
        );
        // Nothing listens on the port (the listener above is dropped), so both refuse.
        let addrs = resolver.resolve_dns("example.invalid").await.unwrap();
        assert_eq!(addrs, vec![LOCALHOST, IpAddr::V6(Ipv6Addr::LOCALHOST)]);
    }

    #[test]
    fn probe_port_follows_endpoint() {
        assert_eq!(HappyEyeballsResolver::for_endpoint(None).port, 443);
        assert_eq!(
            HappyEyeballsResolver::for_endpoint(Some("https://s3.echo.stfc.ac.uk")).port,
            443
        );
        assert_eq!(
            HappyEyeballsResolver::for_endpoint(Some("http://localhost:9000")).port,
            9000
        );
        assert_eq!(HappyEyeballsResolver::for_endpoint(Some("http://minio")).port, 80);
    }
}
