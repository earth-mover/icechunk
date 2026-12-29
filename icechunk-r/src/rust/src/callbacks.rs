//! Credentials that refresh themselves through R callbacks.
//!
//! icechunk asks for fresh credentials by calling `S3CredentialsFetcher::get()` or
//! `GcsCredentialsFetcher::get()`, usually on a Tokio worker thread. Worker threads must never
//! call into R, so the fetchers here do not hold the R function. Instead:
//!
//! 1. An R function is registered on the R thread (`ic_callback_register`) and stored in a
//!    thread-local map on that thread, keyed by a numeric id. Only the id leaves the R thread.
//! 2. A fetcher holds the id. `get()` queues a request and awaits a oneshot reply.
//! 3. The R thread services queued requests while it drives an icechunk call (`runtime.rs`),
//!    which wakes immediately when a request arrives. It calls the R function through the R
//!    helper `.ic_call_callback()` (`R/refresh.R`), which turns R errors into a message, and
//!    sends the reply: `list(json = <credentials JSON>)` or `list(message = <error text>)`.
//!
//! A request can only be serviced while the R thread is inside an icechunk call. One raised
//! while R is idle (for example by a task icechunk left running) waits up to 60 seconds and
//! then fails with a clear error.
//!
//! Lifetime: the registered function stays alive while any fetcher or the R-side token for its
//! id exists (reference counted in a process-global table that holds no R objects). When the
//! count reaches zero the id is queued for release, and the R thread drops the function the
//! next time it enters icechunk.

use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use extendr_api::prelude::*;
use icechunk::config::{
    GcsBearerCredential, GcsCredentialsFetcher, S3CredentialsFetcher, S3StaticCredentials,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::DeserializeOwned};
use tokio::sync::{Notify, oneshot};

use crate::{
    error::{IcError, guard},
    handle::{self, HandleKind},
};

/// How long a credentials request waits for the R thread before failing (milliseconds).
static SERVICE_TIMEOUT_MS: AtomicU64 = AtomicU64::new(60_000);

fn service_timeout() -> Duration {
    Duration::from_millis(SERVICE_TIMEOUT_MS.load(Ordering::Relaxed))
}

/// Cached credentials are reused until this long before they expire.
const EXPIRY_MARGIN: TimeDelta = TimeDelta::seconds(120);

/// A request from a fetcher to the R thread.
struct Request {
    id: u64,
    reply: oneshot::Sender<Result<String, String>>,
}

#[derive(Default)]
struct Bridge {
    requests: Mutex<VecDeque<Request>>,
    releases: Mutex<Vec<u64>>,
    refcounts: Mutex<HashMap<u64, usize>>,
    notify: Notify,
}

fn bridge() -> &'static Bridge {
    static BRIDGE: OnceLock<Bridge> = OnceLock::new();
    BRIDGE.get_or_init(Bridge::default)
}

/// No code panics while holding these locks, so a poisoned lock still holds valid data.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Wakes `runtime::block_on` when a request is queued.
pub fn notifier() -> &'static Notify {
    &bridge().notify
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

// --- R-thread side --------------------------------------------------------------------------

thread_local! {
    /// Registered R functions, by id. Only ever touched on the R thread.
    static FUNCTIONS: RefCell<HashMap<u64, Robj>> = RefCell::new(HashMap::new());
}

/// Turn the value returned by a registered R function into the reply for a fetcher.
fn reply_from(value: &Robj) -> Result<String, String> {
    let fields = value.as_list();
    let field = |name: &str| {
        let (_, v) = fields.as_ref()?.iter().find(|(n, _)| *n == name)?;
        v.as_str().map(String::from)
    };
    match (field("json"), field("message")) {
        (Some(json), _) => Ok(json),
        (None, Some(message)) => Err(message),
        (None, None) => {
            Err("the R credentials callback returned an invalid value".into())
        }
    }
}

fn call_r(id: u64) -> Result<String, String> {
    let Some(function) = FUNCTIONS.with(|f| f.borrow().get(&id).cloned()) else {
        return Err(format!("the R credentials callback {id} is not registered"));
    };
    // `.ic_call_callback` catches R errors; R_tryEval (inside `call`) reports anything else
    // that leaves the function, such as a jump to the top level.
    let value = eval_string("icechunk:::.ic_call_callback")
        .and_then(|runner| runner.call(pairlist!(function)))
        .map_err(|e| format!("calling the R credentials callback failed: {e}"))?;
    reply_from(&value)
}

/// Number of registered R functions.
#[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
pub fn registered_count() -> usize {
    FUNCTIONS.with(|f| f.borrow().len())
}

/// Drop the R functions that nothing uses any more.
fn release_pending() {
    let ids = std::mem::take(&mut *lock(&bridge().releases));
    FUNCTIONS.with(|f| {
        let mut f = f.borrow_mut();
        for id in ids {
            f.remove(&id);
        }
    });
}

/// Run every queued credentials request on this (the R) thread, then release unused
/// functions. Called by `runtime::block_on` between polls and at the start of every exported
/// function. Requests go first: a request queued by a fetcher that was dropped since still
/// finds its function.
pub fn service_pending() {
    loop {
        let next = lock(&bridge().requests).pop_front();
        let Some(request) = next else { break };
        // The fetcher may have given up (timed out) already; then nobody reads the reply.
        let _ = request.reply.send(call_r(request.id));
    }
    release_pending();
}

// --- Fetcher side (any thread) --------------------------------------------------------------

/// One reference to a registered R function, shared by clones of a fetcher.
#[derive(Debug)]
struct Registration {
    id: u64,
}

impl Registration {
    fn new(id: u64) -> Self {
        *lock(&bridge().refcounts).entry(id).or_insert(0) += 1;
        Self { id }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut counts = lock(&bridge().refcounts);
        if let Some(n) = counts.get_mut(&self.id) {
            *n -= 1;
            if *n == 0 {
                counts.remove(&self.id);
                lock(&bridge().releases).push(self.id);
            }
        }
    }
}

pub trait Expiring {
    fn expires_after(&self) -> Option<DateTime<Utc>>;
}

impl Expiring for S3StaticCredentials {
    fn expires_after(&self) -> Option<DateTime<Utc>> {
        self.expires_after
    }
}

impl Expiring for GcsBearerCredential {
    fn expires_after(&self) -> Option<DateTime<Utc>> {
        self.expires_after
    }
}

fn still_fresh<C: Expiring>(c: &C) -> bool {
    c.expires_after().is_none_or(|at| at > Utc::now() + EXPIRY_MARGIN)
}

/// Fetches credentials of type `C` through a registered R function, with a local cache.
///
/// `S3CredentialsFetcher` and `GcsCredentialsFetcher` are implemented for the two
/// instantiations, [`RS3CredentialsFetcher`] and [`RGcsCredentialsFetcher`].
#[derive(Debug)]
pub struct RCallbackFetcher<C> {
    registration: Arc<Registration>,
    cache: tokio::sync::Mutex<Option<C>>,
}

pub type RS3CredentialsFetcher = RCallbackFetcher<S3StaticCredentials>;
pub type RGcsCredentialsFetcher = RCallbackFetcher<GcsBearerCredential>;

impl<C> RCallbackFetcher<C>
where
    C: Expiring + Clone + DeserializeOwned + Send + Sync,
{
    pub fn new(id: u64, initial: Option<C>) -> Self {
        Self {
            registration: Arc::new(Registration::new(id)),
            cache: tokio::sync::Mutex::new(initial),
        }
    }

    async fn fetch(&self) -> Result<C, String> {
        let mut cache = self.cache.lock().await;
        if let Some(c) = cache.as_ref().filter(|c| still_fresh(*c)) {
            return Ok(c.clone());
        }
        let (tx, rx) = oneshot::channel();
        lock(&bridge().requests)
            .push_back(Request { id: self.registration.id, reply: tx });
        bridge().notify.notify_one();
        let timeout = service_timeout();
        let Ok(Ok(answer)) = tokio::time::timeout(timeout, rx).await else {
            return Err(format!(
                "the R credentials callback could not run within {}s: callbacks run only \
                 while R is inside an icechunk call",
                timeout.as_secs()
            ));
        };
        let creds: C = serde_json::from_str(&answer?).map_err(|e| {
            format!("the R credentials callback returned invalid credentials: {e}")
        })?;
        *cache = Some(creds.clone());
        Ok(creds)
    }
}

// typetag needs both traits. An R function cannot leave the R session that registered it, and
// icechunk never serialises the credentials of a storage in-process, so both just fail.
const NOT_SERIALIZABLE: &str = "credentials refreshed by an R function cannot be serialised; create the storage again";

impl<C> Serialize for RCallbackFetcher<C> {
    fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(NOT_SERIALIZABLE)) // codespell:ignore
    }
}

impl<'de, C> Deserialize<'de> for RCallbackFetcher<C> {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(NOT_SERIALIZABLE))
    }
}

#[async_trait]
#[typetag::serde(name = "icechunk_r_callback")]
impl S3CredentialsFetcher for RS3CredentialsFetcher {
    async fn get(&self) -> Result<S3StaticCredentials, String> {
        self.fetch().await
    }
}

#[async_trait]
#[typetag::serde(name = "icechunk_r_callback")]
impl GcsCredentialsFetcher for RGcsCredentialsFetcher {
    async fn get(&self) -> Result<GcsBearerCredential, String> {
        self.fetch().await
    }
}

// --- Exported functions ---------------------------------------------------------------------

/// The R-side token for a registered callback. Dropping it (when R garbage-collects the
/// credentials object) gives up the token's reference.
#[derive(Clone)]
pub struct CallbackToken {
    _registration: Arc<Registration>,
}

impl HandleKind for CallbackToken {
    const NAME: &'static str = "credentials callback";
}

/// Register an R function; returns list(id = <number>, token = <external pointer>).
/// @noRd
#[extendr]
fn ic_callback_register(fetch: Robj) -> Robj {
    guard(|| {
        if !fetch.is_function() {
            return Err(IcError::invalid_input(
                "invalid-argument",
                "`fetch` must be a function",
            ));
        }
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        FUNCTIONS.with(|f| f.borrow_mut().insert(id, fetch));
        let token = CallbackToken { _registration: Arc::new(Registration::new(id)) };
        Ok(list!(id = id as f64, token = handle::new_handle(token)).into())
    })
}

extendr_module! {
    mod callbacks;
    fn ic_callback_register;
}

/// Serialises the unit tests that service or queue credential requests.
#[cfg(test)]
pub(crate) static TEST_BRIDGE: Mutex<()> = Mutex::new(());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_without_expiry_stay_fresh() {
        let mut creds = S3StaticCredentials {
            access_key_id: "a".into(),
            secret_access_key: "s".into(),
            session_token: None,
            expires_after: None,
        };
        assert!(still_fresh(&creds));
        creds.expires_after = Some(Utc::now() + TimeDelta::seconds(60));
        assert!(!still_fresh(&creds));
        creds.expires_after = Some(Utc::now() + TimeDelta::hours(1));
        assert!(still_fresh(&creds));
    }

    #[test]
    fn registrations_are_reference_counted() {
        let a = Registration::new(1_000_001);
        let b = Registration::new(1_000_001);
        assert_eq!(lock(&bridge().refcounts)[&1_000_001], 2);
        drop(a);
        assert!(!lock(&bridge().releases).contains(&1_000_001));
        drop(b);
        assert!(lock(&bridge().releases).contains(&1_000_001));
        assert!(!lock(&bridge().refcounts).contains_key(&1_000_001));
    }

    #[test]
    fn a_request_nobody_services_times_out() {
        let _serial = lock(&TEST_BRIDGE);
        SERVICE_TIMEOUT_MS.store(50, Ordering::Relaxed);
        let f = RS3CredentialsFetcher::new(1_000_003, None);
        let err = crate::runtime::runtime().unwrap().block_on(f.get()).unwrap_err();
        SERVICE_TIMEOUT_MS.store(60_000, Ordering::Relaxed);
        assert!(err.contains("could not run within"), "{err}");
    }

    #[test]
    fn fetchers_cannot_be_serialised() {
        let f: Arc<dyn S3CredentialsFetcher> =
            Arc::new(RS3CredentialsFetcher::new(1_000_002, None));
        assert!(serde_json::to_string(&f).is_err());
        let json = r#"{"s3_credentials_fetcher_type":"icechunk_r_callback"}"#;
        let err =
            serde_json::from_str::<Arc<dyn S3CredentialsFetcher>>(json).unwrap_err();
        assert!(err.to_string().contains("cannot be serialised"), "{err}");
    }
}
