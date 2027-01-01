//! Bounded S3-FIFO client cache shared across storage backends.

use std::{convert::Infallible, fmt, future::Future, sync::Arc};

use quick_cache::sync::{Cache, GuardResult};

use crate::ClientSettingsKey;

const MAX_CACHED_CLIENTS: usize = 16;

/// Bounded cache of transport clients keyed by [`ClientSettingsKey`].
///
/// Backed by `quick_cache::sync::Cache` (S3-FIFO eviction + singleflight guard)
/// so cold misses never stampede, failed initializers never poison a slot,
/// and frequently reused configurations stay resident across occasional overrides.
pub struct ClientCache<V: ?Sized> {
    cache: Cache<ClientSettingsKey, Arc<V>>,
}

impl<V: ?Sized> fmt::Debug for ClientCache<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientCache")
            .field("len", &self.cache.len())
            .field("capacity", &MAX_CACHED_CLIENTS)
            .finish()
    }
}

impl<V: ?Sized> Default for ClientCache<V> {
    fn default() -> Self {
        Self { cache: Cache::new(MAX_CACHED_CLIENTS) }
    }
}

impl<V: ?Sized> ClientCache<V> {
    #[must_use]
    pub fn len(&self) -> usize {
        self.cache.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cache.len() == 0
    }

    /// Look up `key` or run synchronous fallible `init` with singleflight coordination.
    ///
    /// Callers must only use this when `init` is fast and non-blocking (no I/O or
    /// waits). Use [`Self::get_or_try_init_async`] whenever `init` performs I/O
    /// or certificate loading.
    pub fn get_or_try_insert_with<E, F>(
        &self,
        key: &ClientSettingsKey,
        init: F,
    ) -> Result<Arc<V>, E>
    where
        F: FnOnce() -> Result<Arc<V>, E>,
    {
        match self.cache.get_value_or_guard(key, None) {
            GuardResult::Value(client) => Ok(client),
            GuardResult::Guard(guard) => {
                tracing::debug!(?key, "client cache miss; building storage client");
                let client = init()?;
                let _fail_is_ok = guard.insert(Arc::clone(&client));
                Ok(client)
            }
            // `get_value_or_guard` called with `timeout = None`; fall back cleanly without `panic!`.
            GuardResult::Timeout => init(),
        }
    }

    /// Look up `key` or run synchronous infallible `init` with singleflight coordination.
    pub fn get_or_insert_with<F>(&self, key: &ClientSettingsKey, init: F) -> Arc<V>
    where
        F: FnOnce() -> Arc<V>,
    {
        match self.get_or_try_insert_with::<Infallible, _>(key, || Ok(init())) {
            Ok(client) => client,
            Err(never) => match never {},
        }
    }

    /// Look up `key` or run async fallible `init` without parking executor worker threads.
    pub async fn get_or_try_init_async<E, Fut, F>(
        &self,
        key: &ClientSettingsKey,
        init: F,
    ) -> Result<Arc<V>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Arc<V>, E>>,
    {
        match self.cache.get_value_or_guard_async(key).await {
            Ok(client) => Ok(client),
            Err(guard) => {
                tracing::debug!(?key, "client cache miss; building storage client");
                let client = init().await?;
                let _fail_is_ok = guard.insert(Arc::clone(&client));
                Ok(client)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::{Settings, TimeoutSettings};

    fn key_with_op_timeout(ms: Option<u32>) -> ClientSettingsKey {
        let settings = Settings {
            timeouts: Some(TimeoutSettings {
                operation_timeout_ms: ms,
                ..Default::default()
            }),
            ..Default::default()
        };
        ClientSettingsKey::from_settings(&settings)
    }

    #[test]
    fn failed_init_does_not_poison_slot() {
        let cache: ClientCache<usize> = ClientCache::default();
        let k = key_with_op_timeout(Some(100));

        assert_eq!(
            cache.get_or_try_insert_with::<&'static str, _>(&k, || Err("boom")),
            Err("boom")
        );
        assert!(cache.is_empty());

        let val = cache.get_or_try_insert_with::<&'static str, _>(&k, || Ok(Arc::new(3)));
        assert_eq!(*val.expect("retry succeeds"), 3);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn hot_default_key_survives_cold_churn_when_promoted() {
        let cache: ClientCache<usize> = ClientCache::default();
        let hot = ClientSettingsKey::from_settings(&Settings::default());

        // Access >= 2 times so S3-FIFO promotes `hot` out of the small probation queue.
        let builds = AtomicUsize::new(0);
        let a = cache.get_or_insert_with(&hot, || {
            builds.fetch_add(1, Ordering::Relaxed);
            Arc::new(999)
        });
        let b = cache.get_or_insert_with(&hot, || {
            builds.fetch_add(1, Ordering::Relaxed);
            Arc::new(999)
        });
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(builds.load(Ordering::Relaxed), 1);

        // Churn 24 cold keys (> capacity 16).
        for i in 1..=24u32 {
            let cold = key_with_op_timeout(Some(i * 100));
            let _ = cache.get_or_insert_with(&cold, || Arc::new(i as usize));
        }

        // Hot default key must remain resident without rebuilding.
        let after = cache.get_or_insert_with(&hot, || {
            builds.fetch_add(1, Ordering::Relaxed);
            Arc::new(888)
        });
        assert!(Arc::ptr_eq(&a, &after));
        assert_eq!(builds.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_async_init_singleflights() {
        let cache: Arc<ClientCache<usize>> = Arc::new(ClientCache::default());
        let k = key_with_op_timeout(Some(42));
        let builds = Arc::new(AtomicUsize::new(0));

        let mut set = tokio::task::JoinSet::new();
        for _ in 0..32 {
            let c = Arc::clone(&cache);
            let b = Arc::clone(&builds);
            set.spawn(async move {
                c.get_or_try_init_async(&k, || async {
                    tokio::task::yield_now().await;
                    let n = b.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, ()>(Arc::new(n))
                })
                .await
                .expect("init ok")
            });
        }

        let mut ptrs = Vec::new();
        while let Some(res) = set.join_next().await {
            ptrs.push(res.expect("task ok"));
        }
        assert_eq!(builds.load(Ordering::Relaxed), 1);
        for ptr in &ptrs[1..] {
            assert!(Arc::ptr_eq(&ptrs[0], ptr));
        }
    }
}
