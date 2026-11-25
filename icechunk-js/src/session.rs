use std::sync::Arc;

use icechunk::session::{Session, SessionMode};
#[cfg(not(browser))]
use napi_derive::napi;
use tokio::sync::RwLock;
#[cfg(not(browser))]
use {
    crate::config::JsRepositoryConfig, crate::errors::IntoNapiResult,
    crate::repository::JsDiffResult, crate::store::JsStore, icechunk::format::Path,
    std::ops::Deref as _,
};

#[cfg(not(browser))]
use futures::TryStreamExt;
#[cfg(not(browser))]
use {
    crate::indexes,
    icechunk::ic3::query::{QueryExpr, QueryOutput},
};

#[cfg_attr(not(browser), napi(js_name = "Session"))]
#[cfg_attr(browser, wasm_bindgen::prelude::wasm_bindgen(js_name = Session))]
pub struct JsSession(pub(crate) Arc<RwLock<Session>>);

pub(crate) fn mode_name(mode: SessionMode) -> String {
    match mode {
        SessionMode::Readonly => "readonly".to_string(),
        SessionMode::Writable => "writable".to_string(),
        SessionMode::Rearrange => "rearrange".to_string(),
    }
}

impl JsSession {
    pub fn new(session: Session) -> Self {
        JsSession(Arc::new(RwLock::new(session)))
    }

    pub fn new_from_arc(session: Arc<RwLock<Session>>) -> Self {
        JsSession(session)
    }
}

#[cfg(not(browser))]
#[napi]
impl JsSession {
    #[napi(getter)]
    pub fn read_only(&self) -> bool {
        let session = self.0.blocking_read();
        session.read_only()
    }

    #[napi(getter)]
    pub fn snapshot_id(&self) -> String {
        let session = self.0.blocking_read();
        session.snapshot_id().to_string()
    }

    #[napi(getter)]
    pub fn branch(&self) -> Option<String> {
        let session = self.0.blocking_read();
        session.branch().map(|s| s.to_string())
    }

    #[napi(getter)]
    pub fn has_uncommitted_changes(&self) -> bool {
        let session = self.0.blocking_read();
        session.has_uncommitted_changes()
    }

    #[napi(getter)]
    pub fn store(&self) -> JsStore {
        let store =
            icechunk::store::Store::from_session_and_config(Arc::clone(&self.0), 10);
        JsStore(Arc::new(store))
    }

    #[napi]
    pub async fn commit(&self, message: String) -> napi::Result<String> {
        let mut session = self.0.write().await;
        let snapshot_id = session.commit(&message).execute().await.map_napi_err()?;
        Ok(snapshot_id.to_string())
    }

    #[napi]
    pub async fn discard_changes(&self) -> napi::Result<()> {
        let mut session = self.0.write().await;
        session.discard_changes().map_napi_err()
    }

    #[napi(getter)]
    pub fn is_fork(&self) -> bool {
        self.0.blocking_read().is_fork()
    }

    #[napi(getter)]
    pub fn mode(&self) -> String {
        mode_name(self.0.blocking_read().mode())
    }

    #[napi(getter)]
    pub fn config(&self) -> JsRepositoryConfig {
        self.0.blocking_read().config().clone().into()
    }

    #[napi]
    pub async fn status(&self) -> napi::Result<JsDiffResult> {
        let session = self.0.read().await;
        let diff = session.status().await.map_napi_err()?;
        Ok(diff.into())
    }

    #[napi]
    pub async fn move_node(
        &self,
        from_path: String,
        to_path: String,
    ) -> napi::Result<()> {
        let from = Path::try_from(from_path.as_str()).map_napi_err()?;
        let to = Path::try_from(to_path.as_str()).map_napi_err()?;
        let mut session = self.0.write().await;
        session.move_node(from, to).await.map_napi_err()
    }

    #[napi]
    pub async fn get_node_id(&self, path: String) -> napi::Result<String> {
        let path = Path::try_from(path.as_str()).map_napi_err()?;
        let session = self.0.read().await;
        let node = session.get_node(&path).await.map_napi_err()?;
        Ok(node.id.to_display_string())
    }

    #[napi]
    pub async fn merge(&self, other: &JsSession) -> napi::Result<()> {
        let other_session = other.0.read().await.deref().clone();
        let mut session = self.0.write().await;
        session.merge(other_session).await.map_napi_err()
    }

    #[napi]
    pub async fn amend(&self, message: String) -> napi::Result<String> {
        let mut session = self.0.write().await;
        let snapshot_id =
            session.commit(&message).amend().execute().await.map_napi_err()?;
        Ok(snapshot_id.to_string())
    }

    #[napi]
    pub async fn flush(&self, message: String) -> napi::Result<String> {
        let mut session = self.0.write().await;
        let snapshot_id =
            session.commit(&message).anonymous().execute().await.map_napi_err()?;
        Ok(snapshot_id.to_string())
    }

    #[napi]
    pub async fn rebase(&self) -> napi::Result<()> {
        let solver = icechunk::conflicts::detector::ConflictDetector;
        let mut session = self.0.write().await;
        session.rebase(&solver).await.map_napi_err()
    }
}

#[cfg(not(browser))]
#[napi]
impl JsSession {
    /// Get all virtual chunk locations referenced by this session
    #[napi]
    pub async fn all_virtual_chunk_locations(&self) -> napi::Result<Vec<String>> {
        let session = self.0.read().await;
        let locations = session
            .all_virtual_chunk_locations()
            .await
            .map_napi_err()?
            .try_collect()
            .await
            .map_napi_err()?;
        Ok(locations)
    }
}

/// `value` as `JSON.stringify` writes it: a `Date` becomes its ISO 8601 string.
#[cfg(not(browser))]
fn stringify(env: &napi::Env, value: napi::Unknown<'_>) -> napi::Result<String> {
    use napi::bindgen_prelude::JsObjectValue as _;
    // the global `JSON` object is always there
    let json: napi::JSON<'_> = env.get_global()?.get_named_property_unchecked("JSON")?;
    json.stringify(value)
}

#[cfg(not(browser))]
fn parse_query_arg(env: &napi::Env, q: napi::Unknown<'_>) -> napi::Result<QueryExpr> {
    indexes::parse_query(&stringify(env, q)?).map_err(napi::Error::from_reason)
}

/// Indexes and queries, spec version 3 repositories only.
#[cfg(not(browser))]
#[napi]
impl JsSession {
    /// Create an index, built by the next commit.
    #[napi(
        ts_args_type = "definition: IndexDefinition",
        ts_return_type = "Promise<void>"
    )]
    pub fn create_index<'env>(
        &self,
        env: &'env napi::Env,
        definition: napi::Unknown<'_>,
    ) -> napi::Result<napi::bindgen_prelude::PromiseRaw<'env, ()>> {
        let def = stringify(env, definition).and_then(|json| {
            indexes::parse_definition(&json).map_err(napi::Error::from_reason)
        });
        let session = Arc::clone(&self.0);
        env.spawn_future(async move {
            session.write().await.create_index(def?).await.map_napi_err()
        })
    }

    /// Drop an index at the next commit.
    #[napi]
    pub async fn drop_index(&self, name: String) -> napi::Result<()> {
        self.0.write().await.drop_index(&name).await.map_napi_err()
    }

    /// Rename an index at the next commit.
    #[napi]
    pub async fn rename_index(&self, from: String, to: String) -> napi::Result<()> {
        self.0.write().await.rename_index(&from, &to).await.map_napi_err()
    }

    /// The indexes of the session's base snapshot. One this version of Icechunk
    /// doesn't understand comes back with `unsupported: true`: it can't be queried,
    /// and no commit can be made on the branch.
    #[napi(ts_return_type = "Promise<Array<ListedIndex>>")]
    pub async fn list_indexes(&self) -> napi::Result<serde_json::Value> {
        let listed = self.0.read().await.list_indexes().await.map_napi_err()?;
        listed
            .into_iter()
            .map(|(id, listing)| indexes::listing_to_js(&id.0, listing))
            .collect::<Result<Vec<_>, _>>()
            .map(serde_json::Value::Array)
            .map_err(napi::Error::from_reason)
    }

    /// The paths of the nodes matching `query`, in node-key order: a group's
    /// children, by name, come before the nodes deeper below it. The query runs
    /// against the session's base snapshot: uncommitted changes are not reflected.
    #[napi(
        ts_args_type = "query: Query, limit?: number | undefined | null",
        ts_return_type = "Promise<Array<string>>"
    )]
    pub fn query<'env>(
        &self,
        env: &'env napi::Env,
        query: napi::Unknown<'_>,
        limit: Option<u32>,
    ) -> napi::Result<napi::bindgen_prelude::PromiseRaw<'env, Vec<String>>> {
        let q = parse_query_arg(env, query);
        let session = Arc::clone(&self.0);
        env.spawn_future(async move {
            let res = session
                .read()
                .await
                .query(&q?, QueryOutput::Paths, limit.map(u64::from), None)
                .await
                .map_napi_err()?;
            indexes::query_paths(res).map_err(napi::Error::from_reason)
        })
    }

    /// The number of nodes matching `query`.
    #[napi(ts_args_type = "query: Query", ts_return_type = "Promise<number>")]
    pub fn query_count<'env>(
        &self,
        env: &'env napi::Env,
        query: napi::Unknown<'_>,
    ) -> napi::Result<napi::bindgen_prelude::PromiseRaw<'env, i64>> {
        let q = parse_query_arg(env, query);
        let session = Arc::clone(&self.0);
        env.spawn_future(async move {
            let res = session
                .read()
                .await
                .query(&q?, QueryOutput::Count, None, None)
                .await
                .map_napi_err()?;
            let n = indexes::query_count(res).map_err(napi::Error::from_reason)?;
            i64::try_from(n).map_err(|e| napi::Error::from_reason(e.to_string()))
        })
    }

    /// The path and `zarr.json` of the nodes matching `query`, in the order of
    /// `query`.
    #[napi(
        ts_args_type = "query: Query, limit?: number | undefined | null",
        ts_return_type = "Promise<Array<QueryRecord>>"
    )]
    pub fn query_records<'env>(
        &self,
        env: &'env napi::Env,
        query: napi::Unknown<'_>,
        limit: Option<u32>,
    ) -> napi::Result<napi::bindgen_prelude::PromiseRaw<'env, serde_json::Value>> {
        let q = parse_query_arg(env, query);
        let session = Arc::clone(&self.0);
        env.spawn_future(async move {
            let res = session
                .read()
                .await
                .query(&q?, QueryOutput::Records, limit.map(u64::from), None)
                .await
                .map_napi_err()?;
            indexes::query_records(res).map_err(napi::Error::from_reason)
        })
    }

    /// Statistics of the base snapshot's indexes.
    #[napi(ts_return_type = "Promise<IndexStats>")]
    pub async fn index_stats(&self) -> napi::Result<serde_json::Value> {
        let snap = self.0.read().await.snapshot_v3().await.map_napi_err()?;
        indexes::stats_to_js(&snap).map_err(napi::Error::from_reason)
    }
}
