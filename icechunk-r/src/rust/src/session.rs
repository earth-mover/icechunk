//! Sessions: read-only or writable views of a repository, with commit.

use std::sync::Arc;

use extendr_api::prelude::*;
use icechunk::{Store, format::snapshot::SnapshotProperties, session::Session};
use tokio::sync::RwLock;

use crate::{
    error::{IcError, IcResult, guard},
    handle::{self, HandleKind},
    repository::RepositoryHandle,
    runtime::{block_on, block_on_to_completion},
    store::StoreHandle,
};

#[derive(Clone)]
pub struct SessionHandle {
    pub session: Arc<RwLock<Session>>,
    // A session keeps its repository alive, so repo$close() does not break open sessions.
    pub _repo: RepositoryHandle,
}

impl HandleKind for SessionHandle {
    const NAME: &'static str = "session";
}

fn parse_properties(json: &str) -> IcResult<SnapshotProperties> {
    if json.is_empty() {
        return Ok(SnapshotProperties::default());
    }
    serde_json::from_str(json).map_err(|e| IcError::invalid_json("commit metadata", e))
}

/// read_only, branch ("" when detached), snapshot_id, has_uncommitted_changes.
/// @noRd
#[extendr]
fn ic_session_info(session: Robj) -> Robj {
    guard(|| {
        let s = handle::get::<SessionHandle>(&session)?;
        let (read_only, branch, snapshot_id, dirty) = block_on(async {
            let s = s.session.read().await;
            (
                s.read_only(),
                s.branch().unwrap_or_default().to_string(),
                s.snapshot_id().to_string(),
                s.has_uncommitted_changes(),
            )
        })?;
        Ok(list!(
            read_only = read_only,
            branch = branch,
            snapshot_id = snapshot_id,
            has_uncommitted_changes = dirty
        )
        .into())
    })
}

/// Commit and return the new snapshot id. `metadata_json` is a JSON object or "".
/// @noRd
#[extendr]
fn ic_session_commit(
    session: Robj,
    message: &str,
    metadata_json: &str,
    allow_empty: bool,
) -> Robj {
    guard(|| {
        let s = handle::get::<SessionHandle>(&session)?;
        let properties = parse_properties(metadata_json)?;
        let id = block_on_to_completion(async {
            let mut guard = s.session.write().await;
            guard
                .commit(message)
                .properties(properties)
                .allow_empty(allow_empty)
                .execute()
                .await
        })??;
        Ok(id.to_string().into())
    })
}

#[extendr]
fn ic_session_discard_changes(session: Robj) -> Robj {
    guard(|| {
        let s = handle::get::<SessionHandle>(&session)?;
        block_on_to_completion(async { s.session.write().await.discard_changes() })??;
        Ok(().into())
    })
}

/// A key/value store sharing this session (and its lock).
/// @noRd
#[extendr]
fn ic_session_store(session: Robj) -> Robj {
    guard(|| {
        let s = handle::get::<SessionHandle>(&session)?;
        let store = block_on(Store::from_session(Arc::clone(&s.session)))?;
        Ok(handle::new_handle(StoreHandle { store, _session: s }))
    })
}

#[extendr]
fn ic_session_close(session: Robj) -> Robj {
    guard(|| handle::close::<SessionHandle>(&session).map(|_| ().into()))
}

#[extendr]
fn ic_session_is_open(session: Robj) -> bool {
    handle::is_open::<SessionHandle>(&session)
}

extendr_module! {
    mod session;
    fn ic_session_info;
    fn ic_session_commit;
    fn ic_session_discard_changes;
    fn ic_session_store;
    fn ic_session_close;
    fn ic_session_is_open;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn properties_parse() {
        assert!(parse_properties("").unwrap().is_empty());
        let p = parse_properties(r#"{"author":"me","n":3}"#).unwrap();
        assert_eq!(p["author"], serde_json::json!("me"));
        assert!(parse_properties("[1,2]").is_err());
    }
}
