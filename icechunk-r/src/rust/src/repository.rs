//! Repository: open/create, branches, tags, ancestry, and session construction.

use std::sync::Arc;

use extendr_api::prelude::*;
use futures::TryStreamExt as _;
use icechunk::{
    Repository, RepositoryConfig, config::CompressionConfig, format::SnapshotId,
    repository::VersionInfo,
};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::{
    error::{IcError, IcResult, guard},
    handle::{self, HandleKind},
    runtime::{block_on, block_on_to_completion},
    session::SessionHandle,
    storage::StorageHandle,
};

#[derive(Clone)]
pub struct RepositoryHandle {
    pub repo: Arc<Repository>,
    // Keep the storage alive for as long as the repository is (the repository holds its own
    // reference too; this one makes the ownership explicit and survives storage$close()).
    pub _storage: StorageHandle,
}

impl HandleKind for RepositoryHandle {
    const NAME: &'static str = "repository";
}

/// The repository settings this binding exposes, as R sees them (`repository_config()`).
#[derive(Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigSpec {
    inline_chunk_threshold_bytes: Option<u16>,
    get_partial_values_concurrency: Option<u16>,
    max_concurrent_requests: Option<u16>,
    compression_level: Option<u8>,
}

impl ConfigSpec {
    fn into_core(self) -> RepositoryConfig {
        RepositoryConfig {
            inline_chunk_threshold_bytes: self.inline_chunk_threshold_bytes,
            get_partial_values_concurrency: self.get_partial_values_concurrency,
            max_concurrent_requests: self.max_concurrent_requests,
            compression: self.compression_level.map(|level| CompressionConfig {
                level: Some(level),
                ..CompressionConfig::default()
            }),
            ..RepositoryConfig::default()
        }
    }

    fn from_core(config: &RepositoryConfig) -> Self {
        ConfigSpec {
            inline_chunk_threshold_bytes: config.inline_chunk_threshold_bytes,
            get_partial_values_concurrency: config.get_partial_values_concurrency,
            max_concurrent_requests: config.max_concurrent_requests,
            compression_level: config.compression.as_ref().and_then(|c| c.level),
        }
    }
}

fn parse_config(config_json: &str) -> IcResult<Option<RepositoryConfig>> {
    if config_json.is_empty() {
        return Ok(None);
    }
    let spec: ConfigSpec = serde_json::from_str(config_json)
        .map_err(|e| IcError::invalid_json("repository config", e))?;
    Ok(Some(spec.into_core()))
}

pub fn parse_snapshot_id(id: &str) -> IcResult<SnapshotId> {
    SnapshotId::try_from(id).map_err(|e| {
        IcError::invalid_input(
            "invalid-snapshot-id",
            format!("invalid snapshot id {id:?}: {e}"),
        )
    })
}

/// Build a `VersionInfo` from the R arguments. `kind` is one of `branch`, `tag`, `snapshot`;
/// `as_of`, when not empty, is an RFC 3339 timestamp applied to a branch.
pub fn version_info(kind: &str, value: &str, as_of: &str) -> IcResult<VersionInfo> {
    match (kind, as_of.is_empty()) {
        ("branch", true) => Ok(VersionInfo::BranchTipRef(value.to_string())),
        ("branch", false) => {
            let at = chrono::DateTime::parse_from_rfc3339(as_of)
                .map_err(|e| {
                    IcError::invalid_input(
                        "invalid-argument",
                        format!("invalid as_of timestamp {as_of:?}: {e}"),
                    )
                })?
                .with_timezone(&chrono::Utc);
            Ok(VersionInfo::AsOf { branch: value.to_string(), at })
        }
        ("tag", true) => Ok(VersionInfo::TagRef(value.to_string())),
        ("snapshot", true) => Ok(VersionInfo::SnapshotId(parse_snapshot_id(value)?)),
        (_, false) => Err(IcError::invalid_input(
            "invalid-argument",
            "as_of can only be combined with a branch",
        )),
        (other, _) => Err(IcError::invalid_input(
            "invalid-argument",
            format!("unknown version kind {other:?}"),
        )),
    }
}

fn wrap(repo: Repository, storage: StorageHandle) -> Robj {
    handle::new_handle(RepositoryHandle { repo: Arc::new(repo), _storage: storage })
}

#[extendr]
fn ic_repo_create(storage: Robj, config_json: &str) -> Robj {
    guard(|| {
        let st = handle::get::<StorageHandle>(&storage)?;
        let mut builder = Repository::create(Arc::clone(&st.0));
        if let Some(cfg) = parse_config(config_json)? {
            builder = builder.config(cfg);
        }
        let repo = block_on_to_completion(builder.execute())??;
        Ok(wrap(repo, st))
    })
}

#[extendr]
fn ic_repo_open(storage: Robj, config_json: &str) -> Robj {
    guard(|| {
        let st = handle::get::<StorageHandle>(&storage)?;
        let mut builder = Repository::open(Arc::clone(&st.0));
        if let Some(cfg) = parse_config(config_json)? {
            builder = builder.config(cfg);
        }
        let repo = block_on(builder.execute())??;
        Ok(wrap(repo, st))
    })
}

#[extendr]
fn ic_repo_open_or_create(storage: Robj, config_json: &str) -> Robj {
    guard(|| {
        let st = handle::get::<StorageHandle>(&storage)?;
        let mut builder = Repository::open_or_create(Arc::clone(&st.0));
        if let Some(cfg) = parse_config(config_json)? {
            builder = builder.config(cfg);
        }
        let repo = block_on_to_completion(builder.execute())??;
        Ok(wrap(repo, st))
    })
}

#[extendr]
fn ic_repo_exists(storage: Robj) -> Robj {
    guard(|| {
        let st = handle::get::<StorageHandle>(&storage)?;
        let exists = block_on(Repository::exists(Arc::clone(&st.0), None))??;
        Ok(exists.into())
    })
}

/// The repository settings exposed by `repository_config()`, as JSON.
/// @noRd
#[extendr]
fn ic_repo_config(repo: Robj) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        Ok(serde_json::to_string(&ConfigSpec::from_core(r.repo.config()))?.into())
    })
}

#[extendr]
fn ic_repo_list_branches(repo: Robj) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let branches = block_on(r.repo.list_branches())??;
        Ok(branches.into_iter().collect::<Vec<_>>().into())
    })
}

#[extendr]
fn ic_repo_lookup_branch(repo: Robj, branch: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let id = block_on(r.repo.lookup_branch(branch))??;
        Ok(id.to_string().into())
    })
}

#[extendr]
fn ic_repo_create_branch(repo: Robj, branch: &str, snapshot_id: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let id = parse_snapshot_id(snapshot_id)?;
        block_on_to_completion(r.repo.create_branch(branch, &id))??;
        Ok(().into())
    })
}

/// Point `branch` at `snapshot_id`; with `from_snapshot_id` (not ""), only if the branch is
/// still at that snapshot.
/// @noRd
#[extendr]
fn ic_repo_reset_branch(
    repo: Robj,
    branch: &str,
    snapshot_id: &str,
    from_snapshot_id: &str,
) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let to = parse_snapshot_id(snapshot_id)?;
        let from = match from_snapshot_id {
            "" => None,
            id => Some(parse_snapshot_id(id)?),
        };
        block_on_to_completion(r.repo.reset_branch(branch, &to, from.as_ref()))??;
        Ok(().into())
    })
}

#[extendr]
fn ic_repo_delete_branch(repo: Robj, branch: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        block_on_to_completion(r.repo.delete_branch(branch))??;
        Ok(().into())
    })
}

#[extendr]
fn ic_repo_list_tags(repo: Robj) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let tags = block_on(r.repo.list_tags())??;
        Ok(tags.into_iter().collect::<Vec<_>>().into())
    })
}

#[extendr]
fn ic_repo_lookup_tag(repo: Robj, tag: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let id = block_on(r.repo.lookup_tag(tag))??;
        Ok(id.to_string().into())
    })
}

#[extendr]
fn ic_repo_create_tag(repo: Robj, tag: &str, snapshot_id: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let id = parse_snapshot_id(snapshot_id)?;
        block_on_to_completion(r.repo.create_tag(tag, &id))??;
        Ok(().into())
    })
}

#[extendr]
fn ic_repo_delete_tag(repo: Robj, tag: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        block_on_to_completion(r.repo.delete_tag(tag))??;
        Ok(().into())
    })
}

/// Ancestry as a list of equal-length columns; R turns it into a data.frame.
/// `parent_id` is "" for the root; `written_at` is seconds since the epoch (UTC);
/// `metadata` is one JSON object string per snapshot.
/// @noRd
#[extendr]
fn ic_repo_ancestry(repo: Robj, kind: &str, value: &str, as_of: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let version = version_info(kind, value, as_of)?;
        let infos = block_on(async {
            let stream = r.repo.ancestry(&version).await?;
            stream.try_collect::<Vec<_>>().await
        })??;
        let mut id = Vec::with_capacity(infos.len());
        let mut parent_id = Vec::with_capacity(infos.len());
        let mut message = Vec::with_capacity(infos.len());
        let mut written_at = Vec::with_capacity(infos.len());
        let mut metadata = Vec::with_capacity(infos.len());
        for info in infos {
            id.push(info.id.to_string());
            parent_id.push(info.parent_id.map(|p| p.to_string()).unwrap_or_default());
            message.push(info.message);
            written_at.push(info.flushed_at.timestamp_micros() as f64 / 1e6);
            metadata.push(
                serde_json::to_string(&info.metadata).unwrap_or_else(|_| "{}".into()),
            );
        }
        Ok(list!(
            id = id,
            parent_id = parent_id,
            message = message,
            written_at = written_at,
            metadata = metadata
        )
        .into())
    })
}

#[extendr]
fn ic_repo_readonly_session(repo: Robj, kind: &str, value: &str, as_of: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let version = version_info(kind, value, as_of)?;
        let session = block_on(r.repo.readonly_session(&version))??;
        Ok(handle::new_handle(SessionHandle {
            session: Arc::new(RwLock::new(session)),
            _repo: r,
        }))
    })
}

#[extendr]
fn ic_repo_writable_session(repo: Robj, branch: &str) -> Robj {
    guard(|| {
        let r = handle::get::<RepositoryHandle>(&repo)?;
        let session = block_on(r.repo.writable_session(branch))??;
        Ok(handle::new_handle(SessionHandle {
            session: Arc::new(RwLock::new(session)),
            _repo: r,
        }))
    })
}

#[extendr]
fn ic_repo_close(repo: Robj) -> Robj {
    guard(|| handle::close::<RepositoryHandle>(&repo).map(|_| ().into()))
}

#[extendr]
fn ic_repo_is_open(repo: Robj) -> bool {
    handle::is_open::<RepositoryHandle>(&repo)
}

extendr_module! {
    mod repository;
    fn ic_repo_create;
    fn ic_repo_open;
    fn ic_repo_open_or_create;
    fn ic_repo_exists;
    fn ic_repo_config;
    fn ic_repo_list_branches;
    fn ic_repo_lookup_branch;
    fn ic_repo_create_branch;
    fn ic_repo_reset_branch;
    fn ic_repo_delete_branch;
    fn ic_repo_list_tags;
    fn ic_repo_lookup_tag;
    fn ic_repo_create_tag;
    fn ic_repo_delete_tag;
    fn ic_repo_ancestry;
    fn ic_repo_readonly_session;
    fn ic_repo_writable_session;
    fn ic_repo_close;
    fn ic_repo_is_open;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_info_variants() {
        assert!(
            matches!(version_info("branch", "main", "").unwrap(), VersionInfo::BranchTipRef(b) if b == "main")
        );
        assert!(matches!(version_info("tag", "v1", "").unwrap(), VersionInfo::TagRef(_)));
        assert!(matches!(
            version_info("branch", "main", "2026-01-01T00:00:00Z").unwrap(),
            VersionInfo::AsOf { .. }
        ));
        assert!(version_info("tag", "v1", "2026-01-01T00:00:00Z").is_err());
        assert!(version_info("snapshot", "not-an-id", "").is_err());
        assert!(version_info("bogus", "x", "").is_err());
    }

    #[test]
    fn config_round_trips() {
        assert!(parse_config("").unwrap().is_none());
        let json = r#"{"inline_chunk_threshold_bytes":64,"get_partial_values_concurrency":3,
            "max_concurrent_requests":10,"compression_level":5}"#;
        let cfg = parse_config(json).unwrap().unwrap();
        assert_eq!(cfg.inline_chunk_threshold_bytes, Some(64));
        assert_eq!(cfg.compression.as_ref().and_then(|c| c.level), Some(5));
        let back = ConfigSpec::from_core(&cfg);
        assert_eq!(back, serde_json::from_str::<ConfigSpec>(json).unwrap());
        assert_eq!(
            ConfigSpec::from_core(&RepositoryConfig::default()),
            ConfigSpec::default()
        );
        assert!(parse_config("{not json").is_err());
        assert!(parse_config(r#"{"caching":{}}"#).is_err());
    }
}
