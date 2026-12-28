//! A generator of a repository with a long ops log, written outside this source
//! tree for manual checks against older releases.
#![cfg(feature = "object-store-fs")]

use std::{error::Error, path::Path};

use chrono::Utc;
use icechunk::format::format_constants::SpecVersionBin;

const DEEP_OPS_LOG_PAGE_SIZE: u16 = 50;
const DEEP_OPS_LOG_CYCLES: i8 = 100;

/// Writes, at the absolute path in `ICECHUNK_GENERATE_DEEP_OPS_LOG_FIXTURE`, a
/// repository with a long ops log split into pages of [`DEEP_OPS_LOG_PAGE_SIZE`]
/// entries, for checks against older Icechunk releases (not checked in).
///
/// The history is [`DEEP_OPS_LOG_CYCLES`] cycles of a commit, three
/// `ReadOnly`/`Online` status-change pairs, a branch created and deleted and a
/// metadata change. `group1/small_chunks` (int8, 5 chunks of 1) holds the cycle
/// number: 0 on `dev` and the tag `v0`, the last cycle on `main` and the tag `last`.
///
/// Does nothing unless the variable is set, so that `just test-integration`
/// (which runs every ignored test) writes nothing. Refuses an existing
/// directory, a relative path and a path inside this repository. Run
/// `ICECHUNK_GENERATE_DEEP_OPS_LOG_FIXTURE=<absolute path> cargo nextest run -p icechunk --test main --run-ignored only generate_deep_ops_log_fixture`.
#[icechunk_macros::tokio_test]
#[ignore = "generates a fixture outside the repository"]
async fn generate_deep_ops_log_fixture() -> Result<(), Box<dyn Error>> {
    use std::collections::BTreeMap;

    use icechunk::{
        Repository, RepositoryConfig,
        format::repo_info::{RepoAvailability, RepoStatus},
        storage::new_local_filesystem_storage,
    };

    const VAR: &str = "ICECHUNK_GENERATE_DEEP_OPS_LOG_FIXTURE";
    let Some(dir) = std::env::var_os(VAR) else {
        println!("skipped: set {VAR} to the absolute path to generate the fixture at");
        return Ok(());
    };
    let dir = Path::new(&dir);
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").canonicalize()?;
    if !dir.is_absolute() {
        return Err(format!("{VAR} must be an absolute path: {}", dir.display()).into());
    }
    if dir.starts_with(&workspace) {
        return Err(format!("{} is inside {}", dir.display(), workspace.display()).into());
    }
    if dir.exists() {
        return Err(format!("{} exists, delete it first", dir.display()).into());
    }
    if let Some(parent) = dir.parent() {
        std::fs::create_dir_all(parent)?;
    }
    #[expect(clippy::create_dir, reason = "never generates into an existing directory")]
    std::fs::create_dir(dir)?;

    let status = |availability, limited_availability_reason| RepoStatus {
        availability,
        set_at: Utc::now(),
        limited_availability_reason,
    };
    let config = RepositoryConfig {
        num_updates_per_repo_info_file: Some(DEEP_OPS_LOG_PAGE_SIZE),
        ..Default::default()
    };
    let repo = Repository::create(new_local_filesystem_storage(dir).await?)
        .spec_version(SpecVersionBin::V2)
        .config(config)
        .execute()
        .await?;
    let mut tip = None;
    for cycle in 0..DEEP_OPS_LOG_CYCLES {
        let snapshot = commit_cycle(&repo, cycle).await?;
        if cycle == 0 {
            repo.create_branch("dev", &snapshot).await?;
            repo.create_tag("v0", &snapshot).await?;
        }
        for step in 0..3 {
            let reason = format!("deep-ops-log cycle {cycle} step {step}");
            repo.set_status(&status(RepoAvailability::ReadOnly, Some(reason))).await?;
            repo.set_status(&status(RepoAvailability::Online, None)).await?;
            match step {
                0 => {
                    repo.create_branch("scratch", &snapshot).await?;
                    repo.delete_branch("scratch").await?;
                }
                1 => {
                    let metadata = BTreeMap::from([("cycle".to_string(), cycle.into())]);
                    repo.set_metadata(&metadata).await?;
                }
                _ => {}
            }
        }
        tip = Some(snapshot);
    }
    repo.create_tag("last", &tip.ok_or("no cycles")?).await?;
    Ok(())
}

/// Commits `cycle` into every element of `group1/small_chunks` on `main`,
/// creating the hierarchy in cycle 0.
async fn commit_cycle(
    repo: &icechunk::Repository,
    cycle: i8,
) -> Result<icechunk::format::SnapshotId, Box<dyn Error>> {
    use std::sync::Arc;

    use bytes::Bytes;
    use icechunk::Store;
    use tokio::sync::RwLock;

    let session = Arc::new(RwLock::new(repo.writable_session("main").await?));
    let store = Store::from_session(Arc::clone(&session)).await;
    if cycle == 0 {
        let group = Bytes::from_static(br#"{"zarr_format":3,"node_type":"group"}"#);
        store.set("zarr.json", group.clone()).await?;
        store.set("group1/zarr.json", group).await?;
        store
            .set(
                "group1/small_chunks/zarr.json",
                Bytes::from_static(
                    br#"{"zarr_format":3,"node_type":"array","shape":[5],"data_type":"int8","chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1]}},"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}"#,
                ),
            )
            .await?;
    }
    for index in 0..5 {
        store
            .set(
                &format!("group1/small_chunks/c/{index}"),
                Bytes::from(cycle.to_le_bytes().to_vec()),
            )
            .await?;
    }
    let message = format!("deep-ops-log cycle {cycle}");
    Ok(session.write().await.commit(message).execute().await?)
}
