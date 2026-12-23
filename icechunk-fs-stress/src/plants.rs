//! The sweep under load, in repository mode with `--gc`: before each GC the GC
//! worker plants staging files, next to `recent` and in a directory at the bottom
//! of `chunks/` and of each `catalog/` tree, and canaries next to them, then lists
//! those directories through the storage. The oracle checks the plants against
//! what the GCs did, see [`crate::oracle::plants`].

use std::{
    fs, io,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use futures::TryStreamExt as _;
use icechunk::{
    format::v3::ids::{
        CATALOG_OPS_DIR, CATALOG_ROOTS_DIR, CATALOG_SNAPSHOTS_DIR, CHUNKS_DIR,
    },
    storage::{Settings, Storage, StorageContext},
};
use rand::{Rng, RngExt as _, seq::IndexedRandom as _};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    config::GcConfig,
    recovery::{AGE, CANARY, is_staging, set_mtime},
};

/// The base name of the planted staging files.
pub const PLANT: &str = "stress-plant";

/// What one round planted and listed, as keys relative to the storage root.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plants {
    /// Staging files aged past the sweep's cutoff: the next GC must delete them.
    pub aged: Vec<String>,
    /// Staging files as young as a write in flight: no GC of the run may delete them.
    pub young: Vec<String>,
    /// Aged entries the sweep doesn't recognize: no GC may delete them.
    pub canaries: Vec<String>,
    /// The staging files that a listing of the planted directories through the
    /// storage showed, which it must never show.
    pub listed: Vec<String>,
}

/// The trees whose bottom directories get plants; `chunks/` and the catalog are
/// where a run writes most.
const TREES: [&str; 4] =
    [CHUNKS_DIR, CATALOG_ROOTS_DIR, CATALOG_SNAPSHOTS_DIR, CATALOG_OPS_DIR];

/// How old the aged plants and the canaries are made: past the sweep's 24 h floor and
/// an hour past the GC's cutoff, so that the next GC must sweep the aged plants.
pub fn aged_by(gc: &GcConfig) -> Duration {
    AGE.max(gc.margin.saturating_add(Duration::from_secs(3600)))
}

/// Plants a staging file aged by `aged_by` and a young one in the storage root
/// `storage_root` and in a random bottom directory of each existing tree of
/// [`TREES`], with a canary next to each pair below the root, then lists those
/// directories through `storage`. A plant that fails is left out, with a warning:
/// the GC worker goes on.
pub async fn plant(
    storage_root: &Path,
    storage: &(dyn Storage + Send + Sync),
    aged_by: Duration,
) -> Plants {
    let (dirs, mut plants) = plant_files(storage_root, aged_by);
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    for dir in &dirs {
        match listed_staging(storage, &ctx, dir).await {
            Ok(listed) => plants.listed.extend(listed),
            Err(err) => tracing::warn!("listing {dir} after planting: {err}"),
        }
    }
    plants
}

/// The files of [`plant`], and the directories below the root they went in.
fn plant_files(storage_root: &Path, aged_by: Duration) -> (Vec<String>, Plants) {
    let mut rng = rand::rng();
    let dirs: Vec<String> = TREES
        .iter()
        .filter_map(|tree| bottom_dir(storage_root, tree, &mut rng))
        .collect();
    let mut plants = Plants::default();
    let aged = SystemTime::now().checked_sub(aged_by).unwrap_or(SystemTime::UNIX_EPOCH);
    for dir in std::iter::once("").chain(dirs.iter().map(String::as_str)) {
        let key = |name: String| {
            if dir.is_empty() { name } else { format!("{dir}/{name}") }
        };
        let staging = || key(format!("{PLANT}.staging.{}", Uuid::new_v4()));
        plants.aged.extend(write(storage_root, staging(), Some(aged)));
        plants.young.extend(write(storage_root, staging(), None));
        if !dir.is_empty() {
            let id = Uuid::new_v4();
            // An unrecognized name, or one that looks like a staging file but isn't.
            let canary = if rng.random() {
                format!("{CANARY}.{id}")
            } else {
                format!("{CANARY}.staging.{}", id.simple())
            };
            plants.canaries.extend(write(storage_root, key(canary), Some(aged)));
        }
    }
    (dirs, plants)
}

/// `tree`, then a random subdirectory at each level while there is one, as a key
/// relative to `storage_root`; `None` if `tree` can't be listed.
fn bottom_dir(storage_root: &Path, tree: &str, rng: &mut impl Rng) -> Option<String> {
    let mut dir = tree.to_owned();
    loop {
        let subdirs: Vec<String> = fs::read_dir(storage_root.join(&dir))
            .ok()?
            .filter_map(|entry| {
                let entry = entry.ok()?;
                entry.file_type().ok()?.is_dir().then_some(entry)
            })
            .filter_map(|entry| entry.file_name().into_string().ok())
            .collect();
        match subdirs.choose(rng) {
            Some(subdir) => dir = format!("{dir}/{subdir}"),
            None => return Some(dir),
        }
    }
}

/// Creates `key` under `storage_root`, with its mtime set to `mtime` if given; the
/// key if that worked.
fn write(storage_root: &Path, key: String, mtime: Option<SystemTime>) -> Option<String> {
    let path: PathBuf = storage_root.join(&key);
    let written = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map(drop)
        .and_then(|()| mtime.map_or(Ok(()), |mtime| set_mtime(&path, mtime)));
    match written {
        Ok(()) => Some(key),
        Err(err) => {
            tracing::warn!("planting {}: {err}", path.display());
            if err.kind() != io::ErrorKind::AlreadyExists {
                // Best effort: an entry left behind is swept or ignored.
                let _ = fs::remove_file(&path);
            }
            None
        }
    }
}

/// The staging files a listing of `dir` through `storage` shows, as keys.
async fn listed_staging(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    dir: &str,
) -> anyhow::Result<Vec<String>> {
    let listed: Vec<_> = storage.list_objects(ctx, dir).await?.try_collect().await?;
    Ok(listed
        .into_iter()
        .filter(|info| is_staging(info.id.rsplit('/').next().unwrap_or_default()))
        .map(|info| format!("{dir}/{}", info.id))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Sabotage,
        faults::FaultHooks,
        log::LogWriter,
        recovery::sweep,
        repo_mode::{open_repo, tests::repo_root},
    };
    use icechunk_fs::fault_injection::ProtocolHooks;
    use std::sync::Arc;

    fn age(storage_root: &Path, key: &str) -> Duration {
        let path = storage_root.join(key);
        fs::metadata(path).unwrap().modified().unwrap().elapsed().unwrap()
    }

    #[test]
    fn aged_plants_are_older_than_the_gc_cutoff_and_the_sweep_floor() {
        let gc = |margin_h: u64| GcConfig {
            every: Duration::from_secs(5),
            margin: Duration::from_secs(margin_h * 3600),
        };
        assert_eq!(aged_by(&gc(0)), AGE);
        assert_eq!(aged_by(&gc(24)), AGE);
        assert_eq!(aged_by(&gc(30)), Duration::from_secs(31 * 3600));

        let dir = tempfile::tempdir().unwrap();
        let (_, plants) = plant_files(dir.path(), aged_by(&gc(30)));
        assert_eq!(plants.aged.len(), 1);
        assert!(age(dir.path(), &plants.aged[0]) >= Duration::from_secs(31 * 3600));
        assert!(age(dir.path(), &plants.young[0]) < Duration::from_secs(3600));
    }

    #[tokio::test]
    async fn plants_go_next_to_recent_and_at_the_bottom_of_each_tree() {
        let (_dir, root, config) = repo_root().await;
        let repo = open_repo(&root, &config, None).await.unwrap();
        let storage_root = root.storage();

        let plants =
            plant(&storage_root, repo.asset_manager().storage().as_ref(), AGE).await;

        assert_eq!(plants.listed, Vec::<String>::new());
        let at_top =
            |keys: &[String]| keys.iter().filter(|key| !key.contains('/')).count();
        assert_eq!(at_top(&plants.aged), 1, "{plants:?}");
        assert_eq!(at_top(&plants.young), 1, "{plants:?}");
        assert_eq!(at_top(&plants.canaries), 0, "{plants:?}");
        assert_eq!(plants.aged.len(), plants.young.len());
        assert_eq!(plants.canaries.len() + 1, plants.aged.len());
        assert!(
            plants
                .aged
                .iter()
                .any(|key| key.starts_with(&format!("{CATALOG_ROOTS_DIR}/"))),
            "{plants:?}"
        );
        for key in plants.aged.iter().chain(&plants.canaries) {
            assert!(age(&storage_root, key) >= AGE, "{key}");
        }
        for key in &plants.young {
            assert!(age(&storage_root, key) < AGE, "{key}");
        }
        for key in plants.aged.iter().chain(&plants.young) {
            assert!(is_staging(key.rsplit('/').next().unwrap()), "{key}");
        }
        for key in &plants.canaries {
            assert!(!is_staging(key.rsplit('/').next().unwrap()), "{key}");
        }
    }

    #[tokio::test]
    async fn a_listing_that_shows_staging_files_is_recorded() {
        let (dir, root, config) = repo_root().await;
        let log = Arc::new(LogWriter::create(&dir.path().join("h.gc.0.log")).unwrap());
        let hooks: Arc<dyn ProtocolHooks> =
            Arc::new(FaultHooks::sabotage_only(Some(Sabotage::ListingShowsStaging), log));
        let repo = open_repo(&root, &config, Some(hooks)).await.unwrap();

        let plants =
            plant(&root.storage(), repo.asset_manager().storage().as_ref(), AGE).await;

        assert!(!plants.listed.is_empty(), "{plants:?}");
        for key in &plants.listed {
            assert!(
                plants.aged.contains(key) || plants.young.contains(key),
                "{key}: {plants:?}"
            );
        }
    }

    #[tokio::test]
    async fn the_sweep_deletes_the_aged_plants_only() {
        let (_dir, root, config) = repo_root().await;
        let repo = open_repo(&root, &config, None).await.unwrap();
        let storage_root = root.storage();
        let plants =
            plant(&storage_root, repo.asset_manager().storage().as_ref(), AGE).await;

        sweep(&root, &config).await.unwrap();

        for key in &plants.aged {
            assert!(!storage_root.join(key).exists(), "{key}");
        }
        for key in plants.young.iter().chain(&plants.canaries) {
            assert!(storage_root.join(key).exists(), "{key}");
        }
    }
}
