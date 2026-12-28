//! The Icechunk 2 history of a repository, in conversion order.

use std::{
    cmp::Ordering,
    collections::{BTreeSet, HashMap, VecDeque},
    sync::Arc,
};

use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};

use super::{
    Upgrade,
    repo_object::{RepoObject, read_repo_object},
};
use crate::{
    format::{
        IcechunkFormatErrorKind, SNAPSHOTS_FILE_PATH, SnapshotId,
        repo_info::RepoInfo,
        snapshot::{Snapshot, SnapshotInfo},
    },
    migrations::{MigrationError, MigrationErrorKind, MigrationResult},
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    storage::{self, StorageErrorKind},
};

pub(crate) struct History {
    pub(crate) info: Arc<RepoInfo>,
    pub(crate) version: storage::VersionInfo,
    /// `repo` was the replaced `repo` object when it was read.
    pub(crate) replaced: bool,
    /// Parent before child, the initial snapshot first.
    entries: Vec<SnapshotInfo>,
    index: HashMap<SnapshotId, usize>,
    /// Per entry of `entries`.
    generations: Vec<u64>,
}

impl History {
    /// One uncached read of `repo`.
    pub(crate) async fn read(up: &Upgrade) -> MigrationResult<Self> {
        let ctx = up.repo.storage_context();
        match read_repo_object(up.repo.storage().as_ref(), &ctx).await.inject()? {
            RepoObject::Missing => {
                Err(RepositoryErrorKind::RepositoryDoesntExist).capture()
            }
            RepoObject::V2 { info, version } => Self::from_info(info, version),
            RepoObject::Replaced { info, version } => {
                let mut history = Self::from_info(info, version)?;
                history.replaced = true;
                Ok(history)
            }
        }
    }

    pub(crate) fn from_info(
        info: Arc<RepoInfo>,
        version: storage::VersionInfo,
    ) -> MigrationResult<Self> {
        let all: Vec<SnapshotInfo> =
            info.all_snapshots().inject()?.collect::<Result<_, _>>().inject()?;
        let position: HashMap<&SnapshotId, usize> =
            all.iter().enumerate().map(|(i, s)| (&s.id, i)).collect();
        let mut roots = Vec::new();
        let mut children: HashMap<usize, Vec<usize>> = HashMap::new();
        for (i, entry) in all.iter().enumerate() {
            match &entry.parent_id {
                None => roots.push(i),
                Some(parent) => match position.get(parent) {
                    Some(&p) => children.entry(p).or_default().push(i),
                    None => {
                        return Err(IcechunkFormatErrorKind::MalformedRepoInfo(format!(
                            "snapshot {} has parent {parent}, which the repository doesn't list",
                            entry.id
                        )))
                        .capture();
                    }
                },
            }
        }
        let by_time = |a: &usize, b: &usize| -> Ordering {
            let (a, b) = (&all[*a], &all[*b]);
            b.is_initial()
                .cmp(&a.is_initial())
                .then(a.flushed_at.cmp(&b.flushed_at))
                .then(a.id.cmp(&b.id))
        };
        roots.sort_by(by_time);
        let mut order = Vec::with_capacity(all.len());
        let mut generation = vec![0u64; all.len()];
        let mut queue: VecDeque<usize> = roots.into_iter().collect();
        for &r in &queue {
            generation[r] = u64::from(!all[r].is_initial());
        }
        while let Some(i) = queue.pop_front() {
            order.push(i);
            let mut kids = children.remove(&i).unwrap_or_default();
            kids.sort_by(by_time);
            for k in kids {
                generation[k] = generation[i] + 1;
                queue.push_back(k);
            }
        }
        if order.len() != all.len() {
            return Err(IcechunkFormatErrorKind::MalformedRepoInfo(format!(
                "{} snapshots are in a parent cycle",
                all.len() - order.len()
            )))
            .capture();
        }
        let generations = order.iter().map(|&i| generation[i]).collect();
        let mut slots: Vec<Option<SnapshotInfo>> = all.into_iter().map(Some).collect();
        let entries: Vec<SnapshotInfo> =
            order.iter().filter_map(|&i| slots[i].take()).collect();
        let index = entries.iter().enumerate().map(|(i, s)| (s.id.clone(), i)).collect();
        Ok(Self { info, version, replaced: false, entries, index, generations })
    }

    pub(crate) fn ordered(&self) -> &[SnapshotInfo] {
        &self.entries
    }

    pub(crate) fn get(&self, id: &SnapshotId) -> Option<&SnapshotInfo> {
        self.index.get(id).map(|&i| &self.entries[i])
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// 0 for the initial snapshot, 1 for another root, the parent's plus 1 otherwise.
    pub(crate) fn generation(&self, id: &SnapshotId) -> Option<u64> {
        self.index.get(id).map(|&i| self.generations[i])
    }

    /// Distinct branch and tag tips, in id order.
    pub(crate) fn tips(&self) -> MigrationResult<Vec<SnapshotId>> {
        let branches: Vec<SnapshotId> =
            self.info.branches().inject()?.map(|(_, id)| id).collect();
        let tags: Vec<SnapshotId> =
            self.info.tags().inject()?.map(|(_, id)| id).collect();
        Ok(branches
            .into_iter()
            .chain(tags)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect())
    }
}

/// Whether `err` says an object isn't in storage.
pub(crate) fn is_missing(err: &RepositoryError) -> bool {
    matches!(
        err.kind(),
        RepositoryErrorKind::StorageError(StorageErrorKind::ObjectNotFound)
            | RepositoryErrorKind::SnapshotNotFound { .. }
            | RepositoryErrorKind::FormatError(
                IcechunkFormatErrorKind::SnapshotIdNotFound { .. }
            )
    )
}

/// `MissingObject` for `object` of `snapshot`; `listed` comes from a fresh read of `repo`.
pub(crate) async fn missing_object(
    up: &Upgrade,
    snapshot: &SnapshotId,
    object: String,
) -> MigrationError {
    let ctx = up.repo.storage_context();
    let listed = match read_repo_object(up.repo.storage().as_ref(), &ctx).await {
        Ok(RepoObject::V2 { info, .. } | RepoObject::Replaced { info, .. }) => {
            info.find_snapshot(snapshot).is_ok()
        }
        Ok(RepoObject::Missing) => false,
        Err(err) => return err.inject(),
    };
    MigrationError::capture(MigrationErrorKind::MissingObject {
        snapshot: snapshot.clone(),
        object,
        listed,
        repo_replaced: false,
    })
}

/// `result`, with a missing object turned into `MissingObject`.
pub(crate) async fn or_missing<T>(
    up: &Upgrade,
    snapshot: &SnapshotId,
    object: impl FnOnce() -> String,
    result: RepositoryResult<T>,
) -> MigrationResult<T> {
    match result {
        Ok(value) => Ok(value),
        Err(err) if is_missing(&err) => Err(missing_object(up, snapshot, object()).await),
        Err(err) => Err(err.inject()),
    }
}

pub(crate) async fn fetch_v2_snapshot(
    up: &Upgrade,
    id: &SnapshotId,
) -> MigrationResult<Arc<Snapshot>> {
    let fetched = up.v2.fetch_snapshot(id).await;
    or_missing(up, id, || format!("{SNAPSHOTS_FILE_PATH}/{id}"), fetched).await
}

#[cfg(test)]
pub(crate) mod fixtures {
    use std::{error::Error, ops::Range, sync::Arc};

    use bytes::Bytes;

    use crate::{
        Repository, RepositoryConfig, Storage,
        format::{
            ChunkId, ChunkIndices, Path, SnapshotId,
            format_constants::SpecVersionBin,
            manifest::{ChunkPayload, ChunkRef, VirtualChunkLocation, VirtualChunkRef},
            snapshot::ArrayShape,
        },
        migrations::v2_to_v3::{Upgrade, UpgradeOptions},
    };

    pub(crate) type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    pub(crate) async fn v2_repo(
        storage: Arc<dyn Storage + Send + Sync>,
        config: RepositoryConfig,
    ) -> TestResult<Repository> {
        Ok(Repository::create(storage)
            .spec_version(SpecVersionBin::V2)
            .config(config)
            .execute()
            .await?)
    }

    pub(crate) fn upgrade(repo: Repository) -> Upgrade {
        Upgrade::new(repo, UpgradeOptions::new(false))
    }

    pub(crate) fn group_json() -> Bytes {
        Bytes::from_static(
            br#"{"zarr_format":3,"node_type":"group","attributes":{"b":1,"a":2}}"#,
        )
    }

    pub(crate) fn array_json() -> Bytes {
        Bytes::from_static(br#"{"zarr_format":3,"node_type":"array","fill_value":0}"#)
    }

    /// One chunk per element in every dimension.
    pub(crate) fn shape(chunks: &[u32]) -> ArrayShape {
        ArrayShape::new(chunks.iter().map(|&n| (u64::from(n), n))).expect("a shape")
    }

    pub(crate) fn inline(n: u32) -> ChunkPayload {
        ChunkPayload::Inline(Bytes::copy_from_slice(&n.to_be_bytes()))
    }

    pub(crate) fn native(n: u32) -> ChunkPayload {
        let mut id = [7u8; 12];
        id[..4].copy_from_slice(&n.to_be_bytes());
        ChunkPayload::Ref(ChunkRef { id: ChunkId::new(id), offset: 0, length: 4 })
    }

    pub(crate) fn virtual_ref(n: u32) -> ChunkPayload {
        ChunkPayload::Virtual(VirtualChunkRef {
            location: VirtualChunkLocation::from_url(&format!("s3://bucket/c{n}"))
                .expect("a url"),
            offset: 0,
            length: 4,
            checksum: None,
        })
    }

    pub(crate) async fn commit_group(
        repo: &Repository,
        branch: &str,
        path: &str,
    ) -> TestResult<SnapshotId> {
        let mut session = repo.writable_session(branch).await?;
        session.add_group(Path::new(path)?, group_json()).await?;
        Ok(session.commit(format!("group {path}")).execute().await?)
    }

    /// Creates or resizes the one-dimensional array `path` to `chunks` chunks and
    /// writes inline refs at `coords`.
    pub(crate) async fn commit_chunks(
        repo: &Repository,
        branch: &str,
        path: &str,
        chunks: u32,
        coords: Range<u32>,
    ) -> TestResult<SnapshotId> {
        let path = Path::new(path)?;
        let mut session = repo.writable_session(branch).await?;
        if session.get_array(&path).await.is_ok() {
            session.update_array(&path, shape(&[chunks]), None, array_json()).await?;
        } else {
            session.add_array(path.clone(), shape(&[chunks]), None, array_json()).await?;
        }
        for i in coords.clone() {
            session
                .set_chunk_ref(path.clone(), ChunkIndices(vec![i]), Some(inline(i)))
                .await?;
        }
        Ok(session.commit(format!("{path} {coords:?}")).execute().await?)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::Utc;
    use icechunk_macros::tokio_test;

    use super::{
        History,
        fixtures::{TestResult, commit_group, upgrade, v2_repo},
        is_missing,
    };
    use crate::{
        RepositoryConfig,
        format::{IcechunkFormatErrorKind, SnapshotId, snapshot::Snapshot},
        new_in_memory_storage,
        ops::gc::{ExpiredRefAction, expire},
        repository::{RepositoryError, RepositoryErrorKind},
        storage::StorageErrorKind,
    };

    #[test]
    fn a_snapshot_that_is_not_found_is_missing() {
        let id = Snapshot::INITIAL_SNAPSHOT_ID;
        let missing = [
            RepositoryErrorKind::StorageError(StorageErrorKind::ObjectNotFound),
            RepositoryErrorKind::SnapshotNotFound { id: id.clone() },
            RepositoryErrorKind::FormatError(
                IcechunkFormatErrorKind::SnapshotIdNotFound { snapshot_id: id },
            ),
        ];
        for kind in missing {
            assert!(is_missing(&RepositoryError::capture(kind)));
        }
        assert!(!is_missing(&RepositoryError::capture(RepositoryErrorKind::Other(
            "other".to_string()
        ))));
    }

    #[tokio_test]
    async fn history_puts_parents_first_and_finds_the_tips() -> TestResult {
        let up = upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        );
        let c1 = commit_group(&up.repo, "main", "/a").await?;
        let c2 = commit_group(&up.repo, "main", "/b").await?;
        up.repo.create_branch("dev", &c1).await?;
        let c3 = commit_group(&up.repo, "dev", "/c").await?;
        up.repo.create_tag("t", &c1).await?;

        let history = History::read(&up).await?;
        assert!(!history.replaced);
        assert_eq!(history.len(), 4);
        let order: Vec<SnapshotId> =
            history.ordered().iter().map(|s| s.id.clone()).collect();
        assert_eq!(order[0], Snapshot::INITIAL_SNAPSHOT_ID);
        for (i, entry) in history.ordered().iter().enumerate() {
            if let Some(parent) = &entry.parent_id {
                assert!(order[..i].contains(parent), "{} before its parent", entry.id);
            }
        }
        assert_eq!(history.generation(&Snapshot::INITIAL_SNAPSHOT_ID), Some(0));
        assert_eq!(history.generation(&c1), Some(1));
        assert_eq!(history.generation(&c2), Some(2));
        assert_eq!(history.generation(&c3), Some(2));
        assert_eq!(history.get(&c3).and_then(|s| s.parent_id.clone()), Some(c1.clone()));
        let mut tips = vec![c1, c2, c3];
        tips.sort();
        assert_eq!(history.tips()?, tips);
        Ok(())
    }

    #[tokio_test]
    async fn expiration_reattaches_to_the_initial_snapshot() -> TestResult {
        let up = upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        );
        commit_group(&up.repo, "main", "/a").await?;
        commit_group(&up.repo, "main", "/b").await?;
        let tip = commit_group(&up.repo, "main", "/c").await?;
        expire(
            Arc::clone(up.repo.asset_manager()),
            Utc::now(),
            ExpiredRefAction::Ignore,
            ExpiredRefAction::Ignore,
            &Default::default(),
            100,
        )
        .await?;

        let history = History::read(&up).await?;
        assert_eq!(
            history.get(&tip).and_then(|s| s.parent_id.clone()),
            Some(Snapshot::INITIAL_SNAPSHOT_ID)
        );
        assert_eq!(history.generation(&tip), Some(1));
        Ok(())
    }
}
