//! Repo info versions, `recent`, finding the current version, publishing a version and
//! creating a repository.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use icechunk_types::error::ICResultCtxExt as _;
use tracing::warn;

use super::RepoInfoV3;
use crate::{
    Storage, StorageError,
    asset_manager::{ic3_plain_metadata, read_all, repo_info_metadata},
    config::Freshness,
    format::{
        format_constants::SpecVersionBin,
        v3::{
            ids::{CATALOG_CREATED, RECENT, catalog_root_path},
            page::{ObjectKind, decode_object, encode_object},
            repo_info::{RepoInfoData, decode_repo_info, encode_repo_info},
        },
    },
    ic3::{V3ResultExt as _, malformed},
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    storage::{
        GetModifiedResult, PutCondition, StorageContext, StorageErrorKind, VersionInfo,
        VersionedUpdateResult, WriteHint,
    },
};

const ETAG_PREFIX: &str = "ic3:";

/// Versions are tens of KiB.
const SIZE_HINT: u64 = 64 << 10;

/// How callers see version `n`: the etag `ic3:<n>`.
pub(crate) fn version_info(n: u64) -> VersionInfo {
    VersionInfo::from_etag_only(format!("{ETAG_PREFIX}{n}"))
}

#[cfg_attr(not(test), expect(dead_code, reason = "only tests read a version back"))]
pub(crate) fn version_number(v: &VersionInfo) -> Option<u64> {
    if v.generation.is_some() {
        return None;
    }
    parse_name(v.etag()?.strip_prefix(ETAG_PREFIX)?)
}

/// `n` in canonical decimal.
fn parse_name(name: &str) -> Option<u64> {
    let n: u64 = name.parse().ok()?;
    (n.to_string() == name).then_some(n)
}

/// The stored bytes of a version.
pub(crate) fn encode_version(
    data: &RepoInfoData,
    zstd_level: i32,
) -> RepositoryResult<Bytes> {
    let payload = encode_repo_info(data).or_repo()?;
    Ok(encode_object(ObjectKind::RepoInfo, &payload, zstd_level).or_repo()?.into())
}

/// A version's number: the key of its newest op, which every version keeps inline.
pub(crate) fn version_of(data: &RepoInfoData) -> Option<u64> {
    data.ops.keys().next_back().copied()
}

fn decode_data(stored: &[u8], decoded_cap: usize) -> RepositoryResult<RepoInfoData> {
    let payload = decode_object(ObjectKind::RepoInfo, stored, decoded_cap).or_repo()?;
    decode_repo_info(&payload).or_repo()
}

fn decode_version(
    n: u64,
    stored: &[u8],
    decoded_cap: usize,
) -> RepositoryResult<RepoInfoV3> {
    let data = decode_data(stored, decoded_cap)?;
    let held = version_of(&data);
    if held != Some(n) {
        return Err(malformed(format!(
            "{} holds version {held:?}",
            catalog_root_path(n)
        )));
    }
    Ok(RepoInfoV3 { n, data })
}

/// Version `n` and its stored bytes; `None` if [`catalog_root_path`] of `n` doesn't exist.
pub(crate) async fn fetch_version(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    decoded_cap: usize,
) -> RepositoryResult<Option<(Arc<RepoInfoV3>, Bytes)>> {
    let Some(stored) = read_object(storage, ctx, &catalog_root_path(n)).await? else {
        return Ok(None);
    };
    let version = decode_version(n, &stored, decoded_cap)?;
    Ok(Some((Arc::new(version), stored)))
}

async fn read_object(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    path: &str,
) -> RepositoryResult<Option<Bytes>> {
    match storage.get_object_conditional(ctx, path, None).await {
        Ok(GetModifiedResult::Modified { data, .. }) => {
            Ok(Some(Bytes::from(read_all(data, SIZE_HINT).await?)))
        }
        Ok(GetModifiedResult::OnLatestVersion) => Err(no_data()),
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => Ok(None),
        Err(err) => Err(err.inject()),
    }
}

fn no_data() -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::Other(
        "storage answered an unconditional GET with no data".to_string(),
    ))
}

/// What the GET of `recent` found. Callers treat `Denied` as `Missing` once another
/// read of the same call succeeded, and return its error otherwise.
#[derive(Debug)]
pub(crate) enum Recent {
    Found(Arc<RepoInfoV3>),
    /// Missing, or doesn't hold a version.
    Missing,
    /// Access denied: S3/GCS answer a missing key with 403 without list permission.
    Denied(StorageError),
}

/// The version in `recent`.
pub(crate) async fn fetch_recent(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
) -> RepositoryResult<Recent> {
    let stored = match storage.get_object_conditional(ctx, RECENT, None).await {
        Ok(GetModifiedResult::Modified { data, .. }) => read_all(data, SIZE_HINT).await?,
        Ok(GetModifiedResult::OnLatestVersion) => return Err(no_data()),
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => {
            return Ok(Recent::Missing);
        }
        Err(err @ StorageError { kind: StorageErrorKind::AccessDenied(_), .. }) => {
            return Ok(Recent::Denied(err));
        }
        Err(err) => return Err(err.inject()),
    };
    let data = match decode_data(&stored, decoded_cap) {
        Ok(data) => data,
        Err(err) => {
            warn!(error = %err, "Ignoring {RECENT}: it doesn't decode");
            return Ok(Recent::Missing);
        }
    };
    let Some(n) = version_of(&data) else {
        warn!("Ignoring {RECENT}: it holds no ops");
        return Ok(Recent::Missing);
    };
    Ok(Recent::Found(Arc::new(RepoInfoV3 { n, data })))
}

/// Best effort: a stale or missing `recent` only costs readers requests.
pub(crate) async fn write_recent(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    stored: Bytes,
) {
    let metadata = repo_info_metadata(SpecVersionBin::V3);
    if let Err(err) =
        storage.put_object(ctx, RECENT, stored, None, metadata, WriteHint::Atomic).await
    {
        warn!(error = %err, "Failed to write {RECENT}");
    }
}

const PROBES_PER_ROUND: u64 = 8;

enum Probe {
    Present(Arc<RepoInfoV3>),
    /// Missing, or denied: a probe runs only once `recent` or a root was read, which
    /// proves read permission, so S3/GCS's 403 for a missing key without list
    /// permission means missing.
    Missing,
}

async fn probe(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    decoded_cap: usize,
) -> RepositoryResult<Probe> {
    match storage.get_object_conditional(ctx, &catalog_root_path(n), None).await {
        Ok(GetModifiedResult::Modified { data, .. }) => {
            let stored = read_all(data, SIZE_HINT).await?;
            Ok(Probe::Present(Arc::new(decode_version(n, &stored, decoded_cap)?)))
        }
        Ok(GetModifiedResult::OnLatestVersion) => Err(no_data()),
        Err(StorageError {
            kind: StorageErrorKind::ObjectNotFound | StorageErrorKind::AccessDenied(_),
            ..
        }) => Ok(Probe::Missing),
        Err(err) => Err(err.inject()),
    }
}

async fn probe_all(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    targets: impl IntoIterator<Item = u64>,
) -> RepositoryResult<Vec<(u64, Probe)>> {
    futures::future::try_join_all(targets.into_iter().map(|n| async move {
        Ok::<_, RepositoryError>((n, probe(storage, ctx, n, decoded_cap).await?))
    }))
    .await
}

/// The current version, searching up from `from`, a version that exists. The result
/// was current at some moment during the call: roots never disappear and versions grow
/// by one.
pub(crate) async fn find_current(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    from: Arc<RepoInfoV3>,
) -> RepositoryResult<Arc<RepoInfoV3>> {
    let probed = probe_all(
        storage,
        ctx,
        decoded_cap,
        from.n.checked_add(1).into_iter().chain(from.n.checked_add(2)),
    )
    .await?;
    search(storage, ctx, decoded_cap, from, probed).await
}

/// [`find_current`] from the repository's first version, `first`.
/// `RepositoryDoesntExist` if its root is missing.
pub(crate) async fn find_current_from_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    first: u64,
) -> RepositoryResult<Arc<RepoInfoV3>> {
    // no root was read yet, so a 403 on the first one is an error
    let (fetched, probed) = futures::try_join!(
        fetch_version(storage, ctx, first, decoded_cap),
        probe_all(
            storage,
            ctx,
            decoded_cap,
            first.checked_add(1).into_iter().chain(first.checked_add(2))
        ),
    )?;
    let Some((first, _)) = fetched else {
        return Err(RepositoryError::capture(RepositoryErrorKind::RepositoryDoesntExist));
    };
    search(storage, ctx, decoded_cap, first, probed).await
}

/// Searches up from `best`, a version that exists, given the roots `probed` so far.
async fn search(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    mut best: Arc<RepoInfoV3>,
    mut probed: Vec<(u64, Probe)>,
) -> RepositoryResult<Arc<RepoInfoV3>> {
    // the lowest root seen missing above `best`
    let mut missing: Option<u64> = None;
    // the next doubling exponent
    let mut exp: u32 = 0;
    loop {
        let mut missed = Vec::new();
        for (n, found) in probed {
            match found {
                Probe::Present(version) if version.n > best.n => best = version,
                Probe::Present(_) => {}
                Probe::Missing => missed.push(n),
            }
        }
        missing = missing.into_iter().chain(missed).filter(|&m| m > best.n).min();
        let mut targets: Vec<u64> = match missing {
            Some(m) if m - 1 == best.n => return Ok(best),
            Some(m) => {
                let gap = m - best.n - 1;
                if gap <= PROBES_PER_ROUND {
                    (best.n + 1..m).collect()
                } else {
                    // `gap * j / (PROBES_PER_ROUND + 1)`, without overflow
                    let (q, r) =
                        (gap / (PROBES_PER_ROUND + 1), gap % (PROBES_PER_ROUND + 1));
                    (1..=PROBES_PER_ROUND)
                        .map(|j| best.n + q * j + r * j / (PROBES_PER_ROUND + 1))
                        .filter(|&n| n < m)
                        .collect()
                }
            }
            None => {
                let round = (exp..exp + PROBES_PER_ROUND as u32)
                    .map(|i| {
                        1u64.checked_shl(i)
                            .and_then(|d| best.n.checked_add(d))
                            .unwrap_or(u64::MAX)
                    })
                    .collect();
                exp += PROBES_PER_ROUND as u32;
                round
            }
        };
        targets.retain(|&n| n > best.n);
        targets.dedup();
        if targets.is_empty() {
            // `best` is version `u64::MAX`
            return Ok(best);
        }
        probed = probe_all(storage, ctx, decoded_cap, targets).await?;
    }
}

/// Whether the repository's first root exists, per `catalog/created`.
pub(crate) async fn first_root_exists(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
) -> RepositoryResult<bool> {
    match reserved_first(storage, ctx).await? {
        None => Ok(false),
        Some(n) => Ok(fetch_version(storage, ctx, n, decoded_cap).await?.is_some()),
    }
}

/// Where the switch of an upgrade to Icechunk 3 is, when `repo` is the object the
/// switch writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplacedRepo {
    /// No first root: the switch stopped half way.
    HalfSwitched,
    /// The first root exists: the repository is Icechunk 3.
    Switched,
}

/// For a `repo` that is the object an upgrade's switch writes: whether the switch
/// created the first root after it.
pub(crate) async fn replaced_repo(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
) -> RepositoryResult<ReplacedRepo> {
    if first_root_exists(storage, ctx, decoded_cap).await? {
        Ok(ReplacedRepo::Switched)
    } else {
        Ok(ReplacedRepo::HalfSwitched)
    }
}

/// The current version per `freshness`. [`Freshness::Current`]: searching up from
/// `cached`, else from `recent`, else from the first version in `catalog/created`.
/// [`Freshness::Recent`]: `recent`, unless `cached` is newer; the first version's search
/// without `recent`. `RepositoryDoesntExist` without `recent` or `catalog/created`.
pub(crate) async fn fetch_latest(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    cached: Option<&Arc<RepoInfoV3>>,
    freshness: Freshness,
) -> RepositoryResult<Arc<RepoInfoV3>> {
    if let Some(cached) = cached {
        return match freshness {
            Freshness::Current => {
                find_current(storage, ctx, decoded_cap, Arc::clone(cached)).await
            }
            // readers never go back; reading `cached` proved read permission, so a
            // denied `recent` is missing
            Freshness::Recent => match fetch_recent(storage, ctx, decoded_cap).await? {
                Recent::Found(recent) if recent.n > cached.n => Ok(recent),
                Recent::Found(_) | Recent::Missing | Recent::Denied(_) => {
                    Ok(Arc::clone(cached))
                }
            },
        };
    }
    let (recent, first) = futures::join!(
        fetch_recent(storage, ctx, decoded_cap),
        reserved_first(storage, ctx)
    );
    let denied = match recent? {
        Recent::Found(recent) => {
            return match freshness {
                Freshness::Current => {
                    find_current(storage, ctx, decoded_cap, recent).await
                }
                Freshness::Recent => Ok(recent),
            };
        }
        Recent::Missing => None,
        Recent::Denied(err) => Some(err),
    };
    // S3/GCS without list permission answer a missing `recent` with 403: a denied
    // `recent` is missing once `catalog/created` was read
    match (first, denied) {
        (Ok(Some(first)), _) => {
            find_current_from_first(storage, ctx, decoded_cap, first).await
        }
        (Ok(None), _) => {
            Err(RepositoryError::capture(RepositoryErrorKind::RepositoryDoesntExist))
        }
        (Err(_), Some(denied)) => Err(denied.inject()),
        (Err(err), None) => Err(err),
    }
}

#[derive(Debug)]
pub(crate) enum Published {
    /// [`catalog_root_path`] of `n` holds the given bytes; `recent` was written, best
    /// effort.
    Won,
    /// Another change wrote version `n` first.
    Lost(Arc<RepoInfoV3>),
}

fn conflict() -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::RepoInfoUpdated)
}

/// Waits before a create-only PUT is sent again after it was refused but no object was
/// there: another writer's upload is in flight, or that writer died mid-upload.
const ABSENT_RETRY_DELAYS_MS: [u64; 3] = [10, 20, 40];

/// A create-only PUT of `path`: `None` if it created the object, else the bytes stored
/// there. A conflict if the PUT stays refused while nothing is stored.
async fn create_or_read(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    path: &str,
    bytes: Bytes,
    metadata: Vec<(String, String)>,
) -> RepositoryResult<Option<Bytes>> {
    let mut delays = ABSENT_RETRY_DELAYS_MS.into_iter();
    loop {
        let created = storage
            .put_object_conditional(
                ctx,
                path,
                bytes.clone(),
                None,
                metadata.clone(),
                PutCondition::Create,
            )
            .await
            .inject()?;
        if let VersionedUpdateResult::Updated { .. } = created {
            return Ok(None);
        }
        if let Some(current) = read_object(storage, ctx, path).await? {
            return Ok(Some(current));
        }
        let Some(delay) = delays.next() else {
            return Err(conflict());
        };
        crate::rt::sleep(Duration::from_millis(delay)).await;
    }
}

/// The create-only PUT of version `n`, the repository's compare-and-swap; on refusal,
/// the bytes stored at version `n`, unless they are `stored` (the reply to our own create
/// was lost). `None` when `stored` is version `n`.
pub(crate) async fn claim_version(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    stored: Bytes,
) -> RepositoryResult<Option<Bytes>> {
    let metadata = repo_info_metadata(SpecVersionBin::V3);
    let current =
        create_or_read(storage, ctx, &catalog_root_path(n), stored.clone(), metadata)
            .await?;
    Ok(current.filter(|current| *current != stored))
}

/// Creates root `n` holding `stored`, then, if it was created, writes `recent`. Never
/// writes `recent` before or alongside the create: a lost create would publish a
/// version that was never committed.
pub(crate) async fn publish(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    stored: Bytes,
    decoded_cap: usize,
) -> RepositoryResult<Published> {
    match claim_version(storage, ctx, n, stored.clone()).await? {
        None => {
            write_recent(storage, ctx, stored).await;
            Ok(Published::Won)
        }
        Some(current) => {
            Ok(Published::Lost(Arc::new(decode_version(n, &current, decoded_cap)?)))
        }
    }
}

/// The repository's first version number: `proposed`, unless `catalog/created` already
/// holds one. Every creator uses that number, so a repository has one first version.
pub(crate) async fn reserve_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    proposed: u64,
) -> RepositoryResult<u64> {
    let proposal = Bytes::from(proposed.to_string());
    let Some(stored) =
        create_or_read(storage, ctx, CATALOG_CREATED, proposal, ic3_plain_metadata())
            .await?
    else {
        return Ok(proposed);
    };
    first_version_in(&stored)
}

/// The first version number in `catalog/created`, if one is reserved.
pub(crate) async fn reserved_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
) -> RepositoryResult<Option<u64>> {
    read_object(storage, ctx, CATALOG_CREATED)
        .await?
        .map(|stored| first_version_in(&stored))
        .transpose()
}

fn first_version_in(stored: &Bytes) -> RepositoryResult<u64> {
    std::str::from_utf8(stored).ok().and_then(parse_name).ok_or_else(|| {
        malformed(format!("{CATALOG_CREATED} doesn't hold a version number: {stored:?}"))
    })
}

/// Creates the repository's first version, at `proposed` unless another creator
/// reserved a number first, with the data `build` makes for that number.
pub(crate) async fn create_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    proposed: u64,
    zstd_level: i32,
    decoded_cap: usize,
    build: impl FnOnce(u64) -> RepositoryResult<RepoInfoData>,
) -> RepositoryResult<RepoInfoV3> {
    if first_root_exists(storage, ctx, decoded_cap).await? {
        return Err(conflict());
    }
    let n = reserve_first(storage, ctx, proposed).await?;
    let data = build(n)?;
    let stored = encode_version(&data, zstd_level)?;
    match claim_version(storage, ctx, n, stored.clone()).await? {
        None => {
            write_recent(storage, ctx, stored).await;
            Ok(RepoInfoV3 { n, data })
        }
        Some(_) => Err(conflict()),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        fmt,
        sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };

    use async_trait::async_trait;
    use chrono::DateTime;
    use futures::{
        FutureExt as _, TryStreamExt as _, future::BoxFuture, stream::BoxStream,
    };
    use icechunk_macros::tokio_test;

    use super::*;
    use crate::{
        format::{
            IcechunkFormatErrorKind, SnapshotId,
            flatbuffers::generated,
            repo_info::{StoredRepoStatus, UpdateType},
            v3::{V3Error, ids::CATALOG_ROOTS_DIR, repo_info::Op},
        },
        ic3::snapshot::TreeSel,
        new_in_memory_storage,
        storage::{
            ListInfo, Settings, StorageResult,
            intercepting::{Intercept, InterceptingStorage},
        },
    };

    type Backend<'a> = &'a (dyn Storage + Send + Sync);

    const CAP: usize = 1 << 20;

    /// A minimal version `n`: branch `main`, a tag named `tag` and op `n`.
    fn data(n: u64, tag: &str) -> RepoInfoData {
        let snap = SnapshotId::new([1; 12]);
        let at = DateTime::from_timestamp_micros(1_000_000).expect("valid timestamp");
        RepoInfoData {
            nonce: [0; 12],
            status: StoredRepoStatus::for_tests(
                generated::RepoAvailability::Online,
                at,
                None,
            ),
            writer_features: Vec::new(),
            config: None,
            metadata: Default::default(),
            enabled_feature_flags: Vec::new(),
            disabled_feature_flags: Vec::new(),
            branches: [("main".to_string(), snap.clone())].into(),
            tags: [(tag.to_string(), snap)].into(),
            deleted_tags: BTreeSet::new(),
            snapshots: BTreeMap::new(),
            snapshot_tree: TreeSel::CatalogSnapshots.empty_root(),
            ops: [(
                n,
                Op { updated_at: at, update_type: UpdateType::RepoInitializedUpdate },
            )]
            .into(),
            ops_tree: TreeSel::CatalogOps.empty_root(),
        }
    }

    fn stored(n: u64, tag: &str) -> Bytes {
        encode_version(&data(n, tag), 3).expect("encode a version")
    }

    fn version(n: u64) -> Bytes {
        stored(n, &n.to_string())
    }

    fn failure(what: &str) -> StorageError {
        StorageError::capture(StorageErrorKind::Other(format!("injected: {what}")))
    }

    type Action = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

    /// Records the requests in order, fails PUTs of `recent` or version creates on
    /// demand, answers GETs of missing objects with access denied on demand, refuses
    /// create-only PUTs of a path without storing anything, answers one create-only PUT
    /// of a path as refused after storing it, and runs an action right after a given
    /// request.
    #[derive(Default)]
    struct Hooks {
        log: Mutex<Vec<String>>,
        fail_recent_puts: AtomicBool,
        fail_root_creates: AtomicBool,
        deny_missing: AtomicBool,
        /// A path and how many more of its create-only PUTs to refuse.
        refused: Mutex<Option<(String, usize)>>,
        lost_reply: Mutex<Option<String>>,
        interleaved: Mutex<Option<(String, Action)>>,
    }

    impl fmt::Debug for Hooks {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Hooks").field("log", &self.log).finish_non_exhaustive()
        }
    }

    impl Hooks {
        fn record(&self, op: String) {
            self.log.lock().expect("poison lock").push(op);
        }

        /// The requests since the last call.
        fn take(&self) -> Vec<String> {
            std::mem::take(&mut *self.log.lock().expect("poison lock"))
        }

        /// Refuses the next `times` create-only PUTs of `path` and stores nothing.
        fn refuse(&self, path: &str, times: usize) {
            *self.refused.lock().expect("poison lock") = Some((path.to_string(), times));
        }

        fn take_refusal(&self, path: &str) -> bool {
            let mut refused = self.refused.lock().expect("poison lock");
            match refused.as_mut() {
                Some((at, times)) if at == path && *times > 0 => {
                    *times -= 1;
                    true
                }
                _ => false,
            }
        }

        /// The next create-only PUT of `path` stores its bytes, but answers as refused.
        fn lose_reply(&self, path: &str) {
            *self.lost_reply.lock().expect("poison lock") = Some(path.to_string());
        }

        fn take_lost_reply(&self, path: &str) -> bool {
            let mut lost = self.lost_reply.lock().expect("poison lock");
            if lost.as_deref() == Some(path) {
                *lost = None;
                true
            } else {
                false
            }
        }

        /// Runs `action` once, right after the next request logged as `op`.
        fn interleave(&self, op: &str, action: Action) {
            *self.interleaved.lock().expect("poison lock") =
                Some((op.to_string(), action));
        }

        async fn after(&self, op: &str) {
            let action = {
                let mut interleaved = self.interleaved.lock().expect("poison lock");
                match interleaved.take() {
                    Some((at, action)) if at == op => Some(action),
                    other => {
                        *interleaved = other;
                        None
                    }
                }
            };
            if let Some(action) = action {
                action().await;
            }
        }
    }

    #[async_trait]
    impl Intercept for Hooks {
        async fn list_objects<'a>(
            &self,
            backend: Backend<'a>,
            ctx: &StorageContext<'_>,
            prefix: &str,
        ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
            self.record(format!("LIST {prefix}"));
            backend.list_objects(ctx, prefix).await
        }

        async fn get_object_conditional(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            path: &str,
            previous_version: Option<&VersionInfo>,
        ) -> StorageResult<GetModifiedResult> {
            let op = format!("GET {path}");
            self.record(op.clone());
            let got =
                match backend.get_object_conditional(ctx, path, previous_version).await {
                    Err(StorageError {
                        kind: StorageErrorKind::ObjectNotFound, ..
                    }) if self.deny_missing.load(Ordering::SeqCst) => {
                        Err(StorageError::capture(StorageErrorKind::AccessDenied(
                            "injected".to_string(),
                        )))
                    }
                    got => got,
                };
            self.after(&op).await;
            got
        }

        async fn put_object(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            path: &str,
            bytes: Bytes,
            content_type: Option<&str>,
            metadata: Vec<(String, String)>,
            hint: WriteHint,
        ) -> StorageResult<()> {
            self.record(format!("PUT {path}"));
            if path == RECENT && self.fail_recent_puts.load(Ordering::SeqCst) {
                return Err(failure("recent PUT"));
            }
            backend.put_object(ctx, path, bytes, content_type, metadata, hint).await
        }

        async fn put_object_conditional(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            path: &str,
            bytes: Bytes,
            content_type: Option<&str>,
            metadata: Vec<(String, String)>,
            condition: PutCondition<'_>,
        ) -> StorageResult<VersionedUpdateResult> {
            let op = format!("CREATE {path}");
            self.record(op.clone());
            if path.starts_with("catalog/roots/")
                && self.fail_root_creates.load(Ordering::SeqCst)
            {
                return Err(failure("version create"));
            }
            if self.take_refusal(path) {
                return Ok(VersionedUpdateResult::NotOnLatestVersion);
            }
            let created = backend
                .put_object_conditional(
                    ctx,
                    path,
                    bytes,
                    content_type,
                    metadata,
                    condition,
                )
                .await?;
            self.after(&op).await;
            if self.take_lost_reply(path) {
                return Ok(VersionedUpdateResult::NotOnLatestVersion);
            }
            Ok(created)
        }
    }

    async fn hooked() -> (Arc<dyn Storage + Send + Sync>, Arc<Hooks>) {
        let backend = new_in_memory_storage().await.expect("in-memory storage");
        let hooks = Arc::new(Hooks::default());
        let storage: Arc<dyn Storage + Send + Sync> =
            InterceptingStorage::new(backend, Arc::clone(&hooks) as Arc<dyn Intercept>);
        (storage, hooks)
    }

    /// The version number in `recent`, if it holds one.
    async fn recent(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
    ) -> RepositoryResult<Option<u64>> {
        match fetch_recent(storage, ctx, CAP).await? {
            Recent::Found(recent) => Ok(Some(recent.n)),
            Recent::Missing => Ok(None),
            Recent::Denied(err) => Err(err.inject()),
        }
    }

    /// Writes version `n` without writing `recent`.
    async fn put_version(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        n: u64,
        tag: &str,
    ) -> RepositoryResult<()> {
        match claim_version(storage, ctx, n, stored(n, tag)).await? {
            None => Ok(()),
            Some(_) => panic!("version {n} exists already"),
        }
    }

    fn is_conflict(err: &RepositoryError) -> bool {
        matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated)
    }

    #[tokio_test]
    async fn version_names_round_trip() {
        assert_eq!(version_number(&version_info(0)), Some(0));
        assert_eq!(version_number(&version_info(42)), Some(42));
        assert_eq!(version_number(&version_info(u64::MAX)), Some(u64::MAX));
        assert_eq!(version_number(&VersionInfo::from_etag_only("12".into())), None);
        assert_eq!(version_number(&VersionInfo::from_etag_only("ic3:012".into())), None);
        assert_eq!(version_number(&VersionInfo::from_etag_only("ic3:+1".into())), None);
        assert_eq!(version_number(&VersionInfo::for_creation()), None);
    }

    #[tokio_test]
    async fn no_recent_and_no_reservation_is_no_repository()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let err = fetch_latest(storage.as_ref(), &ctx, CAP, None, Freshness::Current)
            .await
            .expect_err("an empty storage");
        assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");

        // markers of older Icechunk 3 versions are ignored
        put_version(storage.as_ref(), &ctx, 5, "5").await?;
        storage
            .put_object(&ctx, "repo.d/5", Bytes::new(), None, vec![], WriteHint::Atomic)
            .await?;
        let err = fetch_latest(storage.as_ref(), &ctx, CAP, None, Freshness::Current)
            .await
            .expect_err("no recent, no catalog/created");
        assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn fetch_latest_searches_up_from_recent_or_the_first_version()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        reserve_first(storage.as_ref(), &ctx, 3).await?;
        hooks.take();
        let latest =
            fetch_latest(storage.as_ref(), &ctx, CAP, None, Freshness::Current).await?;
        assert_eq!(*latest, RepoInfoV3 { n: 5, data: data(5, "5") });
        let log = hooks.take();
        assert_eq!(log[..2], ["GET recent", "GET catalog/created"], "{log:?}");

        write_recent(storage.as_ref(), &ctx, version(4)).await;
        hooks.take();
        let latest =
            fetch_latest(storage.as_ref(), &ctx, CAP, None, Freshness::Current).await?;
        assert_eq!(*latest, RepoInfoV3 { n: 5, data: data(5, "5") });
        assert_eq!(
            hooks.take(),
            [
                "GET recent".to_string(),
                "GET catalog/created".to_string(),
                format!("GET {}", catalog_root_path(5)),
                format!("GET {}", catalog_root_path(6)),
            ]
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_cached_version_is_searched_up_from()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, [1]).await?;
        let cached = root(storage.as_ref(), &ctx, 1).await?;

        hooks.take();
        let again =
            fetch_latest(storage.as_ref(), &ctx, CAP, Some(&cached), Freshness::Current)
                .await?;
        assert!(Arc::ptr_eq(&again, &cached));
        assert_eq!(
            hooks.take(),
            [
                format!("GET {}", catalog_root_path(2)),
                format!("GET {}", catalog_root_path(3))
            ]
        );

        put_roots(storage.as_ref(), &ctx, [2]).await?;
        hooks.take();
        let latest =
            fetch_latest(storage.as_ref(), &ctx, CAP, Some(&cached), Freshness::Current)
                .await?;
        assert_eq!(*latest, RepoInfoV3 { n: 2, data: data(2, "2") });
        assert_eq!(
            hooks.take(),
            [
                format!("GET {}", catalog_root_path(2)),
                format!("GET {}", catalog_root_path(3))
            ]
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_denied_recent_is_missing_once_the_reservation_is_read()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // without list permission, every missing object answers 403
        hooks.deny_missing.store(true, Ordering::SeqCst);
        let err = fetch_latest(storage.as_ref(), &ctx, CAP, None, Freshness::Current)
            .await
            .expect_err("neither recent nor catalog/created can be read");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::StorageError(StorageErrorKind::AccessDenied(_))
            ),
            "{err}"
        );

        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        reserve_first(storage.as_ref(), &ctx, 3).await?;
        let latest =
            fetch_latest(storage.as_ref(), &ctx, CAP, None, Freshness::Current).await?;
        assert_eq!(*latest, RepoInfoV3 { n: 5, data: data(5, "5") });
        Ok(())
    }

    #[tokio_test]
    async fn recent_mode_without_recent_searches_from_the_first_version()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let recent_mode =
            |cached| fetch_latest(storage.as_ref(), &ctx, CAP, cached, Freshness::Recent);
        // without list permission, every missing object answers 403
        hooks.deny_missing.store(true, Ordering::SeqCst);
        let err = recent_mode(None)
            .await
            .expect_err("neither recent nor catalog/created can be read");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::StorageError(StorageErrorKind::AccessDenied(_))
            ),
            "{err}"
        );

        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        reserve_first(storage.as_ref(), &ctx, 3).await?;
        let latest = recent_mode(None).await?;
        assert_eq!(*latest, RepoInfoV3 { n: 5, data: data(5, "5") });

        // a cached version proves read permission
        let cached = root(storage.as_ref(), &ctx, 4).await?;
        hooks.take();
        let again = recent_mode(Some(&cached)).await?;
        assert!(Arc::ptr_eq(&again, &cached));
        assert_eq!(hooks.take(), ["GET recent"]);
        Ok(())
    }

    #[tokio_test]
    async fn publish_writes_the_version_then_recent()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let published = publish(storage.as_ref(), &ctx, 4, stored(4, "4"), CAP).await?;
        assert!(matches!(published, Published::Won), "{published:?}");

        assert_eq!(
            hooks.take(),
            [format!("CREATE {}", catalog_root_path(4)), "PUT recent".to_string()]
        );
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(4));
        let (version, bytes) =
            fetch_version(storage.as_ref(), &ctx, 4, CAP).await?.expect("version 4");
        assert_eq!(*version, RepoInfoV3 { n: 4, data: data(4, "4") });
        assert_eq!(bytes, stored(4, "4"));
        Ok(())
    }

    #[tokio_test]
    async fn racing_publishers_one_wins() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let (a, b) = futures::join!(
            publish(storage.as_ref(), &ctx, 7, stored(7, "a"), CAP),
            publish(storage.as_ref(), &ctx, 7, stored(7, "b"), CAP),
        );
        let (winner, lost) = match (a?, b?) {
            (Published::Won, Published::Lost(lost)) => ("a", lost),
            (Published::Lost(lost), Published::Won) => ("b", lost),
            other => panic!("exactly one publisher must win: {other:?}"),
        };
        assert_eq!(*lost, RepoInfoV3 { n: 7, data: data(7, winner) });
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(7));
        let latest =
            fetch_latest(storage.as_ref(), &ctx, CAP, None, Freshness::Current).await?;
        assert_eq!(latest.data, data(7, winner));
        Ok(())
    }

    #[tokio_test]
    async fn a_repeated_publish_wins() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for _ in 0..2 {
            let published =
                publish(storage.as_ref(), &ctx, 3, stored(3, "once"), CAP).await?;
            assert!(matches!(published, Published::Won), "{published:?}");
        }
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(3));
        Ok(())
    }

    #[tokio_test]
    async fn a_lost_publisher_writes_no_recent() -> Result<(), Box<dyn std::error::Error>>
    {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_version(storage.as_ref(), &ctx, 9, "first").await?;

        hooks.take();
        let published =
            publish(storage.as_ref(), &ctx, 9, stored(9, "second"), CAP).await?;
        match published {
            Published::Lost(winner) => {
                assert_eq!(*winner, RepoInfoV3 { n: 9, data: data(9, "first") });
            }
            Published::Won => panic!("version 9 was written by another change"),
        }
        assert!(!hooks.take().contains(&"PUT recent".to_string()));
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);
        Ok(())
    }

    #[tokio_test]
    async fn a_failed_recent_write_is_ignored() -> Result<(), Box<dyn std::error::Error>>
    {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_recent_puts.store(true, Ordering::SeqCst);
        let published = publish(storage.as_ref(), &ctx, 2, stored(2, "a"), CAP).await?;
        assert!(matches!(published, Published::Won), "{published:?}");
        assert!(fetch_version(storage.as_ref(), &ctx, 2, CAP).await?.is_some());
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);

        hooks.fail_recent_puts.store(false, Ordering::SeqCst);
        let published = publish(storage.as_ref(), &ctx, 3, stored(3, "b"), CAP).await?;
        assert!(matches!(published, Published::Won), "{published:?}");
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(3));
        Ok(())
    }

    async fn create(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        proposed: u64,
        tag: &str,
    ) -> RepositoryResult<RepoInfoV3> {
        create_first(storage, ctx, proposed, 3, CAP, |n| Ok(data(n, tag))).await
    }

    type Outcome = Arc<Mutex<Option<RepositoryResult<RepoInfoV3>>>>;

    /// A creation of `tag` at `proposed` that runs right after the request `op`.
    fn rival_after(
        hooks: &Hooks,
        storage: &Arc<dyn Storage + Send + Sync>,
        op: &str,
        proposed: u64,
        tag: &'static str,
    ) -> Outcome {
        let outcome = Outcome::default();
        let (storage, kept) = (Arc::clone(storage), Arc::clone(&outcome));
        hooks.interleave(
            op,
            Box::new(move || {
                async move {
                    let settings = Settings::default();
                    let ctx = StorageContext::unattributed(&settings);
                    let created = create(storage.as_ref(), &ctx, proposed, tag).await;
                    *kept.lock().expect("poison lock") = Some(created);
                }
                .boxed()
            }),
        );
        outcome
    }

    fn outcome(outcome: &Outcome) -> RepositoryResult<RepoInfoV3> {
        outcome.lock().expect("poison lock").take().expect("the rival ran")
    }

    async fn roots(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        Ok(storage
            .list_objects(ctx, &format!("{CATALOG_ROOTS_DIR}/"))
            .await?
            .map_ok(|info| format!("{CATALOG_ROOTS_DIR}/{}", info.id))
            .try_collect()
            .await?)
    }

    /// The repository holds one version, `n`, with `tag`, and `recent` holds it.
    async fn only_version(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        n: u64,
        tag: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(roots(storage, ctx).await?, vec![catalog_root_path(n)]);
        assert_eq!(recent(storage, ctx).await?, Some(n));
        let latest = fetch_latest(storage, ctx, CAP, None, Freshness::Current).await?;
        assert_eq!(*latest, RepoInfoV3 { n, data: data(n, tag) });
        Ok(())
    }

    #[tokio_test]
    async fn creating_twice_fails() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let created = create(storage.as_ref(), &ctx, 5, "first").await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data(5, "first") });
        let err = create(storage.as_ref(), &ctx, 6, "second")
            .await
            .expect_err("the repository exists");
        assert!(is_conflict(&err), "{err}");
        only_version(storage.as_ref(), &ctx, 5, "first").await
    }

    #[tokio_test]
    async fn creators_past_the_first_root_check_share_one_number()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // both see no reservation before either writes
        let rival = rival_after(&hooks, &storage, "GET catalog/created", 8, "rival");
        let err = create(storage.as_ref(), &ctx, 5, "mine")
            .await
            .expect_err("the rival created the repository");
        assert!(is_conflict(&err), "{err}");
        assert_eq!(outcome(&rival)?, RepoInfoV3 { n: 8, data: data(8, "rival") });
        only_version(storage.as_ref(), &ctx, 8, "rival").await
    }

    #[tokio_test]
    async fn a_creator_after_the_reservation_takes_its_number()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let rival = rival_after(&hooks, &storage, "CREATE catalog/created", 8, "rival");
        let err = create(storage.as_ref(), &ctx, 5, "mine")
            .await
            .expect_err("the rival created the repository");
        assert!(is_conflict(&err), "{err}");
        assert_eq!(outcome(&rival)?, RepoInfoV3 { n: 5, data: data(5, "rival") });
        only_version(storage.as_ref(), &ctx, 5, "rival").await
    }

    #[tokio_test]
    async fn a_creator_after_the_first_version_loses()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // the rival comes before `recent` holds version 5
        let op = format!("CREATE {}", catalog_root_path(5));
        let rival = rival_after(&hooks, &storage, &op, 8, "rival");
        let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data(5, "mine") });
        let err = outcome(&rival).expect_err("version 5 is the first creator's");
        assert!(is_conflict(&err), "{err}");
        only_version(storage.as_ref(), &ctx, 5, "mine").await
    }

    #[tokio_test]
    async fn a_refused_create_of_nothing_is_tried_again()
    -> Result<(), Box<dyn std::error::Error>> {
        for path in [CATALOG_CREATED.to_string(), catalog_root_path(5)] {
            let (storage, hooks) = hooked().await;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            hooks.refuse(&path, 1);
            let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
            assert_eq!(created, RepoInfoV3 { n: 5, data: data(5, "mine") });
            let creates = hooks
                .take()
                .into_iter()
                .filter(|op| *op == format!("CREATE {path}"))
                .count();
            assert_eq!(creates, 2, "{path}");
            only_version(storage.as_ref(), &ctx, 5, "mine").await?;
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_create_refused_with_nothing_stored_is_a_conflict()
    -> Result<(), Box<dyn std::error::Error>> {
        for path in [CATALOG_CREATED.to_string(), catalog_root_path(5)] {
            let (storage, hooks) = hooked().await;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            hooks.refuse(&path, usize::MAX);
            let err = create(storage.as_ref(), &ctx, 5, "mine")
                .await
                .expect_err("the create stays refused");
            assert!(is_conflict(&err), "{path}: {err}");
            let creates = hooks
                .take()
                .into_iter()
                .filter(|op| *op == format!("CREATE {path}"))
                .count();
            assert_eq!(creates, 1 + ABSENT_RETRY_DELAYS_MS.len(), "{path}");
            assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
            assert_eq!(recent(storage.as_ref(), &ctx).await?, None);
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_crash_after_the_reservation() -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_root_creates.store(true, Ordering::SeqCst);
        create(storage.as_ref(), &ctx, 5, "crashed")
            .await
            .expect_err("the version create fails");
        assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);

        hooks.fail_root_creates.store(false, Ordering::SeqCst);
        let created = create_first(storage.as_ref(), &ctx, 9, 3, CAP, |n| {
            assert_eq!(n, 5);
            Ok(data(n, "next"))
        })
        .await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data(5, "next") });
        only_version(storage.as_ref(), &ctx, 5, "next").await
    }

    #[tokio_test]
    async fn a_failed_first_recent_write_still_creates()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_recent_puts.store(true, Ordering::SeqCst);
        let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data(5, "mine") });
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);
        let latest =
            fetch_latest(storage.as_ref(), &ctx, CAP, None, Freshness::Current).await?;
        assert_eq!(*latest, created);

        hooks.fail_recent_puts.store(false, Ordering::SeqCst);
        let err = create(storage.as_ref(), &ctx, 9, "next")
            .await
            .expect_err("version 5 exists");
        assert!(is_conflict(&err), "{err}");
        assert_eq!(roots(storage.as_ref(), &ctx).await?, vec![catalog_root_path(5)]);
        Ok(())
    }

    #[tokio_test]
    async fn a_lost_reply_to_the_first_version_is_a_win()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.lose_reply(&catalog_root_path(5));
        let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data(5, "mine") });
        only_version(storage.as_ref(), &ctx, 5, "mine").await
    }

    #[tokio_test]
    async fn a_malformed_reservation_is_malformed()
    -> Result<(), Box<dyn std::error::Error>> {
        let held: [&[u8]; 5] = [b"007", b"+7", b"x", b"", &[0xff, 0xfe]];
        for held in held {
            let storage = new_in_memory_storage().await?;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            storage
                .put_object(
                    &ctx,
                    CATALOG_CREATED,
                    Bytes::copy_from_slice(held),
                    None,
                    vec![],
                    WriteHint::Atomic,
                )
                .await?;
            let err = create(storage.as_ref(), &ctx, 5, "mine")
                .await
                .expect_err("catalog/created holds no number");
            match &err.kind {
                RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                    V3Error::Malformed(m),
                )) => assert!(m.contains(CATALOG_CREATED), "{m}"),
                _ => panic!("expected a malformed repository for {held:?}: {err}"),
            }
            assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
            assert_eq!(recent(storage.as_ref(), &ctx).await?, None);
        }
        Ok(())
    }

    async fn put_roots(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        roots: impl IntoIterator<Item = u64>,
    ) -> RepositoryResult<()> {
        for n in roots {
            assert!(claim_version(storage, ctx, n, version(n)).await?.is_none());
        }
        Ok(())
    }

    async fn root(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        n: u64,
    ) -> Result<Arc<RepoInfoV3>, Box<dyn std::error::Error>> {
        Ok(fetch_version(storage, ctx, n, CAP).await?.ok_or("no root")?.0)
    }

    fn gets(hooks: &Hooks) -> usize {
        hooks.take().iter().filter(|op| op.starts_with("GET ")).count()
    }

    #[tokio_test]
    async fn find_current_returns_from_when_nothing_is_above()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, 1..=3).await?;
        let from = root(storage.as_ref(), &ctx, 3).await?;
        let current =
            find_current(storage.as_ref(), &ctx, CAP, Arc::clone(&from)).await?;
        assert!(Arc::ptr_eq(&current, &from));
        Ok(())
    }

    #[tokio_test]
    async fn find_current_finds_one_and_two_above()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, 1..=4).await?;
        let from = root(storage.as_ref(), &ctx, 3).await?;
        let current =
            find_current(storage.as_ref(), &ctx, CAP, Arc::clone(&from)).await?;
        assert_eq!(*current, RepoInfoV3 { n: 4, data: data(4, "4") });
        put_roots(storage.as_ref(), &ctx, [5]).await?;
        let current = find_current(storage.as_ref(), &ctx, CAP, from).await?;
        assert_eq!(*current, RepoInfoV3 { n: 5, data: data(5, "5") });
        Ok(())
    }

    #[tokio_test]
    async fn find_current_finds_far_versions() -> Result<(), Box<dyn std::error::Error>> {
        for last in [150, 1000] {
            let (storage, hooks) = hooked().await;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            put_roots(storage.as_ref(), &ctx, 1..=last).await?;
            let from = root(storage.as_ref(), &ctx, 1).await?;
            hooks.take();
            let current = find_current(storage.as_ref(), &ctx, CAP, from).await?;
            assert_eq!(current.n, last);
            let gets = gets(&hooks);
            assert!(gets < 60, "{gets} GETs to find {last}");
        }
        Ok(())
    }

    #[tokio_test]
    async fn find_current_from_first_searches_up_from_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, 5..=40).await?;
        let current = find_current_from_first(storage.as_ref(), &ctx, CAP, 5).await?;
        assert_eq!(*current, RepoInfoV3 { n: 40, data: data(40, "40") });
        Ok(())
    }

    #[tokio_test]
    async fn a_denied_probe_is_missing() -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, 1..=2).await?;
        let from = root(storage.as_ref(), &ctx, 2).await?;
        hooks.deny_missing.store(true, Ordering::SeqCst);
        let current = find_current(storage.as_ref(), &ctx, CAP, from).await?;
        assert_eq!(current.n, 2);
        Ok(())
    }

    #[tokio_test]
    async fn a_root_whose_ops_disagree_is_malformed()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, [7]).await?;
        assert!(claim_version(storage.as_ref(), &ctx, 8, version(7)).await?.is_none());
        let from = root(storage.as_ref(), &ctx, 7).await?;
        let err = find_current(storage.as_ref(), &ctx, CAP, from)
            .await
            .expect_err("root 8 holds version 7");
        match &err.kind {
            RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                V3Error::Malformed(m),
            )) => assert!(m.contains(&catalog_root_path(8)), "{m}"),
            _ => panic!("expected a malformed repository: {err}"),
        }
        Ok(())
    }

    #[tokio_test]
    async fn garbage_recent_is_no_recent() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        assert!(matches!(
            fetch_recent(storage.as_ref(), &ctx, CAP).await?,
            Recent::Missing
        ));
        let opless = RepoInfoData { ops: BTreeMap::new(), ..data(5, "5") };
        for held in [Bytes::from_static(b"junk"), encode_version(&opless, 3)?] {
            storage
                .put_object(&ctx, RECENT, held, None, vec![], WriteHint::Atomic)
                .await?;
            assert!(matches!(
                fetch_recent(storage.as_ref(), &ctx, CAP).await?,
                Recent::Missing
            ));
        }
        Ok(())
    }

    #[tokio_test]
    async fn recent_round_trips() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        write_recent(storage.as_ref(), &ctx, version(5)).await;
        match fetch_recent(storage.as_ref(), &ctx, CAP).await? {
            Recent::Found(recent) => {
                assert_eq!(*recent, RepoInfoV3 { n: 5, data: data(5, "5") });
            }
            other => panic!("expected recent: {other:?}"),
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_denied_recent_is_reported_as_denied()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.deny_missing.store(true, Ordering::SeqCst);
        match fetch_recent(storage.as_ref(), &ctx, CAP).await? {
            Recent::Denied(StorageError {
                kind: StorageErrorKind::AccessDenied(_),
                ..
            }) => {}
            other => panic!("expected a denied recent: {other:?}"),
        }
        write_recent(storage.as_ref(), &ctx, version(5)).await;
        assert!(matches!(
            fetch_recent(storage.as_ref(), &ctx, CAP).await?,
            Recent::Found(recent) if recent.n == 5
        ));
        Ok(())
    }

    #[tokio_test]
    async fn find_current_from_first_without_first_root_doesnt_exist()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let err = find_current_from_first(storage.as_ref(), &ctx, CAP, 5)
            .await
            .expect_err("no root 5");
        assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");
        assert!(!first_root_exists(storage.as_ref(), &ctx, CAP).await?);
        reserve_first(storage.as_ref(), &ctx, 5).await?;
        assert!(!first_root_exists(storage.as_ref(), &ctx, CAP).await?);
        put_roots(storage.as_ref(), &ctx, [5]).await?;
        assert!(first_root_exists(storage.as_ref(), &ctx, CAP).await?);
        Ok(())
    }
}
