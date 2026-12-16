//! Repo info versions, `recent`, finding the current version, committing a version and
//! creating a repository: the catalog protocol, the same on every storage. The
//! storage's part is [`Storage::confirm`].
//!
//! Every version's root carries the change id of the update that made it, a token
//! fresh for each create attempt and the token of the root it was built on.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use bytes::Bytes;
use futures::StreamExt as _;
use icechunk_types::error::ICResultCtxExt as _;
use tracing::warn;

use super::RepoInfoV3;
use crate::{
    Storage, StorageError,
    asset_manager::{ic3_plain_metadata, read_all, repo_info_metadata},
    config::Freshness,
    format::{
        format_constants::SpecVersionBin,
        snapshot::Snapshot,
        v3::{
            ids::{CATALOG_CREATED, RECENT, catalog_root_path, snapshot_path},
            page::{ObjectKind, decode_object, encode_object},
            repo_info::{
                ChangeId, RepoInfoData, RootToken, decode_repo_info, encode_repo_info,
            },
        },
    },
    ic3::{V3ResultExt as _, invalid, malformed},
    repository::{
        CatalogUnavailable, RepositoryError, RepositoryErrorKind, RepositoryResult,
    },
    storage::{
        Confirmed, Confirmer, GetModifiedResult, PutCondition, StorageContext,
        StorageErrorKind, VersionInfo, VersionedUpdateResult, WriteHint,
    },
};

const ETAG_PREFIX: &str = "ic3:";

/// Versions are tens of KiB.
const SIZE_HINT: u64 = 64 << 10;

/// Roots read at once while probing: few at first, since the current version is
/// usually where a search starts or just above it.
const FIRST_PROBES: u64 = 2;
const MAX_PROBES: u64 = 32;

/// Searches started over because a root changed while it was read; reads of `recent`;
/// reads of a root or `catalog/created` that find the file replaced (`ESTALE`).
const FIND_TRIES: usize = 3;

/// How long the root of a version known to exist may read as absent before the search
/// fails: longer than a network filesystem client's attribute cache (NFS `acdirmax`,
/// 60 s by default), which can hide a directory another host created.
const KNOWN_ROOT_PATIENCE: Duration = Duration::from_secs(90);
const KNOWN_ROOT_FIRST_DELAY: Duration = Duration::from_millis(100);
const KNOWN_ROOT_MAX_DELAY: Duration = Duration::from_secs(10);

/// Confirms of a root whose reads disagreed.
const CONFIRM_TRIES: usize = 3;

/// Waits before a create-only write is sent again because nothing is there: another
/// writer's upload is in flight, that writer died mid-upload, or a crash lost it.
const ABSENT_RETRY_DELAYS_MS: [u64; 3] = [10, 20, 40];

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

/// A version as storage holds it: decoded from its root or from `recent` (a copy of a
/// confirmed root), or created at its root by this process. Only this module makes
/// them, so a version built in memory is never confirmed as held
/// ([`Storage::confirm`]'s `held`).
#[derive(Debug, Clone, PartialEq)]
pub struct StoredVersion(Arc<RepoInfoV3>);

impl StoredVersion {
    fn new(version: RepoInfoV3) -> Self {
        StoredVersion(Arc::new(version))
    }

    pub fn version(&self) -> &Arc<RepoInfoV3> {
        &self.0
    }

    pub fn into_version(self) -> Arc<RepoInfoV3> {
        self.0
    }
}

impl std::ops::Deref for StoredVersion {
    type Target = RepoInfoV3;

    fn deref(&self) -> &RepoInfoV3 {
        &self.0
    }
}

/// A root as stored.
#[derive(Debug, Clone)]
pub(crate) struct Root {
    pub(crate) version: StoredVersion,
    pub(crate) bytes: Bytes,
}

impl Root {
    fn decode(n: u64, bytes: Bytes, decoded_cap: usize) -> RepositoryResult<Self> {
        let version = StoredVersion::new(decode_version(n, &bytes, decoded_cap)?);
        Ok(Root { version, bytes })
    }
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
    match get_unchanging(storage, ctx, path).await {
        Ok(GetModifiedResult::Modified { data, .. }) => {
            Ok(Some(Bytes::from(read_all(data, SIZE_HINT).await?)))
        }
        Ok(GetModifiedResult::OnLatestVersion) => Err(no_data()),
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => Ok(None),
        Err(err) => Err(err.inject()),
    }
}

/// A GET of a create-only object (a root, `catalog/created`), repeated while it finds
/// the file replaced under its handle (`ESTALE`), up to [`FIND_TRIES`] reads.
async fn get_unchanging(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    path: &str,
) -> Result<GetModifiedResult, StorageError> {
    let mut tries = 1;
    loop {
        match storage.get_object_conditional(ctx, path, None).await {
            Err(err) if is_stale(&err) && tries < FIND_TRIES => tries += 1,
            got => return got,
        }
    }
}

fn no_data() -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::Other(
        "storage answered an unconditional GET with no data".to_string(),
    ))
}

/// What a [`Storage::confirm`] found, decoded.
#[derive(Debug)]
enum Confirmation<T> {
    Present(T),
    Absent,
    /// The reads disagreed.
    Changed,
}

/// [`Storage::confirm`] of root `n`, answered with `decode` of the bytes read, or with
/// `held`, the caller's copy of the root as stored, where the storage confirms that
/// without a read. Only after something was read, which proves read permission: S3/GCS
/// answer a missing key with 403 without list permission.
async fn confirm_root_as<T: Clone>(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    who: Confirmer,
    held: Option<&T>,
    decode: impl FnOnce(Bytes) -> RepositoryResult<T>,
) -> RepositoryResult<Confirmation<T>> {
    let path = catalog_root_path(n);
    match storage.confirm(ctx, &path, who, held.is_some()).await {
        Ok(Confirmed::Present(bytes)) => Ok(Confirmation::Present(decode(bytes)?)),
        Ok(Confirmed::AsHeld) => {
            held.cloned().map(Confirmation::Present).ok_or_else(|| unasked_held(&path))
        }
        Ok(Confirmed::Absent)
        | Err(StorageError { kind: StorageErrorKind::AccessDenied(_), .. }) => {
            Ok(Confirmation::Absent)
        }
        Ok(Confirmed::Changed) => Ok(Confirmation::Changed),
        Err(err) => Err(err.inject()),
    }
}

/// [`confirm_root_as`], answered with the root's version.
async fn confirm_root(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    n: u64,
    who: Confirmer,
    held: Option<&StoredVersion>,
) -> RepositoryResult<Confirmation<StoredVersion>> {
    confirm_root_as(storage, ctx, n, who, held, |bytes| {
        Ok(Root::decode(n, bytes, decoded_cap)?.version)
    })
    .await
}

fn unasked_held(path: &str) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::Other(format!(
        "storage confirmed {path} as held, which wasn't asked"
    )))
}

/// Whether a confirm of `version`'s root finds `version`.
async fn confirms(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    version: &StoredVersion,
    who: Confirmer,
) -> RepositoryResult<bool> {
    Ok(matches!(
        confirm_root(storage, ctx, decoded_cap, version.n, who, Some(version)).await?,
        Confirmation::Present(found) if found.data == version.data
    ))
}

/// [`confirms`] of a version whose root is known to exist: `recent` holds a copy of it,
/// written only once a writer confirmed it, and roots are never deleted. A root read as
/// absent is hidden by a client cache, such as a negative lookup of the directory
/// another host created for it: confirmed again, with backoff, for
/// [`KNOWN_ROOT_PATIENCE`], then [`CatalogUnavailable::KnownVersionMissing`]. Access
/// denied (S3/GCS's answer for a missing key without list permission) isn't a cache:
/// `false`, as [`confirms`].
async fn confirms_known(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    version: &StoredVersion,
    who: Confirmer,
) -> RepositoryResult<bool> {
    let mut delays = known_root_delays();
    loop {
        match storage.confirm(ctx, &catalog_root_path(version.n), who, true).await {
            Ok(Confirmed::Present(bytes)) => {
                let root = Root::decode(version.n, bytes, decoded_cap)?;
                return Ok(root.version.data == version.data);
            }
            Ok(Confirmed::AsHeld) => return Ok(true),
            Ok(Confirmed::Changed)
            | Err(StorageError { kind: StorageErrorKind::AccessDenied(_), .. }) => {
                return Ok(false);
            }
            Err(err) => return Err(err.inject()),
            Ok(Confirmed::Absent) => match delays.next() {
                Some(delay) => crate::rt::sleep(delay).await,
                None => {
                    return Err(unavailable(CatalogUnavailable::KnownVersionMissing {
                        n: version.n,
                        waited_secs: KNOWN_ROOT_PATIENCE.as_secs(),
                    }));
                }
            },
        }
    }
}

/// Doubling waits from [`KNOWN_ROOT_FIRST_DELAY`], each at most
/// [`KNOWN_ROOT_MAX_DELAY`], adding up to [`KNOWN_ROOT_PATIENCE`].
fn known_root_delays() -> impl Iterator<Item = Duration> {
    let mut left = KNOWN_ROOT_PATIENCE;
    std::iter::successors(Some(KNOWN_ROOT_FIRST_DELAY), |delay| {
        Some((*delay * 2).min(KNOWN_ROOT_MAX_DELAY))
    })
    .map_while(move |delay| {
        let delay = delay.min(left);
        left -= delay;
        (!delay.is_zero()).then_some(delay)
    })
}

/// What the GET of `recent` found. Callers treat `Denied` as `Missing` once another
/// read of the same call succeeded, and return its error otherwise.
#[derive(Debug)]
pub(crate) enum Recent {
    Found(StoredVersion),
    /// Missing, or doesn't hold a version.
    Missing,
    /// Access denied: S3/GCS answer a missing key with 403 without list permission.
    Denied(StorageError),
}

/// The version in `recent`, a hint: it can lag. A read that doesn't decode, as one
/// torn by a concurrent replacement, or that finds the file replaced (`ESTALE`) is
/// repeated, up to [`FIND_TRIES`] reads.
pub(crate) async fn fetch_recent(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
) -> RepositoryResult<Recent> {
    let mut tries = 1;
    loop {
        let stored = match storage.get_object_conditional(ctx, RECENT, None).await {
            Ok(GetModifiedResult::Modified { data, .. }) => {
                read_all(data, SIZE_HINT).await?
            }
            Ok(GetModifiedResult::OnLatestVersion) => return Err(no_data()),
            Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => {
                return Ok(Recent::Missing);
            }
            Err(err @ StorageError { kind: StorageErrorKind::AccessDenied(_), .. }) => {
                return Ok(Recent::Denied(err));
            }
            Err(err) if is_stale(&err) && tries < FIND_TRIES => {
                tries += 1;
                continue;
            }
            Err(err) => return Err(err.inject()),
        };
        let data = match decode_data(&stored, decoded_cap) {
            Ok(data) => data,
            Err(_) if tries < FIND_TRIES => {
                tries += 1;
                continue;
            }
            Err(err) => {
                warn!(error = %err, "Ignoring {RECENT}: it doesn't decode");
                return Ok(Recent::Missing);
            }
        };
        let Some(n) = version_of(&data) else {
            warn!("Ignoring {RECENT}: it holds no ops");
            return Ok(Recent::Missing);
        };
        return Ok(Recent::Found(StoredVersion::new(RepoInfoV3 { n, data })));
    }
}

/// A read of a file the filesystem replaced under the open handle.
fn is_stale(err: &StorageError) -> bool {
    matches!(&err.kind, StorageErrorKind::IOError(io)
        if io.kind() == std::io::ErrorKind::StaleNetworkFileHandle)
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

/// The first `recent`, create-only so that creation never replaces a live one. Best
/// effort.
pub(crate) async fn create_recent(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    stored: Bytes,
) {
    let metadata = repo_info_metadata(SpecVersionBin::V3);
    if let Err(err) = storage
        .put_object_conditional(ctx, RECENT, stored, None, metadata, PutCondition::Create)
        .await
    {
        warn!(error = %err, "Failed to create {RECENT}");
    }
}

enum Probe {
    Present(Root),
    /// Missing, or denied: a probe runs only once `recent`, `catalog/created` or a root
    /// was read, which proves read permission, so S3/GCS's 403 for a missing key
    /// without list permission means missing.
    Missing,
}

async fn probe(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    decoded_cap: usize,
) -> RepositoryResult<Probe> {
    match get_unchanging(storage, ctx, &catalog_root_path(n)).await {
        Ok(GetModifiedResult::Modified { data, .. }) => {
            let stored = Bytes::from(read_all(data, SIZE_HINT).await?);
            Ok(Probe::Present(Root::decode(n, stored, decoded_cap)?))
        }
        Ok(GetModifiedResult::OnLatestVersion) => Err(no_data()),
        Err(StorageError {
            kind: StorageErrorKind::ObjectNotFound | StorageErrorKind::AccessDenied(_),
            ..
        }) => Ok(Probe::Missing),
        Err(err) => Err(err.inject()),
    }
}

/// Probes `targets` at once. Callers read the results in order up to the first
/// missing root: an error past it doesn't count.
async fn probe_all(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    targets: impl IntoIterator<Item = u64>,
) -> Vec<(u64, RepositoryResult<Probe>)> {
    futures::future::join_all(
        targets
            .into_iter()
            .map(|n| async move { (n, probe(storage, ctx, n, decoded_cap).await) }),
    )
    .await
}

/// `catalog/created`: the repository's first version number and the token its first
/// root is built on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Created {
    pub(crate) n: u64,
    pub(crate) token: RootToken,
}

impl Created {
    fn encode(&self) -> Bytes {
        format!("{} {}", self.n, self.token).into()
    }

    pub(crate) fn decode(stored: &[u8]) -> RepositoryResult<Self> {
        std::str::from_utf8(stored)
            .ok()
            .and_then(|s| s.split_once(' '))
            .and_then(|(n, token)| {
                Some(Created { n: parse_name(n)?, token: RootToken::parse(token)? })
            })
            .ok_or_else(|| {
                malformed(format!(
                    "{CATALOG_CREATED} doesn't hold a version number and a token: {:?}",
                    Bytes::copy_from_slice(stored)
                ))
            })
    }
}

/// The reservation in `catalog/created`, if there is one.
pub(crate) async fn reserved_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
) -> RepositoryResult<Option<Created>> {
    read_object(storage, ctx, CATALOG_CREATED)
        .await?
        .map(|stored| Created::decode(&stored))
        .transpose()
}

/// A writer's confirm of `catalog/created`: `None` if absent or changing.
async fn confirm_created(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
) -> RepositoryResult<Confirmation<Created>> {
    match storage
        .confirm(ctx, CATALOG_CREATED, Confirmer::Writer, false)
        .await
        .inject()?
    {
        Confirmed::Present(stored) => {
            Ok(Confirmation::Present(Created::decode(&stored)?))
        }
        Confirmed::AsHeld => Err(unasked_held(CATALOG_CREATED)),
        Confirmed::Absent => Ok(Confirmation::Absent),
        Confirmed::Changed => Ok(Confirmation::Changed),
    }
}

/// Where a search for the current version starts.
#[derive(Debug, Clone)]
pub(crate) enum Start {
    /// A version this process read or wrote before.
    Cached(StoredVersion),
    /// The version in `recent`.
    Recent(StoredVersion),
    /// No version: the first root is built on `catalog/created`.
    Created(Created),
}

impl Start {
    fn version(&self) -> Option<&StoredVersion> {
        match self {
            Start::Cached(version) | Start::Recent(version) => Some(version),
            Start::Created(_) => None,
        }
    }

    /// The first number to probe, and the token its root must be built on.
    fn above(&self) -> (Option<u64>, RootToken) {
        match self {
            Start::Cached(version) | Start::Recent(version) => {
                (version.n.checked_add(1), version.data.token)
            }
            Start::Created(created) => (Some(created.n), created.token),
        }
    }
}

/// `recent`, else `catalog/created`. `RepositoryDoesntExist` without either.
async fn read_start(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
) -> RepositoryResult<Start> {
    let (recent, created) = futures::join!(
        fetch_recent(storage, ctx, decoded_cap),
        reserved_first(storage, ctx)
    );
    let denied = match recent? {
        Recent::Found(recent) => return Ok(Start::Recent(recent)),
        Recent::Missing => None,
        Recent::Denied(err) => Some(err),
    };
    // S3/GCS without list permission answer a missing `recent` with 403: a denied
    // `recent` is missing once `catalog/created` was read
    match (created, denied) {
        (Ok(Some(created)), _) => Ok(Start::Created(created)),
        (Ok(None), _) => {
            Err(RepositoryError::capture(RepositoryErrorKind::RepositoryDoesntExist))
        }
        (Err(_), Some(denied)) => Err(denied.inject()),
        (Err(err), None) => Err(err),
    }
}

/// What a search for the current version found.
#[derive(Debug, Clone)]
pub(crate) struct Found {
    pub(crate) version: StoredVersion,
    /// `version` carries the change id searched for.
    pub(crate) own: bool,
    /// The cached version the search started from is no longer in the history, so
    /// `version` may be older.
    pub(crate) dropped: bool,
}

impl Found {
    fn current(version: StoredVersion) -> Self {
        Found { version, own: false, dropped: false }
    }
}

enum Searched {
    Found {
        version: StoredVersion,
        own: bool,
    },
    /// A root changed while it was read: search again from `recent`.
    Again {
        dropped: bool,
    },
    /// `catalog/created` and no first root.
    NoFirstRoot,
}

/// The current version: from `start`, else from `recent` (or `catalog/created`), roots
/// are read up to the first missing one; each must carry the token of the one below.
/// The newest is confirmed, else the one below it is used: its writer confirmed it
/// before building on it. `own`: a writer's change id, whose confirmed root is found
/// instead.
///
/// A root not built on the one below: readers stop below it and warn; writers confirm
/// the one below and stop with [`RepositoryErrorKind::CatalogCorrupted`] if it holds,
/// else search again (a crash replaced it). A writer that finds such a root right above
/// `recent` confirms `recent`'s root again while it reads as absent, see
/// [`confirms_known`].
pub(crate) async fn find_current(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    start: Option<Start>,
    who: Confirmer,
    own: Option<ChangeId>,
) -> RepositoryResult<Found> {
    let mut start = start;
    let mut dropped = false;
    let mut tries = 0;
    let mut unfinished_delays = ABSENT_RETRY_DELAYS_MS.into_iter();
    while tries < FIND_TRIES {
        let from = match start.take() {
            Some(start) => start,
            None => read_start(storage, ctx, decoded_cap).await?,
        };
        match search(storage, ctx, decoded_cap, &from, who, own).await? {
            Searched::Found { version, own } => {
                return Ok(Found { version, own, dropped });
            }
            Searched::Again { dropped: again } => {
                dropped |= again;
                tries += 1;
            }
            // a creator may be writing the first root
            Searched::NoFirstRoot => match unfinished_delays.next() {
                Some(delay) => crate::rt::sleep(Duration::from_millis(delay)).await,
                None => {
                    return Err(RepositoryError::capture(
                        RepositoryErrorKind::CreationUnfinished,
                    ));
                }
            },
        }
    }
    Err(unavailable(CatalogUnavailable::KeptChanging))
}

fn unavailable(why: CatalogUnavailable) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::CatalogUnavailable(why))
}

fn fsync_unsupported(err: &RepositoryError) -> bool {
    matches!(
        err.kind,
        RepositoryErrorKind::StorageError(StorageErrorKind::DirectoryFsyncUnsupported)
    )
}

/// A reader that can't confirm on a filesystem without directory fsync uses
/// `recent`'s version; without one, the error.
async fn recent_instead(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    start: &Start,
    err: RepositoryError,
) -> RepositoryResult<StoredVersion> {
    let recent = match start {
        Start::Recent(recent) => Some(recent.clone()),
        Start::Cached(_) | Start::Created(_) => {
            match fetch_recent(storage, ctx, decoded_cap).await? {
                Recent::Found(recent) => Some(recent),
                Recent::Missing | Recent::Denied(_) => None,
            }
        }
    };
    match recent {
        Some(recent) => {
            warn!(error = %err, "Reading {RECENT}'s version: newer ones can't be confirmed");
            Ok(recent)
        }
        None => Err(err),
    }
}

async fn search(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    start: &Start,
    who: Confirmer,
    own: Option<ChangeId>,
) -> RepositoryResult<Searched> {
    let (mut next, mut below_token) = start.above();
    // the newest root found above `start`, and the one below it unless that is the
    // start's
    let mut top: Option<Root> = None;
    let mut prev: Option<StoredVersion> = None;
    let mut own_root: Option<Root> = None;
    let mut batch = FIRST_PROBES;
    'probe: while let Some(first) = next {
        let targets = (0..batch).map_while(|i| first.checked_add(i));
        for (n, probed) in probe_all(storage, ctx, decoded_cap, targets).await {
            let Probe::Present(root) = probed? else { break 'probe };
            if root.version.data.base_token != below_token {
                match fork(storage, ctx, decoded_cap, start, top.as_ref(), n, who).await?
                {
                    Fork::Stop => break 'probe,
                    Fork::Again { dropped } => return Ok(Searched::Again { dropped }),
                    Fork::Use(version) => {
                        return Ok(Searched::Found { version, own: false });
                    }
                }
            }
            below_token = root.version.data.token;
            if own_root.is_none() && own == Some(root.version.data.change_id) {
                own_root = Some(root.clone());
            }
            prev = top.replace(root).map(|below| below.version);
            next = n.checked_add(1);
        }
        batch = (batch * 2).min(MAX_PROBES);
    }

    let Some(top) = top else {
        return match start {
            Start::Recent(recent) => {
                Ok(Searched::Found { version: recent.clone(), own: false })
            }
            // a writer builds only on a version a writer confirmed: a cached one may
            // come from a reader's confirm
            Start::Cached(cached) if who == Confirmer::Writer => {
                if confirms(storage, ctx, decoded_cap, cached, Confirmer::Writer).await? {
                    Ok(Searched::Found { version: cached.clone(), own: false })
                } else {
                    warn!(
                        n = cached.n,
                        "A version read before is no longer in the repository's history"
                    );
                    Ok(Searched::Again { dropped: true })
                }
            }
            Start::Cached(cached) => {
                Ok(Searched::Found { version: cached.clone(), own: false })
            }
            Start::Created(_) => Ok(Searched::NoFirstRoot),
        };
    };
    let below = prev.or_else(|| start.version().cloned());
    let held = Some(&top.version);
    let (current, confirmed) =
        match confirm_root(storage, ctx, decoded_cap, top.version.n, who, held).await {
            Ok(Confirmation::Present(found)) if found.data == top.version.data => {
                (top.version, true)
            }
            // gone or replaced: its writer confirmed the root below before building on it
            Ok(_) => match below {
                Some(below) => (below, false),
                None => return Ok(Searched::Again { dropped: false }),
            },
            Err(err) if who == Confirmer::Reader && fsync_unsupported(&err) => {
                let recent =
                    recent_instead(storage, ctx, decoded_cap, start, err).await?;
                return Ok(Searched::Found { version: recent, own: false });
            }
            Err(err) => return Err(err),
        };
    if let Some(own_root) = own_root {
        if confirmed && own_root.version.n == current.n {
            return Ok(Searched::Found { version: current, own: true });
        }
        if confirms(storage, ctx, decoded_cap, &own_root.version, Confirmer::Writer)
            .await?
        {
            return Ok(Searched::Found { version: own_root.version, own: true });
        }
        return Ok(Searched::Again { dropped: false });
    }
    Ok(Searched::Found { version: current, own: false })
}

enum Fork {
    /// Use the versions below it.
    Stop,
    Again {
        dropped: bool,
    },
    /// A reader that can't confirm uses this version, `recent`'s.
    Use(StoredVersion),
}

/// Root `n` doesn't carry the token of the root below it: `below`, or else the start's.
async fn fork(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    start: &Start,
    below: Option<&Root>,
    n: u64,
    who: Confirmer,
) -> RepositoryResult<Fork> {
    let from_cache = below.is_none() && matches!(start, Start::Cached(_));
    match who {
        Confirmer::Reader => {
            // a version read before may be one a crash replaced
            if let (true, Start::Cached(cached)) = (from_cache, start) {
                match confirms(storage, ctx, decoded_cap, cached, Confirmer::Reader).await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        warn!(
                            n = cached.n,
                            "A version read before is no longer in the repository's history"
                        );
                        return Ok(Fork::Again { dropped: true });
                    }
                    Err(err) if fsync_unsupported(&err) => {
                        let recent =
                            recent_instead(storage, ctx, decoded_cap, start, err).await?;
                        return Ok(Fork::Use(recent));
                    }
                    Err(err) => return Err(err),
                }
            }
            warn!(n, "Version {n} isn't built on the version below it; reading below it");
            Ok(Fork::Stop)
        }
        Confirmer::Writer => {
            let holds = match (below, start) {
                (Some(below), _) => {
                    confirms(storage, ctx, decoded_cap, &below.version, Confirmer::Writer)
                        .await?
                }
                (None, Start::Cached(version)) => {
                    confirms(storage, ctx, decoded_cap, version, Confirmer::Writer)
                        .await?
                }
                (None, Start::Recent(version)) => {
                    confirms_known(storage, ctx, decoded_cap, version, Confirmer::Writer)
                        .await?
                }
                (None, Start::Created(created)) => {
                    matches!(
                        confirm_created(storage, ctx).await?,
                        Confirmation::Present(held) if held == *created
                    )
                }
            };
            if holds {
                let first = below.is_none() && matches!(start, Start::Created(_));
                Err(RepositoryError::capture(RepositoryErrorKind::CatalogCorrupted {
                    n,
                    first,
                }))
            } else {
                Ok(Fork::Again { dropped: from_cache })
            }
        }
    }
}

/// Whether the repository's first root exists, per `catalog/created`.
pub(crate) async fn first_root_exists(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
) -> RepositoryResult<bool> {
    Ok(first_root_number(storage, ctx, decoded_cap).await?.is_some())
}

/// The repository's first version number, per `catalog/created`, if its root exists.
pub(crate) async fn first_root_number(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
) -> RepositoryResult<Option<u64>> {
    let Some(created) = reserved_first(storage, ctx).await? else {
        return Ok(None);
    };
    let exists = fetch_version(storage, ctx, created.n, decoded_cap).await?.is_some();
    Ok(exists.then_some(created.n))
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

/// The current version per `freshness`. [`Freshness::Current`]: [`find_current`] from
/// `cached`, else from `recent`. [`Freshness::Recent`], on a storage with conditional
/// updates: `recent`, unless `cached` is newer, and the first version's search without
/// `recent`; on other storages `recent` can lag, so as `Current`.
/// `RepositoryDoesntExist` without `recent` or `catalog/created`.
pub(crate) async fn fetch_latest(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    cached: Option<&StoredVersion>,
    freshness: Freshness,
    who: Confirmer,
) -> RepositoryResult<Found> {
    let cached = cached.cloned();
    if freshness == Freshness::Recent
        && storage.supports_conditional_updates().await.inject()?
    {
        let start = match cached {
            // readers never go back; reading `cached` proved read permission, so a
            // denied `recent` is missing
            Some(cached) => {
                return Ok(Found::current(
                    match fetch_recent(storage, ctx, decoded_cap).await? {
                        Recent::Found(recent) if recent.n > cached.n => recent,
                        Recent::Found(_) | Recent::Missing | Recent::Denied(_) => cached,
                    },
                ));
            }
            None => read_start(storage, ctx, decoded_cap).await?,
        };
        if let Start::Recent(recent) = start {
            return Ok(Found::current(recent));
        }
        return find_current(storage, ctx, decoded_cap, Some(start), who, None).await;
    }
    find_current(storage, ctx, decoded_cap, cached.map(Start::Cached), who, None).await
}

fn conflict() -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::RepoInfoUpdated)
}

fn outcome_unknown(cause: Option<RepositoryErrorKind>) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::UpdateOutcomeUnknown {
        cause: cause.map(Box::new),
    })
}

/// Where a create-only write of a root went.
#[derive(Debug)]
pub(crate) enum Linked {
    /// The root that landed carries this update's change id.
    Ours(Root),
    /// Another change's root is there.
    Theirs(Root),
}

/// What [`Update::begin`] found.
#[derive(Debug)]
pub(crate) enum Begun {
    /// A root of this update landed already: the update is done.
    Landed(StoredVersion),
    /// The version to build on.
    Base(Found),
}

/// What [`Update::commit`] did.
#[derive(Debug)]
pub(crate) enum Committed {
    Won(StoredVersion),
    /// Another change took the number first, with this version.
    Lost(StoredVersion),
}

/// One catalog update across its attempts. Its errors: `UpdateOutcomeUnknown` when a
/// root of it may land unseen; `UpdateNotApplied` when none did and none will.
#[derive(Debug)]
pub(crate) struct Update {
    change: ChangeId,
    /// The numbers its create-only writes went to, where no confirmed root was seen
    /// since.
    linked: BTreeSet<u64>,
    /// One of its create-only writes failed in a way that may still take effect.
    indefinite: bool,
}

impl Update {
    pub(crate) fn new() -> Self {
        Update { change: ChangeId::random(), linked: BTreeSet::new(), indefinite: false }
    }

    /// Whether a root of this update may land, or have landed, unseen.
    pub(crate) fn may_have_landed(&self) -> bool {
        !self.linked.is_empty()
    }

    /// Step 1: the current version from `start`, else from `recent`, unless a root of
    /// this update landed: one found there or at a number its writes went to.
    pub(crate) async fn begin(
        &mut self,
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        decoded_cap: usize,
        start: Option<Start>,
    ) -> RepositoryResult<Begun> {
        let found = find_current(
            storage,
            ctx,
            decoded_cap,
            start,
            Confirmer::Writer,
            Some(self.change),
        )
        .await?;
        if found.own {
            self.linked.clear();
            return Ok(Begun::Landed(found.version));
        }
        // a write that failed can land late, below a newer `recent`
        for n in self.linked.clone() {
            match confirm_root(storage, ctx, decoded_cap, n, Confirmer::Writer, None)
                .await?
            {
                Confirmation::Present(version)
                    if version.data.change_id == self.change =>
                {
                    self.linked.clear();
                    return Ok(Begun::Landed(version));
                }
                Confirmation::Present(_) => {
                    self.linked.remove(&n);
                }
                Confirmation::Absent | Confirmation::Changed => {}
            }
        }
        Ok(Begun::Base(found))
    }

    /// Steps 2 and 3: `data` as the version after `base`, then, if it landed, `recent`,
    /// best effort.
    pub(crate) async fn commit(
        &mut self,
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        decoded_cap: usize,
        zstd_level: i32,
        base: &RepoInfoV3,
        data: RepoInfoData,
    ) -> RepositoryResult<Committed> {
        let n = base
            .n
            .checked_add(1)
            .ok_or_else(|| invalid("repo info version numbers are exhausted"))?;
        let linked = self
            .link(storage, ctx, decoded_cap, zstd_level, n, base.data.token, data)
            .await?;
        match linked {
            Linked::Ours(root) => {
                write_recent(storage, ctx, root.bytes).await;
                Ok(Committed::Won(root.version))
            }
            Linked::Theirs(root) => Ok(Committed::Lost(root.version)),
        }
    }

    /// Steps 2.1–2.4: create-only writes of root `n`, built on `base_token`, each with
    /// a fresh token, until a confirm finds a root there.
    #[expect(clippy::too_many_arguments)]
    async fn link(
        &mut self,
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        decoded_cap: usize,
        zstd_level: i32,
        n: u64,
        base_token: RootToken,
        mut data: RepoInfoData,
    ) -> RepositoryResult<Linked> {
        data.change_id = self.change;
        data.base_token = base_token;
        let path = catalog_root_path(n);
        let mut delays = ABSENT_RETRY_DELAYS_MS.into_iter();
        let mut failure = None;
        loop {
            data.token = RootToken::random();
            let stored = encode_version(&data, zstd_level)?;
            let metadata = repo_info_metadata(SpecVersionBin::V3);
            let created = match storage
                .put_object_conditional(
                    ctx,
                    &path,
                    stored.clone(),
                    None,
                    metadata,
                    PutCondition::Create,
                )
                .await
            {
                Ok(VersionedUpdateResult::Updated { .. }) => true,
                Ok(VersionedUpdateResult::NotOnLatestVersion) => false,
                Err(err) => {
                    // it may still land
                    self.indefinite = true;
                    failure = Some(RepositoryErrorKind::StorageError(err.kind));
                    false
                }
            };
            let ours = created.then(|| {
                let version = StoredVersion::new(RepoInfoV3 { n, data: data.clone() });
                Root { version, bytes: stored }
            });
            self.linked.insert(n);
            match confirm_landed(storage, ctx, decoded_cap, n, ours.as_ref()).await {
                Ok(Confirmation::Present(root)) => {
                    self.linked.remove(&n);
                    return Ok(if root.version.data.change_id == self.change {
                        Linked::Ours(root)
                    } else {
                        Linked::Theirs(root)
                    });
                }
                Ok(Confirmation::Absent) => {}
                Ok(Confirmation::Changed) => return Err(outcome_unknown(None)),
                Err(err) => return Err(outcome_unknown(Some(err.kind))),
            }
            let Some(delay) = delays.next() else { break };
            crate::rt::sleep(Duration::from_millis(delay)).await;
        }
        if self.indefinite {
            Err(outcome_unknown(failure))
        } else {
            Err(RepositoryError::capture(RepositoryErrorKind::UpdateNotApplied {
                reason: format!(
                    "version {n} was missing after each of {} create-only writes",
                    ABSENT_RETRY_DELAYS_MS.len() + 1
                ),
            }))
        }
    }
}

/// A writer's confirm of root `n`, again while its reads disagree. `ours`: the root
/// this writer's acknowledged create-only write put there.
async fn confirm_landed(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    n: u64,
    ours: Option<&Root>,
) -> RepositoryResult<Confirmation<Root>> {
    let mut confirmed = Confirmation::Changed;
    for _ in 0..CONFIRM_TRIES {
        confirmed = confirm_root_as(storage, ctx, n, Confirmer::Writer, ours, |bytes| {
            Root::decode(n, bytes, decoded_cap)
        })
        .await?;
        if !matches!(confirmed, Confirmation::Changed) {
            break;
        }
    }
    Ok(confirmed)
}

/// Whether the root holds only what an Icechunk 3 creation writes before its first
/// root: `catalog/created` and the initial snapshot, or one of them. Listings don't
/// show the filesystem storage's temporaries or empty directories.
pub(crate) async fn holds_only_unfinished_creation(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
) -> RepositoryResult<bool> {
    let initial = snapshot_path(&Snapshot::INITIAL_SNAPSHOT_ID);
    let mut listed = storage.list_objects(ctx, "").await.inject()?;
    let mut any = false;
    while let Some(info) = listed.next().await {
        let key = info.inject()?.id;
        if key != CATALOG_CREATED && key != initial {
            return Ok(false);
        }
        any = true;
    }
    Ok(any)
}

/// Whether `recent` or the repository's first root exists.
async fn repository_exists(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
) -> RepositoryResult<bool> {
    let recent = fetch_recent(storage, ctx, decoded_cap).await?;
    Ok(matches!(recent, Recent::Found(_))
        || first_root_exists(storage, ctx, decoded_cap).await?)
}

/// Reserves the repository's first version: `proposed` and a fresh token, unless
/// another creator's reservation is in `catalog/created`. Every creator uses that
/// reservation, so a repository has one first version. Confirmed. If it stays
/// missing, the verdicts of a root's create-only writes: `UpdateOutcomeUnknown` if a
/// write failed in a way that may still take effect, else `UpdateNotApplied`.
pub(crate) async fn reserve_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    proposed: u64,
) -> RepositoryResult<Created> {
    let mut delays = ABSENT_RETRY_DELAYS_MS.into_iter();
    let mut failure = None;
    loop {
        let proposal = Created { n: proposed, token: RootToken::random() }.encode();
        if let Err(err) = storage
            .put_object_conditional(
                ctx,
                CATALOG_CREATED,
                proposal,
                None,
                ic3_plain_metadata(),
                PutCondition::Create,
            )
            .await
        {
            // it may still land
            failure = Some(RepositoryErrorKind::StorageError(err.kind));
        }
        let mut confirmed = Confirmation::Changed;
        for _ in 0..CONFIRM_TRIES {
            confirmed = match confirm_created(storage, ctx).await {
                Ok(confirmed) => confirmed,
                // it may have landed
                Err(err) => return Err(outcome_unknown(Some(err.kind))),
            };
            if !matches!(confirmed, Confirmation::Changed) {
                break;
            }
        }
        match confirmed {
            Confirmation::Present(created) => return Ok(created),
            Confirmation::Absent => {}
            Confirmation::Changed => return Err(outcome_unknown(None)),
        }
        let Some(delay) = delays.next() else { break };
        crate::rt::sleep(Duration::from_millis(delay)).await;
    }
    match failure {
        Some(cause) => Err(outcome_unknown(Some(cause))),
        None => Err(RepositoryError::capture(RepositoryErrorKind::UpdateNotApplied {
            reason: format!(
                "{CATALOG_CREATED} was missing after each of {} create-only writes",
                ABSENT_RETRY_DELAYS_MS.len() + 1
            ),
        })),
    }
}

/// The repository's first root, `data` at `created`'s number, built on its token.
pub(crate) async fn create_first_root(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    zstd_level: i32,
    created: &Created,
    data: RepoInfoData,
) -> RepositoryResult<Linked> {
    Update::new()
        .link(storage, ctx, decoded_cap, zstd_level, created.n, created.token, data)
        .await
}

/// Creates the repository's first version, at `proposed` unless another creator
/// reserved a number first, with the data `build` makes for that number, then the first
/// `recent`. A conflict if `recent` or the first root exists.
pub(crate) async fn create_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    proposed: u64,
    zstd_level: i32,
    decoded_cap: usize,
    build: impl FnOnce(u64) -> RepositoryResult<RepoInfoData>,
) -> RepositoryResult<StoredVersion> {
    if repository_exists(storage, ctx, decoded_cap).await? {
        return Err(conflict());
    }
    let created = reserve_first(storage, ctx, proposed).await?;
    let data = build(created.n)?;
    match create_first_root(storage, ctx, decoded_cap, zstd_level, &created, data).await?
    {
        Linked::Ours(root) => {
            create_recent(storage, ctx, root.bytes).await;
            Ok(root.version)
        }
        Linked::Theirs(_) => Err(conflict()),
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
            ListInfo, Settings, StorageResult, VersionedUpdateResult,
            intercepting::{Intercept, InterceptingStorage},
        },
    };

    type Backend<'a> = &'a (dyn Storage + Send + Sync);
    type TestResult = Result<(), Box<dyn std::error::Error>>;

    const CAP: usize = 1 << 20;

    /// The token of the test roots at `n`; `catalog/created` holds the one below the
    /// first.
    fn token(n: u64) -> RootToken {
        let mut bytes = [0xaa; 12];
        bytes[..8].copy_from_slice(&n.to_be_bytes());
        RootToken(bytes)
    }

    /// A minimal version `n`, built on the test root `n - 1`: branch `main`, a tag
    /// named `tag` and op `n`.
    fn data(n: u64, tag: &str) -> RepoInfoData {
        let snap = SnapshotId::new([1; 12]);
        let at = DateTime::from_timestamp_micros(1_000_000).expect("valid timestamp");
        RepoInfoData {
            token: token(n),
            change_id: ChangeId([7; 12]),
            base_token: token(n.wrapping_sub(1)),
            status: StoredRepoStatus::for_tests(
                generated::RepoAvailability::Online,
                at,
                None,
            ),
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

    /// The tag a test version was written with.
    fn tag(version: &RepoInfoV3) -> &str {
        version.data.tags.keys().next().map_or("", String::as_str)
    }

    fn failure(what: &str) -> StorageError {
        StorageError::capture(StorageErrorKind::Other(format!("injected: {what}")))
    }

    type Action = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

    /// What an injected confirm answers.
    #[derive(Debug, Clone, Copy)]
    enum Answer {
        Absent,
        Changed,
        FsyncUnsupported,
        Failure,
        /// S3/GCS's answer for a missing key without list permission.
        Denied,
    }

    /// Records the requests in order and, on demand: fails PUTs of `recent` and
    /// creates of roots, holds back the bytes of failed root creates, answers GETs of
    /// missing objects with access denied, refuses create-only PUTs without storing
    /// anything, answers one create-only PUT as refused after storing it, answers
    /// confirms of a path, makes GETs of a path torn or stale, and runs an action right
    /// after a given request.
    #[derive(Default)]
    struct Hooks {
        log: Mutex<Vec<String>>,
        fail_recent_puts: AtomicBool,
        fail_root_creates: AtomicBool,
        fail_created_creates: AtomicBool,
        /// Paths whose GETs fail.
        fail_gets: Mutex<Vec<String>>,
        /// Failed root creates keep their bytes here instead of storing them.
        held_back: Mutex<Vec<(String, Bytes)>>,
        deny_missing: AtomicBool,
        no_conditional_updates: AtomicBool,
        /// A path and how many more of its create-only PUTs to refuse.
        refused: Mutex<Option<(String, usize)>>,
        lost_reply: Mutex<Option<String>>,
        answers: Mutex<Vec<(String, Answer)>>,
        interleaved: Mutex<Option<(String, Action)>>,
        /// How the next GETs of a path go wrong, in order.
        bad_reads: Mutex<Vec<(String, BadRead)>>,
        /// Pass confirms' `held` on, so the in-memory backend answers `AsHeld` as object
        /// stores do. Off, every confirm reads, as on a filesystem.
        honor_held: AtomicBool,
    }

    /// A GET that goes wrong.
    #[derive(Debug, Clone, Copy)]
    enum BadRead {
        /// The bytes with the last one flipped: the checksum doesn't match.
        Torn,
        /// `ESTALE`.
        Stale,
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

        /// The next confirms of `path` answer `answers`, in order.
        fn answer(&self, path: &str, answers: impl IntoIterator<Item = Answer>) {
            self.answers
                .lock()
                .expect("poison lock")
                .extend(answers.into_iter().map(|answer| (path.to_string(), answer)));
        }

        fn take_answer(&self, path: &str) -> Option<Answer> {
            let mut answers = self.answers.lock().expect("poison lock");
            let at = answers.iter().position(|(at, _)| at == path)?;
            Some(answers.remove(at).1)
        }

        /// The next GETs of `path` go wrong as `reads`, in order.
        fn bad_reads(&self, path: &str, reads: &[BadRead]) {
            self.bad_reads
                .lock()
                .expect("poison lock")
                .extend(reads.iter().map(|read| (path.to_string(), *read)));
        }

        fn take_bad_read(&self, path: &str) -> Option<BadRead> {
            let mut bad = self.bad_reads.lock().expect("poison lock");
            let at = bad.iter().position(|(at, _)| at == path)?;
            Some(bad.remove(at).1)
        }

        /// The first held-back create.
        fn first_held_back(&self) -> (String, Bytes) {
            self.held_back.lock().expect("poison lock").first().cloned().expect("held")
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
        async fn supports_conditional_updates(
            &self,
            backend: Backend<'_>,
        ) -> StorageResult<bool> {
            if self.no_conditional_updates.load(Ordering::SeqCst) {
                return Ok(false);
            }
            backend.supports_conditional_updates().await
        }

        async fn confirm(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            path: &str,
            who: Confirmer,
            held: bool,
        ) -> StorageResult<Confirmed> {
            let op = format!("CONFIRM {path}");
            self.record(format!("{op} {who:?}"));
            let confirmed = match self.take_answer(path) {
                Some(Answer::Absent) => Ok(Confirmed::Absent),
                Some(Answer::Changed) => Ok(Confirmed::Changed),
                Some(Answer::FsyncUnsupported) => Err(StorageError::capture(
                    StorageErrorKind::DirectoryFsyncUnsupported,
                )),
                Some(Answer::Failure) => Err(failure("confirm")),
                Some(Answer::Denied) => Err(StorageError::capture(
                    StorageErrorKind::AccessDenied("injected".to_string()),
                )),
                None => {
                    let held = held && self.honor_held.load(Ordering::SeqCst);
                    backend.confirm(ctx, path, who, held).await
                }
            };
            self.after(&op).await;
            confirmed
        }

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
            if self.fail_gets.lock().expect("poison lock").iter().any(|p| p == path) {
                return Err(failure("GET"));
            }
            match self.take_bad_read(path) {
                Some(BadRead::Stale) => {
                    return Err(StorageError::capture(StorageErrorKind::IOError(
                        std::io::Error::from(std::io::ErrorKind::StaleNetworkFileHandle),
                    )));
                }
                Some(BadRead::Torn) => {
                    let got = backend.get_object_conditional(ctx, path, None).await?;
                    let GetModifiedResult::Modified { data, new_version } = got else {
                        return Ok(got);
                    };
                    let mut bytes = read_all(data, SIZE_HINT).await.map_err(|err| {
                        StorageError::capture(StorageErrorKind::Other(err.to_string()))
                    })?;
                    if let Some(last) = bytes.last_mut() {
                        *last ^= 0xff;
                    }
                    return Ok(GetModifiedResult::Modified {
                        data: Box::pin(std::io::Cursor::new(bytes)),
                        new_version,
                    });
                }
                None => {}
            }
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
            if path == RECENT && self.fail_recent_puts.load(Ordering::SeqCst) {
                return Err(failure("recent create"));
            }
            if path == CATALOG_CREATED && self.fail_created_creates.load(Ordering::SeqCst)
            {
                return Err(failure("catalog/created create"));
            }
            if path.starts_with("catalog/roots/")
                && self.fail_root_creates.load(Ordering::SeqCst)
            {
                self.held_back
                    .lock()
                    .expect("poison lock")
                    .push((path.to_string(), bytes));
                return Err(failure("root create"));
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

    fn get(n: u64) -> String {
        format!("GET {}", catalog_root_path(n))
    }

    fn create_op(n: u64) -> String {
        format!("CREATE {}", catalog_root_path(n))
    }

    fn confirm_op(n: u64, who: Confirmer) -> String {
        format!("CONFIRM {} {who:?}", catalog_root_path(n))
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

    async fn put_object(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
    ) -> StorageResult<()> {
        storage.put_object(ctx, path, bytes, None, vec![], WriteHint::Atomic).await
    }

    /// `catalog/created` with `first` and the token of the test root below it.
    async fn reserve(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        first: u64,
    ) -> StorageResult<()> {
        let created = Created { n: first, token: token(first - 1) };
        put_object(storage, ctx, CATALOG_CREATED, created.encode()).await
    }

    async fn put_roots(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        roots: impl IntoIterator<Item = u64>,
    ) -> StorageResult<()> {
        for n in roots {
            put_object(storage, ctx, &catalog_root_path(n), version(n)).await?;
        }
        Ok(())
    }

    async fn root(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        n: u64,
    ) -> Result<StoredVersion, Box<dyn std::error::Error>> {
        Ok(StoredVersion(fetch_version(storage, ctx, n, CAP).await?.ok_or("no root")?.0))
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

    async fn current(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        start: Option<Start>,
        who: Confirmer,
    ) -> RepositoryResult<Found> {
        find_current(storage, ctx, CAP, start, who, None).await
    }

    async fn latest(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
    ) -> RepositoryResult<StoredVersion> {
        Ok(current(storage, ctx, None, Confirmer::Reader).await?.version)
    }

    /// One attempt of `update`: the next version, tagged `tag`.
    async fn attempt(
        update: &mut Update,
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        tag: &str,
    ) -> RepositoryResult<Committed> {
        match update.begin(storage, ctx, CAP, None).await? {
            Begun::Landed(version) => Ok(Committed::Won(version)),
            Begun::Base(found) => {
                let base = found.version;
                update.commit(storage, ctx, CAP, 3, &base, data(base.n + 1, tag)).await
            }
        }
    }

    async fn commit(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        tag: &str,
    ) -> RepositoryResult<Committed> {
        attempt(&mut Update::new(), storage, ctx, tag).await
    }

    fn won(committed: Committed) -> StoredVersion {
        match committed {
            Committed::Won(version) => version,
            Committed::Lost(winner) => panic!("lost to {winner:?}"),
        }
    }

    fn is_conflict(err: &RepositoryError) -> bool {
        matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated)
    }

    fn is_unknown(err: &RepositoryError) -> bool {
        matches!(err.kind, RepositoryErrorKind::UpdateOutcomeUnknown { .. })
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
    async fn the_reservation_round_trips_and_nothing_else_parses() -> TestResult {
        let created = Created { n: 17, token: token(16) };
        assert_eq!(created.encode(), format!("17 {}", token(16)));
        assert_eq!(Created::decode(&created.encode())?, created);
        let hex = token(16).to_string();
        let held: Vec<Vec<u8>> = vec![
            b"17".to_vec(),
            format!("017 {hex}").into(),
            format!("17  {hex}").into(),
            format!("17 {}", hex.to_uppercase()).into(),
            format!("17 {hex}\n").into(),
            format!("17 {}", &hex[1..]).into(),
            vec![0xff, 0xfe],
        ];
        for held in held {
            let err = Created::decode(&held).expect_err("malformed");
            assert!(
                matches!(
                    &err.kind,
                    RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                        V3Error::Malformed(m)
                    )) if m.contains(CATALOG_CREATED)
                ),
                "{held:?}: {err}"
            );
        }
        Ok(())
    }

    #[tokio_test]
    async fn no_recent_and_no_reservation_is_no_repository() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for freshness in [Freshness::Current, Freshness::Recent] {
            let err = fetch_latest(
                storage.as_ref(),
                &ctx,
                CAP,
                None,
                freshness,
                Confirmer::Reader,
            )
            .await
            .expect_err("an empty storage");
            assert!(
                matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist),
                "{err}"
            );
        }
        // roots without `recent` or `catalog/created` aren't a repository
        put_roots(storage.as_ref(), &ctx, [5]).await?;
        let err = latest(storage.as_ref(), &ctx).await.expect_err("no catalog/created");
        assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn a_reservation_without_its_first_root_is_an_unfinished_creation() -> TestResult
    {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 7).await?;
        hooks.take();
        let err = latest(storage.as_ref(), &ctx).await.expect_err("no root 7");
        assert!(matches!(err.kind, RepositoryErrorKind::CreationUnfinished), "{err}");
        assert_eq!(
            err.kind.to_string(),
            "the repository's creation didn't finish; run create again"
        );
        let searches = hooks.take().iter().filter(|op| **op == get(7)).count();
        assert_eq!(searches, 1 + ABSENT_RETRY_DELAYS_MS.len());

        // a creator that finishes while the search waits
        let creator = Arc::clone(&storage);
        hooks.interleave(
            &get(7),
            Box::new(move || {
                async move {
                    let settings = Settings::default();
                    let ctx = StorageContext::unattributed(&settings);
                    put_roots(creator.as_ref(), &ctx, [7]).await.expect("the first root");
                }
                .boxed()
            }),
        );
        assert_eq!(latest(storage.as_ref(), &ctx).await?.n, 7);
        Ok(())
    }

    #[tokio_test]
    async fn the_search_probes_up_from_recent_and_confirms_the_newest() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        hooks.take();
        let found = latest(storage.as_ref(), &ctx).await?;
        assert_eq!(*found, RepoInfoV3 { n: 5, data: data(5, "5") });
        let log = hooks.take();
        assert_eq!(
            log.iter().cloned().collect::<BTreeSet<_>>(),
            [
                "GET recent".to_string(),
                "GET catalog/created".to_string(),
                // two roots, then four
                get(3),
                get(4),
                get(5),
                get(6),
                get(7),
                get(8),
                confirm_op(5, Confirmer::Reader),
            ]
            .into()
        );
        assert_eq!(log.last(), Some(&confirm_op(5, Confirmer::Reader)));

        write_recent(storage.as_ref(), &ctx, version(4)).await;
        hooks.take();
        let found = current(storage.as_ref(), &ctx, None, Confirmer::Writer).await?;
        assert_eq!(found.version.n, 5);
        assert!(!found.own && !found.dropped);
        let log = hooks.take();
        assert_eq!(log.len(), 5, "{log:?}");
        assert!(log.contains(&get(5)) && log.contains(&get(6)), "{log:?}");
        assert_eq!(log.last(), Some(&confirm_op(5, Confirmer::Writer)));
        Ok(())
    }

    #[tokio_test]
    async fn a_start_with_nothing_above_is_confirmed_only_for_cached_writers()
    -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, [1]).await?;
        let cached = root(storage.as_ref(), &ctx, 1).await?;
        hooks.take();
        let found = current(
            storage.as_ref(),
            &ctx,
            Some(Start::Cached(cached.clone())),
            Confirmer::Writer,
        )
        .await?;
        assert!(Arc::ptr_eq(found.version.version(), cached.version()));
        assert_eq!(hooks.take(), [get(2), get(3), confirm_op(1, Confirmer::Writer)]);
        // readers, and writers from `recent`, take the start as it is
        for (start, who) in [
            (Start::Cached(cached.clone()), Confirmer::Reader),
            (Start::Recent(cached.clone()), Confirmer::Writer),
        ] {
            let found = current(storage.as_ref(), &ctx, Some(start), who).await?;
            assert!(Arc::ptr_eq(found.version.version(), cached.version()));
            assert_eq!(hooks.take(), [get(2), get(3)], "{who:?}");
        }

        put_roots(storage.as_ref(), &ctx, [2]).await?;
        hooks.take();
        let found = current(
            storage.as_ref(),
            &ctx,
            Some(Start::Cached(cached)),
            Confirmer::Reader,
        )
        .await?;
        assert_eq!(*found.version, RepoInfoV3 { n: 2, data: data(2, "2") });
        let log = hooks.take();
        assert_eq!(log[2..], [confirm_op(2, Confirmer::Reader)], "{log:?}");
        Ok(())
    }

    #[tokio_test]
    async fn the_search_finds_far_versions_in_growing_batches() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, 1..=150).await?;
        let from = root(storage.as_ref(), &ctx, 1).await?;
        hooks.take();
        let found =
            current(storage.as_ref(), &ctx, Some(Start::Cached(from)), Confirmer::Reader)
                .await?;
        assert_eq!(found.version.n, 150);
        let gets = hooks.take().iter().filter(|op| op.starts_with("GET ")).count();
        assert!(gets < 150 + MAX_PROBES as usize, "{gets} GETs");
        Ok(())
    }

    #[tokio_test]
    async fn a_denied_recent_is_missing_once_the_reservation_is_read() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // without list permission, every missing object answers 403
        hooks.deny_missing.store(true, Ordering::SeqCst);
        for freshness in [Freshness::Current, Freshness::Recent] {
            let err = fetch_latest(
                storage.as_ref(),
                &ctx,
                CAP,
                None,
                freshness,
                Confirmer::Reader,
            )
            .await
            .expect_err("neither recent nor catalog/created can be read");
            assert!(
                matches!(
                    err.kind,
                    RepositoryErrorKind::StorageError(StorageErrorKind::AccessDenied(_))
                ),
                "{err}"
            );
        }

        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        for freshness in [Freshness::Current, Freshness::Recent] {
            let found = fetch_latest(
                storage.as_ref(),
                &ctx,
                CAP,
                None,
                freshness,
                Confirmer::Reader,
            )
            .await?;
            assert_eq!(*found.version, RepoInfoV3 { n: 5, data: data(5, "5") });
        }
        Ok(())
    }

    #[tokio_test]
    async fn recent_mode_reads_recent_where_it_is_kept_current() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        let recent_mode = |cached| {
            fetch_latest(
                storage.as_ref(),
                &ctx,
                CAP,
                cached,
                Freshness::Recent,
                Confirmer::Reader,
            )
        };
        // a missing `recent`: the search from the first version
        assert_eq!(recent_mode(None).await?.version.n, 5);

        write_recent(storage.as_ref(), &ctx, version(4)).await;
        hooks.take();
        assert_eq!(recent_mode(None).await?.version.n, 4);
        let log = hooks.take();
        assert_eq!(
            log.iter().cloned().collect::<BTreeSet<_>>(),
            ["GET recent".to_string(), "GET catalog/created".to_string()].into()
        );
        // readers never go back
        let cached = root(storage.as_ref(), &ctx, 5).await?;
        hooks.take();
        let again = recent_mode(Some(&cached)).await?;
        assert!(Arc::ptr_eq(again.version.version(), cached.version()));
        assert_eq!(hooks.take(), ["GET recent"]);

        // without conditional updates `recent` can lag: as `Current`
        hooks.no_conditional_updates.store(true, Ordering::SeqCst);
        let cached = root(storage.as_ref(), &ctx, 3).await?;
        hooks.take();
        assert_eq!(recent_mode(Some(&cached)).await?.version.n, 5);
        assert_eq!(hooks.take().last(), Some(&confirm_op(5, Confirmer::Reader)));
        assert_eq!(recent_mode(None).await?.version.n, 5);
        Ok(())
    }

    #[tokio_test]
    async fn a_root_whose_ops_disagree_is_malformed() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, [7]).await?;
        put_object(storage.as_ref(), &ctx, &catalog_root_path(8), version(7)).await?;
        let from = root(storage.as_ref(), &ctx, 7).await?;
        let err =
            current(storage.as_ref(), &ctx, Some(Start::Cached(from)), Confirmer::Reader)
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
    async fn a_denied_probe_is_missing() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, 1..=2).await?;
        let from = root(storage.as_ref(), &ctx, 1).await?;
        hooks.deny_missing.store(true, Ordering::SeqCst);
        let found =
            current(storage.as_ref(), &ctx, Some(Start::Cached(from)), Confirmer::Writer)
                .await?;
        assert_eq!(found.version.n, 2);
        Ok(())
    }

    /// Roots 3 to 5 from `catalog/created`, root 6 built on something else.
    async fn forked_at_6(storage: &dyn Storage, ctx: &StorageContext<'_>) -> TestResult {
        reserve(storage, ctx, 3).await?;
        put_roots(storage, ctx, 3..=5).await?;
        let stray = RepoInfoData { base_token: token(99), ..data(6, "stray") };
        put_object(storage, ctx, &catalog_root_path(6), encode_version(&stray, 3)?)
            .await?;
        Ok(())
    }

    #[tokio_test]
    async fn readers_stop_below_a_root_not_built_on_the_one_below() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        forked_at_6(storage.as_ref(), &ctx).await?;
        hooks.take();
        assert_eq!(
            *latest(storage.as_ref(), &ctx).await?,
            RepoInfoV3 { n: 5, data: data(5, "5") }
        );
        assert_eq!(hooks.take().last(), Some(&confirm_op(5, Confirmer::Reader)));
        Ok(())
    }

    #[tokio_test]
    async fn writers_refuse_a_history_that_forks() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        forked_at_6(storage.as_ref(), &ctx).await?;
        hooks.take();
        let err = commit(storage.as_ref(), &ctx, "mine").await.expect_err("a fork");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::CatalogCorrupted { n: 6, first: false }
            ),
            "{err}"
        );
        assert!(err.to_string().contains("version 6 isn't built on version 5"), "{err}");
        assert!(
            err.to_string().contains(&format!(
                "remove the stray root at {} and any roots above it",
                catalog_root_path(6)
            )),
            "{err}"
        );
        let log = hooks.take();
        assert!(log.contains(&confirm_op(5, Confirmer::Writer)), "{log:?}");
        assert!(!log.iter().any(|op| op.starts_with("CREATE")), "{log:?}");

        // the first root, not built on `catalog/created`
        let storage = new_in_memory_storage().await?;
        reserve(storage.as_ref(), &ctx, 3).await?;
        let stray = RepoInfoData { base_token: token(99), ..data(3, "stray") };
        put_object(
            storage.as_ref(),
            &ctx,
            &catalog_root_path(3),
            encode_version(&stray, 3)?,
        )
        .await?;
        let err = commit(storage.as_ref(), &ctx, "mine").await.expect_err("a fork");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::CatalogCorrupted { n: 3, first: true }
            ),
            "{err}"
        );
        assert!(
            err.to_string().starts_with("version 3 isn't built on catalog/created"),
            "{err}"
        );
        Ok(())
    }

    /// Replaces root `n` with `replacement` right after the request `op`.
    fn replace_root_after(
        hooks: &Hooks,
        storage: &Arc<dyn Storage + Send + Sync>,
        op: &str,
        n: u64,
        replacement: RepoInfoData,
    ) {
        let storage = Arc::clone(storage);
        hooks.interleave(
            op,
            Box::new(move || {
                async move {
                    let settings = Settings::default();
                    let ctx = StorageContext::unattributed(&settings);
                    let bytes = encode_version(&replacement, 3).expect("encode");
                    put_object(storage.as_ref(), &ctx, &catalog_root_path(n), bytes)
                        .await
                        .expect("replace a root");
                }
                .boxed()
            }),
        );
    }

    #[tokio_test]
    async fn a_writer_searches_again_when_the_root_below_a_fork_was_replaced()
    -> TestResult {
        // confirms read, as on a filesystem, where a crash can replace a root
        let (storage, _hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // a crash replaced root 5 after this process read it; root 6 is built on the
        // replacement
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        let cached = root(storage.as_ref(), &ctx, 5).await?;
        let replacement = RepoInfoData { token: token(55), ..data(5, "replacement") };
        put_object(
            storage.as_ref(),
            &ctx,
            &catalog_root_path(5),
            encode_version(&replacement, 3)?,
        )
        .await?;
        let six = RepoInfoData { base_token: token(55), ..data(6, "6") };
        put_object(
            storage.as_ref(),
            &ctx,
            &catalog_root_path(6),
            encode_version(&six, 3)?,
        )
        .await?;

        for who in [Confirmer::Reader, Confirmer::Writer] {
            let found =
                current(storage.as_ref(), &ctx, Some(Start::Cached(cached.clone())), who)
                    .await?;
            assert_eq!(*found.version, RepoInfoV3 { n: 6, data: six.clone() }, "{who:?}");
            assert!(found.dropped, "{who:?}");
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_writer_doesnt_build_on_a_cached_root_a_crash_replaced() -> TestResult {
        // confirms read, as on a filesystem, where a crash can replace a root
        let (storage, _hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, 3..=4).await?;
        let cached = root(storage.as_ref(), &ctx, 4).await?;
        put_object(
            storage.as_ref(),
            &ctx,
            &catalog_root_path(4),
            encode_version(&data(4, "replacement"), 3)?,
        )
        .await?;
        let found = current(
            storage.as_ref(),
            &ctx,
            Some(Start::Cached(cached)),
            Confirmer::Writer,
        )
        .await?;
        assert_eq!(tag(&found.version), "replacement");
        assert!(found.dropped);
        Ok(())
    }

    #[tokio_test]
    async fn a_newest_root_replaced_after_its_probe_isnt_used() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, 3..=4).await?;
        let three = root(storage.as_ref(), &ctx, 3).await?;
        // a crash lost the root the probe read; another create put a root in its place
        replace_root_after(&hooks, &storage, &get(4), 4, data(4, "replacement"));
        let found = current(
            storage.as_ref(),
            &ctx,
            Some(Start::Recent(three.clone())),
            Confirmer::Reader,
        )
        .await?;
        assert!(Arc::ptr_eq(found.version.version(), three.version()));
        // the next search finds the replacement
        let found = latest(storage.as_ref(), &ctx).await?;
        assert_eq!(tag(&found), "replacement");
        Ok(())
    }

    #[tokio_test]
    async fn a_newest_root_that_isnt_confirmed_isnt_used() -> TestResult {
        for answer in [Answer::Absent, Answer::Changed] {
            let (storage, hooks) = hooked().await;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            reserve(storage.as_ref(), &ctx, 3).await?;
            put_roots(storage.as_ref(), &ctx, 3..=5).await?;
            hooks.answer(&catalog_root_path(5), [answer]);
            let found = latest(storage.as_ref(), &ctx).await?;
            assert_eq!(*found, RepoInfoV3 { n: 4, data: data(4, "4") }, "{answer:?}");

            // with nothing below it the search starts again
            let storage = hooked().await;
            let (storage, hooks) = storage;
            reserve(storage.as_ref(), &ctx, 3).await?;
            put_roots(storage.as_ref(), &ctx, [3]).await?;
            hooks.answer(&catalog_root_path(3), [answer]);
            let found = latest(storage.as_ref(), &ctx).await?;
            assert_eq!(found.n, 3, "{answer:?}");
            let confirms =
                hooks.take().iter().filter(|op| op.starts_with("CONFIRM")).count();
            assert_eq!(confirms, 2, "{answer:?}");
        }
        Ok(())
    }

    #[tokio_test]
    async fn without_directory_fsync_readers_use_recent_and_writers_fail() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        write_recent(storage.as_ref(), &ctx, version(4)).await;
        hooks.answer(&catalog_root_path(5), [Answer::FsyncUnsupported]);
        assert_eq!(latest(storage.as_ref(), &ctx).await?.n, 4);

        // from a cached version too
        let cached = root(storage.as_ref(), &ctx, 3).await?;
        hooks.answer(&catalog_root_path(5), [Answer::FsyncUnsupported]);
        let found = current(
            storage.as_ref(),
            &ctx,
            Some(Start::Cached(cached)),
            Confirmer::Reader,
        )
        .await?;
        assert_eq!(found.version.n, 4);

        hooks.answer(&catalog_root_path(5), [Answer::FsyncUnsupported]);
        let err = commit(storage.as_ref(), &ctx, "mine").await.expect_err("no fsync");
        assert!(fsync_unsupported(&err), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn without_directory_fsync_and_recent_readers_fail() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, 3..=5).await?;
        hooks.answer(&catalog_root_path(5), [Answer::FsyncUnsupported]);
        let err = latest(storage.as_ref(), &ctx).await.expect_err("nothing confirmed");
        assert!(fsync_unsupported(&err), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn a_reader_that_cant_confirm_its_cached_version_uses_recent() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // root 6 isn't built on the cached root 5
        forked_at_6(storage.as_ref(), &ctx).await?;
        let cached = root(storage.as_ref(), &ctx, 5).await?;
        let reader = |cached: StoredVersion| {
            current(
                storage.as_ref(),
                &ctx,
                Some(Start::Cached(cached)),
                Confirmer::Reader,
            )
        };
        hooks.answer(&catalog_root_path(5), [Answer::FsyncUnsupported]);
        let err = reader(cached.clone()).await.expect_err("no recent");
        assert!(fsync_unsupported(&err), "{err}");

        write_recent(storage.as_ref(), &ctx, version(4)).await;
        hooks.answer(&catalog_root_path(5), [Answer::FsyncUnsupported]);
        assert_eq!(reader(cached).await?.version.n, 4);
        Ok(())
    }

    #[tokio_test]
    async fn probes_past_the_first_missing_root_dont_count() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_roots(storage.as_ref(), &ctx, 1..=3).await?;
        // root 5 is malformed, root 6 fails, both above the missing root 4
        put_object(
            storage.as_ref(),
            &ctx,
            &catalog_root_path(5),
            Bytes::from_static(b"junk"),
        )
        .await?;
        hooks.fail_gets.lock().expect("poison lock").push(catalog_root_path(6));
        let from = root(storage.as_ref(), &ctx, 1).await?;
        let found = current(
            storage.as_ref(),
            &ctx,
            Some(Start::Cached(from.clone())),
            Confirmer::Reader,
        )
        .await?;
        assert_eq!(found.version.n, 3);
        assert!(hooks.take().contains(&get(6)));

        // below the stop they fail the search
        hooks.fail_gets.lock().expect("poison lock").push(catalog_root_path(3));
        let err =
            current(storage.as_ref(), &ctx, Some(Start::Cached(from)), Confirmer::Reader)
                .await
                .expect_err("root 3 fails");
        assert!(err.to_string().contains("injected: GET"), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn a_commit_creates_the_root_confirms_it_then_writes_recent() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, [3]).await?;
        let base = root(storage.as_ref(), &ctx, 3).await?;
        let mut update = Update::new();
        hooks.take();
        let committed = won(update
            .commit(storage.as_ref(), &ctx, CAP, 3, &base, data(4, "mine"))
            .await?);
        assert_eq!(
            hooks.take(),
            [create_op(4), confirm_op(4, Confirmer::Writer), "PUT recent".to_string()]
        );
        assert!(!update.may_have_landed());
        assert_eq!(committed.data.base_token, token(3));
        assert_eq!(committed.data.change_id, update.change);
        assert_ne!(committed.data.token, token(4));
        assert_eq!(tag(&committed), "mine");
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(4));
        assert_eq!(latest(storage.as_ref(), &ctx).await?, committed);

        // each create attempt gets a fresh token
        let next = won(commit(storage.as_ref(), &ctx, "next").await?);
        assert_eq!(next.data.base_token, committed.data.token);
        assert_ne!(next.data.change_id, committed.data.change_id);
        Ok(())
    }

    #[tokio_test]
    async fn racing_committers_one_wins() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 6).await?;
        put_roots(storage.as_ref(), &ctx, [6]).await?;
        // both build on version 6
        let base = root(storage.as_ref(), &ctx, 6).await?;
        let (mut a, mut b) = (Update::new(), Update::new());
        let (a, b) = futures::join!(
            a.commit(storage.as_ref(), &ctx, CAP, 3, &base, data(7, "a")),
            b.commit(storage.as_ref(), &ctx, CAP, 3, &base, data(7, "b")),
        );
        let (winner, lost) = match (a?, b?) {
            (Committed::Won(won), Committed::Lost(lost))
            | (Committed::Lost(lost), Committed::Won(won)) => (won, lost),
            other => panic!("exactly one committer must win: {other:?}"),
        };
        assert_eq!(winner, lost);
        assert_eq!(winner.n, 7);
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(7));
        assert_eq!(latest(storage.as_ref(), &ctx).await?, winner);
        Ok(())
    }

    #[tokio_test]
    async fn a_lost_committer_writes_no_recent() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 8).await?;
        put_roots(storage.as_ref(), &ctx, 8..=9).await?;
        let base = root(storage.as_ref(), &ctx, 8).await?;
        hooks.take();
        let committed = Update::new()
            .commit(storage.as_ref(), &ctx, CAP, 3, &base, data(9, "second"))
            .await?;
        match committed {
            Committed::Lost(winner) => {
                assert_eq!(*winner, RepoInfoV3 { n: 9, data: data(9, "9") });
            }
            Committed::Won(_) => panic!("version 9 was written by another change"),
        }
        assert_eq!(hooks.take(), [create_op(9), confirm_op(9, Confirmer::Writer)]);
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);
        Ok(())
    }

    #[tokio_test]
    async fn a_failed_recent_write_is_ignored() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 1).await?;
        put_roots(storage.as_ref(), &ctx, [1]).await?;
        hooks.fail_recent_puts.store(true, Ordering::SeqCst);
        assert_eq!(won(commit(storage.as_ref(), &ctx, "a").await?).n, 2);
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);

        hooks.fail_recent_puts.store(false, Ordering::SeqCst);
        assert_eq!(won(commit(storage.as_ref(), &ctx, "b").await?).n, 3);
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(3));
        Ok(())
    }

    #[tokio_test]
    async fn a_lost_reply_is_a_win() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, [3]).await?;
        hooks.lose_reply(&catalog_root_path(4));
        let committed = won(commit(storage.as_ref(), &ctx, "mine").await?);
        assert_eq!(tag(&committed), "mine");
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(4));
        Ok(())
    }

    #[tokio_test]
    async fn a_refused_create_of_nothing_is_sent_again() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, [3]).await?;
        hooks.refuse(&catalog_root_path(4), 1);
        let base = root(storage.as_ref(), &ctx, 3).await?;
        hooks.take();
        let committed = won(Update::new()
            .commit(storage.as_ref(), &ctx, CAP, 3, &base, data(4, "mine"))
            .await?);
        assert_eq!(
            hooks.take(),
            [
                create_op(4),
                confirm_op(4, Confirmer::Writer),
                create_op(4),
                confirm_op(4, Confirmer::Writer),
                "PUT recent".to_string(),
            ]
        );
        assert_eq!(tag(&committed), "mine");
        Ok(())
    }

    #[tokio_test]
    async fn a_create_that_never_lands_is_not_applied() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, [3]).await?;
        hooks.refuse(&catalog_root_path(4), usize::MAX);
        let err = commit(storage.as_ref(), &ctx, "mine").await.expect_err("refused");
        assert!(
            matches!(err.kind, RepositoryErrorKind::UpdateNotApplied { .. }),
            "{err}"
        );
        assert!(err.to_string().starts_with("the update was not applied: "), "{err}");
        let creates = hooks.take().iter().filter(|op| **op == create_op(4)).count();
        assert_eq!(creates, 1 + ABSENT_RETRY_DELAYS_MS.len());
        assert_eq!(roots(storage.as_ref(), &ctx).await?, [catalog_root_path(3)]);
        Ok(())
    }

    #[tokio_test]
    async fn a_failed_create_makes_the_outcome_unknown() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, [3]).await?;
        hooks.fail_root_creates.store(true, Ordering::SeqCst);
        let mut update = Update::new();
        let err = attempt(&mut update, storage.as_ref(), &ctx, "mine")
            .await
            .expect_err("unknown");
        assert!(is_unknown(&err), "{err}");
        assert!(update.may_have_landed());
        assert_eq!(
            err.kind.to_string(),
            "the update may have been applied; check the history before retrying"
        );

        // so does a confirm that fails
        hooks.fail_root_creates.store(false, Ordering::SeqCst);
        hooks.answer(&catalog_root_path(4), [Answer::Failure]);
        let mut update = Update::new();
        let err = attempt(&mut update, storage.as_ref(), &ctx, "mine")
            .await
            .expect_err("unknown");
        assert!(is_unknown(&err), "{err}");
        // the root landed: the next attempt of the same update finds it
        let found = won(attempt(&mut update, storage.as_ref(), &ctx, "again").await?);
        assert_eq!((found.n, tag(&found)), (4, "mine"));
        assert!(!update.may_have_landed());
        Ok(())
    }

    #[tokio_test]
    async fn a_late_create_below_a_newer_recent_is_found() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, [3]).await?;
        hooks.fail_root_creates.store(true, Ordering::SeqCst);
        let mut update = Update::new();
        let err = attempt(&mut update, storage.as_ref(), &ctx, "mine")
            .await
            .expect_err("unknown");
        assert!(is_unknown(&err), "{err}");

        // the create lands after all, and another change commits on top of it
        hooks.fail_root_creates.store(false, Ordering::SeqCst);
        let (path, bytes) = hooks.first_held_back();
        put_object(storage.as_ref(), &ctx, &path, bytes).await?;
        assert_eq!(won(commit(storage.as_ref(), &ctx, "theirs").await?).n, 5);
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(5));

        hooks.take();
        let found = won(attempt(&mut update, storage.as_ref(), &ctx, "again").await?);
        assert_eq!((found.n, tag(&found)), (4, "mine"));
        let log = hooks.take();
        assert!(log.contains(&confirm_op(4, Confirmer::Writer)), "{log:?}");
        assert!(!log.iter().any(|op| op.starts_with("CREATE")), "{log:?}");
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(5));
        Ok(())
    }

    #[tokio_test]
    async fn a_root_of_the_update_in_the_probe_is_confirmed_and_used() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, [3]).await?;
        // the update's root lands, its confirm fails, then another change commits on it
        hooks.answer(&catalog_root_path(4), [Answer::Failure]);
        let mut update = Update::new();
        let err = attempt(&mut update, storage.as_ref(), &ctx, "mine")
            .await
            .expect_err("unknown");
        assert!(is_unknown(&err), "{err}");
        let four = root(storage.as_ref(), &ctx, 4).await?;
        let five = Update::new()
            .commit(storage.as_ref(), &ctx, CAP, 3, &four, data(5, "theirs"))
            .await?;
        won(five);
        let found = update
            .begin(
                storage.as_ref(),
                &ctx,
                CAP,
                Some(Start::Recent(root(storage.as_ref(), &ctx, 3).await?)),
            )
            .await?;
        match found {
            Begun::Landed(version) => assert_eq!((version.n, tag(&version)), (4, "mine")),
            Begun::Base(found) => panic!("expected the update's root: {found:?}"),
        }
        Ok(())
    }

    async fn create(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        proposed: u64,
        tag: &str,
    ) -> RepositoryResult<StoredVersion> {
        create_first(storage, ctx, proposed, 3, CAP, |n| Ok(data(n, tag))).await
    }

    type Outcome = Arc<Mutex<Option<RepositoryResult<StoredVersion>>>>;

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

    fn outcome(outcome: &Outcome) -> RepositoryResult<StoredVersion> {
        outcome.lock().expect("poison lock").take().expect("the rival ran")
    }

    /// The repository holds one version, `n`, with `tag`, and `recent` holds it.
    async fn only_version(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        n: u64,
        tag_: &str,
    ) -> TestResult {
        assert_eq!(roots(storage, ctx).await?, vec![catalog_root_path(n)]);
        assert_eq!(recent(storage, ctx).await?, Some(n));
        let found = latest(storage, ctx).await?;
        assert_eq!((found.n, tag(&found)), (n, tag_));
        Ok(())
    }

    #[tokio_test]
    async fn creation_writes_everything_create_only() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let created = create(storage.as_ref(), &ctx, 5, "first").await?;
        let log = hooks.take();
        assert_eq!(
            log[..2].iter().cloned().collect::<BTreeSet<_>>(),
            ["GET recent".to_string(), "GET catalog/created".to_string()].into()
        );
        assert_eq!(
            log[2..],
            [
                "CREATE catalog/created".to_string(),
                "CONFIRM catalog/created Writer".to_string(),
                create_op(5),
                confirm_op(5, Confirmer::Writer),
                "CREATE recent".to_string(),
            ]
        );
        let reserved = reserved_first(storage.as_ref(), &ctx).await?.ok_or("reserved")?;
        assert_eq!(reserved.n, 5);
        assert_eq!(created.data.base_token, reserved.token);
        assert_eq!((created.n, tag(&created)), (5, "first"));

        let err = create(storage.as_ref(), &ctx, 6, "second")
            .await
            .expect_err("the repository exists");
        assert!(is_conflict(&err), "{err}");
        only_version(storage.as_ref(), &ctx, 5, "first").await
    }

    #[tokio_test]
    async fn creators_past_the_existence_check_share_one_number() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // both see no reservation before either writes
        let rival = rival_after(&hooks, &storage, "GET catalog/created", 8, "rival");
        let err =
            create(storage.as_ref(), &ctx, 5, "mine").await.expect_err("the rival won");
        assert!(is_conflict(&err), "{err}");
        let theirs = outcome(&rival)?;
        assert_eq!((theirs.n, tag(&theirs)), (8, "rival"));
        only_version(storage.as_ref(), &ctx, 8, "rival").await
    }

    #[tokio_test]
    async fn a_creator_after_the_reservation_takes_its_number() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let rival = rival_after(&hooks, &storage, "CREATE catalog/created", 8, "rival");
        let err =
            create(storage.as_ref(), &ctx, 5, "mine").await.expect_err("the rival won");
        assert!(is_conflict(&err), "{err}");
        let theirs = outcome(&rival)?;
        assert_eq!((theirs.n, tag(&theirs)), (5, "rival"));
        only_version(storage.as_ref(), &ctx, 5, "rival").await
    }

    #[tokio_test]
    async fn a_creator_after_the_first_root_loses() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // the rival comes before `recent` holds version 5
        let rival = rival_after(&hooks, &storage, &create_op(5), 8, "rival");
        let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
        assert_eq!((created.n, tag(&created)), (5, "mine"));
        let err = outcome(&rival).expect_err("version 5 is the first creator's");
        assert!(is_conflict(&err), "{err}");
        only_version(storage.as_ref(), &ctx, 5, "mine").await
    }

    #[tokio_test]
    async fn a_late_first_recent_doesnt_replace_a_newer_one() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // another process commits on the first root before its creator writes `recent`
        let rival = Arc::clone(&storage);
        hooks.interleave(
            &format!("CONFIRM {}", catalog_root_path(5)),
            Box::new(move || {
                async move {
                    let settings = Settings::default();
                    let ctx = StorageContext::unattributed(&settings);
                    won(commit(rival.as_ref(), &ctx, "next").await.expect("commit"));
                }
                .boxed()
            }),
        );
        create(storage.as_ref(), &ctx, 5, "first").await?;
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(6));
        Ok(())
    }

    #[tokio_test]
    async fn a_reservation_that_never_lands_is_not_applied_or_unknown() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.refuse(CATALOG_CREATED, 1);
        let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
        assert_eq!(created.n, 5);
        let creates = hooks
            .take()
            .iter()
            .filter(|op| **op == format!("CREATE {CATALOG_CREATED}"))
            .count();
        assert_eq!(creates, 2);

        let (storage, hooks) = hooked().await;
        hooks.refuse(CATALOG_CREATED, usize::MAX);
        let err = create(storage.as_ref(), &ctx, 5, "mine").await.expect_err("refused");
        assert!(
            matches!(err.kind, RepositoryErrorKind::UpdateNotApplied { .. }),
            "{err}"
        );
        assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);

        // a reservation whose confirms keep disagreeing may have landed
        let (storage, hooks) = hooked().await;
        hooks.answer(CATALOG_CREATED, [Answer::Changed; CONFIRM_TRIES]);
        let err = create(storage.as_ref(), &ctx, 5, "mine").await.expect_err("changing");
        assert!(is_unknown(&err), "{err}");

        // a create that failed may still land
        let (storage, hooks) = hooked().await;
        hooks.fail_created_creates.store(true, Ordering::SeqCst);
        let err = create(storage.as_ref(), &ctx, 5, "mine").await.expect_err("failed");
        assert!(is_unknown(&err), "{err}");
        assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
        Ok(())
    }

    #[tokio_test]
    async fn a_first_root_that_never_lands_is_not_applied() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.refuse(&catalog_root_path(5), usize::MAX);
        let err = create(storage.as_ref(), &ctx, 5, "mine").await.expect_err("refused");
        assert!(
            matches!(err.kind, RepositoryErrorKind::UpdateNotApplied { .. }),
            "{err}"
        );
        assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);
        Ok(())
    }

    #[tokio_test]
    async fn a_crash_after_the_reservation() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_root_creates.store(true, Ordering::SeqCst);
        let err = create(storage.as_ref(), &ctx, 5, "crashed")
            .await
            .expect_err("the root create fails");
        assert!(is_unknown(&err), "{err}");
        assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);

        hooks.fail_root_creates.store(false, Ordering::SeqCst);
        let created = create_first(storage.as_ref(), &ctx, 9, 3, CAP, |n| {
            assert_eq!(n, 5);
            Ok(data(n, "next"))
        })
        .await?;
        assert_eq!((created.n, tag(&created)), (5, "next"));
        only_version(storage.as_ref(), &ctx, 5, "next").await
    }

    #[tokio_test]
    async fn a_failed_first_recent_write_still_creates() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_recent_puts.store(true, Ordering::SeqCst);
        let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);
        assert_eq!(latest(storage.as_ref(), &ctx).await?, created);

        hooks.fail_recent_puts.store(false, Ordering::SeqCst);
        let err = create(storage.as_ref(), &ctx, 9, "next")
            .await
            .expect_err("version 5 exists");
        assert!(is_conflict(&err), "{err}");
        assert_eq!(roots(storage.as_ref(), &ctx).await?, vec![catalog_root_path(5)]);
        Ok(())
    }

    #[tokio_test]
    async fn a_lost_reply_to_the_first_root_is_a_win() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.lose_reply(&catalog_root_path(5));
        let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
        assert_eq!((created.n, tag(&created)), (5, "mine"));
        only_version(storage.as_ref(), &ctx, 5, "mine").await
    }

    #[tokio_test]
    async fn a_malformed_reservation_is_malformed() -> TestResult {
        let held: [&[u8]; 5] = [b"007", b"+7", b"7", b"", &[0xff, 0xfe]];
        for held in held {
            let storage = new_in_memory_storage().await?;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            put_object(
                storage.as_ref(),
                &ctx,
                CATALOG_CREATED,
                Bytes::copy_from_slice(held),
            )
            .await?;
            let err = create(storage.as_ref(), &ctx, 5, "mine")
                .await
                .expect_err("catalog/created holds no reservation");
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

    #[tokio_test]
    async fn garbage_recent_is_no_recent() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        assert!(matches!(
            fetch_recent(storage.as_ref(), &ctx, CAP).await?,
            Recent::Missing
        ));
        let opless = RepoInfoData { ops: BTreeMap::new(), ..data(5, "5") };
        for held in [Bytes::from_static(b"junk"), encode_version(&opless, 3)?] {
            put_object(storage.as_ref(), &ctx, RECENT, held).await?;
            assert!(matches!(
                fetch_recent(storage.as_ref(), &ctx, CAP).await?,
                Recent::Missing
            ));
        }
        Ok(())
    }

    #[tokio_test]
    async fn torn_and_stale_reads_of_recent_are_repeated() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        write_recent(storage.as_ref(), &ctx, version(5)).await;
        let bad = |reads: &[BadRead]| {
            hooks.bad_reads(RECENT, reads);
            hooks.take();
        };
        let gets = || hooks.take().iter().filter(|op| *op == "GET recent").count();

        bad(&[BadRead::Torn, BadRead::Stale]);
        assert_eq!(recent(storage.as_ref(), &ctx).await?, Some(5));
        assert_eq!(gets(), 3);

        bad(&[BadRead::Torn; FIND_TRIES]);
        assert_eq!(recent(storage.as_ref(), &ctx).await?, None);
        assert_eq!(gets(), FIND_TRIES);

        bad(&[BadRead::Stale; FIND_TRIES]);
        let err = recent(storage.as_ref(), &ctx).await.expect_err("stale every time");
        assert!(
            matches!(&err.kind, RepositoryErrorKind::StorageError(StorageErrorKind::IOError(io))
                if io.kind() == std::io::ErrorKind::StaleNetworkFileHandle),
            "{err}"
        );
        assert_eq!(gets(), FIND_TRIES);
        Ok(())
    }

    #[tokio_test]
    async fn a_denied_recent_is_reported_as_denied() -> TestResult {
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
    async fn the_first_root_exists_once_created() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        assert!(!first_root_exists(storage.as_ref(), &ctx, CAP).await?);
        reserve(storage.as_ref(), &ctx, 5).await?;
        assert!(!first_root_exists(storage.as_ref(), &ctx, CAP).await?);
        put_roots(storage.as_ref(), &ctx, [5]).await?;
        assert!(first_root_exists(storage.as_ref(), &ctx, CAP).await?);
        Ok(())
    }

    fn is_stale_error(err: &RepositoryError) -> bool {
        matches!(
            &err.kind,
            RepositoryErrorKind::StorageError(StorageErrorKind::IOError(io))
                if io.kind() == std::io::ErrorKind::StaleNetworkFileHandle
        )
    }

    #[tokio_test]
    async fn stale_reads_of_roots_and_the_reservation_are_repeated() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 5).await?;
        put_roots(storage.as_ref(), &ctx, 5..=6).await?;
        let six = catalog_root_path(6);
        let gets = |path: &str| {
            let op = format!("GET {path}");
            hooks.take().iter().filter(|logged| **logged == op).count()
        };
        hooks.take();

        hooks.bad_reads(&six, &[BadRead::Stale; FIND_TRIES - 1]);
        assert_eq!(root(storage.as_ref(), &ctx, 6).await?.n, 6);
        assert_eq!(gets(&six), FIND_TRIES);
        hooks.bad_reads(&six, &[BadRead::Stale; FIND_TRIES]);
        let err = fetch_version(storage.as_ref(), &ctx, 6, CAP)
            .await
            .expect_err("stale every time");
        assert!(is_stale_error(&err), "{err}");
        assert_eq!(gets(&six), FIND_TRIES);

        hooks.bad_reads(CATALOG_CREATED, &[BadRead::Stale; FIND_TRIES - 1]);
        let created = reserved_first(storage.as_ref(), &ctx).await?;
        assert_eq!(created.map(|created| created.n), Some(5));
        assert_eq!(gets(CATALOG_CREATED), FIND_TRIES);
        hooks.bad_reads(CATALOG_CREATED, &[BadRead::Stale; FIND_TRIES]);
        let err =
            reserved_first(storage.as_ref(), &ctx).await.expect_err("stale every time");
        assert!(is_stale_error(&err), "{err}");
        assert_eq!(gets(CATALOG_CREATED), FIND_TRIES);

        // the search's probes: no `recent`, so from `catalog/created`
        hooks.bad_reads(&six, &[BadRead::Stale; FIND_TRIES - 1]);
        assert_eq!(latest(storage.as_ref(), &ctx).await?.n, 6);
        assert_eq!(gets(&six), FIND_TRIES);
        hooks.bad_reads(&six, &[BadRead::Stale; FIND_TRIES]);
        let err = latest(storage.as_ref(), &ctx).await.expect_err("stale every time");
        assert!(is_stale_error(&err), "{err}");
        assert_eq!(gets(&six), FIND_TRIES);
        Ok(())
    }

    #[icechunk_macros::test]
    fn known_roots_are_waited_for_longer_than_client_caches() {
        let delays: Vec<Duration> = known_root_delays().collect();
        assert_eq!(delays.first(), Some(&KNOWN_ROOT_FIRST_DELAY));
        assert!(delays.iter().all(|delay| *delay <= KNOWN_ROOT_MAX_DELAY), "{delays:?}");
        assert_eq!(delays.iter().sum::<Duration>(), KNOWN_ROOT_PATIENCE);
        assert!(KNOWN_ROOT_PATIENCE > Duration::from_secs(60));
    }

    #[tokio_test]
    async fn a_search_that_keeps_seeing_changes_is_unavailable() -> TestResult {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        reserve(storage.as_ref(), &ctx, 3).await?;
        put_roots(storage.as_ref(), &ctx, [3]).await?;
        // the only root changes on every confirm, and there is none below it
        hooks.answer(&catalog_root_path(3), [Answer::Changed; FIND_TRIES]);
        hooks.take();
        let err = latest(storage.as_ref(), &ctx).await.expect_err("root 3 changes");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::CatalogUnavailable(CatalogUnavailable::KeptChanging)
            ),
            "{err}"
        );
        assert_eq!(
            err.kind.to_string(),
            "can't find the repository's current version right now: its newest \
             versions kept changing while they were read; try again later"
        );
        let confirm = confirm_op(3, Confirmer::Reader);
        let confirms = hooks.take().iter().filter(|op| **op == confirm).count();
        assert_eq!(confirms, FIND_TRIES);
        Ok(())
    }

    /// Roots 3 to 5, `recent` holding 5, and root 6 not built on it: a writer confirms
    /// root 5.
    async fn forked_above_recent(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
    ) -> TestResult {
        forked_at_6(storage, ctx).await?;
        write_recent(storage, ctx, version(5)).await;
        Ok(())
    }

    #[tokio_test(start_paused = true)]
    async fn a_writer_confirms_recents_root_again_while_it_reads_as_absent() -> TestResult
    {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        forked_above_recent(storage.as_ref(), &ctx).await?;
        hooks.answer(&catalog_root_path(5), [Answer::Absent; 3]);
        hooks.take();
        let started = tokio::time::Instant::now();
        let err = commit(storage.as_ref(), &ctx, "mine").await.expect_err("a fork");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::CatalogCorrupted { n: 6, first: false }
            ),
            "{err}"
        );
        let waited: Duration = known_root_delays().take(3).sum();
        assert!(started.elapsed() >= waited, "{:?}", started.elapsed());
        let log = hooks.take();
        let confirms =
            log.iter().filter(|op| **op == confirm_op(5, Confirmer::Writer)).count();
        assert_eq!(confirms, 4, "{log:?}");
        Ok(())
    }

    #[tokio_test(start_paused = true)]
    async fn recents_root_missing_for_longer_than_client_caches_is_an_error() -> TestResult
    {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        forked_above_recent(storage.as_ref(), &ctx).await?;
        let reads = known_root_delays().count() + 1;
        hooks.answer(&catalog_root_path(5), vec![Answer::Absent; reads]);
        hooks.take();
        let started = tokio::time::Instant::now();
        let err = commit(storage.as_ref(), &ctx, "mine").await.expect_err("no root 5");
        assert!(started.elapsed() >= KNOWN_ROOT_PATIENCE, "{:?}", started.elapsed());
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::CatalogUnavailable(
                    CatalogUnavailable::KnownVersionMissing { n: 5, waited_secs: 90 }
                )
            ),
            "{err}"
        );
        assert_eq!(
            err.kind.to_string(),
            "can't find the repository's current version right now: version 5, which \
             the repository's `recent` file holds, stayed missing for 90 s: a network \
             filesystem's client cache may be hiding it; try again later. If that \
             version was removed by hand, delete the repository's `recent` file"
        );
        let log = hooks.take();
        let confirms =
            log.iter().filter(|op| **op == confirm_op(5, Confirmer::Writer)).count();
        assert_eq!(confirms, reads, "{log:?}");
        assert!(!log.iter().any(|op| op.starts_with("CREATE")), "{log:?}");

        // a cached version isn't known to exist: absent, the search starts again at once
        let cached = root(storage.as_ref(), &ctx, 5).await?;
        hooks.answer(&catalog_root_path(5), [Answer::Absent]);
        let started = tokio::time::Instant::now();
        let err = current(
            storage.as_ref(),
            &ctx,
            Some(Start::Cached(cached)),
            Confirmer::Writer,
        )
        .await
        .expect_err("a fork");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::CatalogCorrupted { n: 6, first: false }
            ),
            "{err}"
        );
        assert!(started.elapsed() < KNOWN_ROOT_FIRST_DELAY, "{:?}", started.elapsed());

        // access denied isn't a cache: the search starts again at once
        hooks.answer(&catalog_root_path(5), [Answer::Denied]);
        hooks.take();
        let started = tokio::time::Instant::now();
        let err = commit(storage.as_ref(), &ctx, "mine").await.expect_err("a fork");
        assert!(
            matches!(
                err.kind,
                RepositoryErrorKind::CatalogCorrupted { n: 6, first: false }
            ),
            "{err}"
        );
        assert!(started.elapsed() < KNOWN_ROOT_FIRST_DELAY, "{:?}", started.elapsed());
        let confirm = confirm_op(5, Confirmer::Writer);
        let confirms = hooks.take().iter().filter(|op| **op == confirm).count();
        assert_eq!(confirms, 2);
        Ok(())
    }
}
