//! Storage mode: writers race to create Icechunk 3 catalog roots directly through
//! the [`Storage`] API, with the protocol of Icechunk 3's catalog on filesystems,
//! and readers search for the current root the same way. Each root holds a
//! [`RootPayload`] naming its writer, its change, its base (the root before it) and
//! the tokens that chain them.
//!
//! The protocol:
//! - Find the current root: start from the root found before, or from the one
//!   `recent` names if that is newer, else from `catalog/created`; read the roots
//!   above it up to the first missing one, each built on the token of the one below;
//!   confirm the newest, else use the one below it.
//! - Update: create root `n + 1` create-only with a fresh token, then confirm it.
//!   Ours is acknowledged and copied to `recent`; another's is a conflict; none is
//!   created again, then "not applied", or "outcome unknown" if a create failed.
//!
//! Storage mode's own sabotages ([`Sabotage::storage_mode_only`]) break these steps.
//!
//! A test of the storage, not a copy of the catalog (`icechunk/src/ic3/catalog/store.rs`):
//! the confirm, the walk-down and the retry bounds match, but here
//! - roots are probed one at a time, not in batches;
//! - `recent` is read again on every try of the search;
//! - there is no change id tracking: every attempt is a new update;
//! - readers have no fallback to `recent` when directory fsync is unsupported;
//! - `catalog/created` naming a missing root is an error, not an unfinished creation.

use std::{
    fmt,
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{Context as _, bail};
use bytes::Bytes;
use icechunk::{
    asset_manager::async_reader_to_bytes,
    format::v3::ids::{CATALOG_CREATED, RECENT, catalog_root_path},
    storage::{
        Confirmed, Confirmer, GetModifiedResult, PutCondition, Settings, Storage,
        StorageContext, StorageErrorKind, StorageResult, VersionedUpdateResult,
        WriteHint,
    },
};
use icechunk_fs::{FilesystemStorage, fault_injection::ProtocolHooks};
use rand::{Rng, RngExt as _, rngs::StdRng};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    config::{RunConfig, Sabotage, WorkerId},
    control::StopCheck,
    faults::FaultHooks,
    layout::RunRoot,
    log::{LogWriter, Op, OpResult, Record, now_ms, start_worker_log},
};

/// The slot of each host's reader in storage mode.
pub const READER_SLOT: &str = "reader";

/// The writer named in the first root, which `init` creates.
pub const INIT_WRITER: &str = "init";

/// What every root of a storage-mode run holds, as JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootPayload {
    /// `<tag>.<slot>.<incarnation>`, or [`INIT_WRITER`].
    pub writer: String,
    /// The change that wrote it, logged as an intent: nil for the first root.
    pub intent: Uuid,
    /// The root it was built on: `None` only for the first root.
    pub base: Option<u64>,
    /// The intent of the root it was built on, nil for the first root: the oracle
    /// checks the chain by changes, not only by tokens.
    pub base_intent: Uuid,
    /// Fresh for every create of a root.
    pub token: Uuid,
    /// The token of the root it was built on, or `catalog/created`'s for the first.
    pub base_token: Uuid,
    pub padding: String,
}

impl RootPayload {
    pub fn encode(&self) -> anyhow::Result<Bytes> {
        Ok(serde_json::to_vec(self)?.into())
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        serde_json::from_slice(bytes).context("parsing a root")
    }
}

/// `catalog/created`: the first root's number and the token it is built on, as
/// `<number> <token>` with the token in 32 lowercase hex digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Created {
    pub n: u64,
    pub token: Uuid,
}

impl Created {
    pub fn encode(&self) -> Bytes {
        format!("{} {}", self.n, self.token.simple()).into()
    }

    /// Only the form [`Self::encode`] writes.
    pub fn parse(bytes: &[u8]) -> anyhow::Result<Self> {
        std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.split_once(' '))
            .and_then(|(n, token)| {
                let n = n.parse::<u64>().ok().filter(|v| v.to_string() == n)?;
                let parsed = Uuid::try_parse(token).ok()?;
                (parsed.simple().to_string() == token)
                    .then_some(Self { n, token: parsed })
            })
            .with_context(|| {
                format!("{CATALOG_CREATED} holds {bytes:?}, not a number and a token")
            })
    }
}

/// A root as read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Root {
    pub n: u64,
    pub bytes: Bytes,
    pub payload: RootPayload,
}

impl Root {
    fn decode(n: u64, bytes: Bytes) -> anyhow::Result<Self> {
        let payload =
            RootPayload::decode(&bytes).with_context(|| format!("decoding root {n}"))?;
        Ok(Self { n, bytes, payload })
    }
}

/// The number of the root a payload read from `recent` is, given the first root's.
pub fn root_number(payload: &RootPayload, first: u64) -> anyhow::Result<u64> {
    match payload.base {
        None => Ok(first),
        Some(base) => base.checked_add(1).context("a root built on root u64::MAX"),
    }
}

/// The run's storage, with `hooks` if given.
pub async fn storage(
    root: &RunRoot,
    config: &RunConfig,
    hooks: Option<Arc<dyn ProtocolHooks>>,
) -> anyhow::Result<Arc<dyn Storage + Send + Sync>> {
    let storage = FilesystemStorage::new(&root.storage())?.with_fsync(config.fsync);
    Ok(Arc::new(match hooks {
        Some(hooks) => storage.with_protocol_hooks(hooks),
        None => storage,
    }))
}

/// The bytes of `key`, `None` if it doesn't exist.
pub async fn read_object(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    key: &str,
) -> anyhow::Result<Option<Bytes>> {
    match storage.get_object_conditional(ctx, key, None).await {
        Ok(GetModifiedResult::Modified { data, .. }) => {
            Ok(Some(async_reader_to_bytes(data, 0).await?))
        }
        Ok(GetModifiedResult::OnLatestVersion) => {
            bail!("storage answered an unconditional read of {key} with no data")
        }
        Err(err) if matches!(err.kind(), StorageErrorKind::ObjectNotFound) => Ok(None),
        Err(err) => Err(err).with_context(|| format!("reading {key}")),
    }
}

/// `catalog/created`.
pub async fn read_created(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
) -> anyhow::Result<Created> {
    let bytes = read_object(storage, ctx, CATALOG_CREATED)
        .await?
        .with_context(|| format!("{CATALOG_CREATED} is missing"))?;
    Created::parse(&bytes)
}

/// The root `recent` names, `None` if it is missing or doesn't parse: it is only a
/// hint, as in Icechunk 3.
async fn read_recent(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    created: Created,
) -> anyhow::Result<Option<Root>> {
    let Some(bytes) = read_object(storage, ctx, RECENT).await? else { return Ok(None) };
    Ok(RootPayload::decode(&bytes).ok().and_then(|payload| {
        let n = root_number(&payload, created.n).ok()?;
        Some(Root { n, bytes, payload })
    }))
}

/// A writer's confirm of `key` that must find it.
async fn confirm_present(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    key: &str,
) -> anyhow::Result<()> {
    match storage
        .confirm(ctx, key, Confirmer::Writer, false)
        .await
        .with_context(|| format!("confirming {key}"))?
    {
        Confirmed::Present(_) => Ok(()),
        Confirmed::Absent => bail!("{key} is missing"),
        Confirmed::Changed => bail!("{key} changed while it was confirmed"),
        Confirmed::AsHeld => bail!("{key}: confirmed as held, which wasn't asked"),
    }
}

/// Creates `catalog/created` with a random first root number, then the first root,
/// built on it, then `recent`, all create-only, as Icechunk 3's creation does.
pub async fn init(root: &RunRoot, config: &RunConfig) -> anyhow::Result<()> {
    let storage = storage(root, config, None).await?;
    let settings = storage.default_settings().await?;
    let ctx = StorageContext::unattributed(&settings);
    storage.create_location_if_needed().await?;
    let created = Created { n: rand::rng().random_range(0..1000), token: Uuid::new_v4() };
    if !create(&*storage, &ctx, CATALOG_CREATED, created.encode()).await? {
        bail!("a repository already exists in {}", root.storage().display());
    }
    confirm_present(&*storage, &ctx, CATALOG_CREATED).await?;
    let payload = RootPayload {
        writer: INIT_WRITER.to_owned(),
        intent: Uuid::nil(),
        base: None,
        base_intent: Uuid::nil(),
        token: Uuid::new_v4(),
        base_token: created.token,
        padding: padding(config),
    };
    let bytes = payload.encode()?;
    let first = catalog_root_path(created.n);
    if !create(&*storage, &ctx, &first, bytes.clone()).await? {
        bail!("the first root of {} already exists", root.storage().display());
    }
    confirm_present(&*storage, &ctx, &first).await?;
    create(&*storage, &ctx, RECENT, bytes).await?;
    Ok(())
}

/// A create-only write: whether the storage answered that it created `key`.
async fn create(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    key: &str,
    bytes: Bytes,
) -> anyhow::Result<bool> {
    let created = storage
        .put_object_conditional(ctx, key, bytes, None, Vec::new(), PutCondition::Create)
        .await?;
    Ok(matches!(created, VersionedUpdateResult::Updated { .. }))
}

/// Random characters: padding that makes roots bigger.
fn padding(config: &RunConfig) -> String {
    let rng: StdRng = rand::make_rng();
    rng.sample_iter(rand::distr::Alphanumeric)
        .take(config.payload_bytes)
        .map(char::from)
        .collect()
}

/// Searches before "the newest roots kept changing".
const FIND_TRIES: u32 = 3;
/// Confirms of a new root while its reads disagree.
const CONFIRM_TRIES: u32 = 3;
/// The waits before the creates of a root a confirm found missing.
const ABSENT_RETRY_DELAYS: [Duration; 3] =
    [Duration::from_millis(10), Duration::from_millis(20), Duration::from_millis(40)];

/// Where a search starts.
#[derive(Debug, Clone)]
enum Start {
    /// The root this process found before.
    Cached(Root),
    /// The root `recent` names.
    Recent(Root),
    /// No root: the first is built on `catalog/created`.
    Created(Created),
}

impl Start {
    fn root(&self) -> Option<&Root> {
        match self {
            Self::Cached(root) | Self::Recent(root) => Some(root),
            Self::Created(_) => None,
        }
    }

    /// The first number to read, and the token its root must carry as its base.
    fn above(&self) -> anyhow::Result<(u64, Uuid)> {
        match self {
            Self::Cached(root) | Self::Recent(root) => Ok((
                root.n.checked_add(1).context("root u64::MAX exists")?,
                root.payload.token,
            )),
            Self::Created(created) => Ok((created.n, created.token)),
        }
    }
}

/// What a search for the current root found.
#[derive(Debug, Clone)]
pub struct Found {
    pub root: Root,
    /// The root `recent` named, if the last search read one.
    pub recent: Option<u64>,
    /// The root the search started from, found before, is no longer in the history.
    pub dropped: bool,
}

/// A writer found the history forked: root `n` isn't built on the confirmed root
/// below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Corrupted {
    pub n: u64,
}

impl fmt::Display for Corrupted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "root {} isn't built on the root below it, which is confirmed: the history \
             forks there",
            self.n
        )
    }
}

impl std::error::Error for Corrupted {}

enum Searched {
    Found(Root),
    /// A root changed while it was read: search again, without the cached root if
    /// `dropped`.
    Again {
        dropped: bool,
    },
}

enum Fork {
    /// Use the roots below it.
    Stop,
    Again {
        dropped: bool,
    },
}

/// The current root, as `who` finds it: from `cached`, or from `recent` if that is
/// newer, else from `catalog/created`. A writer that finds the history forked fails
/// with [`Corrupted`].
pub async fn find_current(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    created: Created,
    cached: Option<&Root>,
    who: Confirmer,
    hooks: Option<&FaultHooks>,
) -> anyhow::Result<Found> {
    let mut cached = cached.cloned();
    let mut dropped = false;
    for _ in 0..FIND_TRIES {
        let recent = read_recent(storage, ctx, created).await?;
        let recent_n = recent.as_ref().map(|root| root.n);
        let start = match (cached.take(), recent) {
            (Some(cached), Some(recent)) if recent.n > cached.n => Start::Recent(recent),
            (Some(cached), _) => Start::Cached(cached),
            (None, Some(recent)) => Start::Recent(recent),
            (None, None) => Start::Created(created),
        };
        match search(storage, ctx, &start, who, hooks).await? {
            Searched::Found(root) => {
                return Ok(Found { root, recent: recent_n, dropped });
            }
            Searched::Again { dropped: again } => dropped |= again,
        }
    }
    bail!("the newest roots kept changing while they were read")
}

async fn search(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    start: &Start,
    who: Confirmer,
    hooks: Option<&FaultHooks>,
) -> anyhow::Result<Searched> {
    let (mut next, mut below_token) = start.above()?;
    // the newest root above the start, and the one below it unless that is the start
    let mut top: Option<Root> = None;
    let mut prev: Option<Root> = None;
    while let Some(bytes) = read_object(storage, ctx, &catalog_root_path(next)).await? {
        let root = Root::decode(next, bytes)?;
        if root.payload.base_token != below_token {
            match fork(storage, ctx, start, top.as_ref(), next, who).await? {
                Fork::Stop => break,
                Fork::Again { dropped } => return Ok(Searched::Again { dropped }),
            }
        }
        below_token = root.payload.token;
        prev = top.replace(root);
        next = next.checked_add(1).context("root u64::MAX exists")?;
    }
    let Some(top) = top else {
        return match start {
            Start::Recent(recent) => Ok(Searched::Found(recent.clone())),
            // a writer builds only on a root a writer confirmed
            Start::Cached(cached) if who == Confirmer::Writer => {
                if confirms(storage, ctx, cached, who).await? {
                    Ok(Searched::Found(cached.clone()))
                } else {
                    Ok(Searched::Again { dropped: true })
                }
            }
            Start::Cached(cached) => Ok(Searched::Found(cached.clone())),
            Start::Created(created) => {
                bail!("{CATALOG_CREATED} names root {}, which doesn't exist", created.n)
            }
        };
    };
    if let Some(hooks) = hooks.filter(|hooks| hooks.sabotage_on(Sabotage::SkipTopConfirm))
    {
        hooks.applied_own(Sabotage::SkipTopConfirm);
        return Ok(Searched::Found(top));
    }
    if confirms(storage, ctx, &top, who).await? {
        return Ok(Searched::Found(top));
    }
    // gone or replaced: its writer confirmed the root below before building on it
    Ok(match prev.or_else(|| start.root().cloned()) {
        Some(below) => Searched::Found(below),
        None => Searched::Again { dropped: false },
    })
}

/// Root `n` doesn't carry the token of the root below it: `below`, else the start's.
async fn fork(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    start: &Start,
    below: Option<&Root>,
    n: u64,
    who: Confirmer,
) -> anyhow::Result<Fork> {
    let from_cache = below.is_none() && matches!(start, Start::Cached(_));
    match who {
        Confirmer::Reader => {
            // a root read before may be one a crash replaced
            if let (true, Start::Cached(cached)) = (from_cache, start)
                && !confirms(storage, ctx, cached, who).await?
            {
                return Ok(Fork::Again { dropped: true });
            }
            tracing::warn!(
                n,
                "root {n} isn't built on the root below it; reading below it"
            );
            Ok(Fork::Stop)
        }
        Confirmer::Writer => {
            let holds = match (below, start) {
                (Some(below), _) => confirms(storage, ctx, below, who).await?,
                (None, Start::Cached(root) | Start::Recent(root)) => {
                    confirms(storage, ctx, root, who).await?
                }
                (None, Start::Created(created)) => matches!(
                    storage.confirm(ctx, CATALOG_CREATED, who, false).await?,
                    Confirmed::Present(bytes) if Created::parse(&bytes).ok() == Some(*created)
                ),
            };
            if holds {
                Err(Corrupted { n }.into())
            } else {
                Ok(Fork::Again { dropped: from_cache })
            }
        }
    }
}

/// Whether a confirm of `root` finds it as it was read.
async fn confirms(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    root: &Root,
    who: Confirmer,
) -> StorageResult<bool> {
    Ok(matches!(
        storage.confirm(ctx, &catalog_root_path(root.n), who, false).await?,
        Confirmed::Present(bytes) if bytes == root.bytes
    ))
}

const ERROR_BACKOFF: Duration = Duration::from_millis(100);
const CONFLICT_BACKOFF_MIN: Duration = Duration::from_millis(1);
const CONFLICT_BACKOFF_MAX: Duration = Duration::from_millis(10);
const READ_EVERY: Duration = Duration::from_millis(20);

/// How long to wait after losing a race. Without it, losers on a fast filesystem
/// retry within microseconds, each attempt writing two log records.
fn conflict_backoff(rng: &mut impl Rng) -> Duration {
    rng.random_range(CONFLICT_BACKOFF_MIN..=CONFLICT_BACKOFF_MAX)
}

/// Runs a writer, or on [`READER_SLOT`] a reader, until `until` or a `stop` control.
/// Storage errors are logged and retried; only failing to write our own log is fatal.
pub async fn worker(
    root: &RunRoot,
    config: &RunConfig,
    who: &WorkerId,
    until: SystemTime,
) -> anyhow::Result<()> {
    let log = Arc::new(start_worker_log(root, who)?);
    if who.slot == READER_SLOT {
        return reader(root, config, log, until).await;
    }
    let hooks =
        Arc::new(FaultHooks::new(&config.faults, config.sabotage, Arc::clone(&log)));
    let storage =
        storage(root, config, Some(Arc::clone(&hooks) as Arc<dyn ProtocolHooks>)).await?;
    let mut writer = Writer::new(storage, who, config).await?.with_hooks(hooks);
    let mut stop = StopCheck::new(root, until);
    let mut rng: StdRng = rand::make_rng();
    while !stop.stopped() {
        let backoff = match writer.attempt(&log).await? {
            Attempt::Failed(message) => {
                tracing::warn!("{message}");
                log.append(&Record::Failure { t_ms: now_ms(), message })?;
                ERROR_BACKOFF
            }
            Attempt::Corrupted(message) => {
                tracing::error!("{message}");
                log.append(&Record::Corrupted { t_ms: now_ms(), message })?;
                ERROR_BACKOFF
            }
            Attempt::Logged(OpResult::Conflict) => conflict_backoff(&mut rng),
            Attempt::Logged(result) if result.landed().is_some() => continue,
            Attempt::Logged(_) => ERROR_BACKOFF,
        };
        tokio::time::sleep(backoff).await;
    }
    Ok(())
}

/// Finds the current root and logs it, until `until` or a `stop` control. Each
/// search starts from the root the last one found.
async fn reader(
    root: &RunRoot,
    config: &RunConfig,
    log: Arc<LogWriter>,
    until: SystemTime,
) -> anyhow::Result<()> {
    let hooks = Arc::new(FaultHooks::sabotage_only(config.sabotage, Arc::clone(&log)));
    let storage =
        storage(root, config, Some(Arc::clone(&hooks) as Arc<dyn ProtocolHooks>)).await?;
    let settings = storage.default_settings().await?;
    let ctx = StorageContext::unattributed(&settings);
    let mut stop = StopCheck::new(root, until);
    let mut created = None;
    let mut last: Option<Root> = None;
    while !stop.stopped() {
        let t_start_ms = now_ms();
        let found = async {
            let created = match created {
                Some(created) => created,
                None => *created.insert(read_created(&*storage, &ctx).await?),
            };
            read(&*storage, &ctx, created, last.as_ref(), &hooks).await
        };
        match found.await {
            Ok(found) => {
                log.append(&Record::Read {
                    t_ms: now_ms(),
                    t_start_ms,
                    recent: found.recent,
                    n: found.root.n,
                    intent: found.root.payload.intent,
                    dropped: found.dropped,
                })?;
                last = Some(found.root);
            }
            Err(err) => {
                let message = format!("finding the current root: {err:#}");
                tracing::warn!("{message}");
                log.append(&Record::Failure { t_ms: now_ms(), message })?;
            }
        }
        tokio::time::sleep(READ_EVERY).await;
    }
    Ok(())
}

/// A reader's search for the current root, starting from `last`.
pub async fn read(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    created: Created,
    last: Option<&Root>,
    hooks: &FaultHooks,
) -> anyhow::Result<Found> {
    if hooks.sabotage_on(Sabotage::ReaderNoProbe) {
        hooks.applied_own(Sabotage::ReaderNoProbe);
        let root = read_recent(storage, ctx, created)
            .await?
            .with_context(|| format!("{RECENT} is missing or doesn't name a root"))?;
        return Ok(Found { recent: Some(root.n), root, dropped: false });
    }
    find_current(storage, ctx, created, last, Confirmer::Reader, Some(hooks)).await
}

/// What one [`Writer::attempt`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attempt {
    /// Finding the current root failed; no intent was logged.
    Failed(String),
    /// Finding the current root found the history forked; no intent was logged.
    Corrupted(String),
    /// The attempt's intent and this outcome were logged.
    Logged(OpResult),
}

/// One writer's attempts to create the root after the current one.
#[derive(Debug)]
pub struct Writer {
    storage: Arc<dyn Storage + Send + Sync>,
    hooks: Option<Arc<FaultHooks>>,
    settings: Settings,
    name: String,
    padding: String,
    created: Option<Created>,
    /// The newest root this writer found or confirmed.
    known: Option<Root>,
}

impl Writer {
    /// Writes with the storage's own default settings, as Icechunk does.
    pub async fn new(
        storage: Arc<dyn Storage + Send + Sync>,
        who: &WorkerId,
        config: &RunConfig,
    ) -> anyhow::Result<Self> {
        let settings = storage.default_settings().await?;
        Ok(Self {
            storage,
            hooks: None,
            settings,
            name: format!("{}.{}.{}", who.tag, who.slot, who.incarnation),
            padding: padding(config),
            created: None,
            known: None,
        })
    }

    /// Applies storage mode's own sabotage in `hooks`, if any.
    #[must_use]
    pub fn with_hooks(self, hooks: Arc<FaultHooks>) -> Self {
        Self { hooks: Some(hooks), ..self }
    }

    /// Whether `sabotage` is on; if so, records that it is applied.
    fn sabotaged(&self, sabotage: Sabotage) -> bool {
        match &self.hooks {
            Some(hooks) if hooks.sabotage_on(sabotage) => {
                hooks.applied_own(sabotage);
                true
            }
            _ => false,
        }
    }

    /// Finds the current root, logs an intent and creates the root after it. `Err`
    /// only if `log` can't be written.
    pub async fn attempt(&mut self, log: &LogWriter) -> anyhow::Result<Attempt> {
        let settings = self.settings.clone();
        let ctx = StorageContext::unattributed(&settings);
        let base = match self.current(&ctx).await {
            Ok(base) => base,
            Err(err) if err.downcast_ref::<Corrupted>().is_some() => {
                return Ok(Attempt::Corrupted(format!("{err:#}")));
            }
            Err(err) => {
                return Ok(Attempt::Failed(format!("finding the current root: {err:#}")));
            }
        };
        let Some(n) = base.n.checked_add(1) else {
            return Ok(Attempt::Failed("root u64::MAX exists".to_owned()));
        };
        let intent = Uuid::new_v4();
        log.append(&Record::Intent { t_ms: now_ms(), id: intent, op: Op::Create { n } })?;
        let result = self.link(&ctx, &base, n, intent, log).await?;
        log.append(&Record::Outcome {
            t_ms: now_ms(),
            id: intent,
            result: result.clone(),
        })?;
        Ok(Attempt::Logged(result))
    }

    /// The current root, as a writer finds it.
    async fn current(&mut self, ctx: &StorageContext<'_>) -> anyhow::Result<Root> {
        let storage = Arc::clone(&self.storage);
        let storage = &*storage;
        let created = match self.created {
            Some(created) => created,
            None => *self.created.insert(read_created(storage, ctx).await?),
        };
        let found = find_current(
            storage,
            ctx,
            created,
            self.known.as_ref(),
            Confirmer::Writer,
            self.hooks.as_deref(),
        )
        .await?;
        self.known = Some(found.root.clone());
        Ok(found.root)
    }

    /// Creates root `n` on `base` until a confirm finds a root there: ours is
    /// acknowledged, another's is a conflict. Logs the storage's answer to each
    /// create. `Err` only if `log` can't be written.
    async fn link(
        &mut self,
        ctx: &StorageContext<'_>,
        base: &Root,
        n: u64,
        intent: Uuid,
        log: &LogWriter,
    ) -> anyhow::Result<OpResult> {
        let storage = Arc::clone(&self.storage);
        let storage = &*storage;
        let path = catalog_root_path(n);
        let mut delays = ABSENT_RETRY_DELAYS.into_iter();
        // a create that failed may still land
        let mut failed = None;
        let bytes = loop {
            let token = if self.sabotaged(Sabotage::FixedToken) {
                fixed_token(n)
            } else {
                Uuid::new_v4()
            };
            let payload = RootPayload {
                writer: self.name.clone(),
                intent,
                base: Some(base.n),
                base_intent: base.payload.intent,
                token,
                base_token: base.payload.token,
                padding: self.padding.clone(),
            };
            match create(storage, ctx, &path, payload.encode()?).await {
                Ok(created) => {
                    log.append(&Record::CreateAnswer {
                        t_ms: now_ms(),
                        id: intent,
                        created,
                    })?;
                }
                Err(err) => failed = Some(format!("creating root {n}: {err:#}")),
            }
            match confirm_landed(storage, ctx, &path).await {
                Ok(Confirmed::Present(bytes)) => break bytes,
                Ok(Confirmed::Absent) => {}
                Ok(Confirmed::Changed) => {
                    return Ok(OpResult::OutcomeUnknown {
                        message: format!("root {n} kept changing while it was confirmed"),
                    });
                }
                Ok(Confirmed::AsHeld) => {
                    return Ok(OpResult::OutcomeUnknown {
                        message: format!(
                            "root {n}: confirmed as held, which wasn't asked"
                        ),
                    });
                }
                Err(err) => {
                    return Ok(OpResult::OutcomeUnknown {
                        message: format!("confirming root {n}: {err}"),
                    });
                }
            }
            let Some(delay) = delays.next() else {
                return Ok(match failed {
                    Some(message) => OpResult::OutcomeUnknown { message },
                    None => OpResult::NotApplied {
                        message: format!(
                            "root {n} was missing after each of {} create-only writes",
                            ABSENT_RETRY_DELAYS.len() + 1
                        ),
                    },
                });
            };
            tokio::time::sleep(delay).await;
        };
        let root = match Root::decode(n, bytes) {
            Ok(root) => root,
            Err(err) => return Ok(OpResult::Error { message: format!("{err:#}") }),
        };
        let ours = root.payload.intent == intent;
        if ours {
            // best effort, as in Icechunk 3: a stale `recent` only costs reads
            if let Err(err) = storage
                .put_object(
                    ctx,
                    RECENT,
                    root.bytes.clone(),
                    None,
                    Vec::new(),
                    WriteHint::Atomic,
                )
                .await
            {
                tracing::warn!("writing {RECENT}: {err}");
            }
        }
        self.known = Some(root);
        Ok(if ours { OpResult::Ack { snapshot: None } } else { OpResult::Conflict })
    }
}

/// The token of every root `n` under [`Sabotage::FixedToken`]: roots of different
/// changes at `n` share it, so a root replaced after a crash passes the base-token
/// check of the root built on the one it replaced.
fn fixed_token(n: u64) -> Uuid {
    Uuid::from_u128(u128::from(n))
}

/// A writer's confirm of a root it created, again while its reads disagree.
async fn confirm_landed(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    path: &str,
) -> StorageResult<Confirmed> {
    let mut confirmed = Confirmed::Changed;
    for _ in 0..CONFIRM_TRIES {
        confirmed = storage.confirm(ctx, path, Confirmer::Writer, false).await?;
        if !matches!(confirmed, Confirmed::Changed) {
            break;
        }
    }
    Ok(confirmed)
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicBool, Ordering},
    };

    use icechunk_fs::fault_injection::{Point, Sabotage as ProtocolSabotage};

    use super::*;
    use crate::{
        config::Mode,
        control::{Control, write_control},
        log::{FaultAction, read_log},
    };

    fn run_root() -> (tempfile::TempDir, RunRoot, RunConfig) {
        let dir = tempfile::tempdir().unwrap();
        let root = RunRoot::new(dir.path().to_path_buf());
        fs::create_dir_all(root.logs_dir()).unwrap();
        let mut config = RunConfig::defaults(Mode::Storage, 1);
        config.faults.points = vec![];
        config.payload_bytes = 16;
        (dir, root, config)
    }

    fn who(slot: &str) -> WorkerId {
        WorkerId { tag: "h".to_owned(), slot: slot.to_owned(), incarnation: 0 }
    }

    fn root_path(root: &RunRoot, n: u64) -> PathBuf {
        root.storage().join(catalog_root_path(n))
    }

    fn root_at(root: &RunRoot, n: u64) -> RootPayload {
        RootPayload::decode(&fs::read(root_path(root, n)).unwrap()).unwrap()
    }

    fn created(root: &RunRoot) -> Created {
        Created::parse(&fs::read(root.storage().join(CATALOG_CREATED)).unwrap()).unwrap()
    }

    /// Writes root `n`, built on `base_token`, by hand: another writer's.
    fn put_root(root: &RunRoot, n: u64, base_token: Uuid) -> RootPayload {
        let below = root_path(root, n - 1);
        let base_intent =
            if below.exists() { root_at(root, n - 1).intent } else { Uuid::nil() };
        let payload = RootPayload {
            writer: "other".to_owned(),
            intent: Uuid::new_v4(),
            base: Some(n - 1),
            base_intent,
            token: Uuid::new_v4(),
            base_token,
            padding: String::new(),
        };
        let path = root_path(root, n);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, payload.encode().unwrap()).unwrap();
        payload
    }

    fn set_recent(root: &RunRoot, n: u64) {
        fs::copy(root_path(root, n), root.storage().join(RECENT)).unwrap();
    }

    fn log(root: &RunRoot, slot: &str) -> LogWriter {
        LogWriter::create(&root.worker_log("h", slot, 0)).unwrap()
    }

    async fn writer(root: &RunRoot, config: &RunConfig, slot: &str) -> Writer {
        let storage = storage(root, config, None).await.unwrap();
        Writer::new(storage, &who(slot), config).await.unwrap()
    }

    fn ack() -> Attempt {
        Attempt::Logged(OpResult::Ack { snapshot: None })
    }

    #[tokio::test]
    async fn init_creates_the_first_root_and_recent_and_refuses_to_run_twice() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let created = created(&root);
        let payload = root_at(&root, created.n);
        assert_eq!(
            (payload.writer.as_str(), payload.intent, payload.base, payload.base_token),
            (INIT_WRITER, Uuid::nil(), None, created.token)
        );
        assert_eq!(payload.padding.len(), 16);
        assert_eq!(
            fs::read(root.storage().join(RECENT)).unwrap(),
            fs::read(root_path(&root, created.n)).unwrap()
        );
        assert!(init(&root, &config).await.is_err());
    }

    #[tokio::test]
    async fn writers_create_a_chain_of_roots_and_log_every_attempt() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let first = created(&root).n;
        let mut a = writer(&root, &config, "0").await;
        let mut b = writer(&root, &config, "1").await;
        let (log_a, log_b) = (log(&root, "0"), log(&root, "1"));
        for _ in 0..3 {
            assert_eq!(a.attempt(&log_a).await.unwrap(), ack());
            assert_eq!(b.attempt(&log_b).await.unwrap(), ack());
        }
        for (k, writer) in (1..=6).zip(["h.0.0", "h.1.0"].iter().cycle()) {
            let payload = root_at(&root, first + k);
            assert_eq!(
                (payload.writer.as_str(), payload.base, payload.base_token),
                (*writer, Some(first + k - 1), root_at(&root, first + k - 1).token)
            );
        }
        assert_eq!(
            fs::read(root.storage().join(RECENT)).unwrap(),
            fs::read(root_path(&root, first + 6)).unwrap()
        );
        let records = read_log(&root.worker_log("h", "0", 0)).unwrap();
        let ns: Vec<u64> = records
            .iter()
            .filter_map(|record| match record {
                Record::Intent { op: Op::Create { n }, .. } => Some(*n - first),
                _ => None,
            })
            .collect();
        assert_eq!(ns, [1, 3, 5]);
        let answers = records
            .iter()
            .filter(|record| matches!(record, Record::CreateAnswer { created: true, .. }))
            .count();
        assert_eq!(answers, 3);
    }

    /// A writer probes past a stale `recent`, and past the root it found before.
    #[tokio::test]
    async fn a_writer_builds_on_the_newest_root() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let first = created(&root).n;
        let mut a = writer(&root, &config, "0").await;
        let log = log(&root, "0");
        assert_eq!(a.attempt(&log).await.unwrap(), ack());
        set_recent(&root, first);
        let theirs = put_root(&root, first + 2, root_at(&root, first + 1).token);
        assert_eq!(a.attempt(&log).await.unwrap(), ack());
        assert_eq!(root_at(&root, first + 3).base_token, theirs.token);
    }

    /// Plants another writer's root at `key` when a write to it is staged, once.
    #[derive(Debug)]
    struct PlantAtStaged {
        path: PathBuf,
        bytes: Bytes,
        key: String,
        planted: AtomicBool,
    }

    impl ProtocolHooks for PlantAtStaged {
        fn at(&self, point: Point, key: &str) {
            if point == Point::Staged
                && key == self.key
                && !self.planted.swap(true, Ordering::Relaxed)
            {
                fs::write(&self.path, &self.bytes).unwrap();
            }
        }

        fn sabotage(&self) -> Option<ProtocolSabotage> {
            None
        }
    }

    /// Removes every root as soon as it is placed.
    #[derive(Debug)]
    struct RemoveAtPlaced(PathBuf);

    impl ProtocolHooks for RemoveAtPlaced {
        fn at(&self, point: Point, key: &str) {
            if point == Point::Placed && key.starts_with("catalog/roots/") {
                fs::remove_file(self.0.join(key)).unwrap();
            }
        }

        fn sabotage(&self) -> Option<ProtocolSabotage> {
            None
        }
    }

    async fn hooked_writer(
        root: &RunRoot,
        config: &RunConfig,
        hooks: Arc<dyn ProtocolHooks>,
    ) -> Writer {
        let storage = storage(root, config, Some(hooks)).await.unwrap();
        Writer::new(storage, &who("0"), config).await.unwrap()
    }

    /// The root another writer creates between the search and the create: the
    /// storage answers "exists", and the confirm finds theirs.
    #[tokio::test]
    async fn losing_a_race_is_a_conflict_and_the_next_attempt_builds_on_the_winner() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let first = created(&root).n;
        let mut theirs = put_root(&root, first + 1, root_at(&root, first).token);
        fs::remove_file(root_path(&root, first + 1)).unwrap();
        theirs.padding = "theirs".to_owned();
        let hooks = Arc::new(PlantAtStaged {
            path: root_path(&root, first + 1),
            bytes: theirs.encode().unwrap(),
            key: catalog_root_path(first + 1),
            planted: AtomicBool::new(false),
        });
        let mut a = hooked_writer(&root, &config, hooks).await;
        let log = log(&root, "0");
        assert_eq!(a.attempt(&log).await.unwrap(), Attempt::Logged(OpResult::Conflict));
        assert_eq!(root_at(&root, first + 1), theirs);
        assert_eq!(a.attempt(&log).await.unwrap(), ack());
        assert_eq!(root_at(&root, first + 2).base_token, theirs.token);
        let answers: Vec<bool> = read_log(&root.worker_log("h", "0", 0))
            .unwrap()
            .into_iter()
            .filter_map(|record| match record {
                Record::CreateAnswer { created, .. } => Some(created),
                _ => None,
            })
            .collect();
        assert_eq!(answers, [false, true]);
    }

    /// Without `fsync` every create of a root that vanishes succeeds: not applied.
    /// With it, the write's own check fails the create, which may still land.
    #[tokio::test]
    async fn a_root_missing_after_every_create_is_not_applied_or_unknown() {
        for fsync in [false, true] {
            let (_dir, root, mut config) = run_root();
            config.fsync = fsync;
            init(&root, &config).await.unwrap();
            let hooks = Arc::new(RemoveAtPlaced(root.storage()));
            let mut a = hooked_writer(&root, &config, hooks).await;
            let attempt = a.attempt(&log(&root, "0")).await.unwrap();
            let Attempt::Logged(result) = &attempt else { panic!("{attempt:?}") };
            if fsync {
                assert!(
                    matches!(result, OpResult::OutcomeUnknown { message }
                        if message.contains("is missing right after it was written")),
                    "{result:?}"
                );
            } else {
                assert!(
                    matches!(result, OpResult::NotApplied { message }
                        if message.contains("4 create-only writes")),
                    "{result:?}"
                );
            }
        }
    }

    /// A root not built on the confirmed root below it: writers stop, readers read
    /// below it.
    #[tokio::test]
    async fn a_forked_history_stops_writers_and_readers_read_below_it() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let first = created(&root).n;
        put_root(&root, first + 1, Uuid::new_v4());
        let mut a = writer(&root, &config, "0").await;
        let attempt = a.attempt(&log(&root, "0")).await.unwrap();
        assert!(
            matches!(&attempt, Attempt::Corrupted(message)
                if message.contains(&format!("root {}", first + 1))),
            "{attempt:?}"
        );
        let storage = storage(&root, &config, None).await.unwrap();
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let found =
            find_current(&*storage, &ctx, created(&root), None, Confirmer::Reader, None)
                .await
                .unwrap();
        assert_eq!(found.root.n, first);
    }

    /// A reader whose last root was replaced, as a crash can, drops it.
    #[tokio::test]
    async fn a_reader_drops_a_root_that_was_replaced() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let first = created(&root).n;
        let storage = storage(&root, &config, None).await.unwrap();
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let created = created(&root);
        let base = root_at(&root, first).token;
        let seen = put_root(&root, first + 1, base);
        let last = find_current(&*storage, &ctx, created, None, Confirmer::Reader, None)
            .await
            .unwrap();
        assert_eq!((last.root.n, last.root.payload.intent), (first + 1, seen.intent));
        fs::remove_file(root_path(&root, first + 1)).unwrap();
        let replaced = put_root(&root, first + 1, base);
        put_root(&root, first + 2, replaced.token);
        let found = find_current(
            &*storage,
            &ctx,
            created,
            Some(&last.root),
            Confirmer::Reader,
            None,
        )
        .await
        .unwrap();
        assert_eq!((found.root.n, found.dropped), (first + 2, true));
    }

    fn sabotage_records(root: &RunRoot, slot: &str) -> usize {
        read_log(&root.worker_log("h", slot, 0))
            .unwrap()
            .iter()
            .filter(|record| {
                matches!(record, Record::Fault { action: FaultAction::Sabotage, .. })
            })
            .count()
    }

    #[tokio::test]
    async fn a_reader_probes_past_recent_unless_sabotaged() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let first = created(&root).n;
        put_root(&root, first + 1, root_at(&root, first).token);
        let storage = storage(&root, &config, None).await.unwrap();
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for (slot, sabotage, n) in
            [("0", None, first + 1), ("1", Some(Sabotage::ReaderNoProbe), first)]
        {
            let log = Arc::new(log(&root, slot));
            let hooks = FaultHooks::sabotage_only(sabotage, log);
            let found =
                read(&*storage, &ctx, created(&root), None, &hooks).await.unwrap();
            assert_eq!((found.root.n, found.recent), (n, Some(first)), "{sabotage:?}");
            assert_eq!(sabotage_records(&root, slot), usize::from(sabotage.is_some()));
        }
    }

    #[tokio::test]
    async fn fixed_tokens_and_skipped_top_confirms_are_recorded() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let first = created(&root).n;
        for (slot, sabotage) in
            [("0", Sabotage::FixedToken), ("1", Sabotage::SkipTopConfirm)]
        {
            if sabotage == Sabotage::SkipTopConfirm {
                // a root above `recent`, for the search to take unconfirmed
                put_root(&root, first + 2, root_at(&root, first + 1).token);
            }
            let log = Arc::new(log(&root, slot));
            let hooks =
                Arc::new(FaultHooks::sabotage_only(Some(sabotage), Arc::clone(&log)));
            let mut a = writer(&root, &config, slot).await.with_hooks(hooks);
            assert_eq!(a.attempt(&log).await.unwrap(), ack(), "{sabotage:?}");
            assert_eq!(sabotage_records(&root, slot), 1, "{sabotage:?}");
        }
        let fixed = root_at(&root, first + 1);
        assert_eq!(fixed.token, fixed_token(first + 1));
        assert_eq!(fixed.base_intent, Uuid::nil());
        assert_eq!(
            root_at(&root, first + 3).base_intent,
            root_at(&root, first + 2).intent
        );
    }

    #[tokio::test]
    async fn the_reader_logs_what_it_found() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        let first = created(&root).n;
        let until = SystemTime::now() + Duration::from_secs(600);
        let reader = tokio::spawn({
            let root = root.clone();
            let config = config.clone();
            async move { worker(&root, &config, &who(READER_SLOT), until).await }
        });
        let path = root.worker_log("h", READER_SLOT, 0);
        let read = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(records) = read_log(&path)
                    && let Some(read) =
                        records.into_iter().find(|r| matches!(r, Record::Read { .. }))
                {
                    break read;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        write_control(&root, &Control::Stop).unwrap();
        tokio::time::timeout(Duration::from_secs(10), reader)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(read, Record::Read { t_start_ms, t_ms, recent, n, intent, dropped }
                if t_start_ms <= t_ms && recent == Some(first) && n == first
                    && intent.is_nil() && !dropped),
            "{read:?}"
        );
    }

    #[tokio::test]
    async fn stop_control_ends_the_writer() {
        let (_dir, root, config) = run_root();
        init(&root, &config).await.unwrap();
        write_control(&root, &Control::Stop).unwrap();
        let until = SystemTime::now() + Duration::from_secs(600);
        tokio::time::timeout(
            Duration::from_secs(10),
            worker(&root, &config, &who("0"), until),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[test]
    fn conflict_backoff_is_jittered_within_bounds() {
        use rand::SeedableRng as _;
        let mut rng = StdRng::seed_from_u64(7);
        let draws: Vec<_> = (0..10_000).map(|_| conflict_backoff(&mut rng)).collect();
        let range = Duration::from_millis(1)..=Duration::from_millis(10);
        assert!(draws.iter().all(|draw| range.contains(draw)), "{range:?}");
        assert!(draws.iter().any(|draw| *draw < Duration::from_millis(2)));
        assert!(draws.iter().any(|draw| *draw > Duration::from_millis(9)));
    }

    #[test]
    fn created_is_a_canonical_number_and_token() {
        let token = Uuid::new_v4();
        let created = Created { n: 42, token };
        assert_eq!(Created::parse(&created.encode()).unwrap(), created);
        let hex = token.simple().to_string();
        for bad in [
            "42".to_owned(),
            format!("042 {hex}"),
            format!("42 {}", token.hyphenated()),
            format!("42 {}", hex.to_uppercase()),
            format!("42  {hex}"),
            format!("-1 {hex}"),
            format!("42 {hex} "),
        ] {
            assert!(Created::parse(bad.as_bytes()).is_err(), "{bad:?}");
        }
    }
}
