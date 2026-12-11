//! Exhaustive model of Icechunk 3 commits on a shared filesystem, protocol
//! draft L8.2: no lock; a create-only `link` of root `N+1` is the commit point;
//! the confirm rule (read, sync, settle, read the same bytes again, the listing
//! shows the same inode) makes a root durable before anyone uses or
//! acknowledges it; readers and writers find the current version by probing
//! above `recent`, which is only a hint.
//!
//! Actors: writers (find the current version, the change-id check on the
//! probe, 2.1, 2.2, 2.4 with every branch, step 3 as a bare rename, every L8
//! verdict, retries), creators (L8 creation, a fresh number and token per
//! attempt, the first `recent` by create-only `link`) and readers (find the
//! current version, walk down on a confirm that saw the name absent or
//! different, never below a durable version they returned).
//!
//! The server applies each namespace operation atomically against directory
//! instances (resolved when the operation is issued) and logs it as pending
//! until it is durable. Two filesystem modes:
//! - default (local filesystems, `CephFS`, Lustre 2.15): an fsync of a
//!   directory makes durable its author's entries there (A5) and the entries
//!   there the caller saw (A6); settle adds nothing;
//! - NFS server (`nfs`): a success reply makes the whole log durable; fsync
//!   does nothing; settle (a synchronous create of the caller's own) makes
//!   the whole log durable (A13); an operation may be executed with its reply
//!   withheld (`Hang`), so a server crash can fall between execution and
//!   commit, after which the client retransmits it.
//!
//! `void_sync` (Lustre 2.16+): fsync does nothing; settle (a fresh file's
//! `MDS_SYNC`) makes the whole log durable.
//!
//! A server crash keeps the durable operations, replays the pending ones of
//! live, unevicted authors by name in order (dropping failures silently) and
//! loses the rest, along with the delayed and abandoned operations of dead
//! processes. Independent pending operations are kept in a canonical order
//! (they commute); durable ones that depend on no pending one are folded into
//! the base namespace.
//!
//! Faults: client crashes, server crashes with evictions, server commits of a
//! prefix of the log, lost replies on `mkdir`, `link`, `rename`, `unlink`
//! (A9's false `EEXIST`/`ENOENT` and `EIO`), delayed operations (the issuer
//! blocks until the server runs it), abandoned operations (the issuer gets
//! `EIO` at once; the server runs the operation later, or never, also after
//! the issuer died), hung replies (NFS mode), stale lookups (2.1's bucket
//! lookup either way; `recent` read as any earlier content or as absent).
//! Nudged root and `created` reads are fresh (A10, A15).
//!
//! Properties are checked over a ghost history: every root that ever reached
//! durability or was acknowledged.
//!
//! Abstractions (each listed in the task report):
//! - Data objects are not modelled; file contents are never lost, only
//!   directory entries.
//! - The temporary files of roots and `created` are not modelled: with A3
//!   gone a `link` lands whether or not its temporary name survives, so a
//!   `link` carries its inode and 2.3's unlink changes nothing. The temporary
//!   file of `recent` is modelled (a late `rename` needs its name); its
//!   create, write and fsync is one operation whose entry is durable at once.
//! - `catalog/`, `catalog/roots/` and the repository root exist and are
//!   durable. Buckets hold two versions each.
//! - A sync (the file and its directory chain) and the settle after it run
//!   as one step; the file's own fsync adds nothing to its directory's.
//! - The confirm of the top found by a probe uses the probe's read as its
//!   first read.
//! - Creation's check of the roots reads the truth.
//! - Once no server crash is left every operation counts as durable.

#![expect(clippy::expect_used, reason = "a broken model invariant should panic")]

use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

#[path = "common/checker.rs"]
mod checker;

use checker::{check, check_large};

type P = u8;

/// The author of the initial repository.
const INIT: P = u8::MAX;
/// The change index of a first root.
const CREATION: u8 = u8::MAX;
/// Reads per reader.
const READS: u8 = 2;
/// Above every root a run can link.
const MAX_ROOT: u8 = 15;
/// Versions per bucket directory: `B = N div BUCKET`.
const BUCKET: u8 = 2;
const BUCKETS: usize = (MAX_ROOT / BUCKET) as usize + 1;
/// 2.1–2.4 rounds per number before a verdict.
const LINK_TRIES: u8 = 2;
/// Confirm attempts before giving up.
const CONFIRM_TRIES: u8 = 2;

/// A catalog update's change id: `(process, index)`, kept across retries.
#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Change(P, u8);

/// A random token: `(process, draw)`, fresh for every link attempt.
#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Tok(P, u8);

/// An inode number: `(process, temporary file)`, one per link attempt.
#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Ino(P, u8);

const INIT_INO: Ino = Ino(INIT, 0);

/// The bytes of a root (and of `recent`, a byte copy).
#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Bytes {
    n: u8,
    /// The token of the root it was built on.
    base: Option<Tok>,
    change: Change,
    tok: Tok,
}

const INIT_BYTES: Bytes =
    Bytes { n: 0, base: None, change: Change(INIT, 0), tok: Tok(INIT, 0) };

/// A write of `recent`: `(process, write)`; also the random part of its
/// temporary file's name.
#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Pub(P, u8);

#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Inode {
    Root(Bytes, Ino),
    /// `recent`: its bytes and the write that made the file (ghost).
    Recent(Bytes, Pub),
    /// `created`: the first version number and a random token.
    Created(u8, Tok),
}

impl Inode {
    /// What a read compares: the bytes, not the inode number.
    fn content(self) -> Inode {
        match self {
            Inode::Root(b, _) => Inode::Root(b, INIT_INO),
            other => other,
        }
    }
}

/// Whether a listing shows the file read: same inode (`created`: same file).
fn same_file(read: Option<Inode>, listed: Option<Inode>) -> bool {
    match (read, listed) {
        (Some(Inode::Root(_, a)), Some(Inode::Root(_, b))) => a == b,
        (read, listed) => read == listed,
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum DirId {
    Catalog,
    Roots,
    /// The repository root, holding `recent`.
    Repo,
    /// A bucket directory: `(B, instance)`.
    Bucket(u8, u8),
}

/// The first variant is the least name and the last the greatest:
/// [`Ns::children`] relies on it.
#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Name {
    Created,
    Bucket(u8),
    Root(u8),
    RecentTmp(Pub),
    Recent,
}

#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Dir(DirId),
    File(Inode),
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Errno {
    Enoent,
    Eexist,
    Eio,
}

/// A namespace operation, its directories resolved to instances.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Op {
    Mkdir {
        parent: DirId,
        name: Name,
        new: DirId,
    },
    Create {
        parent: DirId,
        name: Name,
        inode: Inode,
    },
    /// `link` of a temporary file holding `inode` to `to`.
    Link {
        dir: DirId,
        inode: Inode,
        to: Name,
    },
    Unlink {
        parent: DirId,
        name: Name,
    },
    Rename {
        dir: DirId,
        from: Name,
        to: Name,
    },
}

impl Op {
    fn kind(self) -> Kind {
        match self {
            Op::Mkdir { .. } => Kind::Mkdir,
            Op::Create { .. } => Kind::Create,
            Op::Link { .. } => Kind::Link,
            Op::Unlink { .. } => Kind::Unlink,
            Op::Rename { .. } => Kind::Rename,
        }
    }

    fn dirs(self) -> Vec<DirId> {
        match self {
            Op::Mkdir { parent, new, .. } => vec![parent, new],
            Op::Create { parent, .. } | Op::Unlink { parent, .. } => vec![parent],
            Op::Link { dir, .. } | Op::Rename { dir, .. } => vec![dir],
        }
    }

    fn names(self) -> Vec<(DirId, Name)> {
        match self {
            Op::Mkdir { parent, name, .. }
            | Op::Create { parent, name, .. }
            | Op::Unlink { parent, name } => vec![(parent, name)],
            Op::Link { dir, to, .. } => vec![(dir, to)],
            Op::Rename { dir, from, to } => vec![(dir, from), (dir, to)],
        }
    }
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Kind {
    Mkdir,
    Create,
    Link,
    Unlink,
    Rename,
}

impl Kind {
    /// The errors a lost reply may report (A9 and a generic one); creates of
    /// files are not retransmitted namespace operations.
    fn lost(self) -> &'static [Errno] {
        match self {
            Kind::Mkdir | Kind::Link => &[Errno::Eio, Errno::Eexist],
            Kind::Unlink | Kind::Rename => &[Errno::Eio, Errno::Enoent],
            Kind::Create => &[],
        }
    }
}

/// One effect of an applied operation.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Write {
    /// `(directory, name, old, new)`.
    Entry(DirId, Name, Option<Target>, Option<Target>),
    /// A directory instance comes to exist.
    Alive(DirId),
}

/// The namespace: entries of every directory instance and the instances that
/// exist.
#[derive(Clone, Default, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Ns {
    entries: BTreeMap<(DirId, Name), Target>,
    alive: BTreeSet<DirId>,
}

impl Ns {
    fn get(&self, dir: DirId, name: Name) -> Option<Target> {
        self.entries.get(&(dir, name)).copied()
    }

    fn file(&self, dir: DirId, name: Name) -> Option<Inode> {
        match self.get(dir, name) {
            Some(Target::File(i)) => Some(i),
            _ => None,
        }
    }

    fn children(&self, dir: DirId) -> impl Iterator<Item = (Name, Target)> + '_ {
        self.entries
            .range((dir, Name::Created)..=(dir, Name::Recent))
            .map(|((_, name), target)| (*name, *target))
    }

    fn bucket(&self, b: u8) -> Option<DirId> {
        match self.get(DirId::Roots, Name::Bucket(b)) {
            Some(Target::Dir(d)) => Some(d),
            _ => None,
        }
    }

    fn root(&self, n: u8) -> Option<Bytes> {
        match self.root_inode(n)? {
            Inode::Root(bytes, _) => Some(bytes),
            _ => None,
        }
    }

    fn root_inode(&self, n: u8) -> Option<Inode> {
        self.file(self.bucket(n / BUCKET)?, Name::Root(n))
            .filter(|i| matches!(i, Inode::Root(..)))
    }

    fn roots(&self) -> Vec<Bytes> {
        self.children(DirId::Roots)
            .filter_map(|(name, target)| match (name, target) {
                (Name::Bucket(_), Target::Dir(d)) => Some(d),
                _ => None,
            })
            .flat_map(|bucket| {
                self.children(bucket).filter_map(|(name, target)| match (name, target) {
                    (Name::Root(_), Target::File(Inode::Root(b, _))) => Some(b),
                    _ => None,
                })
            })
            .collect()
    }

    fn recent(&self) -> Option<Bytes> {
        match self.file(DirId::Repo, Name::Recent)? {
            Inode::Recent(bytes, _) => Some(bytes),
            _ => None,
        }
    }

    fn created(&self) -> Option<Inode> {
        self.file(DirId::Catalog, Name::Created)
    }

    fn apply(&mut self, writes: &[Write]) {
        for write in writes {
            match *write {
                Write::Entry(dir, name, _, Some(target)) => {
                    self.entries.insert((dir, name), target);
                }
                Write::Entry(dir, name, _, None) => {
                    self.entries.remove(&(dir, name));
                }
                Write::Alive(dir) => {
                    self.alive.insert(dir);
                }
            }
        }
    }

    /// The server's decision on `op`, and its effects.
    fn exec(&self, op: Op) -> Result<Vec<Write>, Errno> {
        let alive = |dir: DirId| {
            if self.alive.contains(&dir) { Ok(()) } else { Err(Errno::Enoent) }
        };
        let absent = |dir: DirId, name: Name| match self.get(dir, name) {
            Some(_) => Err(Errno::Eexist),
            None => Ok(()),
        };
        match op {
            Op::Mkdir { parent, name, new } => {
                alive(parent)?;
                absent(parent, name)?;
                Ok(vec![
                    Write::Entry(parent, name, None, Some(Target::Dir(new))),
                    Write::Alive(new),
                ])
            }
            Op::Create { parent, name, inode } => {
                alive(parent)?;
                absent(parent, name)?;
                Ok(vec![Write::Entry(parent, name, None, Some(Target::File(inode)))])
            }
            Op::Link { dir, inode, to } => {
                alive(dir)?;
                absent(dir, to)?;
                Ok(vec![Write::Entry(dir, to, None, Some(Target::File(inode)))])
            }
            Op::Unlink { parent, name } => {
                alive(parent)?;
                match self.get(parent, name) {
                    Some(old @ Target::File(_)) => {
                        Ok(vec![Write::Entry(parent, name, Some(old), None)])
                    }
                    _ => Err(Errno::Enoent),
                }
            }
            Op::Rename { dir, from, to } => {
                alive(dir)?;
                let moved = self.get(dir, from).ok_or(Errno::Enoent)?;
                let old = self.get(dir, to);
                Ok(vec![
                    Write::Entry(dir, from, Some(moved), None),
                    Write::Entry(dir, to, old, Some(moved)),
                ])
            }
        }
    }
}

/// What an operation reads or writes, for commuting independent operations.
#[derive(Clone, Copy, PartialEq)]
enum Res {
    Entry(DirId, Name),
    Alive(DirId),
}

/// An applied operation in the server's log.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Logged {
    author: P,
    op: Op,
    writes: Vec<Write>,
    durable: bool,
}

type Footprint = (Vec<Res>, Vec<Res>);

impl Logged {
    fn footprint(&self) -> Footprint {
        let mut reads: Vec<Res> = self.op.dirs().into_iter().map(Res::Alive).collect();
        reads.extend(self.op.names().into_iter().map(|(d, n)| Res::Entry(d, n)));
        let writes = self
            .writes
            .iter()
            .map(|write| match *write {
                Write::Entry(dir, name, ..) => Res::Entry(dir, name),
                Write::Alive(dir) => Res::Alive(dir),
            })
            .collect();
        (reads, writes)
    }

    fn changes(&self, dir: DirId) -> bool {
        self.writes.iter().any(|w| matches!(w, Write::Entry(d, ..) if *d == dir))
    }
}

fn conflict((reads_a, writes_a): &Footprint, (reads_b, writes_b): &Footprint) -> bool {
    writes_a.iter().any(|w| reads_b.contains(w) || writes_b.contains(w))
        || writes_b.iter().any(|w| reads_a.contains(w))
}

/// Unique numbers, each root built on the one below, one first root.
fn chains(roots: &BTreeSet<Bytes>) -> bool {
    roots.iter().all(|b| {
        roots.iter().filter(|a| a.n == b.n).count() == 1
            && match b.base {
                None => roots.iter().filter(|a| a.base.is_none()).count() == 1,
                Some(t) => roots.iter().any(|a| a.n + 1 == b.n && a.tok == t),
            }
    })
}

/// What a confirm is for.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Goal {
    /// Find the current version: the top found by the probe.
    Top,
    /// Step 1: a root with our change id.
    Own,
    /// The root below one with a wrong base token.
    Below,
    /// 2.4.
    Commit,
    /// Creation: `created`.
    Created,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    /// Find the current version: read `recent`.
    FcRecent,
    /// Find the current version: read the next root.
    FcProbe,
    /// Step 1: read a number this update linked at.
    FcUnknown,
    /// Step 1: the read said absent: settle and list-check.
    FcUnknownList,
    /// Creation: look at `recent` and the roots.
    CrCheck,
    CrLink,
    /// 2.1: look the bucket up.
    Bucket,
    BucketMkdir,
    /// 2.2.
    Link,
    /// Confirm: the first read, the sync and settle, the second read.
    Read1(Goal),
    Sync(Goal),
    Read2(Goal),
    /// The list-check.
    List(Goal),
    /// Step 3 (and creation's `recent`).
    RecentTmp,
    RecentPut,
    RecentUnlinkTmp,
    Done,
    Dead,
}

impl Phase {
    fn finished(self) -> bool {
        matches!(self, Phase::Done | Phase::Dead)
    }

    fn goal(self) -> Option<Goal> {
        match self {
            Phase::Read1(goal)
            | Phase::Sync(goal)
            | Phase::Read2(goal)
            | Phase::List(goal) => Some(goal),
            _ => None,
        }
    }

    fn issues_op(self) -> bool {
        matches!(
            self,
            Phase::CrLink
                | Phase::BucketMkdir
                | Phase::Link
                | Phase::RecentTmp
                | Phase::RecentPut
                | Phase::RecentUnlinkTmp
        )
    }

    fn commit_point(self) -> bool {
        matches!(self, Phase::Bucket | Phase::BucketMkdir | Phase::Link)
            || self.goal() == Some(Goal::Commit)
    }

    fn publishing(self) -> bool {
        matches!(self, Phase::RecentTmp | Phase::RecentPut | Phase::RecentUnlinkTmp)
    }
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Next {
    Success(Bytes),
    NotCommitted,
    Unknown,
    Corrupt,
    Exists,
}

/// NFS mode: the state of a delayed operation whose reply is withheld.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Hung {
    No,
    /// Executed; the reply (and the commit) still to come.
    Applied,
    /// Lost in a server crash: the client retransmits it.
    Retransmit,
    /// Replayed after a server crash and failed: the reply is this error.
    Failed(Errno),
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Role {
    Writer,
    Creator,
    Reader,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Proc {
    phase: Phase,
    /// Writers: the index of the current update; readers: reads done.
    change: u8,
    /// Restarts of the current update.
    tries: u8,
    /// Tokens drawn.
    builds: u8,
    /// Creators: attempts to create `created` (each a fresh number and token).
    cr: u8,
    /// Writes of `recent` begun.
    pubs: u8,
    /// 2.1–2.4 rounds at the current number.
    links: u8,
    /// Failed confirm attempts in a row.
    confirms: u8,
    /// The reply to a link of this update was lost.
    lost_link: bool,
    /// A link of this update returned an error other than `EEXIST`.
    eio_link: bool,
    /// The next fsync fails (`fsync_reports_loss`).
    poisoned: bool,
    /// Numbers at which a link of this update may have landed unseen.
    unknown: u16,
    /// Find the current version: `recent` as read (`None`: from `created`'s
    /// number), the next number to probe, the last root found, the one below
    /// it, and a root found with our change id.
    start: Option<Bytes>,
    next: u8,
    top: Option<Bytes>,
    top_ino: Option<Ino>,
    prev: Option<Bytes>,
    own: Option<Bytes>,
    /// Readers: the highest version acknowledged when this read began.
    floor: Option<u8>,
    /// Readers: the last version returned, and whether it was durable then.
    last: Option<(u8, bool)>,
    /// Step 1: the version found, and the linked-at number being read.
    base: Option<Bytes>,
    cursor: u8,
    /// Confirm: the first read and the bucket instance it went through.
    c1: Option<Option<Inode>>,
    c1_dir: Option<DirId>,
    /// The root being committed.
    bytes: Option<Bytes>,
    /// The root being written to `recent` and reported.
    publish: Option<Bytes>,
    /// A delayed operation: issued, not yet executed (or, hung, not replied).
    inflight: Option<Op>,
    hung: Hung,
}

impl Proc {
    fn new(phase: Phase) -> Proc {
        Proc {
            phase,
            change: 0,
            tries: 0,
            builds: 0,
            cr: 0,
            pubs: 0,
            links: 0,
            confirms: 0,
            lost_link: false,
            eio_link: false,
            poisoned: false,
            unknown: 0,
            start: None,
            next: 0,
            top: None,
            top_ino: None,
            prev: None,
            own: None,
            floor: None,
            last: None,
            base: None,
            cursor: 0,
            c1: None,
            c1_dir: None,
            bytes: None,
            publish: None,
            inflight: None,
            hung: Hung::No,
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct Budgets {
    server_crashes: u8,
    crashes: u8,
    lost_replies: u8,
    delays: u8,
    hangs: u8,
    abandons: u8,
    stale: u8,
    server_commits: u8,
    stale_pos: u8,
    stale_neg: u8,
    settle_errors: u8,
}

mod event {
    pub(crate) const LOST_REPLY_COMMITTED: u64 = 1;
    pub(crate) const ABANDONED_LANDED: u64 = 1 << 1;
    pub(crate) const SERVER_COMMIT_PREFIX: u64 = 1 << 2;
    pub(crate) const TWO_SERVER_CRASHES: u64 = 1 << 3;
    pub(crate) const OUTCOME_UNKNOWN: u64 = 1 << 4;
    pub(crate) const STALE_RECENT: u64 = 1 << 5;
    pub(crate) const READER_SAW_NOT_DURABLE: u64 = 1 << 6;
    pub(crate) const READER_BEHIND: u64 = 1 << 7;
    pub(crate) const REINIT: u64 = 1 << 8;
    /// A corruption error while every root there is or ever was durable
    /// chains.
    pub(crate) const FALSE_CORRUPTION: u64 = 1 << 9;
    pub(crate) const CORRUPTION: u64 = 1 << 10;
    pub(crate) const OWN_CHANGE_FOUND: u64 = 1 << 11;
    pub(crate) const LOST_PENDING: u64 = 1 << 12;
    pub(crate) const REPLAY_FAILED: u64 = 1 << 13;
    pub(crate) const CREATOR_DIED_LINKED: u64 = 1 << 14;
    pub(crate) const EXISTS_REPORTED: u64 = 1 << 15;
    pub(crate) const CREATION_SUCCEEDED: u64 = 1 << 16;
    pub(crate) const BUCKET_CREATED: u64 = 1 << 17;
    pub(crate) const CONFIRM_RETRIED: u64 = 1 << 18;
    pub(crate) const LATE_LINK_REFUSED: u64 = 1 << 19;
    pub(crate) const DEAD_OP_LANDED: u64 = 1 << 20;
    pub(crate) const TWO_FIRST_ROOTS: u64 = 1 << 21;
    pub(crate) const TWO_FIRST_ROOTS_ACKED: u64 = 1 << 22;
    pub(crate) const NOT_COMMITTED: u64 = 1 << 23;
    pub(crate) const BUCKET_ENOENT: u64 = 1 << 24;
    pub(crate) const STALE_LOOKUP: u64 = 1 << 25;
    pub(crate) const RECENT_REGRESSED: u64 = 1 << 26;
    pub(crate) const CREATION_OVERWROTE_RECENT: u64 = 1 << 27;
    /// A writer's confirm of the top failed and it used the root below.
    pub(crate) const WALKED_DOWN: u64 = 1 << 28;
    pub(crate) const READER_WALKED_DOWN: u64 = 1 << 29;
    pub(crate) const READER_CONFIRMED: u64 = 1 << 30;
    pub(crate) const READER_STOPPED: u64 = 1 << 31;
    pub(crate) const LOST_RACE: u64 = 1 << 32;
    pub(crate) const FOUND_ABOVE_RECENT: u64 = 1 << 33;
    pub(crate) const RETRANSMITTED: u64 = 1 << 34;
    pub(crate) const HUNG_REPLAY_FAILED: u64 = 1 << 35;
    pub(crate) const FROM_CREATED: u64 = 1 << 36;
    pub(crate) const EXISTS_WITHOUT_VERSION: u64 = 1 << 37;
    /// The root below a mismatch wasn't confirmed: probe again.
    pub(crate) const MISMATCH_RESTARTED: u64 = 1 << 38;
    /// A reader returned a version below a durable one it returned before.
    pub(crate) const READER_WENT_BACK: u64 = 1 << 39;
    /// Step 6: a reader dropped a version a crash removed.
    pub(crate) const READER_DROPPED: u64 = 1 << 40;
    pub(crate) const STALE_POS_USED: u64 = 1 << 41;
    pub(crate) const STALE_NEG_USED: u64 = 1 << 42;
    /// The listing disagreed with reads that agreed.
    pub(crate) const LIST_CHECK_FAILED: u64 = 1 << 43;
    pub(crate) const SETTLE_ERROR: u64 = 1 << 44;
    /// A reader confirmed without settling (its settle failed).
    pub(crate) const READER_NO_SETTLE: u64 = 1 << 45;
    /// Step 1: the read said absent, the listing showed our root.
    pub(crate) const LINKED_LISTED: u64 = 1 << 46;
}

#[derive(Clone, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct State {
    /// Constant: the first `writers` processes are writers.
    writers: u8,
    /// The folded durable namespace; the current one is `base` plus `log`.
    base: Ns,
    /// Derived: the current namespace.
    current: Ns,
    log: Vec<Logged>,
    /// Writers, creators, then readers.
    procs: Vec<Proc>,
    /// Abandoned operations not yet run, sorted.
    orphans: Vec<(P, Op)>,
    /// Every content `recent` had (stale reads).
    recents: BTreeSet<Bytes>,
    /// Ghost: every root that reached durability or was acknowledged.
    history: BTreeSet<Bytes>,
    acked: BTreeSet<Bytes>,
    /// Every update reported "not committed".
    not_committed: BTreeSet<Change>,
    /// Updates that started after a creator reported success.
    tracked: BTreeSet<Change>,
    /// The next instance of each bucket directory.
    instances: [u8; BUCKETS],
    left: Budgets,
    events: u64,
}

impl State {
    fn ns(&self) -> &Ns {
        &self.current
    }

    /// The namespace after a server crash that loses every pending operation.
    fn durable_ns(&self) -> Ns {
        let mut ns = self.base.clone();
        for entry in self.log.iter().filter(|e| e.durable) {
            ns.apply(&entry.writes);
        }
        ns
    }

    fn proc(&self, p: P) -> &Proc {
        &self.procs[usize::from(p)]
    }

    fn proc_mut(&mut self, p: P) -> &mut Proc {
        &mut self.procs[usize::from(p)]
    }

    fn alive(&self, p: P) -> bool {
        p != INIT && self.proc(p).phase != Phase::Dead
    }

    fn commit_all(&mut self) {
        self.log.iter_mut().for_each(|e| e.durable = true);
    }

    /// Commutes independent operations into a canonical order and folds the
    /// durable operations that follow no pending operation they depend on.
    /// With no server crash left nothing can be lost: every operation counts
    /// as durable.
    fn normalize_log(&mut self) {
        let mut log = std::mem::take(&mut self.log);
        if self.left.server_crashes == 0 {
            for entry in &mut log {
                entry.durable = true;
            }
        }
        let footprints: Vec<Footprint> = log.iter().map(Logged::footprint).collect();
        let mut remaining: Vec<usize> = (0..log.len()).collect();
        let free = |remaining: &[usize], pos: usize| {
            remaining[..pos]
                .iter()
                .all(|&j| !conflict(&footprints[j], &footprints[remaining[pos]]))
        };
        while let Some(pos) = (0..remaining.len())
            .find(|&pos| log[remaining[pos]].durable && free(&remaining, pos))
        {
            self.base.apply(&log[remaining.remove(pos)].writes);
        }
        while !remaining.is_empty() {
            let pos = (0..remaining.len())
                .filter(|&pos| free(&remaining, pos))
                .min_by(|&a, &b| log[remaining[a]].cmp(&log[remaining[b]]))
                .expect("the first operation is free");
            self.log.push(log[remaining.remove(pos)].clone());
        }
    }

    /// Operations that may still run: logged (replays), delayed, abandoned.
    fn live_ops(&self) -> impl Iterator<Item = Op> + '_ {
        self.log
            .iter()
            .map(|e| e.op)
            .chain(self.procs.iter().filter_map(|p| p.inflight))
            .chain(self.orphans.iter().map(|(_, op)| *op))
    }

    /// Drops the temporary files of `recent` that no live operation names and
    /// whose process won't touch them again.
    fn collect_garbage(&mut self) {
        let named: BTreeSet<(DirId, Name)> =
            self.live_ops().flat_map(Op::names).collect();
        let in_use = |Pub(p, k): Pub| {
            usize::from(p) < self.procs.len() && {
                let proc = &self.procs[usize::from(p)];
                proc.phase.publishing() && proc.pubs == k
            }
        };
        let dead: BTreeSet<(DirId, Name)> = self
            .current
            .entries
            .keys()
            .chain(self.base.entries.keys())
            .filter(|(dir, name)| match name {
                Name::RecentTmp(w) => !named.contains(&(*dir, *name)) && !in_use(*w),
                _ => false,
            })
            .copied()
            .collect();
        if dead.is_empty() {
            return;
        }
        for ns in [&mut self.base, &mut self.current] {
            ns.entries.retain(|key, _| !dead.contains(key));
        }
        self.log.retain(|e| {
            !e.writes
                .iter()
                .all(|w| matches!(w, Write::Entry(d, n, ..) if dead.contains(&(*d, *n))))
        });
    }

    /// Clears what a phase no longer needs, so that equal futures meet.
    fn normalize(&mut self) {
        self.normalize_log();
        self.collect_garbage();
        if self.left.stale == 0 {
            self.recents.clear();
        }
        for proc in &mut self.procs {
            let phase = proc.phase;
            let goal = phase.goal();
            let finding =
                phase == Phase::FcProbe || matches!(goal, Some(Goal::Top | Goal::Below));
            if !finding {
                proc.start = None;
                proc.next = 0;
                proc.top = None;
                proc.top_ino = None;
                proc.prev = None;
                proc.floor = None;
            }
            if !(finding || goal == Some(Goal::Own)) {
                proc.own = None;
            }
            if !matches!(phase, Phase::FcUnknown | Phase::FcUnknownList) {
                proc.base = None;
                proc.cursor = 0;
            }
            if goal.is_none() {
                proc.c1 = None;
                proc.c1_dir = None;
                proc.confirms = 0;
            }
            if !phase.commit_point() {
                proc.bytes = None;
                proc.links = 0;
            }
            if !phase.publishing() {
                proc.publish = None;
            }
            match phase {
                Phase::Done => *proc = Proc::new(phase),
                Phase::Dead => {
                    *proc = Proc {
                        inflight: proc.inflight,
                        hung: proc.hung,
                        ..Proc::new(phase)
                    };
                }
                _ => {}
            }
        }
        let history: Vec<Bytes> = self.durable_ns().roots();
        self.history.extend(history);
        if self.history.iter().filter(|b| b.base.is_none()).count() > 1 {
            self.events |= event::TWO_FIRST_ROOTS;
        }
        if self.acked.iter().filter(|b| b.base.is_none()).count() > 1 {
            self.events |= event::TWO_FIRST_ROOTS_ACKED;
        }
    }
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Choice {
    Now,
    /// The operation runs; the reply is lost and the caller gets this.
    Lost(Errno),
    /// NFS mode: the operation runs; the reply (and the commit) comes later.
    Hang,
    /// Issue the operation, run it later; the issuer blocks.
    Delay,
    /// The caller gets `EIO`; the server runs the operation later, or never.
    Abandon,
    /// A read of `recent`; stale reads used.
    Recent(Option<Bytes>, u8),
    /// A read of a root or `created` after the nudges.
    Read(Option<Inode>),
    /// A read answered from a stale client cache (counted against
    /// `stale_pos` or `stale_neg`).
    Stale(Option<Inode>),
    /// The settle fails (`ENOSPC`, `EDQUOT`, `EACCES`, ...).
    SettleError,
    /// 2.1's lookup of the bucket; stale reads used.
    Bucket(bool, u8),
    /// Creation's check: `recent` or a root exists.
    Cr(bool),
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Action {
    Step(P, Choice),
    /// A delayed or hung operation completes; the reply may be lost.
    Deliver(P, Option<Errno>),
    /// An abandoned operation runs (`true`) or is dropped.
    Orphan(u8, bool),
    /// The processes in the mask are evicted.
    ServerCrash(u8),
    /// The first `n` log entries become durable.
    ServerCommit(u8),
    Crash(P),
}

#[derive(Clone, Copy, Debug)]
#[expect(clippy::struct_excessive_bools, reason = "independent switches")]
struct Config {
    writers: u8,
    creators: u8,
    readers: u8,
    /// Updates per writer.
    attempts: u8,
    /// Restarts per update.
    retries: u8,
    server_crashes: u8,
    crashes: u8,
    lost_replies: u8,
    delays: u8,
    /// NFS mode: operations executed with the reply withheld.
    hangs: u8,
    abandons: u8,
    stale: u8,
    server_commits: u8,
    /// An NFS server: a success reply makes the whole log durable, fsync
    /// does nothing, settle makes the whole log durable.
    nfs: bool,
    /// Lustre 2.16+: fsync does nothing, settle makes the whole log durable.
    void_sync: bool,
    /// An evicted or replay-failed process's next fsync fails (`CephFS`); off:
    /// it returns 0 (Lustre).
    fsync_reports_loss: bool,
    /// The confirm settles the name's directory (L8). Off: sabotage.
    settle: bool,
    /// Readers confirm without settling (no write permission).
    reader_cannot_settle: bool,
    /// Sabotage: a confirm accepts its first read after the sync.
    confirm_one_read: bool,
    /// Sabotage: readers return `recent`'s root without probing.
    reader_no_probe: bool,
    /// Sabotage: a reader whose confirm of the top fails uses `recent`'s root
    /// instead of the root below the top.
    reader_falls_to_recent: bool,
    /// Sabotage: creation publishes the first `recent` with `rename`.
    creation_renames_recent: bool,
    /// Sabotage: "not committed" after the 2.4 retries despite a `link` error
    /// other than `EEXIST`.
    no_c1_rule: bool,
    /// Sabotage: the probe doesn't check base tokens.
    no_base_token_check: bool,
    /// Sabotage (L8 as first written, X1): step 1 doesn't read the numbers
    /// this update linked at.
    skip_linked_numbers: bool,
    /// Sabotage (L8 as first written, X2): a writer reports corruption at a
    /// wrong base token without confirming the root below it.
    mismatch_is_corruption: bool,
    /// Second reads of a confirm by a non-author that return the first read's
    /// file from the client cache (B1: open by file handle or FID).
    stale_pos: u8,
    /// Writers' probe reads that miss an existing root (stale negative entry).
    stale_neg: u8,
    /// Stale negatives also on step 1's linked numbers and on confirm reads.
    stale_neg_all: bool,
    /// Settles that fail with an error that means "can't settle".
    settle_errors: u8,
    /// NFS mode with one journal per directory (btrfs-like; A13 false).
    perdir: bool,
    /// Settle every directory of the chain, not only the target's.
    settle_chain: bool,
    /// Sabotage (d6): a writer's token is a function of (change, number).
    fixed_token: bool,
    /// Sabotage (e1): writers use the probe's top without confirming it.
    no_top_confirm: bool,
    /// Sabotage (B1): confirms without the list-check.
    no_list_check: bool,
    /// Sabotage (c4): step 1 takes a read's "absent" without settle and
    /// list-check.
    no_linked_list_check: bool,
}

/// An entry a process saw: what A6 makes durable.
type Seen = (DirId, Name, Target);

struct L8Model {
    config: Config,
}

impl L8Model {
    fn role(&self, p: P) -> Role {
        let c = &self.config;
        if p < c.writers {
            Role::Writer
        } else if p < c.writers + c.creators {
            Role::Creator
        } else {
            Role::Reader
        }
    }

    fn procs(&self) -> impl Iterator<Item = P> + use<> {
        0..self.config.writers + self.config.creators + self.config.readers
    }

    /// Whether the update properties cover `change`: always with at most one
    /// creator; with several, only updates that started after a creator
    /// reported success.
    fn checked(&self, s: &State, change: Change) -> bool {
        self.config.creators <= 1 || s.tracked.contains(&change)
    }

    fn own_change(&self, s: &State, p: P) -> Change {
        match self.role(p) {
            Role::Creator => Change(p, CREATION),
            _ => Change(p, s.proc(p).change),
        }
    }

    /// The `created` of a creator's current attempt: a fresh number (later
    /// attempts take later times) and token.
    fn created_inode(&self, s: &State, p: P) -> Inode {
        let cr = s.proc(p).cr;
        Inode::Created(3 * (cr - 1) + (p - self.config.writers), Tok(p, cr))
    }

    /// The highest version acknowledged so far.
    fn floor(&self, s: &State) -> Option<u8> {
        s.acked.iter().filter(|b| self.checked(s, b.change)).map(|b| b.n).max()
    }

    /// Applies `op` for process `p`; `late` when `p` no longer waits for it
    /// (abandoned, or its process died).
    fn run(&self, s: &mut State, p: P, op: Op, late: bool) -> Result<(), Errno> {
        let writes = match s.ns().exec(op) {
            Ok(writes) => writes,
            Err(e) => {
                if late && matches!(op, Op::Link { to: Name::Root(_), .. }) {
                    s.events |= event::LATE_LINK_REFUSED;
                }
                return Err(e);
            }
        };
        if late && !s.alive(p) {
            s.events |= event::DEAD_OP_LANDED;
        }
        for write in &writes {
            match *write {
                Write::Entry(
                    DirId::Repo,
                    Name::Recent,
                    old,
                    Some(Target::File(Inode::Recent(b, _))),
                ) => {
                    s.recents.insert(b);
                    if let Some(Target::File(Inode::Recent(o, _))) = old
                        && o.n > b.n
                    {
                        s.events |= event::RECENT_REGRESSED;
                    }
                    if old.is_some() && self.role(p) == Role::Creator {
                        s.events |= event::CREATION_OVERWROTE_RECENT;
                    }
                }
                Write::Entry(
                    _,
                    Name::Root(_),
                    _,
                    Some(Target::File(Inode::Root(b, _))),
                ) if b.base.is_none() => {
                    self.check_reinit(s, b.n);
                }
                Write::Entry(
                    _,
                    Name::Created,
                    _,
                    Some(Target::File(Inode::Created(m, _))),
                ) => {
                    self.check_reinit(s, m);
                }
                Write::Entry(DirId::Roots, Name::Bucket(_), None, Some(_)) => {
                    s.events |= event::BUCKET_CREATED;
                }
                _ => {}
            }
        }
        s.current.apply(&writes);
        let durable = matches!(op, Op::Create { name: Name::RecentTmp(_), .. });
        s.log.push(Logged { author: p, op, writes, durable });
        Ok(())
    }

    fn check_reinit(&self, s: &mut State, m: u8) {
        if !s.history.is_empty()
            && !s.history.iter().any(|b| b.base.is_none() && b.n == m)
        {
            s.events |= event::REINIT;
        }
    }

    /// fsync of `dir` (resolved by path; `None` fails) by `p`. Default mode:
    /// its own entries there become durable (A5) and the entries in `seen`
    /// that are still current (A6). NFS and `void_sync`: nothing.
    fn fsync(&self, s: &mut State, p: P, dir: Option<DirId>, seen: &[Seen]) -> bool {
        let Some(dir) = dir else { return false };
        if s.proc(p).poisoned {
            s.proc_mut(p).poisoned = false;
            return false;
        }
        if self.config.nfs || self.config.void_sync {
            return true;
        }
        let still: Vec<Seen> = seen
            .iter()
            .filter(|(d, n, t)| *d == dir && s.current.get(*d, *n) == Some(*t))
            .copied()
            .collect();
        for entry in &mut s.log {
            if !entry.changes(dir) {
                continue;
            }
            let saw = entry.writes.iter().any(|w| {
                matches!(*w, Write::Entry(d, n, _, Some(t)) if still.contains(&(d, n, t)))
            });
            if entry.author == p || saw {
                entry.durable = true;
            }
        }
        true
    }

    /// Settle `dir` (`None` fails): a synchronous create of the caller's own
    /// there, fsynced. NFS: its reply commits the server's journal (A13).
    /// `void_sync`: a fresh file's first fsync is an `MDS_SYNC`. Default mode:
    /// adds nothing to the sync before it.
    fn settle(&self, s: &mut State, dirs: &[Option<DirId>]) -> bool {
        if dirs.iter().any(Option::is_none) {
            return false;
        }
        if self.config.nfs || self.config.void_sync {
            let dirs: Vec<DirId> = dirs.iter().flatten().copied().collect();
            self.commit_dirs(s, &dirs);
        }
        true
    }

    /// What an NFS reply or a settle in `dirs` commits: the whole journal,
    /// or with `perdir` the entries in those directories.
    fn commit_dirs(&self, s: &mut State, dirs: &[DirId]) {
        if self.config.perdir && self.config.nfs {
            for entry in &mut s.log {
                if dirs.iter().any(|d| entry.changes(*d)) {
                    entry.durable = true;
                }
            }
        } else {
            s.commit_all();
        }
    }

    fn server_crash(&self, s: &mut State, evicted: u8) {
        s.left.server_crashes -= 1;
        if self.config.server_crashes - s.left.server_crashes >= 2 {
            s.events |= event::TWO_SERVER_CRASHES;
        }
        let mut ns = s.base.clone();
        let mut log = vec![];
        for entry in std::mem::take(&mut s.log) {
            if entry.durable {
                ns.apply(&entry.writes);
                log.push(entry);
                continue;
            }
            let author = entry.author;
            let alive = s.alive(author);
            let hung = alive
                && s.proc(author).hung == Hung::Applied
                && s.proc(author).inflight == Some(entry.op);
            if !alive || evicted & (1 << author) != 0 {
                s.events |= event::LOST_PENDING;
                if alive && self.config.fsync_reports_loss {
                    s.proc_mut(author).poisoned = true;
                }
                if hung {
                    s.proc_mut(author).hung = Hung::Retransmit;
                }
                continue;
            }
            match ns.exec(entry.op) {
                Ok(writes) => {
                    ns.apply(&writes);
                    log.push(Logged { writes, ..entry });
                }
                Err(e) => {
                    s.events |= event::REPLAY_FAILED;
                    if hung {
                        s.events |= event::HUNG_REPLAY_FAILED;
                        s.proc_mut(author).hung = Hung::Failed(e);
                    }
                    if self.config.fsync_reports_loss {
                        s.proc_mut(author).poisoned = true;
                    }
                }
            }
        }
        s.log = log;
        s.current = ns;
        let dead: Vec<P> = self.procs().filter(|&q| !s.alive(q)).collect();
        for &q in &dead {
            let proc = s.proc_mut(q);
            proc.inflight = None;
            proc.hung = Hung::No;
        }
        s.orphans.retain(|(q, _)| !dead.contains(q));
    }

    /// The verdict when the update can't go on.
    fn failed(&self, s: &State, p: P) -> Next {
        if s.proc(p).unknown != 0 { Next::Unknown } else { Next::NotCommitted }
    }

    /// Back to step 1 (creators: to the check), if retries remain.
    fn restart(&self, s: &mut State, p: P) {
        let retries = self.config.retries;
        let creator = self.role(p) == Role::Creator;
        let proc = s.proc_mut(p);
        proc.tries += 1;
        if proc.tries < retries {
            proc.phase = if creator { Phase::CrCheck } else { Phase::FcRecent };
        } else {
            let next = self.failed(s, p);
            self.finish(s, p, next);
        }
    }

    /// A verdict: the next update, the documented retry, or the end.
    fn finish(&self, s: &mut State, p: P, next: Next) {
        let next_update = |s: &mut State| {
            let attempts = self.config.attempts;
            let writer = self.role(p) == Role::Writer;
            let proc = s.proc_mut(p);
            proc.change += 1;
            proc.tries = 0;
            proc.unknown = 0;
            proc.lost_link = false;
            proc.eio_link = false;
            proc.phase = if writer && proc.change < attempts {
                Phase::FcRecent
            } else {
                Phase::Done
            };
        };
        match next {
            Next::Success(bytes) => {
                s.acked.insert(bytes);
                if s.proc(p).lost_link {
                    s.events |= event::LOST_REPLY_COMMITTED;
                }
                if self.role(p) == Role::Creator {
                    s.events |= event::CREATION_SUCCEEDED;
                }
                next_update(s);
            }
            Next::NotCommitted => {
                s.events |= event::NOT_COMMITTED;
                s.not_committed.insert(self.own_change(s, p));
                next_update(s);
            }
            Next::Unknown => {
                s.events |= event::OUTCOME_UNKNOWN;
                // The documented retry of the same update.
                let proc = s.proc(p);
                if self.role(p) == Role::Writer && proc.tries + 1 < self.config.retries {
                    let proc = s.proc_mut(p);
                    proc.tries += 1;
                    proc.phase = Phase::FcRecent;
                } else {
                    next_update(s);
                }
            }
            Next::Exists => {
                s.events |= event::EXISTS_REPORTED;
                if s.ns().roots().is_empty() {
                    s.events |= event::EXISTS_WITHOUT_VERSION;
                }
                next_update(s);
            }
            Next::Corrupt => {
                s.events |= event::CORRUPTION;
                next_update(s);
            }
        }
    }

    fn reader_done(&self, s: &mut State, p: P, read: Option<Bytes>) {
        if let Some(b) = read {
            let durable = s.durable_ns().root(b.n) == Some(b);
            if !durable {
                s.events |= event::READER_SAW_NOT_DURABLE;
            }
            if s.proc(p).floor.is_some_and(|f| b.n < f) {
                s.events |= event::READER_BEHIND;
            }
            // Step 6: going back is only allowed past a version that wasn't
            // durable when it was returned (the reader then warns).
            if let Some((last, last_durable)) = s.proc(p).last
                && b.n < last
            {
                s.events |= if last_durable {
                    event::READER_WENT_BACK
                } else {
                    event::READER_DROPPED
                };
            }
            let proc = s.proc_mut(p);
            if proc.change + 1 < READS {
                proc.last = Some((b.n, durable));
            }
        }
        let proc = s.proc_mut(p);
        proc.change += 1;
        proc.phase = if proc.change < READS { Phase::FcRecent } else { Phase::Done };
    }

    /// Find the current version failed with a retryable error.
    fn cant_find(&self, s: &mut State, p: P) {
        match self.role(p) {
            Role::Reader => self.reader_done(s, p, None),
            _ => self.restart(s, p),
        }
    }

    /// Find the current version: `recent` (`None`: absent, `created` present).
    fn recent_read(&self, s: &mut State, p: P, read: Option<Bytes>) {
        let role = self.role(p);
        if role == Role::Reader {
            let floor = self.floor(s);
            s.proc_mut(p).floor = floor;
            if self.config.reader_no_probe {
                self.reader_done(s, p, read);
                return;
            }
        }
        if role == Role::Writer
            && s.proc(p).tries == 0
            && s.events & event::CREATION_SUCCEEDED != 0
        {
            let own = self.own_change(s, p);
            s.tracked.insert(own);
        }
        let next = match read {
            Some(b) => b.n + 1,
            None => {
                s.events |= event::FROM_CREATED;
                match s.ns().created() {
                    Some(Inode::Created(m, _)) => m,
                    _ => unreachable!("recent read as absent without created"),
                }
            }
        };
        let proc = s.proc_mut(p);
        proc.start = read;
        proc.next = next;
        proc.phase = Phase::FcProbe;
    }

    fn confirm_top(&self, s: &mut State, p: P, top: Bytes) {
        if top.n > s.proc(p).start.map_or(0, |b| b.n) {
            s.events |= event::FOUND_ABOVE_RECENT;
        }
        if self.config.no_top_confirm && self.role(p) == Role::Writer {
            self.found(s, p, top, true);
            return;
        }
        let dir = s.ns().bucket(top.n / BUCKET);
        let proc = s.proc_mut(p);
        let ino = proc.top_ino.expect("the top's inode");
        proc.top = Some(top);
        proc.c1 = Some(Some(Inode::Root(top, ino)));
        proc.c1_dir = dir;
        proc.phase = Phase::Sync(Goal::Top);
    }

    fn probe_read(&self, s: &mut State, p: P, read: Option<Inode>) {
        let proc = s.proc(p).clone();
        let below = proc.top.or(proc.start);
        match read {
            None => {
                let n = proc.next;
                if below.is_some()
                    && !n.is_multiple_of(BUCKET)
                    && s.ns().bucket(n / BUCKET).is_none()
                {
                    s.events |= event::BUCKET_ENOENT;
                    self.cant_find(s, p);
                    return;
                }
                match (proc.top, proc.start) {
                    (Some(top), _) => self.confirm_top(s, p, top),
                    (None, Some(start)) => self.found(s, p, start, false),
                    (None, None) => self.cant_find(s, p),
                }
            }
            Some(Inode::Root(b, ino))
                if self.config.no_base_token_check || b.base == below.map(|x| x.tok) =>
            {
                assert!(b.n < MAX_ROOT, "root {} at MAX_ROOT", b.n);
                let own = self.own_change(s, p);
                let writer = self.role(p) == Role::Writer;
                let proc = s.proc_mut(p);
                proc.prev = below;
                proc.top = Some(b);
                proc.top_ino = Some(ino);
                proc.next = b.n + 1;
                if writer && b.change == own && proc.own.is_none() {
                    proc.own = Some(b);
                }
            }
            Some(Inode::Root(..)) => {
                if self.role(p) == Role::Reader {
                    s.events |= event::READER_STOPPED;
                    match (proc.top, proc.start) {
                        (Some(top), _) => self.confirm_top(s, p, top),
                        (None, Some(start)) => self.found(s, p, start, false),
                        (None, None) => self.cant_find(s, p),
                    }
                    return;
                }
                if !self.config.mismatch_is_corruption {
                    let proc = s.proc_mut(p);
                    proc.top = below;
                    proc.phase = Phase::Read1(Goal::Below);
                } else {
                    self.corrupt(s, p);
                }
            }
            Some(other) => unreachable!("a root read returned {other:?}"),
        }
    }

    fn corrupt(&self, s: &mut State, p: P) {
        let roots: BTreeSet<Bytes> =
            s.history.iter().copied().chain(s.ns().roots()).collect();
        if chains(&roots) {
            s.events |= event::FALSE_CORRUPTION;
        }
        self.finish(s, p, Next::Corrupt);
    }

    /// The current version is `cur` (`confirmed`: by this pass's confirm).
    fn found(&self, s: &mut State, p: P, cur: Bytes, confirmed: bool) {
        if self.role(p) == Role::Reader {
            if confirmed {
                s.events |= event::READER_CONFIRMED;
            }
            self.reader_done(s, p, Some(cur));
            return;
        }
        let proc = s.proc(p);
        match proc.own {
            Some(own) if confirmed && own == cur => {
                s.events |= event::OWN_CHANGE_FOUND;
                s.proc_mut(p).publish = Some(own);
                self.finish(s, p, Next::Success(own));
            }
            Some(_) => s.proc_mut(p).phase = Phase::Read1(Goal::Own),
            None if !self.config.skip_linked_numbers && proc.unknown != 0 => {
                s.proc_mut(p).base = Some(cur);
                self.scan_unknown(s, p, 0);
            }
            None => self.build(s, p, Some(cur), cur.n + 1),
        }
    }

    /// Step 1: the next number from `from` this update linked at with no
    /// confirmed root, or build on the version found.
    fn scan_unknown(&self, s: &mut State, p: P, from: u8) {
        let proc = s.proc(p);
        match (from..=MAX_ROOT).find(|n| proc.unknown & (1 << n) != 0) {
            Some(n) => {
                let proc = s.proc_mut(p);
                proc.cursor = n;
                proc.phase = Phase::FcUnknown;
            }
            None => {
                let base = proc.base.expect("a version");
                self.build(s, p, Some(base), base.n + 1);
            }
        }
    }

    /// 2.1 for root `n` on `base` with a fresh token.
    fn build(&self, s: &mut State, p: P, base: Option<Bytes>, n: u8) {
        assert!(n <= MAX_ROOT, "root {n} above MAX_ROOT");
        let change = self.own_change(s, p);
        let fixed = self.config.fixed_token && self.role(p) == Role::Writer;
        let proc = s.proc_mut(p);
        let tok =
            if fixed { Tok(p, 100 + 16 * change.1 + n) } else { Tok(p, proc.builds) };
        proc.builds += 1;
        proc.links = 0;
        proc.bytes = Some(Bytes { n, base: base.map(|b| b.tok), change, tok });
        proc.phase = Phase::Bucket;
    }

    /// 2.4 "absent": 2.1 again at the same number with a fresh token.
    fn rebuild(&self, s: &mut State, p: P) {
        let fixed = self.config.fixed_token && self.role(p) == Role::Writer;
        let proc = s.proc_mut(p);
        let tok =
            if fixed { proc.bytes.expect("a root").tok } else { Tok(p, proc.builds) };
        proc.builds += 1;
        proc.bytes = proc.bytes.map(|b| Bytes { tok, ..b });
        proc.phase = Phase::Bucket;
    }

    fn publish(&self, s: &mut State, p: P, bytes: Bytes) {
        let proc = s.proc_mut(p);
        proc.publish = Some(bytes);
        proc.pubs += 1;
        proc.phase = Phase::RecentTmp;
    }

    fn published(&self, s: &mut State, p: P) {
        let bytes = s.proc(p).publish.expect("a root to report");
        self.finish(s, p, Next::Success(bytes));
    }

    /// The number a confirm reads (roots only).
    fn target_n(proc: &Proc, goal: Goal) -> u8 {
        match goal {
            Goal::Top | Goal::Below => proc.top.expect("a top").n,
            Goal::Own => proc.own.expect("our root").n,
            Goal::Commit => proc.bytes.expect("a root").n,
            Goal::Created => unreachable!("created is not a root"),
        }
    }

    fn target_read(&self, s: &State, p: P, goal: Goal) -> Option<Inode> {
        match goal {
            Goal::Created => s.ns().created(),
            goal => s.ns().root_inode(Self::target_n(s.proc(p), goal)),
        }
    }

    /// Whether a confirm's reads are what it needs: equal, and for a root
    /// found by the probe, that root.
    fn reads_agree(proc: &Proc, goal: Goal, read: Option<Inode>) -> bool {
        let bytes = |b: Option<Bytes>| b.map(|b| Inode::Root(b, INIT_INO));
        let read = read.map(Inode::content);
        proc.c1.map(|c1| c1.map(Inode::content)) == Some(read)
            && match goal {
                Goal::Top | Goal::Below => read == bytes(proc.top),
                Goal::Own => read == bytes(proc.own),
                Goal::Commit | Goal::Created => true,
            }
    }

    fn confirmed(&self, s: &mut State, p: P, goal: Goal, read: Option<Inode>) {
        s.proc_mut(p).confirms = 0;
        let own = self.own_change(s, p);
        match (goal, read) {
            (Goal::Top, _) => {
                let top = s.proc(p).top.expect("a top");
                self.found(s, p, top, true);
            }
            (Goal::Below, _) => self.corrupt(s, p),
            (Goal::Own, _) => {
                let root = s.proc(p).own.expect("our root");
                s.events |= event::OWN_CHANGE_FOUND;
                s.proc_mut(p).publish = Some(root);
                self.finish(s, p, Next::Success(root));
            }
            (Goal::Commit, Some(Inode::Root(b, _))) => {
                s.proc_mut(p).unknown &= !(1 << b.n);
                if b.change == own {
                    self.publish(s, p, b);
                } else {
                    s.events |= event::LOST_RACE;
                    match self.role(p) {
                        Role::Creator => self.finish(s, p, Next::Exists),
                        _ => self.restart(s, p),
                    }
                }
            }
            (Goal::Commit, None) => {
                let proc = s.proc(p);
                if proc.links < LINK_TRIES {
                    self.rebuild(s, p);
                } else if proc.eio_link && !self.config.no_c1_rule {
                    self.finish(s, p, Next::Unknown);
                } else {
                    self.finish(s, p, Next::NotCommitted);
                }
            }
            (Goal::Created, Some(Inode::Created(m, _))) => self.build(s, p, None, m),
            (Goal::Created, None) => self.restart(s, p),
            (goal, read) => unreachable!("{goal:?} confirmed {read:?}"),
        }
    }

    /// The confirm didn't pass: `error` if something failed, otherwise the
    /// name is absent or different.
    fn confirm_failed(&self, s: &mut State, p: P, goal: Goal, error: bool) {
        s.events |= event::CONFIRM_RETRIED;
        let proc = s.proc_mut(p);
        proc.confirms += 1;
        if proc.confirms < CONFIRM_TRIES {
            proc.phase = Phase::Read1(goal);
            return;
        }
        proc.confirms = 0;
        match goal {
            Goal::Top if error => self.cant_find(s, p),
            Goal::Top => {
                let reader = self.role(p) == Role::Reader;
                s.events |=
                    if reader { event::READER_WALKED_DOWN } else { event::WALKED_DOWN };
                let proc = s.proc(p);
                let below = if reader && self.config.reader_falls_to_recent {
                    proc.start.or(proc.prev)
                } else {
                    proc.prev
                };
                match below {
                    Some(b) => self.found(s, p, b, false),
                    None => self.cant_find(s, p),
                }
            }
            Goal::Own => self.restart(s, p),
            Goal::Below => {
                s.events |= event::MISMATCH_RESTARTED;
                self.restart(s, p);
            }
            Goal::Commit => self.finish(s, p, Next::Unknown),
            Goal::Created => {
                let next = self.failed(s, p);
                self.finish(s, p, next);
            }
        }
    }

    /// The directories a confirm fsyncs, the entries it saw at its first read,
    /// and the directory it settles.
    fn chain(
        &self,
        s: &State,
        p: P,
        goal: Goal,
    ) -> (Vec<Option<DirId>>, Vec<Seen>, Option<DirId>) {
        let proc = s.proc(p);
        let mut seen = vec![];
        if goal == Goal::Created {
            if let Some(Some(inode)) = proc.c1 {
                seen.push((DirId::Catalog, Name::Created, Target::File(inode)));
            }
            return (
                vec![Some(DirId::Catalog), Some(DirId::Repo)],
                seen,
                Some(DirId::Catalog),
            );
        }
        let n = Self::target_n(proc, goal);
        if let Some(dir) = proc.c1_dir {
            seen.push((DirId::Roots, Name::Bucket(n / BUCKET), Target::Dir(dir)));
            if let Some(Some(inode)) = proc.c1 {
                seen.push((dir, Name::Root(n), Target::File(inode)));
            }
        }
        let bucket = s.ns().bucket(n / BUCKET);
        let dirs =
            vec![bucket, Some(DirId::Roots), Some(DirId::Catalog), Some(DirId::Repo)];
        (dirs, seen, bucket)
    }

    fn settles(&self, p: P) -> bool {
        self.config.settle
            && !(self.role(p) == Role::Reader && self.config.reader_cannot_settle)
    }

    /// The operation of an operation phase, its paths resolved now; `Err` if
    /// a path doesn't resolve.
    fn resolve(&self, s: &State, p: P) -> Result<Op, Errno> {
        let ns = s.ns();
        let proc = s.proc(p);
        let bytes = || proc.bytes.expect("a root");
        let pub_id = Pub(p, proc.pubs);
        let publish = || proc.publish.expect("bytes to publish");
        Ok(match proc.phase {
            Phase::CrLink => Op::Link {
                dir: DirId::Catalog,
                inode: self.created_inode(s, p),
                to: Name::Created,
            },
            Phase::BucketMkdir => {
                let b = bytes().n / BUCKET;
                Op::Mkdir {
                    parent: DirId::Roots,
                    name: Name::Bucket(b),
                    new: DirId::Bucket(b, s.instances[usize::from(b)]),
                }
            }
            Phase::Link => Op::Link {
                dir: ns.bucket(bytes().n / BUCKET).ok_or(Errno::Enoent)?,
                inode: Inode::Root(bytes(), Ino(p, proc.builds - 1)),
                to: Name::Root(bytes().n),
            },
            Phase::RecentTmp => Op::Create {
                parent: DirId::Repo,
                name: Name::RecentTmp(pub_id),
                inode: Inode::Recent(publish(), pub_id),
            },
            Phase::RecentPut if self.links_recent(p) => Op::Link {
                dir: DirId::Repo,
                inode: Inode::Recent(publish(), pub_id),
                to: Name::Recent,
            },
            Phase::RecentPut => Op::Rename {
                dir: DirId::Repo,
                from: Name::RecentTmp(pub_id),
                to: Name::Recent,
            },
            Phase::RecentUnlinkTmp => {
                Op::Unlink { parent: DirId::Repo, name: Name::RecentTmp(pub_id) }
            }
            phase => unreachable!("{phase:?} issues no operation"),
        })
    }

    /// Creation publishes the first `recent` with a create-only `link`.
    fn links_recent(&self, p: P) -> bool {
        self.role(p) == Role::Creator && !self.config.creation_renames_recent
    }

    /// The continuation of an operation phase after its reply `r`.
    fn on_reply(&self, s: &mut State, p: P, r: Result<(), Errno>) {
        let phase = s.proc(p).phase;
        let set = |s: &mut State, phase: Phase| s.proc_mut(p).phase = phase;
        match phase {
            Phase::CrLink => set(s, Phase::Read1(Goal::Created)),
            Phase::BucketMkdir => set(s, Phase::Link),
            Phase::Link => {
                s.proc_mut(p).eio_link |= matches!(r, Err(e) if e != Errno::Eexist);
                set(s, Phase::Read1(Goal::Commit));
            }
            Phase::RecentTmp => match r {
                Ok(()) | Err(Errno::Eexist) => set(s, Phase::RecentPut),
                Err(_) => self.published(s, p),
            },
            Phase::RecentPut => match r {
                Err(_) if !self.links_recent(p) => set(s, Phase::RecentUnlinkTmp),
                _ => self.published(s, p),
            },
            Phase::RecentUnlinkTmp => self.published(s, p),
            phase => unreachable!("{phase:?} issues no operation"),
        }
    }

    /// Reads of `recent`: the current content and, stale, any earlier one, or
    /// absent with `created` present (A8, A16, NFS coarse timestamps).
    fn recent_reads(&self, s: &State) -> BTreeSet<(Option<Bytes>, u8)> {
        let ns = s.ns();
        let current = ns.recent();
        let created = ns.created().is_some();
        let mut out = BTreeSet::new();
        if current.is_some() || created {
            out.insert((current, 0));
        }
        if s.left.stale > 0 {
            out.extend(
                s.recents.iter().filter(|b| Some(**b) != current).map(|b| (Some(*b), 1)),
            );
            if current.is_some() && created {
                out.insert((None, 1));
            }
        }
        out
    }

    fn op_choices(&self, s: &State, p: P, out: &mut Vec<Action>) {
        let step = |choice| Action::Step(p, choice);
        out.push(step(Choice::Now));
        let Ok(op) = self.resolve(s, p) else { return };
        let kind = op.kind();
        if s.left.delays > 0 {
            out.push(step(Choice::Delay));
        }
        if kind == Kind::Create {
            return;
        }
        if s.left.abandons > 0 {
            out.push(step(Choice::Abandon));
        }
        let runs = s.ns().exec(op).is_ok();
        if s.left.lost_replies > 0 && runs {
            out.extend(kind.lost().iter().map(|e| step(Choice::Lost(*e))));
        }
        if self.config.nfs && s.left.hangs > 0 && s.left.server_crashes > 0 && runs {
            out.push(step(Choice::Hang));
        }
    }

    fn proc_actions(&self, s: &State, p: P, out: &mut Vec<Action>) {
        let proc = s.proc(p);
        if let Some(op) = proc.inflight {
            out.push(Action::Deliver(p, None));
            if proc.hung == Hung::No && s.left.lost_replies > 0 && s.ns().exec(op).is_ok()
            {
                out.extend(op.kind().lost().iter().map(|e| Action::Deliver(p, Some(*e))));
            }
            return;
        }
        if proc.phase.issues_op() {
            self.op_choices(s, p, out);
            return;
        }
        let step = |choice| Action::Step(p, choice);
        let read = |out: &mut Vec<Action>, read: Option<Inode>| {
            out.push(step(Choice::Read(read)));
        };
        let root = |n: u8| s.ns().root_inode(n);
        let writer = self.role(p) == Role::Writer;
        let stale_neg = |out: &mut Vec<Action>, truth: Option<Inode>, all: bool| {
            if writer
                && s.left.stale_neg > 0
                && truth.is_some()
                && (!all || self.config.stale_neg_all)
            {
                out.push(step(Choice::Stale(None)));
            }
        };
        match proc.phase {
            Phase::FcRecent => out.extend(
                self.recent_reads(s).into_iter().map(|(v, c)| step(Choice::Recent(v, c))),
            ),
            Phase::FcProbe => {
                read(out, root(proc.next));
                stale_neg(out, root(proc.next), false);
            }
            Phase::FcUnknown => {
                read(out, root(proc.cursor));
                stale_neg(out, root(proc.cursor), true);
            }
            Phase::FcUnknownList | Phase::List(_) => out.push(step(Choice::Now)),
            Phase::CrCheck => {
                let ns = s.ns();
                out.push(step(Choice::Cr(
                    ns.recent().is_some() || !ns.roots().is_empty(),
                )));
            }
            Phase::Bucket => {
                let b = proc.bytes.expect("a root").n / BUCKET;
                let present = s.ns().bucket(b).is_some();
                out.push(step(Choice::Bucket(present, 0)));
                if s.left.stale > 0 {
                    out.push(step(Choice::Bucket(!present, 1)));
                }
            }
            Phase::Read1(goal) | Phase::Read2(goal) => {
                let truth = self.target_read(s, p, goal);
                read(out, truth);
                if goal != Goal::Created {
                    stale_neg(out, truth, true);
                }
                if let (Phase::Read2(_), Some(Some(cached @ Inode::Root(b, _)))) =
                    (proc.phase, proc.c1)
                    && s.left.stale_pos > 0
                    && b.change.0 != p
                    && truth != Some(cached)
                {
                    out.push(step(Choice::Stale(Some(cached))));
                }
            }
            Phase::Sync(_) => {
                out.push(step(Choice::Now));
                if s.left.settle_errors > 0 && self.settles(p) {
                    out.push(step(Choice::SettleError));
                }
            }
            phase => assert!(phase.finished(), "{phase:?} has no actions"),
        }
    }

    fn step(&self, s: &mut State, p: P, choice: Choice) -> Option<()> {
        let proc = s.proc(p).clone();
        if let Choice::Recent(_, c) | Choice::Bucket(_, c) = choice {
            s.left.stale -= c;
            if c > 0 {
                s.events |= match choice {
                    Choice::Bucket(..) => event::STALE_LOOKUP,
                    _ => event::STALE_RECENT,
                };
            }
        }
        if proc.phase.issues_op() {
            return self.step_op(s, p, choice);
        }
        let choice = match choice {
            Choice::Stale(read) => {
                if read.is_some() {
                    s.left.stale_pos -= 1;
                    s.events |= event::STALE_POS_USED;
                } else {
                    s.left.stale_neg -= 1;
                    s.events |= event::STALE_NEG_USED;
                }
                Choice::Read(read)
            }
            other => other,
        };
        let own = self.own_change(s, p);
        match (proc.phase, choice) {
            (Phase::FcRecent, Choice::Recent(read, _)) => self.recent_read(s, p, read),
            (Phase::FcProbe, Choice::Read(read)) => self.probe_read(s, p, read),
            (Phase::FcUnknown, Choice::Read(read)) => match read {
                Some(Inode::Root(b, _)) if b.change == own => {
                    let proc = s.proc_mut(p);
                    proc.own = Some(b);
                    proc.phase = Phase::Read1(Goal::Own);
                }
                None if !self.config.no_linked_list_check => {
                    s.proc_mut(p).phase = Phase::FcUnknownList;
                }
                _ => self.scan_unknown(s, p, proc.cursor + 1),
            },
            (Phase::FcUnknownList, Choice::Now) => {
                let n = proc.cursor;
                let dir = s.ns().bucket(n / BUCKET);
                self.settle(s, &[dir]);
                match s.ns().root(n) {
                    Some(b) if b.change == own => {
                        s.events |= event::LINKED_LISTED;
                        let proc = s.proc_mut(p);
                        proc.own = Some(b);
                        proc.phase = Phase::Read1(Goal::Own);
                    }
                    _ => self.scan_unknown(s, p, n + 1),
                }
            }
            (Phase::CrCheck, Choice::Cr(exists)) => {
                if exists {
                    self.finish(s, p, Next::Exists);
                } else {
                    let proc = s.proc_mut(p);
                    proc.cr += 1;
                    proc.phase = Phase::CrLink;
                }
            }
            (Phase::Bucket, Choice::Bucket(present, _)) => {
                s.proc_mut(p).phase =
                    if present { Phase::Link } else { Phase::BucketMkdir };
            }
            (Phase::Read1(goal), Choice::Read(read)) => {
                let dir = match goal {
                    Goal::Created => None,
                    goal => s.ns().bucket(Self::target_n(&proc, goal) / BUCKET),
                };
                let proc = s.proc_mut(p);
                proc.c1 = Some(read);
                proc.c1_dir = dir;
                proc.phase = Phase::Sync(goal);
            }
            (Phase::Sync(goal), Choice::Now | Choice::SettleError) => {
                let (dirs, seen, settle_dir) = self.chain(s, p, goal);
                let mut ok = dirs.iter().all(|dir| self.fsync(s, p, *dir, &seen));
                if ok && self.settles(p) {
                    if choice == Choice::SettleError {
                        s.left.settle_errors -= 1;
                        s.events |= event::SETTLE_ERROR;
                        if self.role(p) == Role::Reader {
                            s.events |= event::READER_NO_SETTLE;
                        } else {
                            ok = false;
                        }
                    } else if self.config.settle_chain {
                        ok = self.settle(s, &dirs);
                    } else {
                        ok = self.settle(s, &[settle_dir]);
                    }
                }
                let c1 = proc.c1.expect("a first read");
                if !ok {
                    self.confirm_failed(s, p, goal, true);
                } else if self.config.confirm_one_read {
                    if Self::reads_agree(&proc, goal, c1) {
                        self.confirmed(s, p, goal, c1);
                    } else {
                        self.confirm_failed(s, p, goal, false);
                    }
                } else {
                    s.proc_mut(p).phase = Phase::Read2(goal);
                }
            }
            (Phase::Read2(goal), Choice::Read(read)) => {
                if !Self::reads_agree(&proc, goal, read) {
                    self.confirm_failed(s, p, goal, false);
                } else if self.config.no_list_check {
                    self.confirmed(s, p, goal, read);
                } else {
                    let proc = s.proc_mut(p);
                    proc.c1 = Some(read);
                    proc.phase = Phase::List(goal);
                }
            }
            (Phase::List(goal), Choice::Now) => {
                let read = proc.c1.expect("the file read");
                if same_file(read, self.target_read(s, p, goal)) {
                    self.confirmed(s, p, goal, read);
                } else {
                    s.events |= event::LIST_CHECK_FAILED;
                    self.confirm_failed(s, p, goal, false);
                }
            }
            _ => return None,
        }
        Some(())
    }

    fn step_op(&self, s: &mut State, p: P, choice: Choice) -> Option<()> {
        let phase = s.proc(p).phase;
        if phase == Phase::Link {
            s.proc_mut(p).links += 1;
        }
        let op = match self.resolve(s, p) {
            Ok(op) => op,
            Err(e) => {
                self.on_reply(s, p, Err(e));
                return Some(());
            }
        };
        if let Op::Mkdir { new: DirId::Bucket(b, _), .. } = op {
            s.instances[usize::from(b)] += 1;
        }
        if let Op::Link { to: Name::Root(n), .. } = op {
            s.proc_mut(p).unknown |= 1 << n;
        }
        match choice {
            Choice::Now => {
                let r = self.run(s, p, op, false);
                if self.config.nfs && r.is_ok() {
                    self.commit_dirs(s, &op.dirs());
                }
                self.on_reply(s, p, r);
            }
            Choice::Hang => {
                self.run(s, p, op, false).ok()?;
                s.left.hangs -= 1;
                let proc = s.proc_mut(p);
                proc.inflight = Some(op);
                proc.hung = Hung::Applied;
            }
            Choice::Lost(e) => {
                self.run(s, p, op, false).ok()?;
                s.left.lost_replies -= 1;
                if phase == Phase::Link {
                    s.proc_mut(p).lost_link = true;
                }
                self.on_reply(s, p, Err(e));
            }
            Choice::Delay => {
                s.left.delays -= 1;
                s.proc_mut(p).inflight = Some(op);
            }
            Choice::Abandon => {
                s.left.abandons -= 1;
                s.orphans.push((p, op));
                s.orphans.sort();
                if phase == Phase::Link {
                    s.proc_mut(p).lost_link = true;
                }
                self.on_reply(s, p, Err(Errno::Eio));
            }
            _ => return None,
        }
        Some(())
    }

    fn deliver(&self, s: &mut State, p: P, lost: Option<Errno>) -> Option<()> {
        let proc = s.proc(p).clone();
        let op = proc.inflight.expect("a delayed operation");
        let dead = proc.phase == Phase::Dead;
        {
            let proc = s.proc_mut(p);
            proc.inflight = None;
            proc.hung = Hung::No;
        }
        if proc.hung != Hung::No {
            if dead {
                return Some(());
            }
            let r = match proc.hung {
                Hung::Applied => Ok(()),
                Hung::Failed(e) => Err(e),
                _ => {
                    s.events |= event::RETRANSMITTED;
                    self.run(s, p, op, false)
                }
            };
            if r.is_ok() {
                self.commit_dirs(s, &op.dirs());
            }
            self.on_reply(s, p, r);
            return Some(());
        }
        let r = self.run(s, p, op, dead);
        if self.config.nfs && !dead && lost.is_none() && r.is_ok() {
            self.commit_dirs(s, &op.dirs());
        }
        let r = match lost {
            None => r,
            Some(e) => {
                r.ok()?;
                s.left.lost_replies -= 1;
                if proc.phase == Phase::Link {
                    s.proc_mut(p).lost_link = true;
                }
                Err(e)
            }
        };
        if !dead {
            self.on_reply(s, p, r);
        }
        Some(())
    }

    /// Every actor done or dead and no operation delayed or abandoned.
    fn quiescent(&self, s: &State) -> bool {
        s.procs.iter().all(|proc| proc.phase.finished() && proc.inflight.is_none())
            && s.orphans.is_empty()
    }

    /// The history chains. With several creators: for the roots of updates
    /// that started after a creator reported success.
    fn linear(&self, s: &State) -> bool {
        s.history.iter().filter(|b| self.checked(s, b.change)).all(|b| {
            s.history.iter().filter(|a| a.n == b.n).count() == 1
                && match b.base {
                    None => s.history.iter().filter(|a| a.base.is_none()).count() == 1,
                    Some(t) => s.history.iter().any(|a| a.n + 1 == b.n && a.tok == t),
                }
        })
    }
}

impl Model for L8Model {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let c = &self.config;
        let mut base = Ns::default();
        base.alive.extend([DirId::Catalog, DirId::Roots, DirId::Repo]);
        let mut recents = BTreeSet::new();
        let mut history = BTreeSet::new();
        let mut instances = [0; BUCKETS];
        if c.creators == 0 {
            let bucket = DirId::Bucket(0, 0);
            instances[0] = 1;
            base.apply(&[
                Write::Entry(
                    DirId::Roots,
                    Name::Bucket(0),
                    None,
                    Some(Target::Dir(bucket)),
                ),
                Write::Alive(bucket),
                Write::Entry(
                    bucket,
                    Name::Root(0),
                    None,
                    Some(Target::File(Inode::Root(INIT_BYTES, INIT_INO))),
                ),
                Write::Entry(
                    DirId::Repo,
                    Name::Recent,
                    None,
                    Some(Target::File(Inode::Recent(INIT_BYTES, Pub(INIT, 0)))),
                ),
                Write::Entry(
                    DirId::Catalog,
                    Name::Created,
                    None,
                    Some(Target::File(Inode::Created(0, Tok(INIT, 0)))),
                ),
            ]);
            recents.insert(INIT_BYTES);
            history.insert(INIT_BYTES);
        }
        let procs = self
            .procs()
            .map(|p| {
                Proc::new(match self.role(p) {
                    Role::Creator => Phase::CrCheck,
                    Role::Writer | Role::Reader => Phase::FcRecent,
                })
            })
            .collect();
        vec![State {
            writers: c.writers,
            current: base.clone(),
            base,
            log: vec![],
            procs,
            orphans: vec![],
            recents,
            history,
            acked: BTreeSet::new(),
            not_committed: BTreeSet::new(),
            tracked: BTreeSet::new(),
            instances,
            left: Budgets {
                server_crashes: c.server_crashes,
                crashes: c.crashes,
                lost_replies: c.lost_replies,
                delays: c.delays,
                hangs: c.hangs,
                abandons: c.abandons,
                stale: c.stale,
                server_commits: c.server_commits,
                stale_pos: c.stale_pos,
                stale_neg: c.stale_neg,
                settle_errors: c.settle_errors,
            },
            events: 0,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for p in self.procs() {
            self.proc_actions(s, p, out);
        }
        for (i, _) in (0u8..).zip(&s.orphans) {
            out.extend([Action::Orphan(i, true), Action::Orphan(i, false)]);
        }
        if s.left.crashes > 0 {
            out.extend(
                self.procs()
                    .filter(|&p| {
                        self.role(p) != Role::Reader && !s.proc(p).phase.finished()
                    })
                    .map(Action::Crash),
            );
        }
        if s.left.server_crashes > 0 {
            let candidates: u8 = s
                .log
                .iter()
                .filter(|e| !e.durable && s.alive(e.author))
                .map(|e| 1u8 << e.author)
                .fold(0, |a, b| a | b);
            out.extend(
                (0..=candidates)
                    .filter(|m| m & !candidates == 0)
                    .map(Action::ServerCrash),
            );
        }
        if s.left.server_commits > 0 {
            out.extend(
                (1..=s.log.len())
                    .filter(|&n| !s.log[n - 1].durable)
                    .map(|n| Action::ServerCommit(n as u8)),
            );
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut s = last.clone();
        match action {
            Action::Step(p, choice) => self.step(&mut s, p, choice)?,
            Action::Deliver(p, lost) => self.deliver(&mut s, p, lost)?,
            Action::Orphan(i, runs) => {
                let (p, op) = s.orphans.remove(usize::from(i));
                if runs && self.run(&mut s, p, op, true).is_ok() {
                    s.events |= event::ABANDONED_LANDED;
                }
            }
            Action::ServerCrash(evicted) => self.server_crash(&mut s, evicted),
            Action::ServerCommit(n) => {
                s.left.server_commits -= 1;
                let n = usize::from(n);
                s.log.iter_mut().take(n).for_each(|e| e.durable = true);
                if s.log.iter().any(|e| !e.durable) {
                    s.events |= event::SERVER_COMMIT_PREFIX;
                }
            }
            Action::Crash(p) => {
                s.left.crashes -= 1;
                if self.role(p) == Role::Creator
                    && let Some(b) = s.proc(p).bytes
                    && s.ns().root(b.n) == Some(b)
                    && s.ns().recent().is_none()
                {
                    s.events |= event::CREATOR_DIED_LINKED;
                }
                s.proc_mut(p).phase = Phase::Dead;
            }
        }
        s.normalize();
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(LINEAR_HISTORY, |model: &Self, s: &State| model.linear(s)),
            Property::always(ACKED_IS_DURABLE, |model: &Self, s: &State| {
                let (ns, durable) = (s.ns(), s.durable_ns());
                s.acked
                    .iter()
                    .filter(|b| model.checked(s, b.change))
                    .all(|b| ns.root(b.n) == Some(*b) && durable.root(b.n) == Some(*b))
            }),
            Property::always(READER_SAW_ONLY_DURABLE, |_, s: &State| {
                s.events & event::READER_SAW_NOT_DURABLE == 0
            }),
            Property::always(READER_SEES_ACKED, |_, s: &State| {
                s.events & event::READER_BEHIND == 0
            }),
            Property::always(RECENT_NAMES_A_ROOT, |_, s: &State| {
                let ns = s.ns();
                ns.recent().is_none_or(|b| ns.root(b.n) == Some(b))
            }),
            Property::always(NO_DOUBLE_COMMIT, |_, s: &State| {
                let changes: BTreeSet<Change> =
                    s.history.iter().map(|b| b.change).collect();
                changes.len() == s.history.len()
            }),
            Property::always(VERDICT_SOUND, |_, s: &State| {
                s.history.iter().all(|b| !s.not_committed.contains(&b.change))
            }),
            Property::always(NO_FALSE_CORRUPTION, |_, s: &State| {
                s.events & event::FALSE_CORRUPTION == 0
            }),
            Property::always(READER_MONOTONIC, |_, s: &State| {
                s.events & event::READER_WENT_BACK == 0
            }),
            Property::always(NO_REINITIALISE, |model: &Self, s: &State| {
                model.config.creators > 1 || s.events & event::REINIT == 0
            }),
            Property::always(CREATION_KEEPS_RECENT, |_, s: &State| {
                s.events & event::CREATION_OVERWROTE_RECENT == 0
            }),
            // With every actor done: "already exists" means a version exists.
            Property::always(EXISTS_MEANS_VERSION, |model: &Self, s: &State| {
                model.config.creators > 1
                    || !model.quiescent(s)
                    || s.events & event::EXISTS_REPORTED == 0
                    || !s.ns().roots().is_empty()
            }),
            // A live process always has something to do (waiting for the
            // repository to exist aside).
            Property::always(NO_STUCK_PROCESS, |model: &Self, s: &State| {
                model.procs().all(|p| {
                    let proc = s.proc(p);
                    if proc.phase.finished()
                        || proc.phase == Phase::FcRecent
                            && s.ns().recent().is_none()
                            && s.ns().created().is_none()
                    {
                        return true;
                    }
                    let mut out = vec![];
                    model.proc_actions(s, p, &mut out);
                    !out.is_empty()
                })
            }),
        ];
        macro_rules! sometimes {
            ($($name:ident: $bit:path),* $(,)?) => {
                $(properties.push(Property::sometimes($name, |_, s: &State| {
                    s.events & $bit != 0
                }));)*
            };
        }
        sometimes!(
            LOST_REPLY_COMMITTED: event::LOST_REPLY_COMMITTED,
            ABANDONED_OP_LANDED: event::ABANDONED_LANDED,
            SERVER_COMMIT_PREFIX: event::SERVER_COMMIT_PREFIX,
            TWO_SERVER_CRASHES: event::TWO_SERVER_CRASHES,
            OUTCOME_UNKNOWN_REPORTED: event::OUTCOME_UNKNOWN,
            STALE_RECENT_READ: event::STALE_RECENT,
            OWN_CHANGE_FOUND: event::OWN_CHANGE_FOUND,
            SERVER_CRASH_LOST_PENDING: event::LOST_PENDING,
            REPLAY_FAILED: event::REPLAY_FAILED,
            CREATOR_DIED_AFTER_FIRST_ROOT: event::CREATOR_DIED_LINKED,
            CORRUPTION_REPORTED: event::CORRUPTION,
            EXISTS_REPORTED: event::EXISTS_REPORTED,
            EXISTS_WITHOUT_VERSION: event::EXISTS_WITHOUT_VERSION,
            CREATION_REPORTED: event::CREATION_SUCCEEDED,
            BUCKET_CREATED: event::BUCKET_CREATED,
            CONFIRM_RETRIED: event::CONFIRM_RETRIED,
            LATE_LINK_REFUSED: event::LATE_LINK_REFUSED,
            DEAD_OP_LANDED: event::DEAD_OP_LANDED,
            TWO_FIRST_ROOTS: event::TWO_FIRST_ROOTS,
            TWO_FIRST_ROOTS_ACKED: event::TWO_FIRST_ROOTS_ACKED,
            NOT_COMMITTED_REPORTED: event::NOT_COMMITTED,
            BUCKET_ENOENT: event::BUCKET_ENOENT,
            STALE_BUCKET_LOOKUP: event::STALE_LOOKUP,
            RECENT_REGRESSED: event::RECENT_REGRESSED,
            WALKED_DOWN: event::WALKED_DOWN,
            READER_WALKED_DOWN: event::READER_WALKED_DOWN,
            READER_CONFIRMED: event::READER_CONFIRMED,
            READER_STOPPED_AT_MISMATCH: event::READER_STOPPED,
            LOST_RACE: event::LOST_RACE,
            FOUND_ABOVE_RECENT: event::FOUND_ABOVE_RECENT,
            RETRANSMITTED: event::RETRANSMITTED,
            HUNG_REPLAY_FAILED: event::HUNG_REPLAY_FAILED,
            STARTED_FROM_CREATED: event::FROM_CREATED,
            MISMATCH_RESTARTED: event::MISMATCH_RESTARTED,
            READER_DROPPED_VERSION: event::READER_DROPPED,
            STALE_POS_USED: event::STALE_POS_USED,
            STALE_NEG_USED: event::STALE_NEG_USED,
            LIST_CHECK_FAILED: event::LIST_CHECK_FAILED,
            SETTLE_ERROR_USED: event::SETTLE_ERROR,
            READER_CONFIRMED_WITHOUT_SETTLE: event::READER_NO_SETTLE,
            LINKED_NUMBER_LISTED: event::LINKED_LISTED,
        );
        properties
    }
}

// ── symmetry ────────────────────────────────────────────────────────────────

/// Renames writers by a permutation (creators and readers keep their indices).
trait Rename {
    fn rename(&self, perm: &[P]) -> Self;
}

fn rename_p(p: P, perm: &[P]) -> P {
    perm.get(usize::from(p)).copied().unwrap_or(p)
}

impl Rename for Change {
    fn rename(&self, perm: &[P]) -> Self {
        Change(rename_p(self.0, perm), self.1)
    }
}

impl Rename for Tok {
    fn rename(&self, perm: &[P]) -> Self {
        Tok(rename_p(self.0, perm), self.1)
    }
}

impl Rename for Ino {
    fn rename(&self, perm: &[P]) -> Self {
        Ino(rename_p(self.0, perm), self.1)
    }
}

impl Rename for Pub {
    fn rename(&self, perm: &[P]) -> Self {
        Pub(rename_p(self.0, perm), self.1)
    }
}

impl Rename for Bytes {
    fn rename(&self, perm: &[P]) -> Self {
        Bytes {
            n: self.n,
            base: self.base.map(|t| t.rename(perm)),
            change: self.change.rename(perm),
            tok: self.tok.rename(perm),
        }
    }
}

impl Rename for Inode {
    fn rename(&self, perm: &[P]) -> Self {
        match *self {
            Inode::Root(b, i) => Inode::Root(b.rename(perm), i.rename(perm)),
            Inode::Recent(b, w) => Inode::Recent(b.rename(perm), w.rename(perm)),
            Inode::Created(n, t) => Inode::Created(n, t.rename(perm)),
        }
    }
}

impl Rename for Name {
    fn rename(&self, perm: &[P]) -> Self {
        match *self {
            Name::RecentTmp(w) => Name::RecentTmp(w.rename(perm)),
            _ => *self,
        }
    }
}

impl Rename for Target {
    fn rename(&self, perm: &[P]) -> Self {
        match *self {
            Target::Dir(d) => Target::Dir(d),
            Target::File(i) => Target::File(i.rename(perm)),
        }
    }
}

impl Rename for Op {
    fn rename(&self, perm: &[P]) -> Self {
        match *self {
            Op::Mkdir { parent, name, new } => Op::Mkdir { parent, name, new },
            Op::Create { parent, name, inode } => {
                Op::Create { parent, name: name.rename(perm), inode: inode.rename(perm) }
            }
            Op::Link { dir, inode, to } => {
                Op::Link { dir, inode: inode.rename(perm), to }
            }
            Op::Unlink { parent, name } => Op::Unlink { parent, name: name.rename(perm) },
            Op::Rename { dir, from, to } => {
                Op::Rename { dir, from: from.rename(perm), to: to.rename(perm) }
            }
        }
    }
}

impl Rename for Write {
    fn rename(&self, perm: &[P]) -> Self {
        match *self {
            Write::Entry(d, n, old, new) => Write::Entry(
                d,
                n.rename(perm),
                old.map(|t| t.rename(perm)),
                new.map(|t| t.rename(perm)),
            ),
            Write::Alive(d) => Write::Alive(d),
        }
    }
}

impl Rename for Ns {
    fn rename(&self, perm: &[P]) -> Self {
        Ns {
            entries: self
                .entries
                .iter()
                .map(|((d, n), t)| ((*d, n.rename(perm)), t.rename(perm)))
                .collect(),
            alive: self.alive.clone(),
        }
    }
}

impl Rename for Proc {
    fn rename(&self, perm: &[P]) -> Self {
        let bytes = |b: Option<Bytes>| b.map(|b| b.rename(perm));
        Proc {
            start: bytes(self.start),
            top: bytes(self.top),
            top_ino: self.top_ino.map(|i| i.rename(perm)),
            prev: bytes(self.prev),
            own: bytes(self.own),
            base: bytes(self.base),
            c1: self.c1.map(|r| r.map(|i| i.rename(perm))),
            bytes: bytes(self.bytes),
            publish: bytes(self.publish),
            inflight: self.inflight.map(|op| op.rename(perm)),
            ..self.clone()
        }
    }
}

impl Rename for State {
    fn rename(&self, perm: &[P]) -> Self {
        let mut procs = self.procs.clone();
        for (p, proc) in (0u8..).zip(&self.procs) {
            procs[usize::from(rename_p(p, perm))] = proc.rename(perm);
        }
        let mut orphans: Vec<(P, Op)> = self
            .orphans
            .iter()
            .map(|(p, op)| (rename_p(*p, perm), op.rename(perm)))
            .collect();
        orphans.sort();
        let bytes = |set: &BTreeSet<Bytes>| set.iter().map(|b| b.rename(perm)).collect();
        let mut state = State {
            base: self.base.rename(perm),
            current: self.current.rename(perm),
            log: self
                .log
                .iter()
                .map(|e| Logged {
                    author: rename_p(e.author, perm),
                    op: e.op.rename(perm),
                    writes: e.writes.iter().map(|w| w.rename(perm)).collect(),
                    durable: e.durable,
                })
                .collect(),
            procs,
            orphans,
            recents: bytes(&self.recents),
            history: bytes(&self.history),
            acked: bytes(&self.acked),
            not_committed: self.not_committed.iter().map(|c| c.rename(perm)).collect(),
            tracked: self.tracked.iter().map(|c| c.rename(perm)).collect(),
            ..self.clone()
        };
        state.normalize_log();
        state
    }
}

/// The least of the states that differ from `state` by a renaming of the
/// writers.
fn representative(state: &State) -> State {
    let mut perm: Vec<P> = (0..state.writers).collect();
    let mut least: Option<State> = None;
    loop {
        let renamed = state.rename(&perm);
        if least.as_ref().is_none_or(|least| renamed < *least) {
            least = Some(renamed);
        }
        if !next_permutation(&mut perm) {
            break;
        }
    }
    least.expect("a permutation")
}

/// Advances `perm` to the next permutation in lexicographic order; false after
/// the last one.
fn next_permutation(perm: &mut [P]) -> bool {
    let Some(i) = (1..perm.len()).rev().find(|&i| perm[i - 1] < perm[i]) else {
        return false;
    };
    let j = (i..perm.len()).rev().find(|&j| perm[j] > perm[i - 1]).expect("a successor");
    perm.swap(i - 1, j);
    perm[i..].reverse();
    true
}

// ── traces ──────────────────────────────────────────────────────────────────

impl fmt::Debug for Change {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Change(INIT, _) => write!(f, "init"),
            Change(p, CREATION) => write!(f, "p{p}create"),
            Change(p, c) => write!(f, "p{p}c{c}"),
        }
    }
}

impl fmt::Debug for Ino {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Ino(INIT, _) => write!(f, "i-init"),
            Ino(p, b) => write!(f, "i{p}.{b}"),
        }
    }
}

impl fmt::Debug for Tok {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Tok(INIT, _) => write!(f, "init"),
            Tok(p, b) => write!(f, "t{p}.{b}"),
        }
    }
}

impl fmt::Debug for Pub {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Pub(INIT, _) => write!(f, "w-init"),
            Pub(p, k) => write!(f, "w{p}.{k}"),
        }
    }
}

impl fmt::Debug for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{:?}/{:?}", self.n, self.change, self.tok)?;
        if let Some(base) = self.base {
            write!(f, "<{base:?}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Inode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Inode::Root(b, i) => write!(f, "root({b:?} {i:?})"),
            Inode::Recent(b, w) => write!(f, "recent({b:?} by {w:?})"),
            Inode::Created(n, t) => write!(f, "created({n},{t:?})"),
        }
    }
}

impl fmt::Debug for DirId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DirId::Catalog => write!(f, "catalog"),
            DirId::Roots => write!(f, "roots"),
            DirId::Repo => write!(f, "repo"),
            DirId::Bucket(b, g) => write!(f, "b{b}#{g}"),
        }
    }
}

impl fmt::Debug for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Name::Created => write!(f, "created"),
            Name::Bucket(b) => write!(f, "b{b}"),
            Name::Root(n) => write!(f, "{n}"),
            Name::RecentTmp(w) => write!(f, ".tmp.recent.{w:?}"),
            Name::Recent => write!(f, "recent"),
        }
    }
}

impl fmt::Debug for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Target::Dir(d) => write!(f, "{d:?}"),
            Target::File(i) => write!(f, "{i:?}"),
        }
    }
}

impl fmt::Debug for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ns = self.ns();
        let durable = self.durable_ns();
        write!(f, "ns[")?;
        for ((dir, name), target) in &ns.entries {
            let mark = if durable.get(*dir, *name) == Some(*target) { "" } else { "~" };
            write!(f, " {dir:?}/{name:?}={target:?}{mark}")?;
        }
        write!(f, " ] pending[")?;
        for entry in self.log.iter().filter(|e| !e.durable) {
            write!(f, " p{}:{:?}", entry.author, entry.op)?;
        }
        write!(f, " ] orphans{:?} |", self.orphans)?;
        for (p, proc) in self.procs.iter().enumerate() {
            write!(f, " p{p} {:?}", proc.phase)?;
            for (label, b) in [
                ("start", proc.start),
                ("top", proc.top),
                ("prev", proc.prev),
                ("own", proc.own),
                ("bytes", proc.bytes),
                ("publish", proc.publish),
            ] {
                if let Some(b) = b {
                    write!(f, " {label} {b:?}")?;
                }
            }
            if let Some(c1) = proc.c1 {
                write!(f, " c1 {c1:?}")?;
            }
            if let Some(floor) = proc.floor {
                write!(f, " floor {floor}")?;
            }
            if let Some((n, durable)) = proc.last {
                write!(f, " last {n}{}", if durable { "" } else { "~" })?;
            }
            if proc.unknown != 0 {
                write!(f, " unknown {:#b}", proc.unknown)?;
            }
            if proc.eio_link {
                write!(f, " eio")?;
            }
            if let Some(op) = proc.inflight {
                write!(f, " inflight {op:?} {:?}", proc.hung)?;
            }
            if proc.poisoned {
                write!(f, " poisoned")?;
            }
            write!(f, ";")?;
        }
        write!(
            f,
            " | history {:?} acked {:?} not_committed {:?} left {:?}",
            self.history, self.acked, self.not_committed, self.left
        )
    }
}

// ── properties ──────────────────────────────────────────────────────────────

const LINEAR_HISTORY: &str = "linear_history";
const ACKED_IS_DURABLE: &str = "acked_is_durable";
const READER_SAW_ONLY_DURABLE: &str = "reader_saw_only_durable";
const READER_SEES_ACKED: &str = "reader_sees_acked";
const RECENT_NAMES_A_ROOT: &str = "recent_names_a_root";
const NO_DOUBLE_COMMIT: &str = "no_double_commit";
const VERDICT_SOUND: &str = "verdict_sound";
const NO_FALSE_CORRUPTION: &str = "no_false_corruption";
const NO_REINITIALISE: &str = "no_reinitialise";
const CREATION_KEEPS_RECENT: &str = "creation_keeps_recent";
const EXISTS_MEANS_VERSION: &str = "exists_means_version";
const NO_STUCK_PROCESS: &str = "no_stuck_process";
const LOST_REPLY_COMMITTED: &str = "lost_reply_committed";
const ABANDONED_OP_LANDED: &str = "abandoned_op_landed";
const SERVER_COMMIT_PREFIX: &str = "server_commit_prefix";
const TWO_SERVER_CRASHES: &str = "two_server_crashes";
const OUTCOME_UNKNOWN_REPORTED: &str = "outcome_unknown_reported";
const STALE_RECENT_READ: &str = "stale_recent_read";
const OWN_CHANGE_FOUND: &str = "own_change_found";
const SERVER_CRASH_LOST_PENDING: &str = "server_crash_lost_pending";
const REPLAY_FAILED: &str = "replay_failed";
const CREATOR_DIED_AFTER_FIRST_ROOT: &str = "creator_died_after_first_root";
const CORRUPTION_REPORTED: &str = "corruption_reported";
const EXISTS_REPORTED: &str = "exists_reported";
const EXISTS_WITHOUT_VERSION: &str = "exists_without_version";
const CREATION_REPORTED: &str = "creation_reported";
const BUCKET_CREATED: &str = "bucket_created";
const CONFIRM_RETRIED: &str = "confirm_retried";
const LATE_LINK_REFUSED: &str = "late_link_refused";
const DEAD_OP_LANDED: &str = "dead_op_landed";
const TWO_FIRST_ROOTS: &str = "two_first_roots";
const TWO_FIRST_ROOTS_ACKED: &str = "two_first_roots_acked";
const NOT_COMMITTED_REPORTED: &str = "not_committed_reported";
const BUCKET_ENOENT: &str = "bucket_enoent";
const STALE_BUCKET_LOOKUP: &str = "stale_bucket_lookup";
const RECENT_REGRESSED: &str = "recent_regressed";
const WALKED_DOWN: &str = "walked_down";
const READER_WALKED_DOWN: &str = "reader_walked_down";
const READER_CONFIRMED: &str = "reader_confirmed";
const READER_STOPPED_AT_MISMATCH: &str = "reader_stopped_at_mismatch";
const LOST_RACE: &str = "lost_race";
const FOUND_ABOVE_RECENT: &str = "found_above_recent";
const RETRANSMITTED: &str = "retransmitted";
const HUNG_REPLAY_FAILED: &str = "hung_replay_failed";
const STARTED_FROM_CREATED: &str = "started_from_created";
const MISMATCH_RESTARTED: &str = "mismatch_restarted";
const READER_MONOTONIC: &str = "reader_monotonic";
const READER_DROPPED_VERSION: &str = "reader_dropped_version";
const STALE_POS_USED: &str = "stale_pos_used";
const STALE_NEG_USED: &str = "stale_neg_used";
const LIST_CHECK_FAILED: &str = "list_check_failed";
const SETTLE_ERROR_USED: &str = "settle_error_used";
const READER_CONFIRMED_WITHOUT_SETTLE: &str = "reader_confirmed_without_settle";
const LINKED_NUMBER_LISTED: &str = "linked_number_listed";

// ── configurations ──────────────────────────────────────────────────────────

/// L8.2: two writers, one update each, no faults, default mode.
const L8: Config = Config {
    writers: 2,
    creators: 0,
    readers: 0,
    attempts: 1,
    retries: 2,
    server_crashes: 0,
    crashes: 0,
    lost_replies: 0,
    delays: 0,
    hangs: 0,
    abandons: 0,
    stale: 0,
    server_commits: 0,
    nfs: false,
    void_sync: false,
    fsync_reports_loss: false,
    settle: true,
    reader_cannot_settle: false,
    confirm_one_read: false,
    reader_no_probe: false,
    reader_falls_to_recent: false,
    creation_renames_recent: false,
    no_c1_rule: false,
    no_base_token_check: false,
    skip_linked_numbers: false,
    mismatch_is_corruption: false,
    stale_pos: 0,
    stale_neg: 0,
    stale_neg_all: false,
    settle_errors: 0,
    perdir: false,
    settle_chain: false,
    fixed_token: false,
    no_top_confirm: false,
    no_list_check: false,
    no_linked_list_check: false,
};

/// An NFS server.
const NFS: Config = Config { nfs: true, ..L8 };

fn model(config: Config) -> L8Model {
    L8Model { config }
}

/// [`check`] depth-first on all cores, reduced by the writers' symmetry.
fn check_symmetric(
    name: &str,
    config: Config,
    violated: &[&str],
    metrics: &[&str],
) -> BTreeSet<&'static str> {
    check_large(name, model(config), Some(representative), violated, metrics)
}

// ── exploration ─────────────────────────────────────────────────────────────

/// `MODEL_CFG="writers=1,abandons=1,..."` on top of [`L8`]; `MODEL_BFS=1` for
/// a breadth-first check without the symmetry reduction. Prints the state
/// count and every discovery's trace; asserts nothing.
#[test]
#[ignore = "exploration"]
fn explore() {
    let spec = std::env::var("MODEL_CFG").unwrap_or_default();
    let mut c = L8;
    for kv in spec.split(',').filter(|kv| !kv.is_empty()) {
        let (k, v) = kv.split_once('=').expect("key=value");
        let n: u8 = v.parse().expect("a number");
        let b = n != 0;
        match k {
            "writers" => c.writers = n,
            "creators" => c.creators = n,
            "readers" => c.readers = n,
            "attempts" => c.attempts = n,
            "retries" => c.retries = n,
            "server_crashes" => c.server_crashes = n,
            "crashes" => c.crashes = n,
            "lost_replies" => c.lost_replies = n,
            "delays" => c.delays = n,
            "hangs" => c.hangs = n,
            "abandons" => c.abandons = n,
            "stale" => c.stale = n,
            "server_commits" => c.server_commits = n,
            "nfs" => c.nfs = b,
            "void_sync" => c.void_sync = b,
            "fsync_reports_loss" => c.fsync_reports_loss = b,
            "settle" => c.settle = b,
            "reader_cannot_settle" => c.reader_cannot_settle = b,
            "confirm_one_read" => c.confirm_one_read = b,
            "reader_no_probe" => c.reader_no_probe = b,
            "reader_falls_to_recent" => c.reader_falls_to_recent = b,
            "creation_renames_recent" => c.creation_renames_recent = b,
            "no_c1_rule" => c.no_c1_rule = b,
            "no_base_token_check" => c.no_base_token_check = b,
            "skip_linked_numbers" => c.skip_linked_numbers = b,
            "mismatch_is_corruption" => c.mismatch_is_corruption = b,
            "stale_pos" => c.stale_pos = n,
            "stale_neg" => c.stale_neg = n,
            "stale_neg_all" => c.stale_neg_all = b,
            "settle_errors" => c.settle_errors = n,
            "perdir" => c.perdir = b,
            "settle_chain" => c.settle_chain = b,
            "fixed_token" => c.fixed_token = b,
            "no_top_confirm" => c.no_top_confirm = b,
            "no_list_check" => c.no_list_check = b,
            "no_linked_list_check" => c.no_linked_list_check = b,
            other => panic!("unknown key {other}"),
        }
    }
    let name = std::env::var("MODEL_NAME").unwrap_or_else(|_| "explore".to_owned());
    println!("{name}: {spec}");
    let symmetry: Option<checker::Representative<L8Model>> =
        if std::env::var("MODEL_BFS").is_ok() { None } else { Some(representative) };
    checker::explore(&name, model(c), symmetry);
}

#[test]
fn no_faults() {
    check("no_faults", model(L8), &[], &[BUCKET_CREATED, LOST_RACE]);
}

#[test]
fn two_updates_each() {
    check(
        "two_updates_each",
        model(Config { attempts: 2, ..L8 }),
        &[],
        &[BUCKET_CREATED],
    );
}

// ── coverage ────────────────────────────────────────────────────────────────

#[test]
fn abandoned_link_server_crash_one_writer() {
    let config = Config { writers: 1, abandons: 1, server_crashes: 1, ..L8 };
    check(
        "abandoned_link_server_crash_one_writer",
        model(config),
        &[],
        &[
            ABANDONED_OP_LANDED,
            OWN_CHANGE_FOUND,
            OUTCOME_UNKNOWN_REPORTED,
            LATE_LINK_REFUSED,
        ],
    );
}

#[test]
fn reader_with_server_crash() {
    let config = Config { readers: 1, server_crashes: 1, ..L8 };
    check_symmetric(
        "reader_with_server_crash",
        config,
        &[],
        &[
            WALKED_DOWN,
            READER_WALKED_DOWN,
            READER_CONFIRMED,
            READER_STOPPED_AT_MISMATCH,
            RECENT_REGRESSED,
            FOUND_ABOVE_RECENT,
            LOST_RACE,
        ],
    );
}

#[test]
fn reader_with_two_server_crashes() {
    let config = Config { readers: 1, server_crashes: 2, ..L8 };
    check_symmetric(
        "reader_with_two_server_crashes",
        config,
        &[],
        &[TWO_SERVER_CRASHES, NOT_COMMITTED_REPORTED, READER_STOPPED_AT_MISMATCH],
    );
}

#[test]
fn reader_with_stale_reads() {
    let config = Config { readers: 1, stale: 1, server_crashes: 1, ..L8 };
    check_symmetric(
        "reader_with_stale_reads",
        config,
        &[],
        &[
            STALE_RECENT_READ,
            STALE_BUCKET_LOOKUP,
            STARTED_FROM_CREATED,
            READER_WALKED_DOWN,
        ],
    );
}

#[test]
fn reader_with_delay_and_client_crash() {
    let config = Config { readers: 1, delays: 1, crashes: 1, server_crashes: 1, ..L8 };
    check_symmetric(
        "reader_with_delay_and_client_crash",
        config,
        &[],
        &[DEAD_OP_LANDED, LATE_LINK_REFUSED],
    );
}

#[test]
fn reader_with_lost_reply_and_server_commit() {
    let config = Config {
        readers: 1,
        lost_replies: 1,
        server_commits: 1,
        server_crashes: 1,
        ..L8
    };
    check_symmetric(
        "reader_with_lost_reply_and_server_commit",
        config,
        &[],
        &[LOST_REPLY_COMMITTED, SERVER_COMMIT_PREFIX],
    );
}

#[test]
fn one_writer_two_abandoned_links_two_server_crashes() {
    let config = Config {
        writers: 1,
        attempts: 2,
        retries: 3,
        abandons: 2,
        server_crashes: 2,
        ..L8
    };
    check(
        "one_writer_two_abandoned_links_two_server_crashes",
        model(config),
        &[],
        &[ABANDONED_OP_LANDED, OWN_CHANGE_FOUND, TWO_SERVER_CRASHES],
    );
}

#[test]
fn one_writer_two_updates_two_server_crashes() {
    let config = Config { writers: 1, readers: 1, attempts: 2, server_crashes: 2, ..L8 };
    check(
        "one_writer_two_updates_two_server_crashes",
        model(config),
        &[],
        &[TWO_SERVER_CRASHES, READER_STOPPED_AT_MISMATCH],
    );
}

#[test]
fn abandoned_link_two_server_crashes_server_commit() {
    let config = Config {
        writers: 1,
        readers: 1,
        abandons: 1,
        server_crashes: 2,
        server_commits: 1,
        ..L8
    };
    check(
        "abandoned_link_two_server_crashes_server_commit",
        model(config),
        &[],
        &[ABANDONED_OP_LANDED, OWN_CHANGE_FOUND, TWO_SERVER_CRASHES],
    );
}

#[test]
fn fsync_reports_loss_two_server_crashes() {
    let config = Config { fsync_reports_loss: true, server_crashes: 2, ..L8 };
    check_symmetric(
        "fsync_reports_loss_two_server_crashes",
        config,
        &[],
        &[TWO_SERVER_CRASHES, OUTCOME_UNKNOWN_REPORTED],
    );
}

/// The symmetry reduction finds what the plain check finds.
#[test]
fn symmetry_keeps_discoveries() {
    let config =
        Config { abandons: 1, server_crashes: 1, skip_linked_numbers: true, ..L8 };
    let plain = check("symmetry_plain", model(config), &[NO_DOUBLE_COMMIT], &[]);
    let reduced = check_symmetric("symmetry_reduced", config, &[NO_DOUBLE_COMMIT], &[]);
    assert_eq!(plain, reduced);
}

#[test]
fn creation_with_writer_and_reader() {
    let config = Config { writers: 1, creators: 1, readers: 1, server_crashes: 1, ..L8 };
    check(
        "creation_with_writer_and_reader",
        model(config),
        &[],
        &[CREATION_REPORTED, STARTED_FROM_CREATED, READER_CONFIRMED],
    );
}

#[test]
fn creation_creator_crashes() {
    let config = Config { writers: 1, creators: 1, crashes: 1, server_crashes: 1, ..L8 };
    check(
        "creation_creator_crashes",
        model(config),
        &[],
        &[CREATOR_DIED_AFTER_FIRST_ROOT, STARTED_FROM_CREATED],
    );
}

#[test]
fn creation_two_creators_with_writer() {
    let config = Config { writers: 1, creators: 2, server_crashes: 1, ..L8 };
    check_symmetric(
        "creation_two_creators_with_writer",
        config,
        &[],
        &[EXISTS_REPORTED, CREATION_REPORTED, REPLAY_FAILED],
    );
}

#[test]
fn creation_two_creators_with_writer_stale() {
    let config = Config { writers: 1, creators: 2, stale: 1, server_crashes: 1, ..L8 };
    check_symmetric(
        "creation_two_creators_with_writer_stale",
        config,
        &[],
        &[EXISTS_REPORTED, STALE_RECENT_READ, STALE_BUCKET_LOOKUP],
    );
}

#[test]
fn nfs_two_writers() {
    let config = Config { server_crashes: 1, crashes: 1, hangs: 2, ..NFS };
    check(
        "nfs_two_writers",
        model(config),
        &[],
        &[RETRANSMITTED, WALKED_DOWN, LOST_RACE],
    );
}

#[test]
fn nfs_two_writers_reader() {
    let config = Config { readers: 1, server_crashes: 1, crashes: 1, hangs: 2, ..NFS };
    check_symmetric(
        "nfs_two_writers_reader",
        config,
        &[],
        &[
            RETRANSMITTED,
            READER_WALKED_DOWN,
            READER_CONFIRMED,
            READER_STOPPED_AT_MISMATCH,
        ],
    );
}

#[test]
fn nfs_creation() {
    let config = Config {
        writers: 1,
        creators: 1,
        server_crashes: 1,
        crashes: 1,
        hangs: 1,
        ..NFS
    };
    check(
        "nfs_creation",
        model(config),
        &[],
        &[CREATOR_DIED_AFTER_FIRST_ROOT, CREATION_REPORTED, RETRANSMITTED],
    );
}

/// The documented residual: a reader that can't create a file in the
/// directory can't make what it read durable. Step 6 keeps it monotonic.
#[test]
fn nfs_reader_cannot_settle() {
    let config = Config {
        readers: 1,
        server_crashes: 1,
        crashes: 1,
        hangs: 2,
        reader_cannot_settle: true,
        ..NFS
    };
    check_symmetric(
        "nfs_reader_cannot_settle",
        config,
        &[READER_SAW_ONLY_DURABLE],
        &[READER_DROPPED_VERSION],
    );
}

/// Lustre 2.16+: fsync does nothing, settle does the work.
#[test]
fn void_sync_with_settle() {
    let config = Config { void_sync: true, readers: 1, server_crashes: 2, ..L8 };
    check_symmetric(
        "void_sync_with_settle",
        config,
        &[],
        &[TWO_SERVER_CRASHES, READER_WALKED_DOWN, RECENT_REGRESSED],
    );
}

/// The base-token check fires on a real fork (settle off), and isn't a false
/// corruption.
#[test]
fn corruption_is_reachable() {
    let config = Config {
        nfs: true,
        settle: false,
        writers: 3,
        server_crashes: 1,
        hangs: 1,
        ..L8
    };
    check_symmetric(
        "corruption_is_reachable",
        config,
        &[LINEAR_HISTORY],
        &[CORRUPTION_REPORTED, MISMATCH_RESTARTED],
    );
}

// ── L8.2: stale client caches, settle errors, per-directory journals ────────

/// B1: a second read served by file handle after a crash lost the link; the
/// listing doesn't show it.
#[test]
fn stale_positive_second_read() {
    let config = Config { server_crashes: 1, stale_pos: 1, ..L8 };
    check(
        "stale_positive_second_read",
        model(config),
        &[],
        &[STALE_POS_USED, LIST_CHECK_FAILED, WALKED_DOWN],
    );
}

#[test]
fn nfs_stale_positive_second_read() {
    let config = Config { server_crashes: 1, crashes: 1, hangs: 1, stale_pos: 1, ..NFS };
    check(
        "nfs_stale_positive_second_read",
        model(config),
        &[],
        &[STALE_POS_USED, LIST_CHECK_FAILED, RETRANSMITTED],
    );
}

#[test]
fn reader_stale_positive_second_read() {
    let config = Config {
        writers: 1,
        readers: 1,
        server_crashes: 1,
        crashes: 1,
        stale_pos: 1,
        ..L8
    };
    check(
        "reader_stale_positive_second_read",
        model(config),
        &[],
        &[STALE_POS_USED, LIST_CHECK_FAILED, READER_WALKED_DOWN],
    );
}

/// Stale negatives in the probe: the writer's `link` gets `EEXIST`.
#[test]
fn stale_negative_probe() {
    let config = Config { server_crashes: 2, stale_neg: 2, ..L8 };
    check_symmetric("stale_negative_probe", config, &[], &[STALE_NEG_USED, LOST_RACE]);
}

/// c4: a stale "absent" for a number this update linked at; the listing
/// after the settle shows the late link.
#[test]
fn stale_negative_linked_number() {
    let config = Config {
        abandons: 1,
        server_crashes: 1,
        stale_neg: 1,
        stale_neg_all: true,
        ..L8
    };
    check_symmetric(
        "stale_negative_linked_number",
        config,
        &[],
        &[STALE_NEG_USED, LINKED_NUMBER_LISTED, OWN_CHANGE_FOUND],
    );
}

/// A reader whose settle fails confirms without it: the documented limit.
#[test]
fn nfs_reader_settle_error() {
    let config = Config {
        readers: 1,
        server_crashes: 1,
        crashes: 1,
        hangs: 2,
        settle_errors: 1,
        ..NFS
    };
    check_symmetric(
        "nfs_reader_settle_error",
        config,
        &[READER_SAW_ONLY_DURABLE],
        &[READER_CONFIRMED_WITHOUT_SETTLE, READER_DROPPED_VERSION],
    );
}

#[test]
fn settle_errors() {
    let config = Config { readers: 1, server_crashes: 1, settle_errors: 2, ..L8 };
    check_symmetric(
        "settle_errors",
        config,
        &[],
        &[SETTLE_ERROR_USED, READER_CONFIRMED_WITHOUT_SETTLE],
    );
}

#[test]
fn nfs_writer_settle_errors() {
    let config =
        Config { server_crashes: 1, crashes: 1, hangs: 2, settle_errors: 2, ..NFS };
    check("nfs_writer_settle_errors", model(config), &[], &[SETTLE_ERROR_USED]);
}

/// A per-directory journal needs every directory of the chain settled.
#[test]
fn nfs_per_directory_settle_chain() {
    let config = Config {
        perdir: true,
        settle_chain: true,
        attempts: 2,
        server_crashes: 1,
        crashes: 1,
        hangs: 1,
        ..NFS
    };
    check_symmetric("nfs_per_directory_settle_chain", config, &[], &[BUCKET_CREATED]);
}

/// L8.2 relies on A13 server-wide: with a per-directory journal (knfsd on
/// btrfs-like servers) settling the bucket doesn't make the bucket durable.
#[test]
#[ignore = "counterexample: acked_is_durable"]
fn counterexample_per_directory_journal() {
    let config = Config {
        perdir: true,
        writers: 1,
        attempts: 2,
        lost_replies: 1,
        server_crashes: 1,
        ..NFS
    };
    check(
        "counterexample_per_directory_journal",
        model(config),
        &[ACKED_IS_DURABLE, RECENT_NAMES_A_ROOT],
        &[],
    );
}

// ── L8 as first written: X1 and X2 ──────────────────────────────────────────

/// X1: a link with an unknown outcome lands late, the other writer builds on
/// it and publishes `recent` above it: a retry that only probes from
/// `recent` commits the change again.
#[test]
fn sabotage_skip_linked_numbers() {
    let config =
        Config { abandons: 1, server_crashes: 1, skip_linked_numbers: true, ..L8 };
    check("sabotage_skip_linked_numbers", model(config), &[NO_DOUBLE_COMMIT], &[]);
}

#[test]
fn unknown_link_below_recent() {
    let config = Config { abandons: 1, server_crashes: 1, ..L8 };
    check(
        "unknown_link_below_recent",
        model(config),
        &[],
        &[ABANDONED_OP_LANDED, OWN_CHANGE_FOUND, OUTCOME_UNKNOWN_REPORTED],
    );
}

/// X2: a probe reads an unsynced root at n, a server crash loses it and a
/// different root lands there; the root at n + 1 built on that one doesn't
/// match the base token the probe remembered: corruption, though the history
/// is linear.
#[test]
fn sabotage_mismatch_is_corruption() {
    let config =
        Config { writers: 3, server_crashes: 1, mismatch_is_corruption: true, ..L8 };
    check_symmetric(
        "sabotage_mismatch_is_corruption",
        config,
        &[NO_FALSE_CORRUPTION],
        &[],
    );
}

#[test]
fn probe_across_server_crash() {
    let config = Config { writers: 3, server_crashes: 1, ..L8 };
    check_symmetric("probe_across_server_crash", config, &[], &[MISMATCH_RESTARTED]);
}

#[test]
fn two_updates_each_two_server_crashes() {
    let config = Config { attempts: 2, server_crashes: 2, ..L8 };
    check_symmetric(
        "two_updates_each_two_server_crashes",
        config,
        &[],
        &[MISMATCH_RESTARTED, TWO_SERVER_CRASHES],
    );
}

// ── sabotage: each must break a property ────────────────────────────────────

/// f8: an NFS server's fsync does nothing, so without settle a confirm can
/// pass on a link the server hasn't committed, and a server crash forks the
/// history.
#[test]
fn sabotage_nfs_no_settle() {
    let config = Config {
        nfs: true,
        settle: false,
        server_crashes: 1,
        crashes: 1,
        hangs: 2,
        ..L8
    };
    check("sabotage_nfs_no_settle", model(config), &[LINEAR_HISTORY], &[]);
}

#[test]
fn sabotage_void_sync_no_settle() {
    let config = Config { void_sync: true, settle: false, server_crashes: 1, ..L8 };
    check(
        "sabotage_void_sync_no_settle",
        model(config),
        &[LINEAR_HISTORY, ACKED_IS_DURABLE, RECENT_NAMES_A_ROOT],
        &[],
    );
}

/// h1: a reader that trusts `recent` misses a root an abandoned link landed.
#[test]
fn sabotage_reader_no_probe() {
    let config =
        Config { writers: 1, readers: 1, abandons: 1, reader_no_probe: true, ..L8 };
    check("sabotage_reader_no_probe", model(config), &[READER_SEES_ACKED], &[]);
}

/// p5: after a failed confirm the reader takes `recent`'s root instead of
/// walking down.
#[test]
fn sabotage_reader_falls_to_recent() {
    let config = Config {
        writers: 1,
        readers: 1,
        attempts: 2,
        server_crashes: 2,
        reader_falls_to_recent: true,
        ..L8
    };
    check_symmetric(
        "sabotage_reader_falls_to_recent",
        config,
        &[READER_SEES_ACKED, READER_MONOTONIC],
        &[],
    );
}

#[test]
fn sabotage_confirm_one_read() {
    let config = Config { server_crashes: 1, confirm_one_read: true, ..L8 };
    check(
        "sabotage_confirm_one_read",
        model(config),
        &[LINEAR_HISTORY, ACKED_IS_DURABLE, RECENT_NAMES_A_ROOT],
        &[],
    );
}

/// q3a: a creator's `rename` of the first `recent` overwrites a newer one.
#[test]
fn sabotage_creation_renames_recent() {
    let config = Config { writers: 1, creators: 1, creation_renames_recent: true, ..L8 };
    check(
        "sabotage_creation_renames_recent",
        model(config),
        &[CREATION_KEEPS_RECENT],
        &[],
    );
}

/// C1: "not committed" after an `EIO` link that landed.
#[test]
fn sabotage_not_committed_on_eio() {
    let config = Config { writers: 1, abandons: 2, no_c1_rule: true, ..L8 };
    check("sabotage_not_committed_on_eio", model(config), &[VERDICT_SOUND], &[]);
}

/// Without the base-token check a reader walks into a root a crash replaced.
#[test]
fn sabotage_no_base_token_check() {
    let config =
        Config { readers: 1, server_crashes: 2, no_base_token_check: true, ..L8 };
    check_symmetric(
        "sabotage_no_base_token_check",
        config,
        &[READER_SAW_ONLY_DURABLE],
        &[],
    );
}

/// B1 without the list-check: a writer builds on a root a crash removed.
#[test]
fn sabotage_no_list_check() {
    let config = Config { server_crashes: 1, stale_pos: 1, no_list_check: true, ..L8 };
    check("sabotage_no_list_check", model(config), &[LINEAR_HISTORY], &[]);
}

#[test]
fn sabotage_no_list_check_nfs() {
    let config = Config {
        server_crashes: 1,
        crashes: 1,
        hangs: 1,
        stale_pos: 1,
        no_list_check: true,
        ..NFS
    };
    check("sabotage_no_list_check_nfs", model(config), &[LINEAR_HISTORY], &[]);
}

#[test]
fn sabotage_no_list_check_reader() {
    let config = Config {
        writers: 1,
        readers: 1,
        server_crashes: 1,
        crashes: 1,
        stale_pos: 1,
        no_list_check: true,
        ..L8
    };
    check(
        "sabotage_no_list_check_reader",
        model(config),
        &[READER_SAW_ONLY_DURABLE],
        &[],
    );
}

/// c4: step 1 trusts a stale "absent" and commits the change again.
#[test]
fn sabotage_no_linked_list_check() {
    let config = Config {
        abandons: 1,
        server_crashes: 1,
        stale_neg: 1,
        stale_neg_all: true,
        no_linked_list_check: true,
        ..L8
    };
    check_symmetric("sabotage_no_linked_list_check", config, &[NO_DOUBLE_COMMIT], &[]);
}

/// e1: writers build on the probe's top without confirming it.
#[test]
fn sabotage_no_top_confirm() {
    let config = Config { server_crashes: 1, no_top_confirm: true, ..L8 };
    check("sabotage_no_top_confirm", model(config), &[LINEAR_HISTORY], &[]);
}

/// d6: a token that isn't fresh per link attempt lets a root match the base
/// token of a different root at the same number.
#[test]
fn sabotage_fixed_token() {
    let config = Config { server_crashes: 2, fixed_token: true, ..L8 };
    check("sabotage_fixed_token", model(config), &[LINEAR_HISTORY], &[]);
}

// ── tiers ───────────────────────────────────────────────────────────────────

fn tier(name: &str, config: Config, violated: &[&str]) {
    check_symmetric(name, config, violated, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_w4() {
    tier("w4", Config { readers: 1, abandons: 1, server_crashes: 1, ..L8 }, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_w5() {
    tier("w5", Config { readers: 1, abandons: 1, server_crashes: 2, ..L8 }, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_g10() {
    let config =
        Config { nfs: true, readers: 1, server_crashes: 2, abandons: 1, hangs: 1, ..L8 };
    tier("g10", config, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_n4() {
    tier("n4", Config { abandons: 2, server_crashes: 2, ..L8 }, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_n10() {
    tier("n10", Config { attempts: 2, abandons: 1, server_crashes: 1, ..L8 }, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_p15() {
    let config = Config {
        writers: 1,
        readers: 1,
        attempts: 2,
        abandons: 2,
        server_crashes: 2,
        ..L8
    };
    tier("p15", config, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_p6() {
    let config = Config {
        writers: 1,
        readers: 1,
        attempts: 2,
        abandons: 2,
        server_crashes: 2,
        server_commits: 1,
        ..L8
    };
    tier("p6", config, &[]);
}

/// Every default-mode fault but delays and stale reads.
#[test]
#[ignore = "tier"]
fn tier_all_faults_but_stale_and_delays() {
    let config = Config {
        readers: 1,
        server_crashes: 1,
        abandons: 1,
        crashes: 1,
        lost_replies: 1,
        server_commits: 1,
        ..L8
    };
    tier("all_faults_but_stale_and_delays", config, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_creators_writer_stale() {
    let config = Config {
        writers: 1,
        creators: 2,
        stale: 1,
        server_crashes: 1,
        crashes: 1,
        abandons: 1,
        ..L8
    };
    tier("creators_writer_stale", config, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_nfs_two_writers_reader() {
    let config = Config {
        nfs: true,
        readers: 1,
        server_crashes: 1,
        crashes: 1,
        hangs: 2,
        abandons: 1,
        lost_replies: 1,
        server_commits: 1,
        ..L8
    };
    tier("nfs_two_writers_reader", config, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_stale_caches() {
    let config = Config {
        readers: 1,
        server_crashes: 1,
        abandons: 1,
        stale_pos: 1,
        stale_neg: 1,
        ..L8
    };
    tier("stale_caches", config, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_nfs_stale_positive() {
    let config = Config {
        nfs: true,
        readers: 1,
        server_crashes: 2,
        abandons: 1,
        hangs: 1,
        stale_pos: 1,
        ..L8
    };
    tier("nfs_stale_positive", config, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_stale_negative_everywhere() {
    let config = Config {
        abandons: 1,
        server_crashes: 2,
        stale_pos: 1,
        stale_neg: 1,
        stale_neg_all: true,
        ..L8
    };
    tier("stale_negative_everywhere", config, &[]);
}

#[test]
#[ignore = "tier"]
fn tier_stale_recent_and_caches() {
    let config = Config {
        readers: 1,
        server_crashes: 1,
        abandons: 1,
        stale: 1,
        stale_pos: 1,
        stale_neg: 1,
        ..L8
    };
    tier("stale_recent_and_caches", config, &[]);
}

// ── large ───────────────────────────────────────────────────────────────────

const LARGE_METRICS: &[&str] = &[
    LOST_REPLY_COMMITTED,
    ABANDONED_OP_LANDED,
    SERVER_COMMIT_PREFIX,
    OUTCOME_UNKNOWN_REPORTED,
    OWN_CHANGE_FOUND,
    DEAD_OP_LANDED,
    WALKED_DOWN,
    READER_WALKED_DOWN,
    READER_STOPPED_AT_MISMATCH,
    STALE_POS_USED,
    STALE_NEG_USED,
    LIST_CHECK_FAILED,
];

/// Two writers and a reader with one of every default-mode fault but stale
/// `recent` reads (with the stale client caches they don't fit in 15 min).
#[test]
#[ignore = "large"]
fn large() {
    let config = Config {
        readers: 1,
        server_crashes: 1,
        abandons: 1,
        stale_pos: 1,
        stale_neg: 1,
        delays: 1,
        crashes: 1,
        lost_replies: 1,
        server_commits: 1,
        ..L8
    };
    check_symmetric("large", config, &[], LARGE_METRICS);
}

/// [`large`] on an NFS server, with two hangs.
#[test]
#[ignore = "large"]
fn large_nfs() {
    let config = Config {
        nfs: true,
        readers: 1,
        server_crashes: 1,
        abandons: 1,
        stale_pos: 1,
        stale_neg: 1,
        delays: 1,
        crashes: 1,
        lost_replies: 1,
        server_commits: 1,
        hangs: 2,
        ..L8
    };
    let mut metrics = LARGE_METRICS.to_vec();
    metrics.push(RETRANSMITTED);
    check_symmetric("large_nfs", config, &[], &metrics);
}
