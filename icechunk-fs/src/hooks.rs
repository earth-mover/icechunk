//! Test seams for the stress tool and its self-test: [`ProtocolHooks`]. Only the
//! `fault-injection` feature can install them; without it [`Hooks`] is a zero-sized
//! no-op.

use std::path::Path;
#[cfg(feature = "fault-injection")]
use std::{fmt, sync::Arc};

/// The steps of a write, and of a writer's confirm, at which [`ProtocolHooks::at`] is
/// called.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    not(feature = "fault-injection"),
    expect(unreachable_pub, reason = "exported with the fault-injection feature")
)]
pub enum Point {
    /// A create-only or atomic write's staging file is written; the next step
    /// places it.
    Staged,
    /// The object is in place (linked, renamed or created); the next step fsyncs the
    /// directories on its path.
    Placed,
    /// The directories on the object's path are fsynced; with `fsync` the write
    /// settles the directory and checks the object is there next, then returns.
    NamesSynced,
    /// A writer's confirm found the object present and durable; the writer acts on
    /// it next: acknowledges its own update, or builds on another's.
    Confirmed,
}

/// The ways an implementation could break its contract. The stress tool's
/// self-test turns each one on and checks that its oracle notices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    not(feature = "fault-injection"),
    expect(unreachable_pub, reason = "exported with the fault-injection feature")
)]
pub enum Sabotage {
    /// `Create` replaces an existing object (rename instead of link): lost updates.
    CreateOverwrites,
    /// `Create` answers `Updated` on `EEXIST` without comparing bytes.
    CreateIgnoresExisting,
    /// `Create` answers `NotOnLatestVersion` after its link succeeded.
    CreateReportsExists,
    /// The sweep ignores its cutoff: deletes staging files of writes in flight.
    SweepIgnoresCutoff,
    /// Listings include staging files.
    ListingShowsStaging,
    /// Writes and confirms skip the settle of the object's directory. Only an OS or
    /// storage-server hard reset can show it.
    SkipSettle,
    /// A confirm skips its second read and takes the first. Only a hard reset or a
    /// file replaced between the reads can show it.
    SkipSecondRead,
    /// A confirm skips the listing of the object's directory. Only a hard reset can
    /// show it: a read by file handle that finds a file whose name is gone.
    SkipListCheck,
}

/// Installed with `FilesystemStorage::with_protocol_hooks`.
#[cfg(feature = "fault-injection")]
pub trait ProtocolHooks: Send + Sync + fmt::Debug {
    /// Called on a blocking thread at `point` of the write to `key`, or of a
    /// writer's confirm of `key`. A test can block, pause or kill the process here.
    fn at(&self, point: Point, key: &str);

    /// The sabotage to apply, if any. Only the self-test turns one on.
    fn sabotage(&self) -> Option<Sabotage>;

    /// Called each time `sabotage` changed what the storage did.
    fn applied(&self, _sabotage: Sabotage) {}
}

/// The installed hooks, if any.
#[cfg(feature = "fault-injection")]
#[derive(Debug, Clone, Default)]
pub(crate) struct Hooks(Option<Arc<dyn ProtocolHooks>>);

/// Without the `fault-injection` feature nothing can be installed.
#[cfg(not(feature = "fault-injection"))]
#[derive(Debug, Clone, Default)]
pub(crate) struct Hooks(());

#[cfg(feature = "fault-injection")]
impl Hooks {
    pub(crate) fn new(hooks: Arc<dyn ProtocolHooks>) -> Self {
        Self(Some(hooks))
    }

    /// Calls the hooks at `point` of the write to `target`, under `root`.
    pub(crate) fn at(&self, point: Point, root: &Path, target: &Path) {
        if let Some(hooks) = &self.0 {
            let key = target.strip_prefix(root).unwrap_or(target);
            hooks.at(point, &key.to_string_lossy());
        }
    }

    /// Whether `sabotage` is on.
    pub(crate) fn sabotage_on(&self, sabotage: Sabotage) -> bool {
        self.0.as_ref().is_some_and(|hooks| hooks.sabotage() == Some(sabotage))
    }

    /// Reports that `sabotage` changed what the storage did.
    pub(crate) fn applied(&self, sabotage: Sabotage) {
        if let Some(hooks) = &self.0 {
            hooks.applied(sabotage);
        }
    }
}

#[cfg(not(feature = "fault-injection"))]
impl Hooks {
    #[inline]
    pub(crate) fn at(&self, _point: Point, _root: &Path, _target: &Path) {}

    #[inline]
    pub(crate) fn sabotage_on(&self, _sabotage: Sabotage) -> bool {
        false
    }

    #[inline]
    pub(crate) fn applied(&self, _sabotage: Sabotage) {}
}
