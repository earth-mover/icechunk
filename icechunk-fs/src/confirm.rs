//! [`confirm`]: a read that answers only what survives an OS crash or power loss.

use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{self, Read as _},
    os::unix::fs::{DirEntryExt as _, MetadataExt as _},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use bytes::Bytes;
use icechunk_storage::{
    Confirmed, Confirmer, StorageError, StorageErrorKind, StorageResult, other_error,
};

use crate::{
    hooks::{Hooks, Point, Sabotage},
    nudge::{nudge_ancestors, read_or_nudge},
    storage::{io_error, is_missing, write_error},
    trace::{Step, traced},
    write::{close_checked, fsync_dir_or_fail, is_unsupported_dir_sync, settle},
};

/// What one read of a file found: its bytes and its inode number.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    bytes: Bytes,
    ino: u64,
}

/// Confirms `path`, under `root`. With `fsync`: nudge, read (bytes and inode),
/// fsync the file and every directory up to `root`, settle the file's directory,
/// nudge, read again, and list the directory. `Present` only if both reads found
/// the same bytes and inode, and the listing has the name with that inode.
///
/// - Missing at a read or from the listing: `Absent`. A different read or inode,
///   or `ESTALE`: `Changed`.
/// - A directory fsync the filesystem refuses: `DirectoryFsyncUnsupported`.
/// - A reader that can't settle (`EACCES`, `EPERM`, `EROFS`, `ENOSPC`, `EDQUOT`)
///   confirms without it, with a warning once per process. Writers fail.
///
/// Without `fsync`: one read, nudged and repeated if it finds nothing. A writer's
/// confirm that answers `Present` reaches [`Point::Confirmed`] before it returns.
pub(crate) fn confirm(
    root: &Path,
    path: &Path,
    who: Confirmer,
    fsync: bool,
    hooks: &Hooks,
) -> StorageResult<Confirmed> {
    let confirmed = if fsync {
        confirm_durable(root, path, who, hooks)?
    } else {
        match read_or_nudge(root, path, || read(path, false)) {
            Ok(seen) => Confirmed::Present(seen.bytes),
            Err(err) if is_missing(&err) => Confirmed::Absent,
            Err(err) if is_stale(&err) => Confirmed::Changed,
            Err(err) => return Err(io_error(err)),
        }
    };
    if who == Confirmer::Writer && matches!(confirmed, Confirmed::Present(_)) {
        hooks.at(Point::Confirmed, root, path);
    }
    Ok(confirmed)
}

/// [`confirm`] with `fsync`.
fn confirm_durable(
    root: &Path,
    path: &Path,
    who: Confirmer,
    hooks: &Hooks,
) -> StorageResult<Confirmed> {
    let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(other_error(format!("can't confirm {}", path.display())));
    };
    nudge_ancestors(root, path);
    let first = match read(path, true) {
        Ok(seen) => seen,
        Err(err) => return answer(err),
    };
    sync_dirs(root, path)?;
    if hooks.sabotage_on(Sabotage::SkipSettle) {
        hooks.applied(Sabotage::SkipSettle);
    } else {
        match settle(dir) {
            Ok(()) => {}
            Err(err) if who == Confirmer::Reader && cant_settle(&err) => {
                warn_cant_settle(dir, &err);
            }
            Err(err) => return Err(write_error(err)),
        }
    }
    if hooks.sabotage_on(Sabotage::SkipSecondRead) {
        hooks.applied(Sabotage::SkipSecondRead);
    } else {
        nudge_ancestors(root, path);
        let second = match read(path, false) {
            Ok(seen) => seen,
            Err(err) => return answer(err),
        };
        if second != first {
            return Ok(Confirmed::Changed);
        }
    }
    if hooks.sabotage_on(Sabotage::SkipListCheck) {
        hooks.applied(Sabotage::SkipListCheck);
        return Ok(Confirmed::Present(first.bytes));
    }
    match listed_inode(dir, name) {
        Ok(Some(ino)) if ino == first.ino => Ok(Confirmed::Present(first.bytes)),
        Ok(Some(_)) => Ok(Confirmed::Changed),
        Ok(None) => Ok(Confirmed::Absent),
        Err(err) => answer(err),
    }
}

/// The answer to a failed read or listing.
fn answer(err: io::Error) -> StorageResult<Confirmed> {
    if is_missing(&err) {
        Ok(Confirmed::Absent)
    } else if is_stale(&err) {
        Ok(Confirmed::Changed)
    } else {
        Err(io_error(err))
    }
}

/// The file was replaced or removed since this client looked its name up.
fn is_stale(err: &io::Error) -> bool {
    err.raw_os_error() == Some(libc::ESTALE)
}

/// Reads all of `path` through a new file descriptor, and its inode number from
/// that descriptor. With `sync`, fsyncs the file through it (opened read-only).
fn read(path: &Path, sync: bool) -> io::Result<Seen> {
    let (file, seen) = traced(Step::Read, path, || {
        let mut file = File::open(path)?;
        let ino = file.metadata()?.ino();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok((file, Seen { bytes: bytes.into(), ino }))
    })?;
    if sync {
        traced(Step::SyncFile, path, || file.sync_all())?;
    }
    close_checked(file)?;
    Ok(seen)
}

/// fsyncs every directory from `path`'s parent up to and including `root`.
fn sync_dirs(root: &Path, path: &Path) -> StorageResult<()> {
    path.ancestors().skip(1).take_while(|dir| dir.starts_with(root)).try_for_each(|dir| {
        fsync_dir_or_fail(dir).map_err(|err| {
            if is_unsupported_dir_sync(&err) {
                StorageError::capture(StorageErrorKind::DirectoryFsyncUnsupported)
            } else {
                write_error(err)
            }
        })
    })
}

/// The inode number of `name` in a fresh listing of `dir`, if it is there.
fn listed_inode(dir: &Path, name: &OsStr) -> io::Result<Option<u64>> {
    traced(Step::List, dir, || {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            if entry.file_name() == name {
                return Ok(Some(entry.ino()));
            }
        }
        Ok(None)
    })
}

/// A reader can't create a file in the directory: no write permission, a read-only
/// mount, or no space or quota left.
fn cant_settle(err: &io::Error) -> bool {
    err.raw_os_error().is_some_and(|code| {
        [libc::EACCES, libc::EPERM, libc::EROFS, libc::ENOSPC, libc::EDQUOT]
            .contains(&code)
    })
}

fn warn_cant_settle(dir: &Path, err: &io::Error) {
    static WARNED: AtomicBool = AtomicBool::new(false);
    if !WARNED.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            dir = %dir.display(),
            error = %err,
            "Can't create a file in the repository to confirm what it reads; \
             reading without that step, so a version a server crash removes may be seen"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::trace::{self, take};

    use Step::{List, Nudge, Read, Settle, SyncDir, SyncFile};

    const BYTES: &[u8] = b"root";

    /// A tempdir holding `a/b/obj`, removed with the actions installed under it.
    struct Fixture {
        dir: tempfile::TempDir,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            fs::create_dir_all(dir.path().join("a/b")).unwrap();
            fs::write(dir.path().join("a/b/obj"), BYTES).unwrap();
            Self { dir }
        }

        fn root(&self) -> &Path {
            self.dir.path()
        }

        fn obj(&self) -> PathBuf {
            self.root().join("a/b/obj")
        }

        fn confirm(&self, who: Confirmer) -> StorageResult<Confirmed> {
            confirm(self.root(), &self.obj(), who, true, &Hooks::default())
        }

        fn steps(&self) -> Vec<(Step, PathBuf)> {
            take(self.root())
        }

        fn at(&self, steps: &[(Step, &str)]) -> Vec<(Step, PathBuf)> {
            steps.iter().map(|(step, rel)| (*step, self.root().join(rel))).collect()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            trace::clear(self.root());
        }
    }

    /// Replaces `path` with a new file of the same bytes: same name, new inode.
    fn replace(path: &Path) -> io::Result<()> {
        let other = path.with_extension("new");
        fs::write(&other, BYTES)?;
        fs::rename(other, path)
    }

    fn present() -> Confirmed {
        Confirmed::Present(Bytes::from_static(BYTES))
    }

    #[test]
    fn confirm_steps_in_order() {
        let fx = Fixture::new();
        for who in [Confirmer::Reader, Confirmer::Writer] {
            assert_eq!(fx.confirm(who).unwrap(), present());
            assert_eq!(
                fx.steps(),
                fx.at(&[
                    (Nudge, "a/b/obj"),
                    (Read, "a/b/obj"),
                    (SyncFile, "a/b/obj"),
                    (SyncDir, "a/b"),
                    (SyncDir, "a"),
                    (SyncDir, ""),
                    (Settle, "a/b"),
                    (Nudge, "a/b/obj"),
                    (Read, "a/b/obj"),
                    (List, "a/b"),
                ])
            );
        }
        // the settle file is gone
        let names: Vec<_> = fs::read_dir(fx.root().join("a/b"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["obj"]);
    }

    #[test]
    fn a_missing_object_is_absent_after_a_nudge() {
        let fx = Fixture::new();
        for key in ["a/b/missing", "c/obj", "a/b/obj/below"] {
            let path = fx.root().join(key);
            let confirmed =
                confirm(fx.root(), &path, Confirmer::Writer, true, &Hooks::default());
            assert_eq!(confirmed.unwrap(), Confirmed::Absent, "{key}");
            assert_eq!(fx.steps(), fx.at(&[(Nudge, key)]), "{key}");
        }
    }

    #[test]
    fn without_fsync_one_read() {
        let fx = Fixture::new();
        let hooks = Hooks::default();
        for who in [Confirmer::Reader, Confirmer::Writer] {
            let confirmed = confirm(fx.root(), &fx.obj(), who, false, &hooks).unwrap();
            assert_eq!(confirmed, present());
            assert_eq!(fx.steps(), fx.at(&[(Read, "a/b/obj")]));
            let missing = fx.root().join("a/b/missing");
            let confirmed = confirm(fx.root(), &missing, who, false, &hooks).unwrap();
            assert_eq!(confirmed, Confirmed::Absent);
            assert_eq!(fx.steps(), fx.at(&[(Nudge, "a/b/missing")]));
        }
    }

    #[test]
    fn readers_that_cant_settle_confirm_without_it_and_writers_fail() {
        for errno in [libc::EACCES, libc::EPERM, libc::EROFS, libc::ENOSPC, libc::EDQUOT]
        {
            let fx = Fixture::new();
            trace::fail(Settle, fx.root(), errno);
            assert_eq!(fx.confirm(Confirmer::Reader).unwrap(), present(), "{errno}");
            assert_eq!(
                fx.steps(),
                fx.at(&[
                    (Nudge, "a/b/obj"),
                    (Read, "a/b/obj"),
                    (SyncFile, "a/b/obj"),
                    (SyncDir, "a/b"),
                    (SyncDir, "a"),
                    (SyncDir, ""),
                    (Nudge, "a/b/obj"),
                    (Read, "a/b/obj"),
                    (List, "a/b"),
                ]),
                "{errno}"
            );
            let err = fx.confirm(Confirmer::Writer).unwrap_err();
            assert!(
                matches!(&err.kind, StorageErrorKind::IOError(io) if io.raw_os_error() == Some(errno)),
                "{errno}: {err}"
            );
        }
    }

    #[test]
    fn other_settle_errors_fail_readers_too() {
        let fx = Fixture::new();
        trace::fail(Settle, fx.root(), libc::EIO);
        for who in [Confirmer::Reader, Confirmer::Writer] {
            let err = fx.confirm(who).unwrap_err();
            assert!(
                matches!(&err.kind, StorageErrorKind::IOError(io) if io.raw_os_error() == Some(libc::EIO)),
                "{who:?}: {err}"
            );
        }
    }

    #[test]
    fn a_refused_directory_fsync_is_unsupported() {
        for errno in [libc::EINVAL, libc::ENOSYS, libc::ENOTSUP] {
            let fx = Fixture::new();
            trace::fail(SyncDir, &fx.root().join("a"), errno);
            for who in [Confirmer::Reader, Confirmer::Writer] {
                let err = fx.confirm(who).unwrap_err();
                assert!(
                    matches!(err.kind, StorageErrorKind::DirectoryFsyncUnsupported),
                    "{errno} {who:?}: {err}"
                );
            }
        }
        let fx = Fixture::new();
        trace::fail(SyncDir, fx.root(), libc::EIO);
        let err = fx.confirm(Confirmer::Reader).unwrap_err();
        assert!(
            matches!(&err.kind, StorageErrorKind::IOError(io) if io.raw_os_error() == Some(libc::EIO)),
            "{err}"
        );
    }

    #[test]
    fn a_file_replaced_between_the_reads_is_changed() {
        let fx = Fixture::new();
        trace::before(Settle, fx.root(), {
            let obj = fx.obj();
            move |_| replace(&obj)
        });
        assert_eq!(fx.confirm(Confirmer::Writer).unwrap(), Confirmed::Changed);

        // the second read alone sees the other inode: the listing finds the first again
        let fx = Fixture::new();
        let aside = fx.root().join("a/aside");
        trace::before(Settle, fx.root(), {
            let (obj, aside) = (fx.obj(), aside.clone());
            move |_| {
                fs::hard_link(&obj, &aside)?;
                replace(&obj)
            }
        });
        trace::before(List, fx.root(), {
            let obj = fx.obj();
            move |_| fs::rename(&aside, &obj)
        });
        assert_eq!(fx.confirm(Confirmer::Writer).unwrap(), Confirmed::Changed);

        let fx = Fixture::new();
        trace::before(Settle, fx.root(), {
            let obj = fx.obj();
            move |_| fs::write(&obj, b"other")
        });
        assert_eq!(fx.confirm(Confirmer::Writer).unwrap(), Confirmed::Changed);

        let fx = Fixture::new();
        trace::before(Settle, fx.root(), {
            let obj = fx.obj();
            move |_| fs::remove_file(&obj)
        });
        assert_eq!(fx.confirm(Confirmer::Writer).unwrap(), Confirmed::Absent);
    }

    /// The second read may succeed through a cached file handle on NFS or a FID on
    /// Lustre after the name is gone; only the listing shows it.
    #[test]
    fn the_listing_decides_after_both_reads() {
        let fx = Fixture::new();
        trace::before(List, fx.root(), {
            let obj = fx.obj();
            move |_| fs::rename(&obj, obj.with_extension("away"))
        });
        assert_eq!(fx.confirm(Confirmer::Writer).unwrap(), Confirmed::Absent);

        let fx = Fixture::new();
        trace::before(List, fx.root(), {
            let obj = fx.obj();
            move |_| replace(&obj)
        });
        assert_eq!(fx.confirm(Confirmer::Reader).unwrap(), Confirmed::Changed);
    }

    #[test]
    fn a_stale_file_handle_is_changed() {
        let fx = Fixture::new();
        trace::fail(Read, fx.root(), libc::ESTALE);
        for fsync in [true, false] {
            let confirmed = confirm(
                fx.root(),
                &fx.obj(),
                Confirmer::Writer,
                fsync,
                &Hooks::default(),
            );
            assert_eq!(confirmed.unwrap(), Confirmed::Changed, "{fsync}");
        }
    }

    #[test]
    fn read_errors_are_errors() {
        let fx = Fixture::new();
        trace::fail(SyncFile, fx.root(), libc::EIO);
        let err = fx.confirm(Confirmer::Writer).unwrap_err();
        assert!(matches!(err.kind, StorageErrorKind::IOError(_)), "{err}");
        let err = confirm(
            fx.root(),
            &fx.root().join("a"),
            Confirmer::Reader,
            true,
            &Hooks::default(),
        )
        .unwrap_err();
        assert!(matches!(err.kind, StorageErrorKind::IOError(_)), "{err}");
    }

    #[cfg(feature = "fault-injection")]
    mod sabotaged {
        use std::sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        };

        use super::*;
        use crate::hooks::ProtocolHooks;

        #[derive(Debug)]
        struct Sabotaging {
            sabotage: Sabotage,
            applied: AtomicU64,
        }

        impl ProtocolHooks for Sabotaging {
            fn at(&self, _point: Point, _key: &str) {}

            fn sabotage(&self) -> Option<Sabotage> {
                Some(self.sabotage)
            }

            fn applied(&self, sabotage: Sabotage) {
                assert_eq!(sabotage, self.sabotage);
                self.applied.fetch_add(1, Ordering::Relaxed);
            }
        }

        fn sabotaged(fx: &Fixture, sabotage: Sabotage) -> (Confirmed, u64) {
            let hooks = Arc::new(Sabotaging { sabotage, applied: AtomicU64::new(0) });
            let confirmed = confirm(
                fx.root(),
                &fx.obj(),
                Confirmer::Writer,
                true,
                &Hooks::new(Arc::clone(&hooks) as Arc<dyn ProtocolHooks>),
            )
            .unwrap();
            (confirmed, hooks.applied.load(Ordering::Relaxed))
        }

        #[test]
        fn each_sabotage_skips_its_step() {
            let all = [
                (Nudge, "a/b/obj"),
                (Read, "a/b/obj"),
                (SyncFile, "a/b/obj"),
                (SyncDir, "a/b"),
                (SyncDir, "a"),
                (SyncDir, ""),
                (Settle, "a/b"),
                (Nudge, "a/b/obj"),
                (Read, "a/b/obj"),
                (List, "a/b"),
            ];
            for (sabotage, skipped) in [
                (Sabotage::SkipSettle, &[6][..]),
                (Sabotage::SkipSecondRead, &[7, 8]),
                (Sabotage::SkipListCheck, &[9]),
            ] {
                let fx = Fixture::new();
                assert_eq!(sabotaged(&fx, sabotage), (present(), 1), "{sabotage:?}");
                let expected: Vec<_> = all
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !skipped.contains(i))
                    .map(|(_, step)| *step)
                    .collect();
                assert_eq!(fx.steps(), fx.at(&expected), "{sabotage:?}");
            }
        }
    }
}
