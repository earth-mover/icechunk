use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write as _},
    os::{fd::IntoRawFd as _, unix::fs::MetadataExt as _},
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
    time::SystemTime,
};

use crate::{
    hooks::{Hooks, Point, Sabotage},
    nudge::{nudge_ancestors, read_or_nudge},
    path::{settle_path, staging_path, time_path},
    read::read_all,
    storage::is_missing,
    trace::{Step, traced},
};

/// Closes `file` and returns the error from `close(2)`, which dropping a
/// `File` ignores. On NFS, write errors such as running out of space or quota
/// may only be reported at close.
pub(crate) fn close_checked(file: File) -> io::Result<()> {
    let fd = file.into_raw_fd();
    // SAFETY: `fd` came from `into_raw_fd`, so we own it and nothing else closes it.
    #[expect(unsafe_code)]
    let rc = unsafe { libc::close(fd) };
    // Never retry: after a failed close the fd is released on Linux and macOS,
    // and its number may already belong to another thread's file.
    if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

pub(crate) fn write_file(file: &mut File, bytes: &[u8], fsync: bool) -> io::Result<()> {
    file.write_all(bytes)?;
    if fsync { file.sync_all() } else { Ok(()) }
}

pub(crate) fn ensure_parent(target: &Path) -> io::Result<()> {
    target.parent().map_or(Ok(()), fs::create_dir_all)
}

/// Creates `path`, which must not exist, and writes `bytes` to it. On a
/// write error the file is removed. `AlreadyExists` can only come from the
/// create, before anything was written.
fn write_exclusive(path: &Path, bytes: &[u8], fsync: bool) -> io::Result<()> {
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    fill_or_remove(path, file, bytes, fsync, write_file)
}

/// Creates `path`, which nothing else uses because its name or its
/// directory's holds a new random id, and writes `bytes` to it. On a write
/// error the file is removed.
pub(crate) fn write_fresh(path: &Path, bytes: &[u8], fsync: bool) -> io::Result<()> {
    // No `O_EXCL`: on NFSv3 an exclusive create killed before the client's
    // follow-up SETATTR leaves a mode-000 file whose mtime is the client's
    // verifier, possibly years ahead, which the sweep's cutoff never reaches.
    let file = OpenOptions::new().write(true).create(true).truncate(true).open(path)?;
    fill_or_remove(path, file, bytes, fsync, write_file)
}

/// Writes and closes `file`, created at `path`; on any error removes `path`
/// if it is still `file`.
fn fill_or_remove(
    path: &Path,
    mut file: File,
    bytes: &[u8],
    fsync: bool,
    write: impl FnOnce(&mut File, &[u8], bool) -> io::Result<()>,
) -> io::Result<()> {
    let identity = file.metadata().ok().map(|meta| (meta.dev(), meta.ino()));
    let result = match write(&mut file, bytes, fsync) {
        Ok(()) => close_checked(file),
        Err(err) => Err(err),
    };
    // A concurrent retry of the same write may have renamed a complete object
    // over `path`, which must survive. If our identity is unknown, the file
    // stays behind: GC collects an orphan object as unreachable, and sweeps a
    // staging file.
    if result.is_err()
        && let Some(identity) = identity
        && fs::symlink_metadata(path)
            .is_ok_and(|meta| (meta.dev(), meta.ino()) == identity)
    {
        let _ = fs::remove_file(path);
    }
    result
}

/// Writes `bytes` to a new staging sibling of `target` and returns its path.
fn stage(target: &Path, bytes: &[u8], fsync: bool) -> io::Result<PathBuf> {
    let staging = staging_path(target);
    write_fresh(&staging, bytes, fsync)?;
    Ok(staging)
}

/// Writes `bytes` to a staging sibling of `target`, then renames it into place.
/// `target` is under `root`.
pub(crate) fn write_staged(
    root: &Path,
    target: &Path,
    bytes: &[u8],
    fsync: bool,
    hooks: &Hooks,
) -> io::Result<()> {
    ensure_parent(target)?;
    let staging = stage(target, bytes, fsync)?;
    hooks.at(Point::Staged, root, target);
    fs::rename(&staging, target).inspect_err(|_| {
        let _ = fs::remove_file(&staging);
    })?;
    hooks.at(Point::Placed, root, target);
    sync_written(root, target, fsync, hooks)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CreateOutcome {
    /// `target` holds the new content.
    Created,
    Exists,
}

/// Writes `bytes` to a staging sibling of `target`, then links it into place
/// if `target` doesn't exist. The staging file is always removed. `target` is
/// under `root`.
pub(crate) fn create_exclusive(
    root: &Path,
    target: &Path,
    bytes: &[u8],
    fsync: bool,
    hooks: &Hooks,
) -> io::Result<CreateOutcome> {
    ensure_parent(target)?;
    let staging = stage(target, bytes, fsync)?;
    hooks.at(Point::Staged, root, target);
    let linked = match fs::hard_link(&staging, target) {
        Err(err)
            if err.kind() == io::ErrorKind::AlreadyExists
                && hooks.sabotage_on(Sabotage::CreateOverwrites) =>
        {
            let renamed = fs::rename(&staging, target);
            if renamed.is_ok() {
                hooks.applied(Sabotage::CreateOverwrites);
            }
            renamed
        }
        linked => linked,
    };
    // The link alone decides the outcome; GC sweeps a staging file left behind.
    let _ = fs::remove_file(&staging);
    match linked {
        Ok(()) => {
            hooks.at(Point::Placed, root, target);
            sync_written(root, target, fsync, hooks)?;
            if hooks.sabotage_on(Sabotage::CreateReportsExists) {
                hooks.applied(Sabotage::CreateReportsExists);
                return Ok(CreateOutcome::Exists);
            }
            Ok(CreateOutcome::Created)
        }
        Err(err)
            if err.kind() == io::ErrorKind::AlreadyExists
                && hooks.sabotage_on(Sabotage::CreateIgnoresExisting) =>
        {
            if read_all(target).map_or(true, |current| current != bytes) {
                hooks.applied(Sabotage::CreateIgnoresExisting);
            }
            Ok(CreateOutcome::Created)
        }
        // An NFS retry of a `link` whose reply was lost reports `EEXIST`
        // although it succeeded. Identical content means the object is this
        // version either way. A winner this client can't see yet is nudged
        // into view once.
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            match read_or_nudge(root, target, || read_all(target)) {
                Ok(current) if current == bytes => {
                    hooks.at(Point::Placed, root, target);
                    sync_written(root, target, fsync, hooks)?;
                    Ok(CreateOutcome::Created)
                }
                Ok(_) => Ok(CreateOutcome::Exists),
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    Ok(CreateOutcome::Exists)
                }
                Err(err) => Err(err),
            }
        }
        Err(err) => Err(err),
    }
}

/// With `fsync`, a write's [`sync_ancestors`], then a [`settle`] of `target`'s
/// directory and a nudged `stat` of `target`. A `target` missing then was lost
/// after it was placed, by a metadata server's failover for example: an error
/// naming it.
fn sync_written(
    root: &Path,
    target: &Path,
    fsync: bool,
    hooks: &Hooks,
) -> io::Result<()> {
    sync_ancestors(root, target, fsync)?;
    hooks.at(Point::NamesSynced, root, target);
    if !fsync {
        return Ok(());
    }
    if hooks.sabotage_on(Sabotage::SkipSettle) {
        hooks.applied(Sabotage::SkipSettle);
    } else if let Some(dir) = target.parent() {
        settle(dir)?;
    }
    nudge_ancestors(root, target);
    match traced(Step::Stat, target, || fs::metadata(target)) {
        Ok(_) => Ok(()),
        Err(err) if is_missing(&err) => Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "{} is missing right after it was written: the write was lost; retry it",
                target.display()
            ),
        )),
        Err(err) => Err(err),
    }
}

/// Creates a new file in `dir`, fsyncs it (never only its data) and unlinks it.
/// The fsync is a synchronous operation of this process's own on `dir`'s
/// filesystem: an NFS server commits every earlier visible change with it, and a
/// Lustre MDS syncs. Creating the file also drops this client's cached listing of
/// `dir`. A file the unlink leaves behind is swept.
pub(crate) fn settle(dir: &Path) -> io::Result<()> {
    traced(Step::Settle, dir, || {
        let path = settle_path(dir);
        let written = write_fresh(&path, &[], true);
        if let Err(err) = fs::remove_file(&path)
            && !is_missing(&err)
        {
            tracing::debug!(path = %path.display(), error = %err, "Can't remove a settle file");
        }
        written
    })
}

/// fsyncs each directory from `target`'s parent up to and including `root`.
pub(crate) fn sync_ancestors(root: &Path, target: &Path, fsync: bool) -> io::Result<()> {
    if !fsync {
        return Ok(());
    }
    target
        .ancestors()
        .skip(1)
        .take_while(|dir| dir.starts_with(root))
        .try_for_each(fsync_dir)
}

/// Writes `bytes` directly to `target`, which must not exist. If it does,
/// falls back to [`write_staged`]. `target` is under `root`.
pub(crate) fn write_new(
    root: &Path,
    target: &Path,
    bytes: &[u8],
    fsync: bool,
    hooks: &Hooks,
) -> io::Result<()> {
    ensure_parent(target)?;
    match write_exclusive(target, bytes, fsync) {
        Ok(()) => {
            hooks.at(Point::Placed, root, target);
            sync_written(root, target, fsync, hooks)
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            write_staged(root, target, bytes, fsync, hooks)
        }
        Err(err) => Err(err),
    }
}

/// Creates `root` and its missing parents. With `fsync`, fsyncs `root` and every
/// ancestor up to `/`, whoever created them: writes sync only up to `root`, so a root
/// another process created and didn't sync could otherwise vanish in a crash. An
/// ancestor this process can't open is skipped.
pub(crate) fn create_root_durably(root: &Path, fsync: bool) -> io::Result<()> {
    fs::create_dir_all(root)?;
    if !fsync {
        return Ok(());
    }
    fsync_dir(root)?;
    root.ancestors().skip(1).try_for_each(|dir| match fsync_dir(dir) {
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
            tracing::debug!(dir = %dir.display(), error = %err, "Can't fsync a directory above the storage root");
            Ok(())
        }
        result => result,
    })
}

/// The mtime of a new file in `dir`, which is then removed. A file the unlink
/// leaves behind is swept.
pub(crate) fn server_time(dir: &Path) -> io::Result<SystemTime> {
    let path = time_path(dir);
    // no `O_EXCL`: an NFSv3 exclusive create stamps the client's verifier as mtime
    let file = traced(Step::Time, dir, || {
        OpenOptions::new().write(true).create(true).truncate(true).open(&path)
    })?;
    let modified = file.metadata().and_then(|meta| meta.modified());
    drop(file);
    if let Err(err) = fs::remove_file(&path)
        && !is_missing(&err)
    {
        tracing::debug!(path = %path.display(), error = %err, "Can't remove a time file");
    }
    modified
}

/// Fsyncs `dir`, making renames and links in it durable. Filesystems that
/// can't fsync a directory are tolerated.
pub(crate) fn fsync_dir(dir: &Path) -> io::Result<()> {
    tolerate_unsupported_dir_sync(fsync_dir_or_fail(dir))
}

/// [`fsync_dir`], failing where the filesystem can't fsync a directory, see
/// [`is_unsupported_dir_sync`].
pub(crate) fn fsync_dir_or_fail(dir: &Path) -> io::Result<()> {
    traced(Step::SyncDir, dir, || {
        let file = File::open(dir)?;
        file.sync_all()?;
        close_checked(file)
    })
}

/// How a filesystem refuses to fsync a directory.
pub(crate) fn is_unsupported_dir_sync(err: &io::Error) -> bool {
    err.raw_os_error().is_some_and(|code| {
        [libc::EINVAL, libc::ENOSYS, libc::ENOTSUP, libc::EOPNOTSUPP].contains(&code)
    })
}

/// Maps the errors of a filesystem that doesn't support fsyncing directories
/// to success, warning once per process.
fn tolerate_unsupported_dir_sync(result: io::Result<()>) -> io::Result<()> {
    static WARNED: AtomicBool = AtomicBool::new(false);
    match result {
        Err(err) if is_unsupported_dir_sync(&err) => {
            if !WARNED.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    error = %err,
                    "This filesystem doesn't support fsyncing directories; \
                     renames and links may not survive a power loss"
                );
            }
            Ok(())
        }
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fill_or_remove_removes_on_write_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x");
        let file = OpenOptions::new().write(true).create_new(true).open(&path).unwrap();

        let err = fill_or_remove(&path, file, b"0123456789", true, |file, bytes, _| {
            file.write_all(&bytes[..bytes.len() / 2])?;
            Err(io::Error::other("boom"))
        })
        .unwrap_err();

        assert_eq!(err.to_string(), "boom");
        assert!(!path.exists());
    }

    #[test]
    fn fill_or_remove_keeps_a_replaced_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x");
        let file = OpenOptions::new().write(true).create_new(true).open(&path).unwrap();
        let other = dir.path().join("other");
        fs::write(&other, b"complete").unwrap();
        fs::rename(&other, &path).unwrap();

        let err = fill_or_remove(&path, file, b"partial", false, |_, _, _| {
            Err(io::Error::other("boom"))
        })
        .unwrap_err();

        assert_eq!(err.to_string(), "boom");
        assert_eq!(fs::read(&path).unwrap(), b"complete");
    }

    #[test]
    fn write_exclusive_refuses_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x");
        write_exclusive(&path, b"first", false).unwrap();
        let err = write_exclusive(&path, b"second", false).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&path).unwrap(), b"first");
    }

    #[test]
    fn write_fresh_writes_exactly_the_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x");
        write_fresh(&path, b"first, longer", false).unwrap();
        write_fresh(&path, b"second", true).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"second");
    }

    #[test]
    fn write_new_falls_back_to_staged_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a/x");
        write_new(dir.path(), &path, b"first", false, &Hooks::default()).unwrap();
        write_new(dir.path(), &path, b"second", false, &Hooks::default()).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"second");
        assert_eq!(fs::read_dir(dir.path().join("a")).unwrap().count(), 1);
    }

    #[test]
    fn unsupported_dir_sync_is_tolerated() {
        for code in [libc::EINVAL, libc::ENOSYS, libc::ENOTSUP, libc::EOPNOTSUPP] {
            tolerate_unsupported_dir_sync(Err(io::Error::from_raw_os_error(code)))
                .unwrap();
        }
        let err =
            tolerate_unsupported_dir_sync(Err(io::Error::from_raw_os_error(libc::EIO)))
                .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EIO));
        tolerate_unsupported_dir_sync(Ok(())).unwrap();
    }

    #[test]
    fn create_exclusive_creates_once() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("a/repo");

        assert_eq!(
            create_exclusive(dir.path(), &target, b"first", true, &Hooks::default())
                .unwrap(),
            CreateOutcome::Created
        );
        assert_eq!(
            create_exclusive(dir.path(), &target, b"second", false, &Hooks::default())
                .unwrap(),
            CreateOutcome::Exists
        );
        assert_eq!(fs::read(&target).unwrap(), b"first");
        assert_eq!(fs::read_dir(dir.path().join("a")).unwrap().count(), 1);
    }

    #[test]
    fn create_exclusive_with_identical_content_is_created() {
        for fsync in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("repo");
            fs::write(&target, b"same").unwrap();

            let before = fs::metadata(&target).unwrap().ino();
            assert_eq!(
                create_exclusive(dir.path(), &target, b"same", fsync, &Hooks::default())
                    .unwrap(),
                CreateOutcome::Created
            );
            assert_eq!(fs::metadata(&target).unwrap().ino(), before);
            assert_eq!(fs::read(&target).unwrap(), b"same");
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        }
    }

    #[test]
    fn create_exclusive_with_different_content_exists() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("repo");
        fs::write(&target, b"theirs").unwrap();
        let before = fs::metadata(&target).unwrap().ino();

        assert_eq!(
            create_exclusive(dir.path(), &target, b"ours", true, &Hooks::default())
                .unwrap(),
            CreateOutcome::Exists
        );
        assert_eq!(fs::read(&target).unwrap(), b"theirs");
        assert_eq!(fs::metadata(&target).unwrap().ino(), before);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn create_exclusive_on_unreadable_target_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("repo");
        fs::create_dir_all(&target).unwrap();

        create_exclusive(dir.path(), &target, b"ours", false, &Hooks::default())
            .unwrap_err();
        assert!(target.is_dir());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn close_checked_closes_new_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = File::create(dir.path().join("x")).unwrap();
        close_checked(file).unwrap();
    }

    #[test]
    fn fsync_dir_syncs_directory() {
        let dir = tempfile::tempdir().unwrap();
        fsync_dir(dir.path()).unwrap();
    }

    mod durability {
        use icechunk_macros::tokio_test;
        use icechunk_storage::{
            PutCondition, Settings, Storage as _, StorageContext, StorageErrorKind,
            VersionedUpdateResult, WriteHint,
        };

        use super::*;
        use crate::{
            FilesystemStorage,
            trace::{self, Step},
        };

        /// The directories fsynced under `root`, in order, since the last take.
        fn dir_syncs(root: &Path) -> Vec<PathBuf> {
            trace::take_paths(Step::SyncDir, root)
        }

        /// `rel` under `root`; `""` is `root`.
        fn dirs(root: &Path, rel: &[&str]) -> Vec<PathBuf> {
            rel.iter().map(|rel| root.join(rel)).collect()
        }

        async fn put(
            st: &FilesystemStorage,
            key: &str,
            bytes: &'static [u8],
            hint: WriteHint,
        ) {
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            st.put_object(&ctx, key, bytes.into(), None, Vec::new(), hint).await.unwrap();
        }

        async fn create(
            st: &FilesystemStorage,
            key: &str,
            bytes: &'static [u8],
        ) -> VersionedUpdateResult {
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            st.put_object_conditional(
                &ctx,
                key,
                bytes.into(),
                None,
                Vec::new(),
                PutCondition::Create,
            )
            .await
            .unwrap()
        }

        fn created(result: &VersionedUpdateResult) -> bool {
            matches!(result, VersionedUpdateResult::Updated { .. })
        }

        #[tokio_test]
        async fn sync_ancestors_of_a_new_object_in_an_empty_root() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let st = FilesystemStorage::new(root).unwrap();
            put(&st, "x/y/z/obj", b"bytes", WriteHint::NewObject).await;
            assert_eq!(dir_syncs(root), dirs(root, &["x/y/z", "x/y", "x", ""]));
        }

        /// Another writer made the directories and may not have fsynced them.
        #[tokio_test]
        async fn sync_ancestors_of_a_new_object_in_existing_directories() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            fs::create_dir_all(root.join("x/y/z")).unwrap();
            let st = FilesystemStorage::new(root).unwrap();
            put(&st, "x/y/z/obj", b"bytes", WriteHint::NewObject).await;
            assert_eq!(dir_syncs(root), dirs(root, &["x/y/z", "x/y", "x", ""]));
        }

        #[tokio_test]
        async fn sync_ancestors_of_create_only_and_atomic_writes() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let st = FilesystemStorage::new(root).unwrap();
            let expected = dirs(root, &["a/b", "a", ""]);

            assert!(created(&create(&st, "a/b/obj", b"bytes").await));
            assert_eq!(dir_syncs(root), expected);
            // identical bytes: `EEXIST` from a retried link whose reply was lost
            assert!(created(&create(&st, "a/b/obj", b"bytes").await));
            assert_eq!(dir_syncs(root), expected);

            put(&st, "a/b/atomic", b"bytes", WriteHint::Atomic).await;
            assert_eq!(dir_syncs(root), expected);
            // a new-object write over an existing name falls back to a staged write
            put(&st, "a/b/atomic", b"other", WriteHint::NewObject).await;
            assert_eq!(dir_syncs(root), expected);
        }

        #[tokio_test]
        async fn writes_without_fsync_sync_and_settle_nothing() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let st = FilesystemStorage::new(root).unwrap().with_fsync(false);
            put(&st, "x/y/obj", b"bytes", WriteHint::NewObject).await;
            put(&st, "x/y/atomic", b"bytes", WriteHint::Atomic).await;
            assert!(created(&create(&st, "x/y/created", b"bytes").await));
            assert!(created(&create(&st, "x/y/created", b"bytes").await));
            assert_eq!(trace::take(root), []);
        }

        async fn try_put(
            st: &FilesystemStorage,
            key: &str,
            hint: WriteHint,
        ) -> icechunk_storage::StorageResult<()> {
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            st.put_object(&ctx, key, b"bytes".as_slice().into(), None, Vec::new(), hint)
                .await
        }

        #[tokio_test]
        async fn writes_settle_their_directory_and_check_the_object_after_syncing() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let st = FilesystemStorage::new(root).unwrap();
            let expected = |key: &str| {
                [
                    (Step::SyncDir, root.join("x/y")),
                    (Step::SyncDir, root.join("x")),
                    (Step::SyncDir, root.to_path_buf()),
                    (Step::Settle, root.join("x/y")),
                    (Step::Nudge, root.join(key)),
                    (Step::Stat, root.join(key)),
                ]
            };
            put(&st, "x/y/obj", b"bytes", WriteHint::NewObject).await;
            assert_eq!(trace::take(root), expected("x/y/obj"));
            put(&st, "x/y/obj", b"bytes", WriteHint::Atomic).await;
            assert_eq!(trace::take(root), expected("x/y/obj"));
            assert!(created(&create(&st, "x/y/created", b"bytes").await));
            assert_eq!(trace::take(root), expected("x/y/created"));
            // identical bytes: `EEXIST` from a retried link whose reply was lost
            assert!(created(&create(&st, "x/y/created", b"bytes").await));
            assert_eq!(trace::take(root), expected("x/y/created"));
            // another's object: nothing written, nothing settled
            assert!(!created(&create(&st, "x/y/created", b"other").await));
            assert_eq!(trace::take(root), []);
            let names: Vec<_> = fs::read_dir(root.join("x/y"))
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect();
            assert_eq!(names.len(), 2, "{names:?}");
        }

        #[tokio_test]
        async fn a_write_lost_before_its_check_fails_naming_the_object() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().to_path_buf();
            let st = FilesystemStorage::new(&root).unwrap();
            trace::before(Step::Stat, &root, |path| fs::remove_file(path));
            for hint in [WriteHint::NewObject, WriteHint::Atomic] {
                let err = try_put(&st, "x/obj", hint).await.unwrap_err();
                assert!(matches!(err.kind, StorageErrorKind::IOError(_)), "{err}");
                let message = err.to_string();
                assert!(
                    message.contains(&root.join("x/obj").display().to_string()),
                    "{message}"
                );
                assert!(message.contains("retry"), "{message}");
            }
            trace::clear(&root);
        }

        #[tokio_test]
        async fn writes_fail_when_they_cant_settle() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().to_path_buf();
            let st = FilesystemStorage::new(&root).unwrap();
            trace::fail(Step::Settle, &root, libc::EACCES);
            let err = try_put(&st, "x/obj", WriteHint::NewObject).await.unwrap_err();
            assert!(
                matches!(&err.kind, StorageErrorKind::IOError(io) if io.raw_os_error() == Some(libc::EACCES)),
                "{err}"
            );
            trace::clear(&root);
        }

        #[tokio_test]
        async fn writes_tolerate_a_refused_directory_fsync() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().to_path_buf();
            let st = FilesystemStorage::new(&root).unwrap();
            trace::fail(Step::SyncDir, &root, libc::EINVAL);
            try_put(&st, "x/obj", WriteHint::NewObject).await.unwrap();
            trace::clear(&root);
        }

        #[test]
        fn settle_leaves_nothing_behind() {
            let dir = tempfile::tempdir().unwrap();
            settle(dir.path()).unwrap();
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
            assert_eq!(
                trace::take(dir.path()),
                [(Step::Settle, dir.path().to_path_buf())]
            );
            let err = settle(&dir.path().join("missing")).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::NotFound);
        }

        #[test]
        fn server_time_is_a_new_files_mtime() {
            let dir = tempfile::tempdir().unwrap();
            let before = SystemTime::now() - std::time::Duration::from_secs(5);
            let time = server_time(dir.path()).unwrap();
            assert!(time >= before && time <= SystemTime::now(), "{time:?}");
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
            server_time(&dir.path().join("missing")).unwrap_err();
        }

        /// Another process may have created the root or its parents without syncing
        /// them: every existing ancestor is synced, up to `/`.
        #[tokio_test]
        async fn create_location_syncs_the_root_and_every_ancestor() {
            let dir = tempfile::tempdir().unwrap();
            let top = dir.path();
            fs::create_dir_all(top.join("a")).unwrap();
            let st = FilesystemStorage::new(&top.join("a/b/repo")).unwrap();
            st.create_location_if_needed().await.unwrap();
            assert!(top.join("a/b/repo").is_dir());
            assert_eq!(dir_syncs(top), dirs(top, &["a/b/repo", "a/b", "a", ""]));
            assert!(trace::recorded(Step::SyncDir, top.parent().unwrap()));

            // the root exists: still synced
            st.create_location_if_needed().await.unwrap();
            assert_eq!(dir_syncs(top), dirs(top, &["a/b/repo", "a/b", "a", ""]));

            let st =
                FilesystemStorage::new(&top.join("c/repo")).unwrap().with_fsync(false);
            st.create_location_if_needed().await.unwrap();
            assert!(top.join("c/repo").is_dir());
            assert_eq!(dir_syncs(top), Vec::<PathBuf>::new());
        }

        /// An ancestor this process can't open, such as `/` for some users, is
        /// skipped.
        #[tokio_test]
        async fn create_location_skips_ancestors_it_cant_open() {
            use std::os::unix::fs::PermissionsExt as _;

            let dir = tempfile::tempdir().unwrap();
            let top = dir.path();
            let locked = top.join("locked");
            fs::create_dir_all(&locked).unwrap();
            // write and search, no read: a directory can't be opened to fsync it
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o300)).unwrap();
            // root ignores permissions
            let unreadable = File::open(&locked).is_err();
            let st = FilesystemStorage::new(&locked.join("repo")).unwrap();
            let created = st.create_location_if_needed().await;
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
            created.unwrap();
            let expected = if unreadable {
                dirs(top, &["locked/repo", ""])
            } else {
                dirs(top, &["locked/repo", "locked", ""])
            };
            assert_eq!(dir_syncs(top), expected);
        }

        #[cfg(feature = "fault-injection")]
        mod sabotaged {
            use std::sync::Arc;

            use super::*;
            use crate::hooks::{Point, ProtocolHooks, Sabotage};

            #[derive(Debug)]
            struct Sabotaging(Sabotage);

            impl ProtocolHooks for Sabotaging {
                fn at(&self, _point: Point, _key: &str) {}

                fn sabotage(&self) -> Option<Sabotage> {
                    Some(self.0)
                }
            }

            fn storage(root: &Path, sabotage: Sabotage) -> FilesystemStorage {
                FilesystemStorage::new(root)
                    .unwrap()
                    .with_protocol_hooks(Arc::new(Sabotaging(sabotage)))
            }

            #[tokio_test]
            async fn skip_settle_settles_nothing() {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path();
                let st = storage(root, Sabotage::SkipSettle);
                put(&st, "x/y/obj", b"bytes", WriteHint::NewObject).await;
                put(&st, "x/y/atomic", b"bytes", WriteHint::Atomic).await;
                assert!(created(&create(&st, "x/y/created", b"bytes").await));
                assert!(created(&create(&st, "x/y/created", b"bytes").await));
                let steps = trace::take(root);
                assert!(steps.iter().all(|(step, _)| *step != Step::Settle), "{steps:?}");
                assert_eq!(
                    steps.iter().filter(|(step, _)| *step == Step::Stat).count(),
                    4,
                    "{steps:?}"
                );
            }
        }
    }
}
