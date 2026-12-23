//! Asks the client to refresh what it caches about a directory, see
//! "Filesystem Storage" in the storage guide
//! (`icechunk-python/docs/docs/guides/storage.md#filesystem-storage`). Never a
//! safety input: it only shortens how long a client can lag.

use std::{
    io, iter,
    path::{Component, Path, PathBuf},
};

use crate::{
    storage::is_missing,
    trace::{Step, traced},
};

/// Runs `read`; if it finds nothing, nudges `key_path`'s ancestors and runs it once more.
pub(crate) fn read_or_nudge<T>(
    root: &Path,
    key_path: &Path,
    mut read: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    match read() {
        Err(err) if is_missing(&err) => {
            nudge_ancestors(root, key_path);
            read()
        }
        other => other,
    }
}

/// Nudges `root` and each directory between it and `key_path`'s file, outermost first.
pub(crate) fn nudge_ancestors(root: &Path, key_path: &Path) {
    // a nudge never fails, and neither can a test make it
    let _ = traced(Step::Nudge, key_path, || {
        ancestors_to_nudge(root, key_path).iter().for_each(|dir| nudge(dir));
        Ok(())
    });
}

/// `root`, then each directory below it that holds `key_path`, outermost
/// first. Never above `root`: a `key_path` outside it, or a component that
/// isn't a plain name, ends the walk.
fn ancestors_to_nudge(root: &Path, key_path: &Path) -> Vec<PathBuf> {
    let below_root = key_path
        .parent()
        .and_then(|parent| parent.strip_prefix(root).ok())
        .map(Path::components)
        .into_iter()
        .flatten()
        .map_while(|component| match component {
            Component::Normal(name) => Some(name),
            _ => None,
        })
        .scan(root.to_path_buf(), |dir, name| {
            dir.push(name);
            Some(dir.clone())
        });
    iter::once(root.to_path_buf()).chain(below_root).collect()
}

/// Ignores every error, `ENOSYS` included.
#[cfg_attr(
    not(feature = "fault-injection"),
    expect(unreachable_pub, reason = "exported with the fault-injection feature")
)]
pub fn nudge(dir: &Path) {
    #[cfg(target_os = "linux")]
    let _ignored = force_sync_stat(dir);
    #[cfg(not(target_os = "linux"))]
    let _ = dir;
}

/// `statx(dir, AT_STATX_FORCE_SYNC)`, through `syscall`: glibc has a `statx`
/// wrapper only since 2.28, newer than the manylinux2014 baseline (2.17).
#[cfg(target_os = "linux")]
fn force_sync_stat(dir: &Path) -> io::Result<()> {
    use std::{ffi::CString, mem::MaybeUninit, os::unix::ffi::OsStrExt as _};

    let c_path = CString::new(dir.as_os_str().as_bytes())?;
    let mut buf = MaybeUninit::<libc::statx>::uninit();
    // SAFETY: `c_path` is NUL-terminated and outlives the call, and `buf` is
    // writable and large enough for the `statx` the kernel writes into it.
    #[expect(unsafe_code)]
    let rc = unsafe {
        libc::syscall(
            libc::SYS_statx,
            libc::c_long::from(libc::AT_FDCWD),
            c_path.as_ptr(),
            libc::c_long::from(libc::AT_STATX_FORCE_SYNC),
            // `c_uint`, as in the kernel's signature; `c_long` has no
            // `From<c_uint>` where it is 32 bits.
            libc::STATX_BASIC_STATS,
            buf.as_mut_ptr(),
        )
    };
    if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nudge_never_fails() {
        let dir = tempfile::tempdir().unwrap();
        nudge(dir.path());
        nudge(&dir.path().join("missing"));
    }

    #[test]
    fn read_or_nudge_retries_once_after_nudging() {
        let dir = tempfile::tempdir().unwrap();
        let key = dir.path().join("a/b/obj");
        let mut calls = 0;
        let result = read_or_nudge(dir.path(), &key, || {
            calls += 1;
            if calls == 1 { Err(io::Error::from(io::ErrorKind::NotFound)) } else { Ok(7) }
        });
        assert_eq!(result.unwrap(), 7);
        assert_eq!(calls, 2);
    }

    #[test]
    fn read_or_nudge_retries_only_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut calls = 0;
        let result: io::Result<()> =
            read_or_nudge(dir.path(), &dir.path().join("a/obj"), || {
                calls += 1;
                Err(io::Error::from(io::ErrorKind::NotFound))
            });
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
        assert_eq!(calls, 2);
    }

    #[test]
    fn read_or_nudge_doesnt_retry_other_errors() {
        let dir = tempfile::tempdir().unwrap();
        let mut calls = 0;
        let result: io::Result<()> =
            read_or_nudge(dir.path(), &dir.path().join("x"), || {
                calls += 1;
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            });
        assert!(result.is_err());
        assert_eq!(calls, 1);
    }

    #[test]
    fn nudge_ancestors_visits_root_and_every_directory_of_the_key() {
        let dir = tempfile::tempdir().unwrap();
        let visited = ancestors_to_nudge(dir.path(), &dir.path().join("a/b/obj"));
        assert_eq!(
            visited,
            vec![dir.path().to_path_buf(), dir.path().join("a"), dir.path().join("a/b")]
        );
    }

    #[test]
    fn nudge_ancestors_stays_under_the_root() {
        let root = Path::new("/data/repo");
        assert_eq!(ancestors_to_nudge(root, &root.join("obj")), vec![root.to_path_buf()]);
        assert_eq!(ancestors_to_nudge(root, root), vec![root.to_path_buf()]);
        assert_eq!(
            ancestors_to_nudge(root, Path::new("/elsewhere/a/obj")),
            vec![root.to_path_buf()]
        );
        assert_eq!(
            ancestors_to_nudge(root, &root.join("a/../../b/obj")),
            vec![root.to_path_buf(), root.join("a")]
        );
    }

    #[test]
    fn nudge_ancestors_tolerates_missing_directories() {
        let dir = tempfile::tempdir().unwrap();
        nudge_ancestors(dir.path(), &dir.path().join("missing/deeper/obj"));
        nudge_ancestors(&dir.path().join("no-root"), &dir.path().join("no-root/obj"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn force_sync_stat_reaches_the_kernel() {
        let dir = tempfile::tempdir().unwrap();
        force_sync_stat(dir.path()).unwrap();
        let err = force_sync_stat(&dir.path().join("missing")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound, "{err}");
    }
}
