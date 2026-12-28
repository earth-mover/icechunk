//! GC's sweep of the temporary files that crashed writes and confirms leave
//! behind.

use std::{
    fs::{self, DirEntry, Metadata},
    io,
    path::{Path, PathBuf},
    time::SystemTime,
};

use icechunk_storage::DeleteObjectsResult;

use crate::{list::delete_files, path::is_temporary_name, storage::is_missing};

/// Deletes the regular files with temporary names (staging, settle and time
/// files), in every directory under `root`, last modified before `cutoff`. With
/// `dry_run`, deletes nothing and reports what it would delete.
///
/// Walks one directory at a time without following symlinks. A missing
/// `root`, or a directory that vanishes during the walk, is skipped. An error
/// reading `root` is returned; one reading another directory is logged and
/// that directory skipped. Files that fail to delete are logged and left out
/// of the result.
pub(crate) fn sweep(
    root: &Path,
    cutoff: SystemTime,
    dry_run: bool,
) -> io::Result<DeleteObjectsResult> {
    let mut pending = Vec::new();
    let mut swept = match sweep_dir(root, cutoff, dry_run, &mut pending) {
        Ok(swept) => swept,
        Err(err) if is_missing(&err) => return Ok(DeleteObjectsResult::default()),
        Err(err) => return Err(err),
    };
    while let Some(dir) = pending.pop() {
        match sweep_dir(&dir, cutoff, dry_run, &mut pending) {
            Ok(res) => swept.merge(&res),
            Err(err) if is_missing(&err) => {}
            Err(err) => {
                tracing::warn!(path = %dir.display(), error = %err, "Skipping a directory the sweep can't read");
            }
        }
    }
    Ok(swept)
}

/// Sweeps the temporary files directly in `dir` and pushes its subdirectories
/// to `pending`. Deletes only after the listing ends.
fn sweep_dir(
    dir: &Path,
    cutoff: SystemTime,
    dry_run: bool,
    pending: &mut Vec<PathBuf>,
) -> io::Result<DeleteObjectsResult> {
    let mut leftovers = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(err) => {
                warn_unless_missing(&entry, &err);
                continue;
            }
        };
        if file_type.is_dir() {
            pending.push(entry.path());
        } else if file_type.is_file()
            && is_temporary_name(&entry.file_name())
            && let Some(metadata) = old_metadata(&entry, cutoff)
        {
            leftovers.push((entry.path(), metadata.len()));
        }
    }
    Ok(if dry_run {
        leftovers.iter().fold(DeleteObjectsResult::default(), |mut res, (_, size)| {
            res.deleted_objects += 1;
            res.deleted_bytes += size;
            res
        })
    } else {
        delete_files(leftovers)
    })
}

/// The metadata of `entry`, without following a symlink, if it is a regular
/// file last modified before `cutoff`. What can't be read is kept.
fn old_metadata(entry: &DirEntry, cutoff: SystemTime) -> Option<Metadata> {
    entry
        .metadata()
        .inspect_err(|err| warn_unless_missing(entry, err))
        .ok()
        .filter(Metadata::is_file)
        .filter(|metadata| metadata.modified().is_ok_and(|modified| modified < cutoff))
}

/// An entry gone missing was deleted or renamed by its writer, which is normal.
fn warn_unless_missing(entry: &DirEntry, err: &io::Error) {
    if !is_missing(err) {
        tracing::warn!(path = %entry.path().display(), error = %err, "Keeping a file the sweep can't stat");
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs::File,
        os::unix::fs::{PermissionsExt as _, symlink},
        time::Duration,
    };

    use super::*;
    use crate::path::{settle_path, staging_path, time_path};

    const HOUR: Duration = Duration::from_secs(3600);

    fn cutoff() -> SystemTime {
        SystemTime::now() - HOUR
    }

    /// Writes `path`, creating its parents, last modified before the cutoff.
    fn old(path: PathBuf) -> PathBuf {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"xyz").unwrap();
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(SystemTime::now() - 2 * HOUR)
            .unwrap();
        path
    }

    #[test]
    fn deletes_old_staging_files_in_every_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let leftovers = [
            old(staging_path(&root.join("recent"))),
            old(staging_path(&root.join("chunks/ab/cd/k"))),
            old(staging_path(&root.join("snapshots/s"))),
            old(settle_path(&root.join("catalog/roots/00/01"))),
            old(time_path(&root.join("catalog"))),
        ];
        let kept = [
            old(root.join("chunks/ab/cd/k")),
            old(root.join("x.staging.notauuid")),
            old(root.join(".tmp.settle.notauuid")),
            staging_path(&root.join("chunks/ab/young")),
            settle_path(&root.join("catalog")),
        ];
        fs::write(&kept[3], b"young").unwrap();
        fs::write(&kept[4], b"young").unwrap();

        let dry = sweep(root, cutoff(), true).unwrap();
        assert_eq!(dry, DeleteObjectsResult { deleted_objects: 5, deleted_bytes: 15 });
        assert!(leftovers.iter().all(|path| path.exists()));

        assert_eq!(sweep(root, cutoff(), false).unwrap(), dry);
        assert!(leftovers.iter().all(|path| !path.exists()));
        assert!(kept.iter().all(|path| path.exists()));
        assert_eq!(sweep(root, cutoff(), false).unwrap(), DeleteObjectsResult::default());
    }

    #[test]
    fn symlinks_are_not_followed_and_only_files_are_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let (root, outside) = (dir.path().join("root"), dir.path().join("outside"));
        let target = old(staging_path(&outside.join("o")));
        let staged_dir = staging_path(&root.join("d"));
        let inside_staged_dir = old(staging_path(&staged_dir.join("f")));
        let link = staging_path(&root.join("l"));
        symlink(&target, &link).unwrap();
        symlink(&outside, root.join("dir-link")).unwrap();

        let res = sweep(&root, cutoff(), false).unwrap();
        assert_eq!(res.deleted_objects, 1);
        assert!(!inside_staged_dir.exists());
        assert!(staged_dir.is_dir() && target.exists());
        assert!(fs::symlink_metadata(&link).unwrap().file_type().is_symlink());
    }

    #[test]
    fn missing_root_sweeps_nothing() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            sweep(&dir.path().join("missing"), cutoff(), false).unwrap(),
            DeleteObjectsResult::default()
        );
    }

    #[test]
    fn unreadable_directory_is_skipped_unless_it_is_the_root() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let hidden = old(staging_path(&root.join("locked/a")));
        let visible = old(staging_path(&root.join("open/b")));
        let locked = root.join("locked");
        let mode = |dir: &Path, mode| {
            fs::set_permissions(dir, fs::Permissions::from_mode(mode)).unwrap();
        };
        mode(&locked, 0o000);
        if fs::read_dir(&locked).is_ok() {
            mode(&locked, 0o755);
            eprintln!("skipped: this user reads any directory");
            return;
        }

        let res = sweep(root, cutoff(), false);
        let root_err = sweep(&locked, cutoff(), false).map(|_| ());
        mode(&locked, 0o755);

        assert_eq!(res.unwrap().deleted_objects, 1);
        assert!(hidden.exists() && !visible.exists());
        assert_eq!(root_err.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    }
}
