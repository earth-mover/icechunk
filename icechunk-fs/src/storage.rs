use std::{
    ffi::OsStr,
    fmt,
    io::{self, Cursor},
    ops::Range,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{
    Stream, StreamExt as _,
    future::ready,
    stream::{self, BoxStream},
};
use icechunk_storage::{
    Confirmed, Confirmer, DeleteObjectsResult, ETag, GetIfMatchResult, GetModifiedResult,
    ListInfo, PutCondition, RepositoryCreation, Settings, SpecVersionBin, Storage,
    StorageContext, StorageError, StorageErrorKind, StorageInfo, StorageResult,
    VersionInfo, VersionedUpdateResult, WriteHint, list_objects_filtered_by_id_prefix,
    other_error, root_is_clean_by_listing, sealed,
};
use icechunk_types::ICResultExt as _;
use serde::{Deserialize, Serialize};

#[cfg(feature = "fault-injection")]
use crate::hooks::ProtocolHooks;
use crate::{
    FilesystemSettings,
    confirm::confirm,
    hooks::{Hooks, Sabotage},
    list::{delete_files, list_recursive},
    nudge::{nudge_ancestors, read_or_nudge},
    path::{is_staging_name, key_path, prefix_path},
    read::{last_modified, read_all, read_range, sha256_hex},
    sweep::sweep,
    trace::{Step, traced},
    write::{
        CreateOutcome, create_exclusive, create_root_durably, server_time, write_new,
        write_staged,
    },
};

/// A [`Storage`] on a local or shared filesystem for Icechunk 3
/// repositories, safe for concurrent writers, including writers on different
/// hosts of a network filesystem, if the filesystem meets the requirements
/// below. See "Filesystem Storage" in the storage guide
/// (`icechunk-python/docs/docs/guides/storage.md#filesystem-storage`).
///
/// - Keys are ordinary files under the root; no key is special.
/// - A create-only write ([`PutCondition::Create`]) stages the content next
///   to its target and hard-links it into place.
/// - There are no conditional updates ([`PutCondition::IfVersion`]), which
///   Icechunk 1 and 2 commit with: it holds Icechunk 3 repositories only.
/// - Listings hide its temporary files: staging, settle and time files.
/// - With `fsync`, on by default, each object and every directory on its path
///   are fsynced, the object's directory is settled and the object checked to
///   be there before the write returns, and [`Storage::confirm`] answers only
///   what survives a crash. Turning it off risks losing recent writes, or
///   leaving references to missing objects, after an OS crash or power loss; it
///   never affects safety between concurrent writers.
/// - `unsafe_use_conditional_create` and `unsafe_use_conditional_update` are
///   ignored, with a warning.
/// - Requirements: hard links, with `link` failing with `EEXIST` when the
///   target exists (decided by the server on network filesystems), atomic
///   `rename` over an existing file, and Unix.
#[derive(Debug, Serialize, Deserialize)]
pub struct FilesystemStorage {
    root: PathBuf,
    fsync: bool,
    #[serde(skip)]
    warned_unsafe_settings: AtomicBool,
    #[serde(skip)]
    hooks: Hooks,
}

impl FilesystemStorage {
    /// Temporary files younger than this are never swept, in any directory,
    /// whatever cutoff the caller gives: a write that stalled for a long time,
    /// such as one on a suspended machine, may still be using them.
    pub const SWEEP_MIN_AGE: Duration = Duration::from_secs(24 * 60 * 60);

    /// A storage rooted at `root`, made absolute against the current
    /// directory. Does no other I/O.
    pub fn new(root: &Path) -> StorageResult<Self> {
        Self::from_settings(root, FilesystemSettings::default())
    }

    fn from_settings(root: &Path, settings: FilesystemSettings) -> StorageResult<Self> {
        Ok(Self {
            root: std::path::absolute(root).capture()?,
            fsync: settings.fsync,
            warned_unsafe_settings: AtomicBool::new(false),
            hooks: Hooks::default(),
        })
    }

    /// Sets [`FilesystemSettings::fsync`], on by default: fsync each object and
    /// every directory on its path before the write returns, and confirm only
    /// what survives a crash. Turning it off risks losing recent writes, or
    /// leaving references to missing objects, after an OS crash or power loss;
    /// it never affects safety between concurrent writers.
    pub fn with_fsync(self, fsync: bool) -> Self {
        Self { fsync, ..self }
    }

    /// Testing only: installs hooks at the steps of every write. Not serialized.
    #[cfg(feature = "fault-injection")]
    pub fn with_protocol_hooks(self, hooks: Arc<dyn ProtocolHooks>) -> Self {
        Self { hooks: Hooks::new(hooks), ..self }
    }

    /// The absolute directory holding the repository.
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn warn_if_unsafe_settings(&self, settings: &Settings) {
        let disabled = !settings.unsafe_use_conditional_create()
            || !settings.unsafe_use_conditional_update();
        if disabled && !self.warned_unsafe_settings.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                root = %self.root.display(),
                "FilesystemStorage ignores unsafe_use_conditional_create and \
                 unsafe_use_conditional_update: its create-only writes always hold"
            );
        }
    }
}

impl fmt::Display for FilesystemStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FilesystemStorage(root={})", self.root.display())
    }
}

/// Creates a [`FilesystemStorage`] at `path` with the default
/// [`FilesystemSettings`]. Safe for concurrent writers on a filesystem that
/// meets the requirements of [`FilesystemStorage`].
pub async fn new_filesystem_storage(
    path: &Path,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    new_filesystem_storage_with(path, FilesystemSettings::default()).await
}

/// Creates a [`FilesystemStorage`] at `path` with the given settings, see
/// [`new_filesystem_storage`].
pub async fn new_filesystem_storage_with(
    path: &Path,
    settings: FilesystemSettings,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    Ok(Arc::new(FilesystemStorage::from_settings(path, settings)?))
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> StorageResult<T> + Send + 'static,
) -> StorageResult<T> {
    // errors capture their SpanTrace here, and spans don't follow spawn_blocking
    let span = tracing::Span::current();
    tokio::task::spawn_blocking(move || span.in_scope(f)).await.map_err(|e| {
        other_error(format!("FilesystemStorage blocking task failed: {e}"))
    })?
}

/// Missing objects and objects under a path component that is a file.
pub(crate) fn is_missing(err: &io::Error) -> bool {
    matches!(err.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory)
}

/// For reads, listing, deletes and last-modified.
pub(crate) fn io_error(err: io::Error) -> StorageError {
    if is_missing(&err) {
        StorageError::capture(StorageErrorKind::ObjectNotFound)
    } else {
        write_error(err)
    }
}

/// File creation refused by permissions or a read-only mount, or for lack of space
/// or quota.
fn cant_create_files(err: &io::Error) -> bool {
    err.raw_os_error().is_some_and(|code| {
        [libc::EACCES, libc::EPERM, libc::EROFS, libc::ENOSPC, libc::EDQUOT]
            .contains(&code)
    })
}

/// For writes, where a missing path is a failure, not a missing object.
pub(crate) fn write_error(err: io::Error) -> StorageError {
    StorageError::capture(StorageErrorKind::IOError(err))
}

impl sealed::Sealed for FilesystemStorage {}

#[icechunk_storage::maybe_send_async_trait]
#[typetag::serde]
impl Storage for FilesystemStorage {
    fn storage_info(&self) -> StorageInfo {
        StorageInfo {
            backend_type: "filesystem",
            fields: vec![("path", self.root.display().to_string())],
        }
    }

    async fn default_settings(&self) -> StorageResult<Settings> {
        Ok(Settings::default())
    }

    async fn can_write(&self) -> StorageResult<bool> {
        Ok(true)
    }

    async fn can_create_repository(&self) -> StorageResult<RepositoryCreation> {
        Ok(RepositoryCreation::Allowed)
    }

    async fn minimum_spec_version(&self) -> StorageResult<SpecVersionBin> {
        Ok(SpecVersionBin::V3)
    }

    async fn supports_conditional_updates(&self) -> StorageResult<bool> {
        Ok(false)
    }

    /// With `fsync`: read, sync (the file and every directory up to the root),
    /// settle the directory, read again and list the directory. `Present` only if
    /// both reads and the listing agree on the bytes and the inode. A filesystem
    /// that can't fsync a directory is a `DirectoryFsyncUnsupported` error. A reader
    /// without write permission, space or quota in the directory confirms without
    /// the settle. Without `fsync`, one read. `held` is ignored: what a process
    /// read or created may not be durable.
    async fn confirm(
        &self,
        _ctx: &StorageContext<'_>,
        path: &str,
        who: Confirmer,
        _held: bool,
    ) -> StorageResult<Confirmed> {
        let root = self.root.clone();
        let path = key_path(&root, path)?;
        let fsync = self.fsync;
        let hooks = self.hooks.clone();
        blocking(move || confirm(&root, &path, who, fsync, &hooks)).await
    }

    /// With `fsync`, the root and every directory above it are durable.
    async fn create_location_if_needed(&self) -> StorageResult<()> {
        let root = self.root.clone();
        let fsync = self.fsync;
        blocking(move || create_root_durably(&root, fsync).capture()).await
    }

    async fn get_object_range(
        &self,
        _ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
    ) -> StorageResult<Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>>
    {
        let range = range.cloned();
        let root = self.root.clone();
        let path = key_path(&root, path)?;
        let bytes = blocking(move || {
            read_or_nudge(&root, &path, || read_range(&path, range.as_ref()))
                .map_err(io_error)
        })
        .await?;
        Ok(stream::once(ready(Ok(bytes))).boxed())
    }

    /// Files have no etags to verify.
    async fn get_object_range_if_match(
        &self,
        _ctx: &StorageContext<'_>,
        _path: &str,
        _range: Option<&Range<u64>>,
        _etag: &ETag,
    ) -> StorageResult<GetIfMatchResult> {
        Err(other_error("filesystem storage can't verify ETags"))
    }

    /// `content_type`, `metadata` and storage-class settings are ignored.
    async fn put_object(
        &self,
        _ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        _content_type: Option<&str>,
        _metadata: Vec<(String, String)>,
        hint: WriteHint,
    ) -> StorageResult<()> {
        let root = self.root.clone();
        let path = key_path(&root, path)?;
        let fsync = self.fsync;
        let hooks = self.hooks.clone();
        blocking(move || {
            match hint {
                WriteHint::Atomic => write_staged(&root, &path, &bytes, fsync, &hooks),
                WriteHint::NewObject => write_new(&root, &path, &bytes, fsync, &hooks),
            }
            .map_err(write_error)
        })
        .await
    }

    /// Only `Create` is supported. It stages the content and hard-links it
    /// into place, so the object appears complete or not at all, and returns
    /// `Updated` if the object already holds exactly these bytes. Its version
    /// is the sha256 of the content. `IfVersion` is an error.
    ///
    /// Settings that disable the conditions are ignored, with a warning.
    /// `content_type` and `metadata` are ignored.
    async fn put_object_conditional(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        _content_type: Option<&str>,
        _metadata: Vec<(String, String)>,
        condition: PutCondition<'_>,
    ) -> StorageResult<VersionedUpdateResult> {
        self.warn_if_unsafe_settings(ctx.settings);
        match condition {
            PutCondition::Create => {
                let root = self.root.clone();
                let path = key_path(&root, path)?;
                let fsync = self.fsync;
                let hooks = self.hooks.clone();
                blocking(move || {
                    let outcome = create_exclusive(&root, &path, &bytes, fsync, &hooks)
                        .map_err(write_error)?;
                    Ok(match outcome {
                        CreateOutcome::Created => VersionedUpdateResult::Updated {
                            new_version: VersionInfo {
                                etag: Some(ETag(sha256_hex(&bytes))),
                                generation: None,
                            },
                        },
                        CreateOutcome::Exists => {
                            VersionedUpdateResult::NotOnLatestVersion
                        }
                    })
                })
                .await
            }
            PutCondition::IfVersion(_) => {
                Err(other_error("FilesystemStorage has no conditional updates"))
            }
        }
    }

    /// Copies the content of `from` if it hashes to `version`'s etag, which is
    /// required; a missing `from` is `ObjectNotFound`. The copy is staged and
    /// renamed into place, and returns `version` unchanged. The check always
    /// runs: a setting that disables it is ignored, with a warning.
    /// `content_type` is ignored.
    async fn copy_object(
        &self,
        ctx: &StorageContext<'_>,
        from: &str,
        to: &str,
        _content_type: Option<&str>,
        version: &VersionInfo,
    ) -> StorageResult<VersionedUpdateResult> {
        self.warn_if_unsafe_settings(ctx.settings);
        let root = self.root.clone();
        let to = key_path(&root, to)?;
        let fsync = self.fsync;
        let updated = VersionedUpdateResult::Updated { new_version: version.clone() };
        let etag = version
            .etag()
            .ok_or_else(|| {
                other_error("FilesystemStorage: copy_object needs a version with an etag")
            })?
            .clone();
        let from = key_path(&self.root, from)?;
        let hooks = self.hooks.clone();
        blocking(move || {
            let bytes = read_all(&from).map_err(io_error)?;
            if sha256_hex(&bytes) != etag {
                return Ok(VersionedUpdateResult::NotOnLatestVersion);
            }
            write_staged(&root, &to, &bytes, fsync, &hooks).map_err(write_error)?;
            Ok(updated)
        })
        .await
    }

    /// The order is unspecified: it is the directory walk order. Temporary
    /// files are not listed. Non-UTF-8 names are skipped with a warning;
    /// `created_at` is the file's mtime.
    async fn list_objects<'a>(
        &'a self,
        _ctx: &StorageContext<'_>,
        prefix: &str,
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
        let dir = prefix_path(&self.root, prefix)?;
        let show_staging = self.hooks.sabotage_on(Sabotage::ListingShowsStaging);
        let hooks = self.hooks.clone();
        Ok(list_recursive(dir, show_staging)
            .inspect(move |info| {
                let name = info.as_ref().map(|info| info.id.rsplit('/').next());
                if let Ok(Some(name)) = name
                    && show_staging
                    && is_staging_name(OsStr::new(name))
                {
                    hooks.applied(Sabotage::ListingShowsStaging);
                }
            })
            .map(|info| info.map_err(io_error))
            .boxed())
    }

    async fn list_objects_with_id_prefixes<'a>(
        &'a self,
        ctx: &StorageContext<'_>,
        prefix: &str,
        id_prefixes: &[String],
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
        list_objects_filtered_by_id_prefix(self, ctx, prefix, id_prefixes).await
    }

    /// Ids live in flat directories and `readdir` has no prefix filter, so each
    /// id-prefix listing would re-read the whole directory.
    fn lists_id_prefixes_natively(&self) -> bool {
        false
    }

    async fn root_is_clean(&self, ctx: &StorageContext<'_>) -> StorageResult<bool> {
        root_is_clean_by_listing(self, ctx).await
    }

    /// A missing object counts as deleted. Objects that fail to delete are
    /// logged and left out of the result. Empty directories are kept.
    async fn delete_batch(
        &self,
        _ctx: &StorageContext<'_>,
        prefix: &str,
        batch: Vec<(String, u64)>,
    ) -> StorageResult<DeleteObjectsResult> {
        let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
        let paths = batch
            .into_iter()
            .map(|(id, size)| {
                let key = if prefix.is_empty() { id } else { format!("{prefix}/{id}") };
                Ok((key_path(&self.root, &key)?, size))
            })
            .collect::<StorageResult<Vec<_>>>()?;
        blocking(move || Ok(delete_files(paths))).await
    }

    /// Sweeps the temporary files in every directory last modified before the
    /// cutoff, which is never later than [`FilesystemStorage::SWEEP_MIN_AGE`]
    /// ago. Per-file failures are logged and left out of the result.
    async fn sweep_leftovers(
        &self,
        _ctx: &StorageContext<'_>,
        older_than: DateTime<Utc>,
        dry_run: bool,
    ) -> StorageResult<DeleteObjectsResult> {
        let floor = SystemTime::now()
            .checked_sub(Self::SWEEP_MIN_AGE)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let cutoff = SystemTime::from(older_than).min(floor);
        let root = self.root.clone();
        if !self.hooks.sabotage_on(Sabotage::SweepIgnoresCutoff) {
            return blocking(move || sweep(&root, cutoff, dry_run).map_err(write_error))
                .await;
        }
        let hooks = self.hooks.clone();
        blocking(move || {
            let honest = sweep(&root, cutoff, true).map_err(write_error)?;
            // later than every staging file, in flight or not
            let ignored = SystemTime::now() + Duration::from_secs(3600);
            let swept = sweep(&root, ignored, dry_run).map_err(write_error)?;
            if swept.deleted_objects > honest.deleted_objects {
                hooks.applied(Sabotage::SweepIgnoresCutoff);
            }
            Ok(swept)
        })
        .await
    }

    async fn get_object_last_modified(
        &self,
        _ctx: &StorageContext<'_>,
        path: &str,
    ) -> StorageResult<DateTime<Utc>> {
        let root = self.root.clone();
        let path = key_path(&root, path)?;
        blocking(move || {
            read_or_nudge(&root, &path, || last_modified(&path)).map_err(io_error)
        })
        .await
    }

    /// The mtime of a new file in `path`'s directory, which must exist; on NFS
    /// the server stamps it. The file is removed. `None` where this process
    /// can't create files there: no permission, a read-only mount, or no space or
    /// quota left.
    async fn server_time(
        &self,
        _ctx: &StorageContext<'_>,
        path: &str,
    ) -> StorageResult<Option<DateTime<Utc>>> {
        let path = key_path(&self.root, path)?;
        blocking(move || {
            let dir = path.parent().unwrap_or(&path);
            match server_time(dir) {
                Ok(time) => Ok(Some(time.into())),
                Err(err) if cant_create_files(&err) => {
                    tracing::debug!(
                        dir = %dir.display(),
                        error = %err,
                        "Can't create a time file, no server time"
                    );
                    Ok(None)
                }
                Err(err) => Err(write_error(err)),
            }
        })
        .await
    }

    /// The version's etag is the sha256 of the content, and `OnLatestVersion`
    /// means the content is `previous_version`'s. Every directory on the key's
    /// path is nudged before the read, which the catalog's reads rely on.
    async fn get_object_conditional(
        &self,
        _ctx: &StorageContext<'_>,
        path: &str,
        previous_version: Option<&VersionInfo>,
    ) -> StorageResult<GetModifiedResult> {
        let root = self.root.clone();
        let path = key_path(&root, path)?;
        let bytes = blocking(move || {
            nudge_ancestors(&root, &path);
            traced(Step::Read, &path, || read_all(&path)).map_err(io_error)
        })
        .await?;
        let new_version =
            VersionInfo { etag: Some(ETag(sha256_hex(&bytes))), generation: None };
        if previous_version.and_then(VersionInfo::etag) == new_version.etag() {
            Ok(GetModifiedResult::OnLatestVersion)
        } else {
            Ok(GetModifiedResult::Modified {
                data: Box::pin(Cursor::new(bytes)),
                new_version,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::PermissionsExt as _};

    use super::*;
    use crate::trace;

    #[test]
    fn from_settings_applies_settings() -> StorageResult<()> {
        let dir = tempfile::tempdir().capture()?;
        let st = FilesystemStorage::from_settings(
            dir.path(),
            FilesystemSettings::default().with_fsync(false),
        )?;
        assert!(!st.fsync);
        assert!(FilesystemStorage::new(dir.path())?.fsync);
        Ok(())
    }

    /// The catalog reads its roots, `recent` and `catalog/created` through
    /// `get_object_conditional`: each read is nudged first, found or not.
    #[icechunk_macros::tokio_test]
    async fn conditional_gets_nudge_before_reading() -> StorageResult<()> {
        let dir = tempfile::tempdir().capture()?;
        let root = dir.path();
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let st = FilesystemStorage::new(root)?;
        for key in ["catalog/roots/x/5", "catalog/created", "recent"] {
            let path = root.join(key);
            fs::create_dir_all(path.parent().unwrap_or(root)).capture()?;
            fs::write(&path, key).capture()?;
            trace::take(root);
            st.get_object_conditional(&ctx, key, None).await?;
            assert_eq!(
                trace::take(root),
                [(Step::Nudge, path.clone()), (Step::Read, path.clone())],
                "{key}"
            );
            fs::remove_file(&path).capture()?;
            let missing = st.get_object_conditional(&ctx, key, None).await.map(drop);
            assert!(
                matches!(&missing, Err(err) if matches!(err.kind, StorageErrorKind::ObjectNotFound)),
                "{key}: {missing:?}"
            );
            assert_eq!(trace::take(root), [(Step::Nudge, path)], "{key}");
        }
        Ok(())
    }

    /// A directory this process can't create files in, for lack of permission,
    /// space or quota, has no server time; a missing one, or another failure, is an
    /// error.
    #[icechunk_macros::tokio_test]
    async fn server_time_is_none_where_files_cant_be_created() -> StorageResult<()> {
        let dir = tempfile::tempdir().capture()?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let st = FilesystemStorage::new(dir.path())?;
        assert!(st.server_time(&ctx, "obj").await?.is_some());
        let missing = st.server_time(&ctx, "missing/obj").await;
        assert!(
            matches!(&missing, Err(err) if matches!(err.kind, StorageErrorKind::IOError(_))),
            "{missing:?}"
        );

        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o555)).capture()?;
        // root ignores permissions
        let writable = fs::File::create(dir.path().join("probe")).is_ok();
        let time = st.server_time(&ctx, "obj").await;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).capture()?;
        if !writable {
            assert!(matches!(time, Ok(None)), "{time:?}");
        }

        for errno in [libc::EACCES, libc::EPERM, libc::EROFS, libc::ENOSPC, libc::EDQUOT]
        {
            trace::fail(Step::Time, dir.path(), errno);
            let time = st.server_time(&ctx, "obj").await;
            trace::clear(dir.path());
            assert!(matches!(time, Ok(None)), "{errno}: {time:?}");
        }
        trace::fail(Step::Time, dir.path(), libc::EIO);
        let time = st.server_time(&ctx, "obj").await;
        trace::clear(dir.path());
        let eio = |err: &StorageError| {
            matches!(&err.kind, StorageErrorKind::IOError(io)
                if io.raw_os_error() == Some(libc::EIO))
        };
        assert!(matches!(&time, Err(err) if eio(err)), "{time:?}");
        Ok(())
    }

    /// Nudging directories that don't exist, the root included, fails; the
    /// read still answers from its second attempt.
    #[icechunk_macros::tokio_test]
    async fn misses_stay_not_found_when_nudges_fail() -> StorageResult<()> {
        let dir = tempfile::tempdir().capture()?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for root in [dir.path().to_path_buf(), dir.path().join("missing-root")] {
            let st = FilesystemStorage::new(&root)?;
            for key in ["obj", "a/b/obj"] {
                let not_found = |result: StorageResult<()>| match result {
                    Err(err) => assert!(
                        matches!(err.kind, StorageErrorKind::ObjectNotFound),
                        "{root:?} {key}: {err}"
                    ),
                    Ok(()) => panic!("{root:?} {key}: found"),
                };
                not_found(st.get_object_range(&ctx, key, None).await.map(drop));
                not_found(st.get_object_range(&ctx, key, Some(&(0..1))).await.map(drop));
                not_found(st.get_object_conditional(&ctx, key, None).await.map(drop));
                not_found(st.get_object_last_modified(&ctx, key).await.map(drop));
                let confirmed = st.confirm(&ctx, key, Confirmer::Writer, false).await;
                assert!(matches!(confirmed, Ok(Confirmed::Absent)), "{confirmed:?}");
            }
        }
        Ok(())
    }
}
