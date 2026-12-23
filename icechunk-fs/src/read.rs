//! Blocking reads of object content and metadata.

use std::{
    fs::File,
    io::{self, Read as _, Seek as _, SeekFrom},
    ops::Range,
    path::Path,
};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use sha2::{Digest as _, Sha256};

/// Lowercase hex sha256 of `bytes`.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Reads `range` of the file, or all of it, through a newly opened file
/// descriptor, without mmap: on NFS only a fresh `open` is guaranteed to see
/// another client's rename. A range outside the file is an error.
pub(crate) fn read_range(path: &Path, range: Option<&Range<u64>>) -> io::Result<Bytes> {
    let Some(range) = range else { return read_all(path) };
    let mut file = File::open(path)?;
    check_range(range, file.metadata()?.len(), path)?;
    if range.is_empty() {
        return Ok(Bytes::new());
    }
    let len = usize::try_from(range.end - range.start).map_err(io::Error::other)?;
    let mut buf = vec![0; len];
    file.seek(SeekFrom::Start(range.start))?;
    file.read_exact(&mut buf)?;
    Ok(buf.into())
}

fn check_range(range: &Range<u64>, size: u64, path: &Path) -> io::Result<()> {
    if range.start > range.end || range.end > size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "range {range:?} out of bounds for {} ({size} bytes)",
                path.display()
            ),
        ));
    }
    Ok(())
}

/// Reads the whole file through a newly opened file descriptor, like
/// [`read_range`].
pub(crate) fn read_all(path: &Path) -> io::Result<Bytes> {
    std::fs::read(path).map(Bytes::from)
}

pub(crate) fn last_modified(path: &Path) -> io::Result<DateTime<Utc>> {
    let metadata = std::fs::metadata(path)?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{} is not a file", path.display()),
        ));
    }
    Ok(metadata.modified()?.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_reads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x");
        std::fs::write(&path, b"0123456789").unwrap();
        for (range, expected) in
            [(0..10, &b"0123456789"[..]), (2..5, b"234"), (3..3, b"")]
        {
            assert_eq!(read_range(&path, Some(&range)).unwrap(), expected, "{range:?}");
        }
        #[expect(clippy::reversed_empty_ranges)]
        for range in [5..11, 20..20, 5..4, 0..u64::MAX] {
            let err = read_range(&path, Some(&range)).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{range:?}");
        }
    }
}
