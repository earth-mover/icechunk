use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum V3Error {
    #[error("malformed ic3 object: {0}")]
    Malformed(String),
    #[error("invalid ic3 value: {0}")]
    Invalid(String),
    #[error("{}", spec_version_message(*found))]
    UnsupportedSpecVersion { found: u8 },
}

fn spec_version_message(found: u8) -> String {
    if found > 3 {
        format!(
            "this repository uses Icechunk format version {found}, but this library only supports up to version 3. Please upgrade the icechunk library"
        )
    } else {
        format!("expected an Icechunk format version 3 object, found version {found}")
    }
}

pub type V3Result<T> = Result<T, V3Error>;
