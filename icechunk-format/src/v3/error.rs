use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum V3Error {
    #[error("malformed ic3 object: {0}")]
    Malformed(String),
    #[error("invalid ic3 value: {0}")]
    Invalid(String),
}

pub type V3Result<T> = Result<T, V3Error>;
