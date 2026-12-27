/// Errors shared by index writers and readers.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("TAR scan failed: {0}")]
    Tar(#[from] std::io::Error),

    #[error("unsupported TAR input: {0}")]
    UnsupportedTar(&'static str),

    #[error("DuckDB session error: {0}")]
    Session(#[from] duckdb_session_wrapper::Error),

    #[error("DuckDB query error: {0}")]
    Database(#[from] duckdb_session_wrapper::duckdb::Error),

    #[error("TAR payload at offset {offset} with size {size} exceeds archive size {archive_size}")]
    InvalidRange {
        offset: u64,
        size: u64,
        archive_size: u64,
    },
}

/// Result of an indexed TAR operation.
pub type Result<T> = std::result::Result<T, Error>;
