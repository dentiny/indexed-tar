/// Errors shared by index writers and readers.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("storage operation failed: {0}")]
    Storage(#[from] opendal::Error),

    #[error("blocking worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),

    #[error("archive is not indexed: {0}")]
    NotIndexed(String),

    #[error("archive changed since import: {0}")]
    StaleIndex(String),

    #[error("expected {expected} bytes at offset {offset}, received {actual}")]
    RangeLength {
        offset: u64,
        expected: u64,
        actual: u64,
    },

    #[error("archive size mismatch: expected {expected} bytes, got {actual}")]
    ArchiveSize { expected: u64, actual: u64 },

    #[error("empty, duplicate or reserved Arrow field name: {0:?}")]
    InvalidField(String),

    #[error("failed to build Arrow batch: {0}")]
    Arrow(#[from] duckdb_session_wrapper::duckdb::arrow::error::ArrowError),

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
