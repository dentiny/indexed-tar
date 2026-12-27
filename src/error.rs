/// Errors shared by index writers and readers.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("DuckDB session error: {0}")]
    Session(#[from] duckdb_session_wrapper::Error),

    #[error("DuckDB query error: {0}")]
    Database(#[from] duckdb_session_wrapper::duckdb::Error),

    #[error("unsupported TAR index schema version {found}, expected {expected}")]
    SchemaVersion { expected: u32, found: u32 },

    #[error("TAR payload at offset {offset} with size {size} exceeds archive size {archive_size}")]
    InvalidRange {
        offset: u64,
        size: u64,
        archive_size: u64,
    },
}

/// Result of an indexed TAR operation.
pub type Result<T> = std::result::Result<T, Error>;
