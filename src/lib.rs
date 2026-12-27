//! DuckDB-backed indexing and random access for uncompressed TAR archives.

pub mod import;
pub mod read;

mod database;
pub use database::Database;
mod error;
pub mod schema;
mod types;

pub use error::{Error, Result};
pub use types::{Archive, TarEntry};
