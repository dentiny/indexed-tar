//! Shared DuckDB schema for TAR metadata. Only writers initialize the schema.

use duckdb_session_wrapper::duckdb::Connection;

use crate::{Error, Result};

/// On-disk index schema supported by this crate.
pub const VERSION: u32 = 1;

/// Create the index atomically, or check the existing index version.
///
/// Call before starting an import transaction. An existing, unversioned
/// index is never silently adopted.
pub fn initialize(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS indexed_tar_meta (
             singleton BOOLEAN PRIMARY KEY CHECK (singleton),
             version UINTEGER NOT NULL
         );",
    )?;
    let initialized: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM indexed_tar_meta)",
        [],
        |row| row.get(0),
    )?;
    if initialized {
        check_version(&tx)?;
    } else {
        tx.execute_batch(include_str!("schema.sql"))?;
        tx.execute("INSERT INTO indexed_tar_meta VALUES (true, ?)", [VERSION])?;
    }
    tx.commit()?;
    Ok(())
}

/// Check compatibility without writing to the database.
pub fn check_version(conn: &Connection) -> Result<()> {
    let found: u32 = conn.query_row(
        "SELECT version FROM indexed_tar_meta WHERE singleton",
        [],
        |row| row.get(0),
    )?;
    if found != VERSION {
        return Err(Error::SchemaVersion {
            expected: VERSION,
            found,
        });
    }
    Ok(())
}
