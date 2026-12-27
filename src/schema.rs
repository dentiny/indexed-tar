//! Shared DuckDB schema for TAR metadata. Only writers initialize the schema.

use duckdb_session_wrapper::duckdb::Connection;

use crate::Result;

/// Create missing index tables atomically before starting an import transaction.
pub fn initialize(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(include_str!("schema.sql"))?;
    tx.commit()?;
    Ok(())
}
