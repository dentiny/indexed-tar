//! File-based DuckDB migrations for TAR metadata.

use duckdb_session_wrapper::{ExtensionSpec, duckdb::Connection, load_extension_if_needed, sql};

use crate::Result;

/// Apply pending migrations in foreign-key order, outside any caller transaction.
///
/// Install `duck_schema` from the DuckDB community repository before first use.
/// Each migration commits independently. Retrying resumes at the first pending file.
pub fn initialize(conn: &Connection) -> Result<()> {
    load_extension_if_needed(conn, &ExtensionSpec::load_only("duck_schema"))?;
    migrate(
        conn,
        "indexed_tar_archives",
        &[(
            include_str!("../migrations/archives/001_up.sql"),
            include_str!("../migrations/archives/001_down.sql"),
        )],
    )?;
    migrate(
        conn,
        "indexed_tar_entries",
        &[(
            include_str!("../migrations/entries/001_up.sql"),
            include_str!("../migrations/entries/001_down.sql"),
        )],
    )
}

fn migrate(conn: &Connection, table: &str, files: &[(&str, &str)]) -> Result<()> {
    let applied: i64 = conn.query_row(
        "SELECT current_version FROM duck_schema_version(?)",
        [table],
        |row| row.get(0),
    )?;
    let applied = usize::try_from(applied)
        .ok()
        .filter(|&n| n <= files.len())
        .ok_or_else(|| {
            duckdb_session_wrapper::Error::invalid_config(format!(
                "unsupported migration level {applied} for {table}"
            ))
        })?;
    // Installed binaries cannot rely on the source checkout. The extension
    // persists both file contents before the temporary directory is dropped.
    for (i, (up, down)) in files.iter().enumerate().skip(applied) {
        let dir = tempfile::tempdir()?;
        let write = |direction: &str, contents: &str| -> Result<String> {
            let file = dir
                .path()
                .join(format!("{table}_{:03}_{direction}.sql", i + 1));
            std::fs::write(&file, contents)?;
            Ok(sql::sql_literal(&file.to_string_lossy()))
        };
        conn.execute_batch(&format!(
            "CALL duck_schema_evolve_file({}, {}, {})",
            sql::sql_literal(table),
            write("up", up)?,
            write("down", down)?
        ))?;
    }
    Ok(())
}
