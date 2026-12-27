//! DuckDB migrations for TAR metadata.

use duckdb_session_wrapper::{
    ExtensionSpec, Migration, duckdb::Connection, load_extension_if_needed, migrate,
};

use crate::{Database, Result};

/// Apply pending migrations in foreign-key order, outside any caller transaction.
///
/// Preload `duck_schema` for offline use. Otherwise the wrapper force-installs
/// and loads it from the community repository.
pub async fn initialize(db: &Database) -> Result<()> {
    let guard = db.lock_writer().await;
    db.run(move |conn| {
        let _guard = guard;
        migrate_tables(conn)
    })
    .await
}

fn migrate_tables(conn: &Connection) -> Result<()> {
    load_extension_if_needed(conn, &ExtensionSpec::community("duck_schema"))?;
    migrate(
        conn,
        "indexed_tar_archives",
        &[Migration {
            roll_forward: include_str!("../migrations/archives/001_up.sql"),
            rollback: include_str!("../migrations/archives/001_down.sql"),
        }],
    )?;
    migrate(
        conn,
        "indexed_tar_entries",
        &[
            Migration {
                roll_forward: include_str!("../migrations/entries/001_up.sql"),
                rollback: include_str!("../migrations/entries/001_down.sql"),
            },
            Migration {
                roll_forward: include_str!("../migrations/entries/002_up.sql"),
                rollback: include_str!("../migrations/entries/002_down.sql"),
            },
        ],
    )?;
    Ok(())
}
