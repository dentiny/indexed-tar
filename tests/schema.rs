use duckdb_session_wrapper::duckdb::{Connection, params};
use indexed_tar::{Error, TarEntry, schema};

#[test]
fn reopen_preserves_duplicate_names_and_archive_order() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("indexed_tar.duckdb");
    {
        let conn = Connection::open(&path)?;
        schema::initialize(&conn)?;
        conn.execute_batch(
            "INSERT INTO indexed_tar_archives VALUES
             (1, 'a.tar', 4096, NULL, NULL), (2, 'b.tar', 4096, 'tag', 123);
             INSERT INTO indexed_tar_entries VALUES
             (1, 1, 'a.jpg', 1024, 1536, 5, 48),
             (2, 0, 'a.jpg', 0, 512, 0, 48),
             (1, 0, 'a.jpg', 0, 512, 2, 48);",
        )?;
    }
    let conn = Connection::open(path)?;
    schema::initialize(&conn)?;
    let mut stmt = conn.prepare(
        "SELECT data_offset FROM indexed_tar_entries
         WHERE archive_id = ? AND path = ? ORDER BY ordinal",
    )?;
    let offsets = stmt
        .query_map(params![1, "a.jpg"], |row| row.get::<_, u64>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(offsets, [512, 1536]);
    Ok(())
}

#[test]
fn rejects_duplicate_ordinals_and_unknown_archives() -> indexed_tar::Result<()> {
    let conn = Connection::open_in_memory()?;
    schema::initialize(&conn)?;
    conn.execute_batch("INSERT INTO indexed_tar_archives VALUES (1, 'a.tar', 4096, NULL, NULL)")?;
    let sql = "INSERT INTO indexed_tar_entries VALUES (?, 0, 'a', 0, 512, 0, 48)";
    conn.execute(sql, [1])?;
    assert!(conn.execute(sql, [1]).is_err());
    assert!(conn.execute(sql, [2]).is_err());
    Ok(())
}

#[test]
fn retry_resumes_after_a_failed_second_migration() -> indexed_tar::Result<()> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch("CREATE TABLE indexed_tar_entries (other INT)")?;
    assert!(schema::initialize(&conn).is_err());
    conn.execute_batch(
        "INSERT INTO indexed_tar_archives VALUES (1, 'a.tar', 4096, NULL, NULL);
                        DROP TABLE indexed_tar_entries;",
    )?;
    schema::initialize(&conn)?;
    conn.execute_batch("INSERT INTO indexed_tar_entries VALUES (1, 0, 'a', 0, 512, 0, 48)")?;
    Ok(())
}

#[test]
fn file_migrations_support_rollback_after_staging_files_are_gone() -> indexed_tar::Result<()> {
    let conn = Connection::open_in_memory()?;
    schema::initialize(&conn)?;
    let files: i64 = conn.query_row(
        "SELECT count(*) FROM _duck_schema.table_versions
         WHERE roll_forward_source IS NOT NULL AND rollback_source IS NOT NULL",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(files, 2);
    conn.execute_batch(
        "CALL duck_schema_rollback('indexed_tar_entries');
                        CALL duck_schema_rollback('indexed_tar_archives');",
    )?;
    schema::initialize(&conn)?;
    conn.execute_batch("SELECT * FROM indexed_tar_entries")?;
    Ok(())
}

#[test]
fn payload_range_checks_bounds_and_overflow() -> indexed_tar::Result<()> {
    let mut entry = TarEntry {
        ordinal: 0,
        path: "a".into(),
        header_offset: 0,
        data_offset: 512,
        size: 0,
        entry_type: tar::EntryType::Regular,
    };
    assert_eq!(entry.data_range(512)?, 512..512);
    entry.size = 10;
    assert_eq!(entry.data_range(522)?, 512..522);
    assert!(matches!(
        entry.data_range(521),
        Err(Error::InvalidRange { .. })
    ));
    entry.size = u64::MAX;
    assert!(matches!(
        entry.data_range(u64::MAX),
        Err(Error::InvalidRange { .. })
    ));
    Ok(())
}
