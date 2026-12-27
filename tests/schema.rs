use duckdb_session_wrapper::duckdb::{Connection, params};
use indexed_tar::{Error, TarEntry, schema};

#[test]
fn reopen_preserves_duplicate_names_and_archive_order() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("indexed_tar.duckdb");
    {
        let mut conn = Connection::open(&path)?;
        schema::initialize(&mut conn)?;
        conn.execute_batch(
            "INSERT INTO indexed_tar_archives VALUES
             (1, 'a.tar', 4096, NULL, NULL), (2, 'b.tar', 4096, 'tag', 123);
             INSERT INTO indexed_tar_entries VALUES
             (1, 1, 'a.jpg', 1024, 1536, 5, 48),
             (2, 0, 'a.jpg', 0, 512, 0, 48),
             (1, 0, 'a.jpg', 0, 512, 2, 48);",
        )?;
    }
    let mut conn = Connection::open(path)?;
    schema::check_version(&conn)?;
    schema::initialize(&mut conn)?;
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
    let mut conn = Connection::open_in_memory()?;
    schema::initialize(&mut conn)?;
    conn.execute_batch("INSERT INTO indexed_tar_archives VALUES (1, 'a.tar', 4096, NULL, NULL)")?;
    let sql = "INSERT INTO indexed_tar_entries VALUES (?, 0, 'a', 0, 512, 0, 48)";
    conn.execute(sql, [1])?;
    assert!(conn.execute(sql, [1]).is_err());
    assert!(conn.execute(sql, [2]).is_err());
    Ok(())
}

#[test]
fn readers_and_writers_reject_incompatible_versions() -> indexed_tar::Result<()> {
    let mut conn = Connection::open_in_memory()?;
    schema::initialize(&mut conn)?;
    conn.execute_batch("UPDATE indexed_tar_meta SET version = 999")?;
    for result in [schema::initialize(&mut conn), schema::check_version(&conn)] {
        assert!(matches!(
            result,
            Err(Error::SchemaVersion { found: 999, .. })
        ));
    }
    Ok(())
}

#[test]
fn failed_initialization_rolls_back_all_new_tables() -> indexed_tar::Result<()> {
    let mut conn = Connection::open_in_memory()?;
    conn.execute_batch("CREATE TABLE indexed_tar_entries (other INT)")?;
    assert!(schema::initialize(&mut conn).is_err());
    let tables: i64 = conn.query_row(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'main'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(tables, 1);
    conn.execute_batch("DROP TABLE indexed_tar_entries")?;
    schema::initialize(&mut conn)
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
