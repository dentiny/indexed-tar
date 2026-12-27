use duckdb_session_wrapper::duckdb::Connection;
use indexed_tar::{TarEntry, schema};

#[test]
fn reopen_preserves_duplicate_names_in_archive_order() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("indexed_tar.duckdb");
    {
        let conn = Connection::open(&path)?;
        conn.execute_batch("LOAD duck_schema")?;
        schema::initialize(&conn)?;
        conn.execute_batch(
            "INSERT INTO indexed_tar_archives VALUES (1, 'a.tar', 4096, NULL, NULL);
             INSERT INTO indexed_tar_entries VALUES
             (1, 1, 'a.jpg', 1024, 1536, 5, 48),
             (1, 0, 'a.jpg', 0, 512, 2, 48);",
        )?;
    }
    let conn = Connection::open(path)?;
    let mut stmt = conn.prepare("SELECT data_offset FROM indexed_tar_entries ORDER BY ordinal")?;
    let offsets = stmt
        .query_map([], |row| row.get::<_, u64>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(offsets, [512, 1536]);
    Ok(())
}

#[test]
fn payload_range_checks_bounds_and_overflow() -> indexed_tar::Result<()> {
    let mut entry = TarEntry {
        ordinal: 0,
        path: "a".into(),
        header_offset: 0,
        data_offset: 512,
        size: 10,
        entry_type: tar::EntryType::Regular,
    };
    assert_eq!(entry.data_range(522)?, 512..522);
    assert!(entry.data_range(521).is_err());
    entry.size = u64::MAX;
    assert!(entry.data_range(u64::MAX).is_err());
    Ok(())
}
