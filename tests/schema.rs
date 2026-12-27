use std::io::Cursor;

use duckdb_session_wrapper::duckdb::Connection;
use indexed_tar::{Archive, TarEntry, import::write_index, read::TarIndex, schema};

#[test]
fn reopen_preserves_duplicate_names_in_archive_order() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("indexed_tar.duckdb");
    {
        let mut conn = Connection::open(&path)?;
        conn.execute_batch("LOAD duck_schema")?;
        schema::initialize(&conn)?;
        let tar = include_bytes!("../testdata/sample.tar");
        let archive = Archive {
            archive_id: 1,
            path: "sample.tar".into(),
            size: tar.len() as u64,
            etag: None,
            last_modified_us: None,
        };
        // A late failure must leave the same ID and path available for retry.
        let mut damaged = tar.to_vec();
        *damaged.last_mut().unwrap() = 1;
        assert!(write_index(&mut conn, &archive, Cursor::new(damaged)).is_err());
        assert_eq!(write_index(&mut conn, &archive, Cursor::new(tar))?, 3);
    }
    let conn = Connection::open(path)?;
    let index = TarIndex::open(&conn, "./sample.tar")?.unwrap();
    let entries = index.list()?;
    assert_eq!(entries.len(), 3);
    assert_eq!(index.list_prefix("aa")?, entries[1..2]);
    let last = index.get("a")?.unwrap();
    assert_eq!(last.data_offset, 4096);
    assert_eq!(last, entries[2]);
    assert_eq!(
        index.get_many(&["a", "missing", &entries[1].path, "a"])?,
        [
            Some(last.clone()),
            None,
            Some(entries[1].clone()),
            Some(last)
        ]
    );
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
