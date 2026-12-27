mod common;
use std::io::Cursor;

use duckdb_session_wrapper::{DatabaseTarget, ManagedConnection};
use indexed_tar::{Archive, Database, TarEntry, import::write_index, read::TarIndex, schema};

#[tokio::test]
async fn reopen_preserves_duplicate_names_in_archive_order()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tokio::task::spawn_blocking(tempfile::tempdir).await??;
    let path = dir.path().join("indexed_tar.duckdb");
    {
        let conn = Database::open(DatabaseTarget::Local(path.clone()), common::options()).await?;
        schema::initialize(&conn).await?;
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
        assert!(
            write_index(&conn, &archive, Cursor::new(damaged))
                .await
                .is_err()
        );
        assert_eq!(write_index(&conn, &archive, Cursor::new(tar)).await?, 3);
        conn.close().await?;
    }
    // Reopen a populated v1 index and migrate it without rescanning the TAR.
    let conn = tokio::task::spawn_blocking(move || -> indexed_tar::Result<_> {
        let conn = ManagedConnection::open_local(path, &common::options())?;
        conn.execute_batch("CALL duck_schema_rollback('indexed_tar_entries')")?;
        Ok(Database::from(conn))
    })
    .await??;
    schema::initialize(&conn).await?;
    let index = TarIndex::open(&conn, "./sample.tar").await?.unwrap();
    let entries = index.list().await?;
    assert_eq!(entries.len(), 3);
    assert_eq!(index.list_prefix("aa").await?, entries[1..2]);
    let last = index.get("a").await?.unwrap();
    assert_eq!(last.data_offset, 4096);
    assert_eq!(last, entries[2]);
    assert_eq!(
        index
            .get_many(&["a", "missing", &entries[1].path, "a"])
            .await?,
        [
            Some(last.clone()),
            None,
            Some(entries[1].clone()),
            Some(last)
        ]
    );
    drop(index);
    conn.close().await?;
    tokio::task::spawn_blocking(move || dir.close()).await??;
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
