mod common;
use std::io::Cursor;

use duckdb_session_wrapper::DatabaseTarget;
use indexed_tar::{Archive, Database, TarEntry, import::write_index, read::TarIndex, schema};

#[tokio::test]
async fn reopen_preserves_duplicate_names_in_archive_order()
-> Result<(), Box<dyn std::error::Error>> {
    let modified = "2026-01-02T03:04:05.123456+08:00".parse::<jiff::Timestamp>()?;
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
            last_modified: Some(modified),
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
        let undated = Archive {
            archive_id: 2,
            path: "undated.tar".into(),
            last_modified: None,
            ..archive
        };
        write_index(&conn, &undated, Cursor::new(tar)).await?;
        conn.close().await?;
    }
    let conn = Database::open(DatabaseTarget::Local(path), Default::default()).await?;
    let index = TarIndex::open(&conn, "./sample.tar").await?.unwrap();
    assert_eq!(index.archive().last_modified, Some(modified));
    assert_eq!(
        TarIndex::open(&conn, "undated.tar")
            .await?
            .unwrap()
            .archive()
            .last_modified,
        None
    );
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
