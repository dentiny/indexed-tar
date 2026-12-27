use std::sync::Arc;

use duckdb_session_wrapper::{ConnectionPool, ManagedConnection};
use indexed_tar::{
    import::{ImportMode, TarImporter},
    read::{RangePlanner, ReaderConfig, TarIndex, TarReader},
};
use opendal::{
    Operator,
    services::{Fs, Memory},
};

#[tokio::test]
async fn import_and_read_shards() -> indexed_tar::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    for op in [
        Operator::new(Memory::default())?,
        Operator::new(Fs::default().root(dir.path().to_str().unwrap()))?,
    ] {
        check_import(op).await?;
    }
    Ok(())
}

async fn check_import(op: Operator) -> indexed_tar::Result<()> {
    let tar = include_bytes!("../testdata/sample.tar");
    for path in ["a.tar", "b.tar"] {
        op.write(path, tar.as_slice()).await?;
    }
    let conn = ManagedConnection::open_in_memory(&Default::default())?;
    conn.execute_batch("LOAD duck_schema")?;
    let importer = TarImporter::new(op.clone(), conn.try_clone()?).await?;
    assert_eq!(importer.import_many(&["a.tar", "b.tar"]).await?, [3, 3]);
    assert!(importer.import("./a.tar").await.is_err());
    for path in ["a.tar", "b.tar"] {
        let index = TarIndex::open(&conn, path)?.unwrap();
        assert_eq!(index.archive().path, path);
        assert_eq!(index.list()?.len(), 3);
    }
    assert!(TarIndex::open(&conn, "missing.tar")?.is_none());
    let pool = Arc::new(ConnectionPool::with_max_idle(conn, 1));
    let reader = TarReader::from_pool(op.clone(), pool.clone());
    assert_eq!(reader.read("a.tar", "a").await?.unwrap(), "last");
    let split_reader = TarReader::from_pool(op.clone(), pool).with_config(ReaderConfig {
        concurrency: std::num::NonZeroUsize::MIN,
        planner: RangePlanner {
            max_range_bytes: 2.try_into().unwrap(),
            ..Default::default()
        },
    });
    let data = split_reader
        .read_many("b.tar", &["a", "missing", &"a".repeat(150), "a"])
        .await?;
    assert_eq!(
        data,
        [
            Some("last".into()),
            None,
            Some("".into()),
            Some("last".into())
        ]
    );
    op.write("b.tar", "changed").await?;
    assert!(matches!(
        reader.read("b.tar", "a").await,
        Err(indexed_tar::Error::StaleIndex(_))
    ));
    Ok(())
}

#[tokio::test]
async fn resume_and_refresh_shards() -> indexed_tar::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let op = Operator::new(Fs::default().root(dir.path().to_str().unwrap()))?;
    let tar = include_bytes!("../testdata/sample.tar").as_slice();
    let replacement = include_bytes!("../testdata/webdataset.tar").as_slice();
    let path = "train/shard-a.tar";
    op.write(path, tar).await?;
    op.write("train/other.tar.gz", "ignored").await?;
    op.write("test/b.tar", tar).await?;
    let conn = ManagedConnection::open_in_memory(&Default::default())?;
    conn.execute_batch("LOAD duck_schema")?;
    let importer = TarImporter::new(op.clone(), conn.try_clone()?)
        .await?
        .with_mode(ImportMode::SkipExisting);
    assert_eq!(importer.import_prefix("train/shard-").await?.members, 3);
    op.write("train/nested/b.tar", tar).await?;
    let summary = importer.import_prefix("train/").await?;
    assert_eq!(
        (summary.written, summary.skipped, summary.members),
        (1, 1, 3)
    );
    let before = TarIndex::open(&conn, path)?.unwrap().archive().clone();
    assert_eq!(importer.refresh(path).await?, 0);

    op.write(path, "broken").await?;
    assert_eq!(importer.import(path).await?, 0);
    assert!(importer.refresh(path).await.is_err());
    let index = TarIndex::open(&conn, path)?.unwrap();
    assert_eq!(index.archive(), &before);
    assert_eq!(index.list()?.len(), 3);

    op.write(path, replacement).await?;
    let importer = importer.with_mode(ImportMode::RefreshIfChanged);
    let summary = importer.import_prefix("train/").await?;
    assert_eq!(
        (summary.written, summary.skipped, summary.members),
        (1, 1, 5)
    );
    let index = TarIndex::open(&conn, path)?.unwrap();
    assert_eq!(index.archive().archive_id, before.archive_id);
    assert!(index.get("a")?.is_none());
    assert_eq!(index.list()?.len(), 5);
    let importer = importer.with_mode(ImportMode::Replace);
    assert_eq!(importer.import(path).await?, 5);
    let reader = TarReader::new(op, conn);
    assert_eq!(reader.read(path, "001.txt").await?.unwrap(), "other");
    Ok(())
}
