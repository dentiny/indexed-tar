use std::sync::Arc;

use duckdb_session_wrapper::{ConnectionPool, ManagedConnection};
use indexed_tar::{
    import::TarImporter,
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
