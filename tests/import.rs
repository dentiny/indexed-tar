mod common;
use std::sync::Arc;

use duckdb_session_wrapper::{ConnectionPool, DatabaseTarget, ManagedConnection};
use indexed_tar::{
    Database,
    import::{ImportMode, TarImporter},
    read::{RangePlanner, ReadRequest, ReaderConfig, SampleRequest, TarIndex, TarReader},
};
use opendal::{
    Operator,
    services::{Fs, Memory},
};

#[tokio::test]
async fn import_and_read_shards() -> indexed_tar::Result<()> {
    let dir = tokio::task::spawn_blocking(tempfile::tempdir).await??;
    for op in [
        Operator::new(Memory::default())?,
        Operator::new(Fs::default().root(dir.path().to_str().unwrap()))?,
    ] {
        check_import(op).await?;
    }
    tokio::task::spawn_blocking(move || dir.close()).await??;
    Ok(())
}

async fn check_import(op: Operator) -> indexed_tar::Result<()> {
    let tar = include_bytes!("../testdata/sample.tar");
    for path in ["a.tar", "b.tar"] {
        op.write(path, tar.as_slice()).await?;
    }
    let pool = tokio::task::spawn_blocking(|| {
        let conn = ManagedConnection::open_in_memory(&common::options())?;
        indexed_tar::Result::Ok(Arc::new(ConnectionPool::with_max_idle(conn, 1)))
    })
    .await??;
    let conn = Database::from(pool.clone());
    let importer = TarImporter::new(op.clone(), conn.clone()).await?;
    assert_eq!(importer.import_many(&["a.tar", "b.tar"]).await?, [3, 3]);
    assert!(importer.import("./a.tar").await.is_err());
    for path in ["a.tar", "b.tar"] {
        let index = TarIndex::open(&conn, path).await?.unwrap();
        assert_eq!(index.archive().path, path);
        assert_eq!(index.list().await?.len(), 3);
    }
    assert!(TarIndex::open(&conn, "missing.tar").await?.is_none());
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
    let dir = tokio::task::spawn_blocking(tempfile::tempdir).await??;
    let op = Operator::new(Fs::default().root(dir.path().to_str().unwrap()))?;
    let tar = include_bytes!("../testdata/sample.tar").as_slice();
    let replacement = include_bytes!("../testdata/webdataset.tar").as_slice();
    let path = "train/shard-a.tar";
    op.write(path, tar).await?;
    op.write("train/other.tar.gz", "ignored").await?;
    op.write("test/b.tar", tar).await?;
    let conn = Database::open(DatabaseTarget::InMemory, common::options()).await?;
    let importer = TarImporter::new(op.clone(), conn.clone())
        .await?
        .with_mode(ImportMode::SkipExisting);
    assert_eq!(importer.import_prefix("train/shard-").await?.members, 3);
    op.write("train/nested/b.tar", tar).await?;
    let summary = importer.import_prefix("train/").await?;
    assert_eq!(
        (summary.written, summary.skipped, summary.members),
        (1, 1, 3)
    );
    let before = TarIndex::open(&conn, path)
        .await?
        .unwrap()
        .archive()
        .clone();
    assert_eq!(importer.refresh(path).await?, 0);

    op.write(path, "broken").await?;
    assert_eq!(importer.import(path).await?, 0);
    assert!(importer.refresh(path).await.is_err());
    let index = TarIndex::open(&conn, path).await?.unwrap();
    assert_eq!(index.archive(), &before);
    assert_eq!(index.list().await?.len(), 3);

    op.write(path, replacement).await?;
    let importer = importer.with_mode(ImportMode::RefreshIfChanged);
    let summary = importer.import_prefix("train/").await?;
    assert_eq!(
        (summary.written, summary.skipped, summary.members),
        (1, 1, 5)
    );
    let index = TarIndex::open(&conn, path).await?.unwrap();
    assert_eq!(index.archive().archive_id, before.archive_id);
    assert!(index.get("a").await?.is_none());
    assert_eq!(index.list().await?.len(), 5);
    let importer = importer.with_mode(ImportMode::Replace);
    assert_eq!(importer.import(path).await?, 5);
    let reader = TarReader::new(op, conn);
    assert_eq!(reader.read(path, "001.txt").await?.unwrap(), "other");
    tokio::task::spawn_blocking(move || dir.close()).await??;
    Ok(())
}

#[tokio::test]
async fn shared_index_keeps_archives_separate() -> indexed_tar::Result<()> {
    let op = Operator::new(Memory::default())?;
    let a = "train/shard.tar";
    let b = "test/shard.tar";
    let tar = include_bytes!("../testdata/sample.tar").as_slice();
    op.write(a, tar).await?;
    op.write(b, tar).await?;
    let db = Database::open(DatabaseTarget::InMemory, common::options()).await?;
    let (first, second) = tokio::try_join!(
        TarImporter::new(op.clone(), db.clone()),
        TarImporter::new(op.clone(), db.clone())
    )?;
    tokio::try_join!(first.import(a), second.import(b))?;
    let all = db.list_archives("").await?;
    assert_eq!(
        all.iter().map(|v| v.path.as_str()).collect::<Vec<_>>(),
        [b, a]
    );
    assert_ne!(all[0].archive_id, all[1].archive_id);
    assert_eq!(db.archives_for_member("a").await?, all);
    assert_eq!(db.list_archives("train/").await?, all[1..]);

    op.write(a, include_bytes!("../testdata/webdataset.tar").as_slice())
        .await?;
    first.with_mode(ImportMode::Replace).import(a).await?;
    assert_eq!(db.archives_for_member("a").await?, all[..1]);
    let reader = TarReader::new(op, db);
    let files = reader
        .read_many_from_archives(&[
            ReadRequest {
                archive: a,
                path: "001.txt",
            },
            ReadRequest {
                archive: b,
                path: "a",
            },
            ReadRequest {
                archive: a,
                path: "a",
            },
            ReadRequest {
                archive: "./train/shard.tar",
                path: "001.txt",
            },
        ])
        .await?;
    assert_eq!(
        files,
        [
            Some("other".into()),
            Some("last".into()),
            None,
            Some("other".into())
        ]
    );
    let samples = reader
        .read_samples_from_archives(&[
            SampleRequest {
                archive: b,
                key: "001",
            },
            SampleRequest {
                archive: a,
                key: "001",
            },
        ])
        .await?;
    assert!(samples[0].is_none());
    assert_eq!(samples[1].as_ref().unwrap().fields["txt"], "other");
    Ok(())
}
