use duckdb_session_wrapper::ManagedConnection;
use indexed_tar::{import::TarImporter, read::TarIndex};
use opendal::{
    Operator,
    services::{Fs, Memory},
};

#[tokio::test]
async fn import_preserves_each_shard() -> indexed_tar::Result<()> {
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
    let importer = TarImporter::new(op, conn.try_clone()?).await?;
    assert_eq!(importer.import_many(&["a.tar", "b.tar"]).await?, [3, 3]);
    assert!(importer.import("./a.tar").await.is_err());
    for path in ["a.tar", "b.tar"] {
        let index = TarIndex::open(&conn, path)?.unwrap();
        assert_eq!(index.archive().path, path);
        assert_eq!(index.list()?.len(), 3);
    }
    assert!(TarIndex::open(&conn, "missing.tar")?.is_none());
    Ok(())
}
