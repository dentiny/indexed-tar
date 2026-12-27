use duckdb_session_wrapper::ManagedConnection;
use indexed_tar::import::TarImporter;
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
    let counts = conn
        .prepare(
            "SELECT count(*) FROM indexed_tar_entries GROUP BY archive_id ORDER BY archive_id",
        )?
        .query_map([], |row| row.get::<_, i64>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(counts, [3, 3]);
    Ok(())
}
