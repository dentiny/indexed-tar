//! Import two local archives, close the writer, then query the persisted index.

use std::error::Error;

use duckdb_session_wrapper::{ConnectionOptions, DatabaseTarget};
use indexed_tar::{
    Database,
    import::TarImporter,
    read::{TarIndex, TarReader},
};
use opendal::{Operator, services::Fs};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let op = Operator::new(Fs::default().root(concat!(env!("CARGO_MANIFEST_DIR"), "/testdata")))?;
    let dir = tokio::task::spawn_blocking(tempfile::tempdir).await??;
    let db = dir.path().join("index.duckdb");
    let options = ConnectionOptions::default();

    {
        let conn = Database::open(DatabaseTarget::Local(db.clone()), options.clone()).await?;
        let importer = TarImporter::new(op.clone(), conn.clone()).await?;
        let counts = importer
            .import_many(&["sample.tar", "webdataset.tar"])
            .await?;
        println!("Members per archive: {counts:?}");
        drop(importer);
        conn.close().await?;
    }

    let conn = Database::open(DatabaseTarget::Local(db), options).await?;
    let index = TarIndex::open(&conn, "webdataset.tar")
        .await?
        .ok_or("archive not indexed")?;
    for entry in index.list_prefix("train.v1/").await? {
        println!(
            "{} at {} ({} bytes)",
            entry.path, entry.data_offset, entry.size
        );
    }

    let reader = TarReader::new(op, conn.clone());
    let data = reader
        .read("sample.tar", "a")
        .await?
        .ok_or("missing member")?;
    println!("Last member named a: {}", std::str::from_utf8(&data)?);

    let files = reader
        .read_many("webdataset.tar", &["002.txt", "missing", "001.txt"])
        .await?;
    for file in files {
        println!(
            "Member: {:?}",
            file.as_deref().map(std::str::from_utf8).transpose()?
        );
    }

    let samples = reader
        .read_sample_fields(
            "webdataset.tar",
            &["train.v1/001", "002"],
            &["txt", "meta.json"],
        )
        .await?;
    for sample in samples.into_iter().flatten() {
        for (name, bytes) in sample.fields {
            println!("{} {name}: {}", sample.key, std::str::from_utf8(&bytes)?);
        }
    }
    drop(index);
    drop(reader);
    conn.close().await?;
    tokio::task::spawn_blocking(move || dir.close()).await??;
    Ok(())
}
