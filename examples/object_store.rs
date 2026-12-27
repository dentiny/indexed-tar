//! Index one uncompressed S3 or OSS object locally and read a member by name.

use std::{env, error::Error};

use duckdb_session_wrapper::DatabaseTarget;
use indexed_tar::{Database, import::TarImporter, read::TarReader};
use opendal::{Operator, services::S3};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [provider, bucket, region, archive, member] = args.as_slice() else {
        return Err("usage: object_store <s3|oss> <bucket> <region> <object> <member>".into());
    };
    let service = S3::default().bucket(bucket).region(region);
    let op = Operator::new(match provider.as_str() {
        "s3" => service,
        "oss" => service
            .endpoint(&format!("https://s3.oss-{region}.aliyuncs.com"))
            .enable_virtual_host_style(),
        _ => return Err("expected s3 or oss".into()),
    })?;

    let conn = Database::open(DatabaseTarget::InMemory, Default::default()).await?;
    let importer = TarImporter::new(op.clone(), conn.clone()).await?;
    println!("Indexed {} members", importer.import(archive).await?);

    let reader = TarReader::new(op, conn.clone());
    let data = reader
        .read(archive, member)
        .await?
        .ok_or("missing member")?;
    println!("{member}: {} bytes", data.len());
    drop(importer);
    drop(reader);
    conn.close().await?;
    Ok(())
}
