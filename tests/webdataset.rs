use duckdb_session_wrapper::ManagedConnection;
use indexed_tar::{import::TarImporter, read::TarReader};
use opendal::{Operator, services::Memory};

#[tokio::test]
async fn read_and_project_samples() -> indexed_tar::Result<()> {
    let op = Operator::new(Memory::default())?;
    op.write(
        "wds.tar",
        include_bytes!("../testdata/webdataset.tar").as_slice(),
    )
    .await?;
    let conn = ManagedConnection::open_in_memory(&Default::default())?;
    conn.execute_batch("LOAD duck_schema")?;
    TarImporter::new(op.clone(), conn.try_clone()?)
        .await?
        .import("wds.tar")
        .await?;
    let reader = TarReader::new(op, conn);
    let key = "train.v1/001";
    let samples = reader
        .read_samples("wds.tar", &[key, "missing", "001", key])
        .await?;
    let sample = samples[0].as_ref().unwrap();
    assert_eq!(sample.fields["txt"], "updated");
    assert_eq!(sample.fields["meta.json"], r#"{"id":1}"#);
    assert!(samples[1].is_none());
    assert_eq!(samples[2].as_ref().unwrap().fields["txt"], "other");
    assert_eq!(samples[0], samples[3]);

    let projected = reader
        .read_sample_fields("wds.tar", &["002", key], &["META.JSON"])
        .await?;
    assert!(projected[0].as_ref().unwrap().fields.is_empty());
    let fields = &projected[1].as_ref().unwrap().fields;
    assert_eq!(fields.len(), 1);
    assert_eq!(fields["meta.json"], sample.fields["meta.json"]);
    Ok(())
}
