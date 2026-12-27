use duckdb_session_wrapper::{
    ManagedConnection,
    duckdb::arrow::array::{Array, AsArray},
};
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
    let index = indexed_tar::read::TarIndex::open(&conn, "wds.tar")?.unwrap();
    let metadata = index.list_arrow()?;
    assert_eq!(metadata.num_rows(), 5);
    let empty = index.list_prefix_arrow("missing")?;
    assert_eq!(empty.num_rows(), 0);
    assert_eq!(empty.schema(), metadata.schema());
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
    let batch = reader
        .read_arrow(
            "wds.tar",
            &["002", "missing", key, key],
            &["META.JSON", "txt"],
        )
        .await?;
    let found = batch.column(1).as_boolean();
    assert!(found.value(0) && !found.value(1));
    let json = batch.column(2).as_binary::<i64>();
    assert!(json.is_null(0) && json.is_null(1));
    assert_eq!(json.value(2), sample.fields["meta.json"].as_ref());
    assert_eq!(json.value(2), json.value(3));
    assert_eq!(batch.column(3).as_binary::<i64>().value(2), b"updated");
    Ok(())
}
