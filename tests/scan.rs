use std::io::Cursor;

use indexed_tar::import::scan;

const TAR: &[u8] = include_bytes!("../testdata/sample.tar");

#[tokio::test]
async fn offsets_address_original_bytes_after_extended_headers() -> indexed_tar::Result<()> {
    let entries = [
        ("a".to_owned(), b"abc".as_slice()),
        ("a".repeat(150), b""),
        ("a".to_owned(), b"last"),
    ];
    let count = scan(Cursor::new(TAR), move |entry| {
        let (name, data) = &entries[entry.ordinal as usize];
        assert_eq!(&entry.path, name);
        assert_eq!(entry.header_offset + 512, entry.data_offset);
        assert_eq!(entry.data_offset % 512, 0);
        let start = entry.data_offset as usize;
        assert_eq!(&TAR[start..start + entry.size as usize], *data);
        Ok(())
    })
    .await?;
    assert_eq!(count, 3);
    Ok(())
}

#[tokio::test]
async fn rejects_truncated_payload_and_trailer() {
    let trailer = TAR.len() - 1024;
    for end in [514, trailer, trailer + 512] {
        assert!(scan(Cursor::new(&TAR[..end]), |_| Ok(())).await.is_err());
    }
}
