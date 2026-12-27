use std::io::Cursor;

use indexed_tar::import::scan;
use tar::{Builder, Header};

fn fixture(long: &str) -> indexed_tar::Result<Vec<u8>> {
    let mut tar = Builder::new(Vec::new());
    let mut header = Header::new_ustar();
    header.set_size(3);
    tar.append_data(&mut header, "a", &b"abc"[..])?;
    let mut empty = Header::new_gnu();
    empty.set_size(0);
    tar.append_data(&mut empty, long, std::io::empty())?;
    tar.append_pax_extensions([("path", b"a".as_slice())])?;
    header.set_size(4);
    tar.append_data(&mut header, "placeholder", &b"last"[..])?;
    Ok(tar.into_inner()?)
}

#[test]
fn offsets_address_original_bytes_after_extended_headers() -> indexed_tar::Result<()> {
    let long = "a".repeat(150);
    let bytes = fixture(&long)?;
    let entries = [
        ("a", b"abc".as_slice()),
        (long.as_str(), b""),
        ("a", b"last"),
    ];
    let count = scan(Cursor::new(&bytes), |entry| {
        let (name, data) = entries[entry.ordinal as usize];
        assert_eq!(entry.path, name);
        assert_eq!(entry.header_offset + 512, entry.data_offset);
        assert_eq!(entry.data_offset % 512, 0);
        let start = entry.data_offset as usize;
        assert_eq!(&bytes[start..start + entry.size as usize], data);
        Ok(())
    })?;
    assert_eq!(count, 3);
    Ok(())
}

#[test]
fn rejects_truncated_payload_and_trailer() -> indexed_tar::Result<()> {
    let bytes = fixture(&"a".repeat(150))?;
    let trailer = bytes.len() - 1024;
    for end in [514, trailer, trailer + 512] {
        assert!(scan(Cursor::new(&bytes[..end]), |_| Ok(())).is_err());
    }
    Ok(())
}
