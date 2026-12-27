use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use duckdb_session_wrapper::ArrowAppender;
use duckdb_session_wrapper::duckdb::{
    Connection,
    arrow::{
        array::{ArrayRef, StringArray, UInt8Array, UInt64Array},
        record_batch::RecordBatch,
    },
    params,
};

use crate::{Archive, Error, Result, TarEntry};

const BATCH_SIZE: usize = 2048;

/// Scan and insert a new archive and its members in one transaction.
///
/// Call [`crate::schema::initialize`] once before importing archives. The caller
/// supplies a unique archive ID and path. Existing indexes are never replaced.
/// Returns the number of members committed.
pub fn write_index(
    conn: &mut Connection,
    archive: &Archive,
    mut reader: impl Read + Seek,
) -> Result<u64> {
    let actual = reader.seek(SeekFrom::End(0))?;
    if actual != archive.size {
        return Err(Error::ArchiveSize {
            expected: archive.size,
            actual,
        });
    }

    let tx = conn.transaction()?;
    tx.execute(
        "INSERT INTO indexed_tar_archives
         (archive_id, path, size, etag, last_modified_us) VALUES (?, ?, ?, ?, ?)",
        params![
            archive.archive_id,
            archive.path,
            archive.size,
            archive.etag,
            archive.last_modified_us
        ],
    )?;
    let mut appender = ArrowAppender::new(&tx, "indexed_tar_entries")?;
    let mut rows = Vec::with_capacity(BATCH_SIZE);
    let count = super::scan_with_size(reader, actual, |entry| {
        rows.push(entry);
        if rows.len() == BATCH_SIZE {
            appender.append_batch(batch(archive.archive_id, &rows)?)?;
            rows.clear();
        }
        Ok(())
    })?;
    if !rows.is_empty() {
        appender.append_batch(batch(archive.archive_id, &rows)?)?;
    }
    appender.finish()?;
    tx.commit()?;
    Ok(count)
}

// DuckDB appends by position. Keep columns in migration order.
fn batch(archive_id: u64, rows: &[TarEntry]) -> Result<RecordBatch> {
    let column = |f: fn(&TarEntry) -> u64| -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(f)))
    };
    let paths = StringArray::from_iter_values(rows.iter().map(|row| row.path.as_str()));
    let types = UInt8Array::from_iter_values(rows.iter().map(|row| row.entry_type.as_byte()));
    Ok(RecordBatch::try_from_iter([
        (
            "archive_id",
            Arc::new(UInt64Array::from(vec![archive_id; rows.len()])) as ArrayRef,
        ),
        ("ordinal", column(|row| row.ordinal)),
        ("path", Arc::new(paths)),
        ("header_offset", column(|row| row.header_offset)),
        ("data_offset", column(|row| row.data_offset)),
        ("size", column(|row| row.size)),
        ("entry_type", Arc::new(types)),
    ])?)
}
