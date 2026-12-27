use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use duckdb_session_wrapper::ArrowAppender;
use duckdb_session_wrapper::duckdb::{
    Transaction,
    arrow::{
        array::{ArrayBuilder, ArrayRef, StringBuilder, UInt8Builder, UInt64Builder},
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
pub async fn write_index(
    db: &crate::Database,
    archive: &Archive,
    mut reader: impl tokio::io::AsyncRead + tokio::io::AsyncSeek + Unpin + Send + 'static,
) -> Result<u64> {
    let actual = tokio::io::AsyncSeekExt::seek(&mut reader, SeekFrom::End(0)).await?;
    if actual != archive.size {
        return Err(Error::ArchiveSize {
            expected: archive.size,
            actual,
        });
    }

    let archive = archive.clone();
    let reader = tokio_util::io::SyncIoBridge::new(reader);
    let guard = db.lock_writer().await;
    db.run(move |conn| {
        let _guard = guard;
        let tx = conn.transaction()?;
        let count = insert_index(&tx, &archive, reader, false)?;
        tx.commit()?;
        Ok(count)
    })
    .await
}

/// Caller owns the transaction, including any final object identity check.
pub(super) fn insert_index(
    tx: &Transaction<'_>,
    archive: &Archive,
    reader: impl Read + Seek,
    replace: bool,
) -> Result<u64> {
    if replace {
        tx.execute(
            "DELETE FROM indexed_tar_entries WHERE tarball_path = ?",
            [&archive.path],
        )?;
        tx.execute(
            "UPDATE indexed_tar_archives SET size = ?, etag = ?, last_modified = make_timestamptz(?::BIGINT)
             WHERE archive_id = ?",
            params![
                archive.size,
                archive.etag,
                archive.modified_micros(),
                archive.archive_id
            ],
        )?;
    } else {
        tx.execute(
            "INSERT INTO indexed_tar_archives
             (archive_id, path, size, etag, last_modified)
             VALUES (?, ?, ?, ?, make_timestamptz(?::BIGINT))",
            params![
                archive.archive_id,
                archive.path,
                archive.size,
                archive.etag,
                archive.modified_micros()
            ],
        )?;
    }
    let mut appender = ArrowAppender::new(tx, "indexed_tar_entries")?;
    let mut batch = EntryBatchBuilder::default();
    let count = super::scan_with_size(reader, archive.size, |entry| {
        batch.append(&archive.path, entry);
        if batch.len() == BATCH_SIZE {
            appender.append_batch(batch.finish()?)?;
        }
        Ok(())
    })?;
    if batch.len() > 0 {
        appender.append_batch(batch.finish()?)?;
    }
    appender.finish()?;
    Ok(count)
}

#[derive(Default)]
struct EntryBatchBuilder {
    tarball_path: StringBuilder,
    ordinal: UInt64Builder,
    path: StringBuilder,
    header_offset: UInt64Builder,
    data_offset: UInt64Builder,
    size: UInt64Builder,
    entry_type: UInt8Builder,
}

impl EntryBatchBuilder {
    fn len(&self) -> usize {
        self.ordinal.len()
    }

    fn append(&mut self, tarball_path: &str, entry: TarEntry) {
        self.tarball_path.append_value(tarball_path);
        self.ordinal.append_value(entry.ordinal);
        self.path.append_value(entry.path);
        self.header_offset.append_value(entry.header_offset);
        self.data_offset.append_value(entry.data_offset);
        self.size.append_value(entry.size);
        self.entry_type.append_value(entry.entry_type.as_byte());
    }

    // DuckDB appends by position. Keep columns in migration order.
    fn finish(&mut self) -> Result<RecordBatch> {
        Ok(RecordBatch::try_from_iter([
            (
                "tarball_path",
                Arc::new(self.tarball_path.finish()) as ArrayRef,
            ),
            ("ordinal", Arc::new(self.ordinal.finish())),
            ("path", Arc::new(self.path.finish())),
            ("header_offset", Arc::new(self.header_offset.finish())),
            ("data_offset", Arc::new(self.data_offset.finish())),
            ("size", Arc::new(self.size.finish())),
            ("entry_type", Arc::new(self.entry_type.finish())),
        ])?)
    }
}
