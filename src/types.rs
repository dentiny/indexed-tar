use std::ops::Range;

use duckdb_session_wrapper::duckdb::{self, Connection, OptionalExt};

use crate::{Error, Result};

/// An indexed TAR object in the configured storage root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Archive {
    pub archive_id: u64,
    pub path: String,
    /// Full object length in bytes.
    pub size: u64,
    pub etag: Option<String>,
    /// UTC microseconds since the Unix epoch.
    pub last_modified_us: Option<i64>,
}

impl Archive {
    pub(crate) fn lookup(conn: &Connection, path: &str) -> duckdb::Result<Option<Self>> {
        conn.prepare_cached(
            "SELECT archive_id, path, size, etag, last_modified_us
             FROM indexed_tar_archives WHERE path = ?",
        )?
        .query_row([path], Self::from_row)
        .optional()
    }

    pub(crate) fn from_row(row: &duckdb::Row<'_>) -> duckdb::Result<Self> {
        Ok(Archive {
            archive_id: row.get(0)?,
            path: row.get(1)?,
            size: row.get(2)?,
            etag: row.get(3)?,
            last_modified_us: row.get(4)?,
        })
    }
}

/// One member of an uncompressed TAR. Paths may repeat within an archive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TarEntry {
    /// Zero-based position among members in archive order.
    pub ordinal: u64,
    pub path: String,
    /// Byte offset of the member header, after any extension headers.
    pub header_offset: u64,
    /// First payload byte.
    pub data_offset: u64,
    /// Payload length without TAR padding.
    pub size: u64,
    /// Stored as the TAR type flag via `EntryType::as_byte`.
    pub entry_type: tar::EntryType,
}

impl TarEntry {
    /// Return the half-open payload range, rejecting overflow and truncated data.
    pub fn data_range(&self, archive_size: u64) -> Result<Range<u64>> {
        let end = self
            .data_offset
            .checked_add(self.size)
            .filter(|&end| end <= archive_size)
            .ok_or(Error::InvalidRange {
                offset: self.data_offset,
                size: self.size,
                archive_size,
            })?;
        Ok(self.data_offset..end)
    }
}
