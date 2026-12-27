//! Look up indexed members and read their byte ranges through OpenDAL.

mod arrow;
mod planner;
mod reader;
mod sample;
pub use planner::{RangePlanner, ReadRange, ReadSlice};
pub use reader::{ReaderConfig, TarReader};
pub use sample::Sample;

use duckdb_session_wrapper::duckdb::{
    self, Connection, OptionalExt, Row, ToSql, params, params_from_iter,
};

use crate::{Archive, Result, TarEntry};

/// Synchronous metadata queries scoped to one indexed archive.
/// No TAR object or write access is required.
pub struct TarIndex<'a> {
    conn: &'a Connection,
    archive: Archive,
}

impl<'a> TarIndex<'a> {
    /// Look up an archive by its operator-relative path. Missing archives return `None`.
    pub fn open(conn: &'a Connection, path: &str) -> Result<Option<Self>> {
        let archive = conn
            .query_row(
                "SELECT archive_id, path, size, etag, last_modified_us
                 FROM indexed_tar_archives WHERE path = ?",
                [opendal::raw::normalize_path(path)],
                |row| {
                    Ok(Archive {
                        archive_id: row.get(0)?,
                        path: row.get(1)?,
                        size: row.get(2)?,
                        etag: row.get(3)?,
                        last_modified_us: row.get(4)?,
                    })
                },
            )
            .optional()?;
        Ok(archive.map(|archive| Self { conn, archive }))
    }

    /// Object metadata recorded at import time.
    pub fn archive(&self) -> &Archive {
        &self.archive
    }

    /// Return the last occurrence of an exact member path, if present.
    pub fn get(&self, path: &str) -> Result<Option<TarEntry>> {
        Ok(self
            .conn
            .query_row(
                "SELECT ordinal, path, header_offset, data_offset, size, entry_type
                 FROM indexed_tar_entries WHERE archive_id = ? AND path = ?
                 ORDER BY ordinal DESC LIMIT 1",
                params![self.archive.archive_id, path],
                |row| entry(row, row.get(0)?),
            )
            .optional()?)
    }

    /// Like [`Self::get`] for each path, preserving order, repetitions and misses.
    pub fn get_many(&self, paths: &[&str]) -> Result<Vec<Option<TarEntry>>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        // Bind only values. Each request position is distinct even for repeated paths.
        let placeholders = vec!["?"; paths.len()].join(",");
        let sql = format!(
            "SELECT e.ordinal, e.path, e.header_offset, e.data_offset, e.size, e.entry_type
             FROM unnest([{placeholders}]) WITH ORDINALITY AS r(path, pos)
             LEFT JOIN indexed_tar_entries e ON e.archive_id = ? AND e.path = r.path
             QUALIFY row_number() OVER (PARTITION BY r.pos ORDER BY e.ordinal DESC) = 1
             ORDER BY r.pos"
        );
        let args = paths
            .iter()
            .map(|p| p as &dyn ToSql)
            .chain(std::iter::once(&self.archive.archive_id as &dyn ToSql));
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(args), |row| {
            row.get::<_, Option<u64>>(0)?
                .map(|ordinal| entry(row, ordinal))
                .transpose()
        })?;
        Ok(rows.collect::<duckdb::Result<_>>()?)
    }

    const LIST_SQL: &'static str =
        "SELECT ordinal, path, header_offset, data_offset, size, entry_type
        FROM indexed_tar_entries WHERE archive_id = ? AND starts_with(path, ?)
        ORDER BY ordinal";

    /// List all members in archive order, including duplicate names.
    pub fn list(&self) -> Result<Vec<TarEntry>> {
        self.list_prefix("")
    }

    /// List all members with a literal, case-sensitive path prefix in archive order.
    pub fn list_prefix(&self, prefix: &str) -> Result<Vec<TarEntry>> {
        let mut stmt = self.conn.prepare(Self::LIST_SQL)?;
        let rows = stmt.query_map(params![self.archive.archive_id, prefix], |row| {
            entry(row, row.get(0)?)
        })?;
        Ok(rows.collect::<duckdb::Result<_>>()?)
    }
}

fn entry(row: &Row<'_>, ordinal: u64) -> duckdb::Result<TarEntry> {
    Ok(TarEntry {
        ordinal,
        path: row.get(1)?,
        header_offset: row.get(2)?,
        data_offset: row.get(3)?,
        size: row.get(4)?,
        entry_type: tar::EntryType::new(row.get(5)?),
    })
}
