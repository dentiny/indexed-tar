//! Look up indexed members and read their byte ranges through OpenDAL.

mod planner;
mod reader;
mod sample;
pub use planner::{RangePlanner, ReadRange, ReadSlice};
pub use reader::{ReadRequest, ReaderConfig, TarReader};
pub use sample::{Sample, SampleRequest};

use duckdb_session_wrapper::duckdb::{
    self, Connection, OptionalExt, Row, ToSql, params, params_from_iter,
};

use crate::{Archive, Database, Result, TarEntry};

impl Database {
    /// List indexed archives by literal path prefix in path order. Use "" for all.
    pub async fn list_archives(&self, prefix: &str) -> Result<Vec<Archive>> {
        let prefix = opendal::raw::normalize_path(prefix);
        self.run(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT archive_id, path, size, etag, epoch_us(last_modified)
                 FROM indexed_tar_archives WHERE starts_with(path, ?) ORDER BY path",
            )?;
            let rows = stmt.query_map([prefix.trim_start_matches('/')], Archive::from_row)?;
            Ok(rows.collect::<duckdb::Result<_>>()?)
        })
        .await
    }

    /// Find every archive containing an exact member path, once each in path order.
    pub async fn archives_for_member(&self, member: &str) -> Result<Vec<Archive>> {
        let member = member.to_owned();
        self.run(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT archive_id, path, size, etag, epoch_us(last_modified)
                 FROM indexed_tar_archives
                 WHERE path IN (SELECT tarball_path FROM indexed_tar_entries WHERE path = ?)
                 ORDER BY path",
            )?;
            let rows = stmt.query_map([member], Archive::from_row)?;
            Ok(rows.collect::<duckdb::Result<_>>()?)
        })
        .await
    }
}

/// Asynchronous metadata queries scoped to one archive. No TAR access is required.
pub struct TarIndex {
    db: Database,
    archive: Archive,
}

impl TarIndex {
    /// Open by operator-relative path. Missing archives return `None`.
    pub async fn open(db: &Database, path: &str) -> Result<Option<Self>> {
        let path = opendal::raw::normalize_path(path);
        let archive = db
            .run(move |conn| Ok(Archive::lookup(conn, &path)?))
            .await?;
        Ok(archive.map(|archive| Self {
            db: db.clone(),
            archive,
        }))
    }

    /// Cached metadata as of open. Reopen after refreshing the index.
    pub fn archive(&self) -> &Archive {
        &self.archive
    }

    async fn query<T: Send + 'static>(
        &self,
        f: impl FnOnce(IndexQuery<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let tarball_path = self.archive.path.clone();
        self.db
            .run(move |conn| {
                f(IndexQuery {
                    conn,
                    tarball_path: &tarball_path,
                })
            })
            .await
    }

    /// Return the last occurrence of an exact member path, if present.
    pub async fn get(&self, path: &str) -> Result<Option<TarEntry>> {
        let path = path.to_owned();
        self.query(move |index| index.get(&path)).await
    }

    /// Preserve order, repeated paths and misses in one query.
    pub async fn get_many(&self, paths: &[&str]) -> Result<Vec<Option<TarEntry>>> {
        let paths = paths.iter().map(|p| p.to_string()).collect::<Vec<_>>();
        self.query(move |index| index.get_many(&paths)).await
    }

    /// List all members in archive order, including duplicates.
    pub async fn list(&self) -> Result<Vec<TarEntry>> {
        self.list_prefix("").await
    }

    /// Match a literal, case-sensitive prefix.
    pub async fn list_prefix(&self, prefix: &str) -> Result<Vec<TarEntry>> {
        let prefix = prefix.to_owned();
        self.query(move |index| index.list_prefix(&prefix)).await
    }
}

struct IndexQuery<'a> {
    conn: &'a Connection,
    tarball_path: &'a str,
}

impl IndexQuery<'_> {
    /// Return the last occurrence of an exact member path, if present.
    fn get(&self, path: &str) -> Result<Option<TarEntry>> {
        Ok(self
            .conn
            .query_row(
                "SELECT ordinal, path, header_offset, data_offset, size, entry_type
                 FROM indexed_tar_entries WHERE tarball_path = ? AND path = ?
                 ORDER BY ordinal DESC LIMIT 1",
                params![self.tarball_path, path],
                |row| entry(row, row.get(0)?),
            )
            .optional()?)
    }

    /// Like [`Self::get`] for each path, preserving order, repetitions and misses.
    fn get_many(&self, paths: &[String]) -> Result<Vec<Option<TarEntry>>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        // Bind only values. Each request position is distinct even for repeated paths.
        let placeholders = vec!["?"; paths.len()].join(",");
        let sql = format!(
            "SELECT e.ordinal, e.path, e.header_offset, e.data_offset, e.size, e.entry_type
             FROM unnest([{placeholders}]) WITH ORDINALITY AS r(path, pos)
             LEFT JOIN indexed_tar_entries e ON e.tarball_path = ? AND e.path = r.path
             QUALIFY row_number() OVER (PARTITION BY r.pos ORDER BY e.ordinal DESC) = 1
             ORDER BY r.pos"
        );
        let args = paths
            .iter()
            .map(|p| p as &dyn ToSql)
            .chain(std::iter::once(&self.tarball_path as &dyn ToSql));
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(args), |row| {
            row.get::<_, Option<u64>>(0)?
                .map(|ordinal| entry(row, ordinal))
                .transpose()
        })?;
        Ok(rows.collect::<duckdb::Result<_>>()?)
    }

    /// List all members with a literal, case-sensitive path prefix in archive order.
    fn list_prefix(&self, prefix: &str) -> Result<Vec<TarEntry>> {
        let mut stmt = self.conn.prepare(
            "SELECT ordinal, path, header_offset, data_offset, size, entry_type
             FROM indexed_tar_entries WHERE tarball_path = ? AND starts_with(path, ?)
             ORDER BY ordinal",
        )?;
        let rows = stmt.query_map(params![self.tarball_path, prefix], |row| {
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
