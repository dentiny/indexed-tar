use std::sync::Arc;

use duckdb_session_wrapper::ManagedConnection;
use opendal::{Operator, blocking, options::ReaderOptions};
use tokio::{sync::Mutex, task::spawn_blocking};

use crate::{Archive, Result, schema};

/// Imports uncompressed TARs from one OpenDAL storage root into a DuckDB index.
///
/// Use one writer per database. Each archive commits independently. Dropping
/// an import future does not cancel an already running blocking write.
pub struct TarImporter {
    operator: Operator,
    conn: Arc<Mutex<ManagedConnection>>,
}

impl TarImporter {
    /// Initialize the index on a blocking thread. Preload `duck_schema` for offline use.
    pub async fn new(operator: Operator, conn: ManagedConnection) -> Result<Self> {
        spawn_blocking(move || {
            schema::initialize(&conn)?;
            Ok(Self {
                operator,
                conn: Arc::new(Mutex::new(conn)),
            })
        })
        .await?
    }

    /// Import a new object relative to the operator root. Returns the member count.
    /// A duplicate path fails without replacing the existing index.
    pub async fn import(&self, path: &str) -> Result<u64> {
        let mut conn = self.conn.clone().lock_owned().await;
        let operator = blocking::Operator::new(self.operator.clone())?;
        let path = opendal::raw::normalize_path(path);
        spawn_blocking(move || {
            let meta = operator.stat(&path)?;
            let archive = Archive {
                archive_id: conn.query_row(
                    "SELECT coalesce(max(archive_id), 0) + 1 FROM indexed_tar_archives",
                    [],
                    |row| row.get(0),
                )?,
                path,
                size: meta.content_length(),
                etag: meta.etag().map(str::to_owned),
                last_modified_us: meta
                    .last_modified()
                    .map(|t| t.into_inner().as_microsecond()),
            };

            // Bound read-ahead while letting nearby headers share a range request.
            let mut options = ReaderOptions {
                chunk: Some(64 * 1024),
                ..Default::default()
            };
            if operator.info().capability().read_with_if_match() {
                options.if_match = archive.etag.clone();
            }
            let reader = operator
                .reader_options(&archive.path, options)?
                .into_std_read(0..archive.size)?;
            super::write_index(&mut conn, &archive, reader)
        })
        .await?
    }

    /// Import in order and return per-archive member counts. Stop at the first error.
    pub async fn import_many(&self, paths: &[&str]) -> Result<Vec<u64>> {
        let mut counts = Vec::with_capacity(paths.len());
        for path in paths {
            counts.push(self.import(path).await?);
        }
        Ok(counts)
    }
}
