use std::sync::Arc;

use duckdb_session_wrapper::ManagedConnection;
use futures::TryStreamExt;
use opendal::{Operator, blocking, options::ReaderOptions};
use tokio::{sync::Mutex, task::spawn_blocking};

use crate::{Archive, Error, Result, schema};

/// Policy for paths that are already indexed. New paths are always imported.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ImportMode {
    /// Fail on duplicate paths.
    #[default]
    Create,
    /// Trust the existing index without reading the object.
    SkipExisting,
    /// Rescan when size, ETag or modification time changes, or identity is unavailable.
    RefreshIfChanged,
    /// Always rescan and atomically replace the existing entries.
    Replace,
}

/// Totals for a completed prefix import.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ImportSummary {
    /// New and rebuilt archives, including empty TARs.
    pub written: u64,
    pub skipped: u64,
    /// Members in the archives written by this call.
    pub members: u64,
}

/// Imports uncompressed TARs from one OpenDAL storage root into a DuckDB index.
///
/// Use one writer per database. Each archive commits independently. Dropping
/// an import future does not cancel an already running blocking write.
pub struct TarImporter {
    operator: Operator,
    conn: Arc<Mutex<ManagedConnection>>,
    mode: ImportMode,
}

impl TarImporter {
    /// Initialize the index on a blocking thread. Preload `duck_schema` for offline use.
    pub async fn new(operator: Operator, conn: ManagedConnection) -> Result<Self> {
        spawn_blocking(move || {
            schema::initialize(&conn)?;
            Ok(Self {
                operator,
                conn: Arc::new(Mutex::new(conn)),
                mode: ImportMode::default(),
            })
        })
        .await?
    }

    /// Configure duplicate handling for import, import_many and import_prefix.
    pub fn with_mode(mut self, mode: ImportMode) -> Self {
        self.mode = mode;
        self
    }

    /// Return the number of members written, or zero for a skipped path.
    pub async fn import(&self, path: &str) -> Result<u64> {
        Ok(self.run(path, self.mode).await?.unwrap_or_default())
    }

    /// Import a new or changed archive, independently of the configured mode.
    /// Returns zero if unchanged.
    pub async fn refresh(&self, path: &str) -> Result<u64> {
        Ok(self
            .run(path, ImportMode::RefreshIfChanged)
            .await?
            .unwrap_or_default())
    }

    async fn run(&self, path: &str, mode: ImportMode) -> Result<Option<u64>> {
        let mut conn = self.conn.clone().lock_owned().await;
        let operator = blocking::Operator::new(self.operator.clone())?;
        let path = opendal::raw::normalize_path(path);
        spawn_blocking(move || {
            let previous = Archive::lookup(&conn, &path)?;
            if previous.is_some() {
                match mode {
                    ImportMode::Create => return Err(Error::AlreadyIndexed(path)),
                    ImportMode::SkipExisting => return Ok(None),
                    ImportMode::RefreshIfChanged | ImportMode::Replace => {}
                }
            }
            let meta = operator.stat(&path)?;
            let archive = Archive {
                archive_id: match &previous {
                    Some(old) => old.archive_id,
                    None => conn.query_row(
                        "SELECT coalesce(max(archive_id), 0) + 1 FROM indexed_tar_archives",
                        [],
                        |row| row.get(0),
                    )?,
                },
                path,
                size: meta.content_length(),
                etag: meta.etag().map(str::to_owned),
                last_modified_us: meta
                    .last_modified()
                    .map(|t| t.into_inner().as_microsecond()),
            };
            if mode == ImportMode::RefreshIfChanged
                && previous.as_ref() == Some(&archive)
                && (archive.etag.is_some() || archive.last_modified_us.is_some())
            {
                return Ok(None);
            }

            let mut options = ReaderOptions {
                chunk: Some(64 * 1024),
                ..Default::default()
            };
            if operator.info().capability().read_with_if_match() {
                options.if_match = archive.etag.clone();
            }
            let conditional = options.if_match.is_some();
            let reader = operator
                .reader_options(&archive.path, options)?
                .into_std_read(0..archive.size)?;
            let tx = conn.transaction()?;
            let replace = previous.is_some();
            let count = super::writer::insert_index(&tx, &archive, reader, replace)?;
            if !conditional {
                let after = operator.stat(&archive.path)?;
                if after.content_length() != meta.content_length()
                    || after.etag() != meta.etag()
                    || after.last_modified() != meta.last_modified()
                {
                    return Err(Error::StaleIndex(archive.path));
                }
            }
            tx.commit()?;
            Ok(Some(count))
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

    /// Recursively import files ending in `.tar` under an operator-relative prefix.
    /// Use a trailing slash for a directory, or an empty string for the entire root.
    /// Stop at the first error. Missing source objects never remove index rows.
    pub async fn import_prefix(&self, prefix: &str) -> Result<ImportSummary> {
        let prefix = opendal::raw::normalize_path(prefix);
        let prefix = prefix.trim_start_matches('/');
        let dir = prefix.rfind('/').map_or("", |i| &prefix[..=i]);
        let mut objects = self.operator.lister_with(dir).recursive(true).await?;
        let mut summary = ImportSummary::default();
        while let Some(object) = objects.try_next().await? {
            let path = object.path();
            if !path.starts_with(prefix) || !path.ends_with(".tar") || object.metadata().is_dir() {
                continue;
            }
            match self
                .run(path, self.mode)
                .await
                .map_err(|source| Error::Import {
                    path: path.to_owned(),
                    source: Box::new(source),
                })? {
                Some(count) => {
                    summary.written += 1;
                    summary.members += count;
                }
                None => summary.skipped += 1,
            }
        }
        Ok(summary)
    }
}
