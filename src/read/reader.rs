use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc};

use bytes::{Bytes, BytesMut};
use duckdb_session_wrapper::ConnectionPool;
use futures::{StreamExt, TryStreamExt, stream};
use opendal::Operator;

use super::{IndexQuery, RangePlanner, ReadRange};
use crate::{Archive, Database, Error, Result, TarEntry};

/// A member path scoped to one TAR archive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadRequest<'a> {
    /// Operator-relative TAR path.
    pub archive: &'a str,
    /// Exact member path within the archive.
    pub path: &'a str,
}

/// Reusable limits for a reader's range requests.
#[derive(Clone, Copy, Debug)]
pub struct ReaderConfig {
    /// Maximum in-flight range requests per call. Defaults to eight.
    pub concurrency: NonZeroUsize,
    /// Controls range merging and splitting.
    pub planner: RangePlanner,
}

impl Default for ReaderConfig {
    fn default() -> Self {
        Self {
            concurrency: NonZeroUsize::new(8).unwrap(),
            planner: RangePlanner::default(),
        }
    }
}

/// Reads indexed files from the same OpenDAL root used for import.
#[derive(Clone)]
pub struct TarReader {
    operator: Operator,
    db: Database,
    config: ReaderConfig,
}

impl TarReader {
    /// Use an async database handle or an existing managed connection.
    pub fn new(operator: Operator, db: impl Into<Database>) -> Self {
        Self {
            operator,
            db: db.into(),
            config: ReaderConfig::default(),
        }
    }

    /// Share an existing DuckDB pool while keeping read limits local to this reader.
    pub fn from_pool(operator: Operator, pool: Arc<ConnectionPool>) -> Self {
        Self::new(operator, pool)
    }

    /// Replace all read limits with the supplied configuration.
    pub fn with_config(mut self, config: ReaderConfig) -> Self {
        self.config = config;
        self
    }

    /// Override range merging and splitting limits.
    pub fn with_planner(mut self, planner: RangePlanner) -> Self {
        self.config.planner = planner;
        self
    }

    /// Set the maximum number of in-flight range requests per call.
    pub fn with_concurrency(mut self, concurrency: NonZeroUsize) -> Self {
        self.config.concurrency = concurrency;
        self
    }

    /// Read the last occurrence of a file. Missing members return `None`.
    pub async fn read(&self, archive: &str, path: &str) -> Result<Option<Bytes>> {
        Ok(self.read_many(archive, &[path]).await?.pop().flatten())
    }

    /// Return one result per path, in input order. Empty files yield empty bytes.
    /// Unknown archives and non-file members are errors. Links are never followed.
    pub async fn read_many(&self, archive: &str, paths: &[&str]) -> Result<Vec<Option<Bytes>>> {
        let (archive, entries) = self
            .lookup(archive, paths, |index, paths| match paths {
                [path] => Ok(vec![index.get(path)?]),
                _ => index.get_many(paths),
            })
            .await?;
        self.read_entries(&archive, entries).await
    }

    /// Read members across archives in request order.
    /// Each archive has its own range plan and object identity check.
    pub async fn read_many_from_archives(
        &self,
        requests: &[ReadRequest<'_>],
    ) -> Result<Vec<Option<Bytes>>> {
        self.by_archive(
            requests.iter().map(|r| (r.archive, r.path)),
            async |archive, paths| self.read_many(archive, paths).await,
        )
        .await
    }

    pub(super) async fn by_archive<'a, T>(
        &self,
        requests: impl ExactSizeIterator<Item = (&'a str, &'a str)>,
        read: impl AsyncFn(&str, &[&str]) -> Result<Vec<Option<T>>>,
    ) -> Result<Vec<Option<T>>> {
        let mut groups = BTreeMap::new();
        let count = requests.len();
        for (slot, (archive, key)) in requests.enumerate() {
            let path = opendal::raw::normalize_path(archive);
            let (slots, keys) = groups
                .entry(path)
                .or_insert_with(|| (Vec::new(), Vec::new()));
            slots.push(slot);
            keys.push(key);
        }
        // Reuse the full configured range budget for one object at a time.
        let mut out: Vec<_> = (0..count).map(|_| None).collect();
        for (path, (slots, keys)) in groups {
            let values = read(&path, &keys).await?;
            for (slot, value) in slots.into_iter().zip(values) {
                out[slot] = value;
            }
        }
        Ok(out)
    }

    pub(super) async fn lookup<T: Send + 'static>(
        &self,
        archive: &str,
        keys: &[&str],
        query: impl FnOnce(&IndexQuery<'_>, &[String]) -> Result<T> + Send + 'static,
    ) -> Result<(Archive, T)> {
        let name = archive.to_owned();
        let keys: Vec<_> = keys.iter().map(|key| key.to_string()).collect();
        self.db
            .run(move |conn| {
                // Keep object identity and member offsets in the same refresh snapshot.
                let tx = conn.transaction()?;
                let archive = Archive::lookup(&tx, &opendal::raw::normalize_path(&name))?
                    .ok_or(Error::NotIndexed(name))?;
                let index = IndexQuery {
                    conn: &tx,
                    archive_id: archive.archive_id,
                };
                let result = query(&index, &keys)?;
                tx.commit()?;
                Ok((archive, result))
            })
            .await
    }

    pub(super) async fn read_entries(
        &self,
        archive: &Archive,
        entries: Vec<Option<TarEntry>>,
    ) -> Result<Vec<Option<Bytes>>> {
        let mut plan = self.config.planner.plan(archive.size, &entries)?.peekable();
        let mut results = Vec::with_capacity(entries.len());
        for entry in entries {
            results.push(match entry {
                None => None,
                Some(e) if e.entry_type.is_file() || e.entry_type.is_contiguous() => {
                    Some(Payload::Single(Bytes::new()))
                }
                Some(_) => return Err(Error::UnsupportedTar("not a regular file")),
            });
        }
        if plan.peek().is_some() {
            let etag = self.check_archive(archive).await?;
            // Ordered delivery lets split members append directly, even if later
            // requests finish first.
            let mut reads = stream::iter(plan)
                .map(|range| self.fetch(&archive.path, etag, range))
                .buffered(self.config.concurrency.get());
            while let Some((range, bytes)) = reads.try_next().await? {
                for slice in range.slices {
                    if let Some(payload) = &mut results[slice.request_index] {
                        payload.append(bytes.slice(slice.range));
                    }
                }
            }
        }
        Ok(results
            .into_iter()
            .map(|p| p.map(Payload::finish))
            .collect())
    }

    // Prefer a conditional GET. A preflight stat alone cannot prevent a later overwrite.
    async fn check_archive<'a>(&self, archive: &'a Archive) -> Result<Option<&'a str>> {
        if self.operator.info().capability().read_with_if_match() && archive.etag.is_some() {
            return Ok(archive.etag.as_deref());
        }
        let meta = self.operator.stat(&archive.path).await?;
        if meta.content_length() != archive.size
            || archive
                .etag
                .as_deref()
                .is_some_and(|tag| Some(tag) != meta.etag())
            || archive.last_modified_us.is_some_and(|ts| {
                Some(ts)
                    != meta
                        .last_modified()
                        .map(|t| t.into_inner().as_microsecond())
            })
        {
            return Err(Error::StaleIndex(archive.path.clone()));
        }
        Ok(None)
    }

    async fn fetch(
        &self,
        path: &str,
        etag: Option<&str>,
        read: ReadRange,
    ) -> Result<(ReadRange, Bytes)> {
        let mut request = self.operator.read_with(path).range(read.range.clone());
        if let Some(tag) = etag {
            request = request.if_match(tag);
        }
        let buffer = match request.await {
            Err(e) if e.kind() == opendal::ErrorKind::ConditionNotMatch => {
                return Err(Error::StaleIndex(path.to_owned()));
            }
            result => result?,
        };
        let expected = read.range.end - read.range.start;
        if buffer.len() as u64 != expected {
            return Err(Error::RangeLength {
                offset: read.range.start,
                expected,
                actual: buffer.len() as u64,
            });
        }
        Ok((read, buffer.to_bytes()))
    }
}

// Keep a zero-copy slice unless a member spans multiple requests.
enum Payload {
    Single(Bytes),
    Split(BytesMut),
}

impl Payload {
    fn append(&mut self, chunk: Bytes) {
        match self {
            Self::Single(first) if first.is_empty() => *first = chunk,
            Self::Single(first) => {
                let mut buf = BytesMut::from(first.as_ref());
                buf.extend_from_slice(&chunk);
                *self = Self::Split(buf);
            }
            Self::Split(buf) => buf.extend_from_slice(&chunk),
        }
    }

    fn finish(self) -> Bytes {
        match self {
            Self::Single(bytes) => bytes,
            Self::Split(buf) => buf.freeze(),
        }
    }
}
