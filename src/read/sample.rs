//! WebDataset samples grouped by the first dot in the final path component.

use std::collections::{BTreeMap, HashMap, HashSet};

use bytes::Bytes;
use duckdb_session_wrapper::duckdb::{ToSql, params_from_iter};

use super::{IndexQuery, TarReader, entry};
use crate::{Result, TarEntry};

/// A WebDataset sample key scoped to one TAR archive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SampleRequest<'a> {
    /// Operator-relative TAR path.
    pub archive: &'a str,
    /// Exact WebDataset sample key within the archive.
    pub key: &'a str,
}

/// A WebDataset sample with ASCII-lowercased field names and undecoded payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sample {
    pub key: String,
    pub fields: BTreeMap<String, Bytes>,
}

impl TarReader {
    /// Read all fields for each key in request order. Missing keys return `None`.
    /// For example, `train.v1/001.meta.JSON` belongs to `train.v1/001` with
    /// field `meta.json`. The last occurrence of each field wins.
    pub async fn read_samples(&self, archive: &str, keys: &[&str]) -> Result<Vec<Option<Sample>>> {
        self.samples(archive, keys, None).await
    }

    /// Read samples in request order without mixing fields across archives.
    pub async fn read_samples_from_archives(
        &self,
        requests: &[SampleRequest<'_>],
    ) -> Result<Vec<Option<Sample>>> {
        self.by_archive(
            requests.iter().map(|r| (r.archive, r.key)),
            async |archive, keys| self.read_samples(archive, keys).await,
        )
        .await
    }

    /// Read selected fields without a leading dot. Missing fields are omitted.
    /// An existing sample with no selected fields has an empty field map.
    pub async fn read_sample_fields(
        &self,
        archive: &str,
        keys: &[&str],
        fields: &[&str],
    ) -> Result<Vec<Option<Sample>>> {
        let fields = fields.iter().map(|f| f.to_ascii_lowercase()).collect();
        self.samples(archive, keys, Some(fields)).await
    }

    async fn samples(
        &self,
        archive: &str,
        keys: &[&str],
        fields: Option<HashSet<String>>,
    ) -> Result<Vec<Option<Sample>>> {
        let (archive, plan) = self
            .lookup(archive, keys, move |index, keys| {
                index.sample_plan(keys, fields.as_ref())
            })
            .await?;
        let data = self.read_entries(&archive, plan.entries).await?;
        Ok(keys
            .iter()
            .map(|&key| {
                let slots = plan.slots.get(key)?;
                let fields = slots
                    .iter()
                    .filter_map(|(field, &slot)| Some((field.clone(), data[slot].clone()?)))
                    .collect();
                Some(Sample {
                    key: key.to_owned(),
                    fields,
                })
            })
            .collect())
    }
}

#[derive(Default)]
struct SamplePlan {
    // Each field points into the flat batch consumed by the range reader.
    slots: HashMap<String, BTreeMap<String, usize>>,
    entries: Vec<Option<TarEntry>>,
}

impl IndexQuery<'_> {
    fn sample_plan(&self, keys: &[String], fields: Option<&HashSet<String>>) -> Result<SamplePlan> {
        let mut plan = SamplePlan::default();
        if keys.is_empty() {
            return Ok(plan);
        }
        let placeholders = vec!["?"; keys.len()].join(",");
        let sql = format!(
            r"SELECT ordinal, path, header_offset, data_offset, size, entry_type,
                     regexp_extract(path, '^((?:.*/)?[^./]+)\.([^/]+)$', 1) AS sample_key
              FROM indexed_tar_entries
              WHERE tarball_path = ? AND sample_key <> '' AND sample_key IN ({placeholders})
              ORDER BY ordinal"
        );
        let args = std::iter::once(&self.tarball_path as &dyn ToSql)
            .chain(keys.iter().map(|key| key as &dyn ToSql));
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(params_from_iter(args))?;
        while let Some(row) = rows.next()? {
            let member = entry(row, row.get(0)?)?;
            if member.entry_type.is_file() || member.entry_type.is_contiguous() {
                let key: String = row.get(6)?;
                let field = member.path[key.len() + 1..].to_ascii_lowercase();
                let slots = plan.slots.entry(key).or_default();
                if fields.is_some_and(|selected| !selected.contains(&field)) {
                    continue;
                }
                // Reuse the slot so only the last occurrence is fetched.
                let slot = slots.entry(field).or_insert_with(|| {
                    plan.entries.push(None);
                    plan.entries.len() - 1
                });
                plan.entries[*slot] = Some(member);
            }
        }
        Ok(plan)
    }
}
