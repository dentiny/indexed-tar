//! Arrow output using the same Arrow version as DuckDB.

use std::{collections::HashSet, sync::Arc};

use duckdb_session_wrapper::duckdb::{
    arrow::{
        array::{ArrayRef, BooleanBuilder, LargeBinaryBuilder, StringBuilder},
        compute::concat_batches,
        record_batch::RecordBatch,
    },
    params,
};

use super::{TarIndex, TarReader};
use crate::{Error, Result};

impl TarIndex<'_> {
    /// List all member metadata in archive order without reading the TAR.
    pub fn list_arrow(&self) -> Result<RecordBatch> {
        self.list_prefix_arrow("")
    }

    /// Like [`Self::list_prefix`], returning one batch with the same columns as
    /// the entries table except for the archive ID.
    pub fn list_prefix_arrow(&self, prefix: &str) -> Result<RecordBatch> {
        let mut stmt = self.conn.prepare(Self::LIST_SQL)?;
        stmt.execute(params![self.archive.archive_id, prefix])?;
        let mut batches = Vec::new();
        while let Some(chunk) = stmt.step()? {
            batches.push(RecordBatch::from(chunk));
        }
        Ok(concat_batches(&stmt.schema(), &batches)?)
    }
}

impl TarReader {
    /// Read one row per requested key in order, including repetitions.
    ///
    /// The first columns are `key` (Utf8) and `found` (Boolean). Each requested
    /// field adds a nullable LargeBinary column in projection order. Missing
    /// fields are null, while empty files are valid zero-length values.
    /// Field names are ASCII-lowercased and must be unique and non-reserved.
    pub async fn read_arrow(
        &self,
        archive: &str,
        keys: &[&str],
        fields: &[&str],
    ) -> Result<RecordBatch> {
        let mut selected = HashSet::new();
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            let name = field.to_ascii_lowercase();
            if matches!(name.as_str(), "" | "key" | "found") || !selected.insert(name.clone()) {
                return Err(Error::InvalidField(name));
            }
            columns.push((name, LargeBinaryBuilder::new()));
        }
        let batch = self.sample_data(archive, keys, Some(selected)).await?;
        let mut names = StringBuilder::new();
        let mut found = BooleanBuilder::with_capacity(keys.len());
        for &key in keys {
            names.append_value(key);
            let slots = batch.slots.get(key);
            found.append_value(slots.is_some());
            for (field, builder) in &mut columns {
                let value = slots
                    .and_then(|s| s.get(field))
                    .and_then(|&i| batch.data[i].as_deref());
                builder.append_option(value);
            }
        }
        let mut arrays: Vec<(String, ArrayRef, bool)> = vec![
            ("key".to_owned(), Arc::new(names.finish()), false),
            ("found".to_owned(), Arc::new(found.finish()), false),
        ];
        for (field, mut builder) in columns {
            arrays.push((field, Arc::new(builder.finish()), true));
        }
        Ok(RecordBatch::try_from_iter_with_nullable(arrays)?)
    }
}
