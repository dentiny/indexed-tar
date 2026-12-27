//! Scan TAR archives and store member metadata in DuckDB.

mod importer;
mod writer;
pub use importer::{ImportMode, ImportSummary, TarImporter};
pub use writer::write_index;

use std::io::{ErrorKind, Read, Seek, SeekFrom};

use crate::{Error, Result, TarEntry};

/// Visit members of an uncompressed TAR in archive order, returning their count.
///
/// Scans from byte zero and seeks past payloads. GNU long names and local PAX
/// overrides are resolved by the tar crate. Paths must be UTF-8. Sparse files
/// and global PAX headers are unsupported. Two zero blocks must end the archive.
///
/// The callback may run before a later error is discovered. Commit any staged
/// index rows only after the entire scan succeeds.
pub async fn scan<R: tokio::io::AsyncRead + tokio::io::AsyncSeek + Unpin + Send + 'static>(
    mut reader: R,
    visit: impl FnMut(TarEntry) -> Result<()> + Send + 'static,
) -> Result<u64> {
    let size = tokio::io::AsyncSeekExt::seek(&mut reader, SeekFrom::End(0)).await?;
    let reader = tokio_util::io::SyncIoBridge::new(reader);
    tokio::task::spawn_blocking(move || scan_with_size(reader, size, visit)).await?
}

fn scan_with_size(
    mut reader: impl Read + Seek,
    size: u64,
    mut visit: impl FnMut(TarEntry) -> Result<()>,
) -> Result<u64> {
    reader.rewind()?;
    let mut archive = tar::Archive::new(reader);
    let mut count = 0;
    let mut next_header = 0;
    for member in archive.entries_with_seek()? {
        let mut member = member?;
        let entry_type = member.header().entry_type();
        if entry_type.is_pax_global_extensions() {
            return Err(Error::UnsupportedTar("global PAX header"));
        }
        if entry_type.is_gnu_sparse() {
            return Err(Error::UnsupportedTar("sparse member"));
        }
        if let Some(fields) = member.pax_extensions()? {
            for field in fields {
                let field = field?;
                let key = field.key_bytes();
                if key.starts_with(b"GNU.sparse.") || key == b"SCHILY.realsize" {
                    return Err(Error::UnsupportedTar("sparse member"));
                }
            }
        }
        let entry = TarEntry {
            ordinal: count,
            path: String::from_utf8(member.path_bytes().into_owned())
                .map_err(|_| Error::UnsupportedTar("non-UTF-8 member path"))?,
            header_offset: member.raw_header_position(),
            data_offset: member.raw_file_position(),
            size: member.size(),
            entry_type,
        };
        let end = entry.data_range(size)?.end;
        next_header = end
            .checked_next_multiple_of(512)
            .ok_or_else(|| std::io::Error::from(ErrorKind::InvalidData))?;
        visit(entry)?;
        count += 1;
    }

    // tar accepts EOF without a terminator. Require both blocks so a truncated
    // archive cannot be published as a complete index.
    let mut reader = archive.into_inner();
    let mut trailer = [0; 1024];
    reader.seek(SeekFrom::Start(next_header))?;
    reader.read_exact(&mut trailer)?;
    if trailer != [0; 1024] {
        return Err(std::io::Error::new(ErrorKind::InvalidData, "invalid TAR end marker").into());
    }
    Ok(count)
}
