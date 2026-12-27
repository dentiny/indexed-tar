# indexed-tar

Read individual files and WebDataset samples from uncompressed TAR archives
on local disk or object storage. Import each archive once into a DuckDB index.
Later reads look up byte offsets and fetch ranges through Apache OpenDAL.
The archive stays in place.

```rust
let image = reader.read("train.tar", "001.jpg").await?;
let files = reader.read_many("train.tar", &["002.jpg", "001.json"]).await?;
let samples = reader.read_sample_fields("train.tar", &["001", "002"], &["jpg", "json"]).await?;
```

## Quick start

From a checkout, use Rust with edition 2024 support and a DuckDB library
discoverable by the linker. Set `DUCKDB_LIB_DIR` to the directory containing
the library if needed. Alternatively, add `--features bundled` to Cargo commands
to compile DuckDB from source with a C++ toolchain.

`TarImporter::new` automatically force-installs and loads the
[duck_schema](https://github.com/dentiny/duckdb_schema_management) community
extension unless it is already loaded. The examples require network access.

```sh
cargo run --locked --example local
```

The [local example](examples/local.rs) imports both archives in
[testdata](testdata), closes the writer, and reopens the index. It prints
`Members per archive: [3, 5]` and `Last member named a: last`. The batch read
returns `only`, a missing member, and `other`, in that order. The temporary
index is removed when the example exits.

## Keep an index between runs

Use a stable database path and the same OpenDAL root for every access.
The index stores paths relative to that root. In a separate Rust project,
use a local checkout as a path dependency.

```toml
[dependencies]
indexed-tar = { path = "../indexed-tar" }
duckdb-session-wrapper = "0.2.2"
opendal = { version = "0.60", default-features = false, features = ["services-fs"] }
tokio = { version = "1", features = ["fs", "macros", "rt-multi-thread"] }
```

```rust
use duckdb_session_wrapper::DatabaseTarget;
use indexed_tar::{Database, import::{ImportMode, TarImporter}, read::TarReader};
use opendal::{Operator, services::Fs};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tokio::fs::canonicalize("testdata").await?;
    let op = Operator::new(Fs::default().root(root.to_str().ok_or("non-UTF-8 root")?))?;
    let conn = Database::open(DatabaseTarget::Local("index.duckdb".into()), Default::default()).await?;
    let importer = TarImporter::new(op.clone(), conn.clone()).await?
        .with_mode(ImportMode::RefreshIfChanged);
    let archive = "webdataset.tar";
    importer.import(archive).await?;

    let reader = TarReader::new(op, conn.clone());
    if let Some(bytes) = reader.read(archive, "001.txt").await? {
        println!("{}", std::str::from_utf8(&bytes)?);
    }
    drop(importer);
    drop(reader);
    conn.close().await?;
    Ok(())
}
```

Run with the repository's `testdata/` in the working directory. The first
run creates `index.duckdb`. Subsequent runs check the object for changes. For a
read-only application, open the existing database and construct `TarReader`
directly after applying any pending migrations. Only initialization and migration need `duck_schema`.

### Multiple TARs in one database

Archive paths are relative to one OpenDAL root. Two shards can contain the
same member name or sample key. Discover matching archives from DuckDB alone
and specify the archive for each read.

```rust
use indexed_tar::read::{ReadRequest, SampleRequest};

let all = conn.list_archives("").await?;
let train = conn.list_archives("train/").await?;
let matches = conn.archives_for_member("001.txt").await?;
let files = reader.read_many_from_archives(&[
    ReadRequest { archive: "train/a.tar", path: "001.txt" },
    ReadRequest { archive: "train/b.tar", path: "001.txt" },
]).await?;
let samples = reader.read_samples_from_archives(&[
    SampleRequest { archive: "train/b.tar", key: "001" },
    SampleRequest { archive: "train/a.tar", key: "001" },
]).await?;
```

Discovery returns each matching archive once in path order. Batch reads
preserve request order, duplicates and misses. They group requests by archive
and process one archive at a time, so range merging, sample grouping and
object checks stay local to each TAR. Each group uses its own index snapshot.
An unknown archive fails the batch.

### Resume or refresh an import

```rust
let summary = importer.import_prefix("train/").await?;
println!("{} written, {} skipped", summary.written, summary.skipped);
```

`import_prefix` recursively lists objects ending in `.tar`. Use `""` for the
whole root or `"train/shard-"` to match a filename prefix within a directory.
Deleted objects leave their index rows intact. Pass clones of one `Database`
to all writers so they share the lock covering ID allocation through commit.
Independently opened handles and separate pool conversions do not share this lock.

| ImportMode | Behavior for an indexed path |
| --- | --- |
| `Create` (default) | Return an error |
| `SkipExisting` | Skip without checking the object. Useful for resuming immutable datasets |
| `RefreshIfChanged` | Compare size, ETag and modification time. Rescan if any differ or both identity fields are absent |
| `Replace` | Always rescan, even if the metadata matches |

New paths are imported in every mode. `import_many(&["a.tar", "b.tar"])`
returns member counts in input order. A skipped archive and an empty TAR
both return zero. Prefix summaries count them separately. Each archive commits
independently. An error stops the call and preserves earlier commits.

`importer.refresh(path).await?` uses `RefreshIfChanged` for one path regardless
of the configured mode. A rebuild keeps the archive ID and replaces all member
rows atomically. On failure the old index survives, but it may be stale.
Reopen existing `TarIndex` handles after a refresh.

### Offline use

Install `duck_schema` for your DuckDB runtime version and platform before
going offline. Configure the import connection with
`ConnectionOptions::default().with_extension(ExtensionSpec::load_only("duck_schema"))`
to preload it without a download. Integration tests also expect the extension
to be installed locally.

## S3 and Alibaba Cloud OSS

The [object store example](examples/object_store.rs) uses the `s3` feature,
including OSS through its S3-compatible endpoint. Configure credentials for
the chosen provider through OpenDAL's S3 credential chain. For OSS, use
a dedicated environment with the RAM credentials mapped to
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for temporary credentials,
`AWS_SESSION_TOKEN`. Pass an object key relative to the bucket.

```sh
cargo run --locked --features s3 --example object_store -- s3 my-bucket us-west-2 train/a.tar 001.jpg
cargo run --locked --features s3 --example object_store -- oss my-bucket cn-hangzhou train/a.tar 001.jpg
```

The example reads object metadata and ranges, builds an in-memory index on
each run, and prints the member size. For repeated reads, use the persistent
index pattern above with the object store operator.

## Async I/O

Run I/O operations on Tokio. OpenDAL handles listing, object metadata and
range reads asynchronously. DuckDB and the TAR parser are synchronous, so
they run on blocking workers. The parser seeks through an async reader via
`SyncIoBridge` without buffering the entire archive.

When migrating callers, pass a shared `Database` to `schema::initialize`,
`write_index` and `TarIndex::open`. Await these calls, all metadata queries
and `scan`. The cached `archive()` getter stays synchronous. Both `scan` and
`write_index` take an owned Tokio `AsyncRead + AsyncSeek + Unpin + Send + 'static`
reader. The scan callback runs on a blocking worker and must be `Send + 'static`.

Drop readers, importers and index handles before awaiting `db.close()` on
the last handle if you need to wait for file closure. Automatic cleanup
inside Tokio runs in the background.

## Lookup and sample semantics

| Operation | Result |
| --- | --- |
| `TarIndex::open(&conn, path).await?` | Metadata access, or `None` for an unknown archive |
| `get`, `get_many` | Last occurrence of each exact member path |
| `list`, `list_prefix` | All occurrences in archive order, with literal prefix matching |
| `read`, `read_many` | Raw `Bytes` for files. Missing members return `None`. Empty files return `Some` with zero bytes |
| `read_samples` | All fields grouped by sample key |
| `read_sample_fields` | Only the requested fields, without a leading dot |

Batch reads preserve request order and repetitions. An unindexed archive
returns `Error::NotIndexed`. File reads reject links and other non-file entries.

WebDataset keys split at the first dot in the basename. For example,
`train.v1/001.meta.JSON` has key `train.v1/001` and field `meta.json`.
Fields use ASCII lowercase. The last matching field wins. Missing samples
return `None`. A known sample with no matching fields has an empty field map.
Sample lookup extracts keys from indexed paths at query time, which can
scan the archive's metadata.

## Tune range reads

```rust
use indexed_tar::read::{RangePlanner, ReaderConfig};

let reader = reader.with_config(ReaderConfig {
    concurrency: 4.try_into()?,
    planner: RangePlanner {
        max_gap_bytes: 64 * 1024,
        max_range_bytes: (4 * 1024 * 1024).try_into()?,
    },
});
```

| Setting | Default | Trade-off |
| --- | ---: | --- |
| `concurrency` | 8 | More in-flight reads per call can hide latency and use more memory |
| `max_gap_bytes` | 256 KiB | Larger gaps can save requests at the cost of extra bytes |
| `max_range_bytes` | 8 MiB | Larger windows reduce splitting. The limit includes gaps |

The reader returns the entire batch in memory. Limit the number of requested
members when payloads are large. To reuse a configured DuckDB pool, pass an
`Arc<ConnectionPool>` to `TarReader::from_pool`. Pool `max_idle` controls
retained idle connections independently of range concurrency.

## Inspect the index

[Archive rows](migrations/archives/001_up.sql) store the unique object path,
size, ETag and modification time in UTC microseconds when available.
[Entry rows](migrations/entries/002_up.sql) use `(tarball_path, ordinal)` as
their primary key. The operator-relative `tarball_path` references
`indexed_tar_archives.path`. The member name in `path` may repeat within a TAR.

For an existing index, run `indexed_tar::schema::initialize(&conn).await?`
once before opening read-only clients. `TarImporter::new` also runs this migration.
It rebuilds the entries table from the existing index without accessing TARs.
Allow disk space for a second copy of the entries during migration.

```sql
SELECT tarball_path, ordinal, path, header_offset, data_offset, size, entry_type
FROM indexed_tar_entries
WHERE tarball_path = 'webdataset.tar'
ORDER BY ordinal;
```

## Format and consistency limits

- Import requires a seekable, uncompressed TAR with UTF-8 member paths and
  two terminating zero blocks. GNU long names and local PAX overrides are
  supported. Sparse files, global PAX headers and gzip archives are unsupported.
- Keep indexed objects immutable. The reader uses conditional requests when
  the backend supports If-Match and an ETag is available. Otherwise it checks
  size and available identity metadata before fetching ranges. This cannot
  detect every same-size rewrite or prevent an overwrite during a read.
- If a rewrite can preserve all observed metadata, select `ImportMode::Replace`
  to force a rebuild. No mode hashes the full archive.

[MIT license](LICENSE)
