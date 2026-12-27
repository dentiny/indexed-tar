CREATE TABLE IF NOT EXISTS indexed_tar_archives (
    archive_id UBIGINT PRIMARY KEY,
    path VARCHAR NOT NULL UNIQUE,
    size UBIGINT NOT NULL,
    etag VARCHAR,
    last_modified_us BIGINT
);

CREATE TABLE IF NOT EXISTS indexed_tar_entries (
    archive_id UBIGINT NOT NULL REFERENCES indexed_tar_archives(archive_id),
    ordinal UBIGINT NOT NULL,
    path VARCHAR NOT NULL,
    header_offset UBIGINT NOT NULL,
    data_offset UBIGINT NOT NULL,
    size UBIGINT NOT NULL,
    entry_type UTINYINT NOT NULL,
    PRIMARY KEY (archive_id, ordinal)
);
