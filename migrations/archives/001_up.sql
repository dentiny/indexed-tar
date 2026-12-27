CREATE TABLE indexed_tar_archives (
    archive_id UBIGINT PRIMARY KEY,
    path VARCHAR NOT NULL UNIQUE,
    size UBIGINT NOT NULL,
    etag VARCHAR,
    last_modified TIMESTAMPTZ
);
