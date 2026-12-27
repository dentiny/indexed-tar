CREATE TABLE indexed_tar_entries (
    tarball_path VARCHAR NOT NULL REFERENCES indexed_tar_archives(path),
    ordinal UBIGINT NOT NULL,
    path VARCHAR NOT NULL,
    header_offset UBIGINT NOT NULL,
    data_offset UBIGINT NOT NULL,
    size UBIGINT NOT NULL,
    entry_type UTINYINT NOT NULL,
    PRIMARY KEY (tarball_path, ordinal)
);
