ALTER TABLE indexed_tar_entries RENAME TO indexed_tar_entries_previous;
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

INSERT INTO indexed_tar_entries
SELECT a.path, e.ordinal, e.path, e.header_offset, e.data_offset, e.size, e.entry_type
FROM indexed_tar_entries_previous AS e
JOIN indexed_tar_archives AS a ON e.archive_id = a.archive_id;

DROP TABLE indexed_tar_entries_previous;
