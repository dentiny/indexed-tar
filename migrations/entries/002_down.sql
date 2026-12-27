ALTER TABLE indexed_tar_entries RENAME TO indexed_tar_entries_previous;
CREATE TABLE indexed_tar_entries (
    archive_id UBIGINT NOT NULL REFERENCES indexed_tar_archives(archive_id),
    ordinal UBIGINT NOT NULL,
    path VARCHAR NOT NULL,
    header_offset UBIGINT NOT NULL,
    data_offset UBIGINT NOT NULL,
    size UBIGINT NOT NULL,
    entry_type UTINYINT NOT NULL,
    PRIMARY KEY (archive_id, ordinal)
);

INSERT INTO indexed_tar_entries
SELECT a.archive_id, e.ordinal, e.path, e.header_offset, e.data_offset, e.size, e.entry_type
FROM indexed_tar_entries_previous AS e
JOIN indexed_tar_archives AS a ON e.tarball_path = a.path;

DROP TABLE indexed_tar_entries_previous;
