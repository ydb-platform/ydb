CREATE TABLE `/Root/dups` (
    `id` Int64 NOT NULL,
    `k` Int64 NOT NULL,
    `v` Int64 NOT NULL,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
