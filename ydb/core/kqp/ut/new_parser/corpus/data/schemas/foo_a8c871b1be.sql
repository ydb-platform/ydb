CREATE TABLE `/Root/foo` (
    `id` Int64 NOT NULL,
    `j` Json,
    `jd` JsonDocument,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
