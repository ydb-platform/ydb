CREATE TABLE `/Root/docs` (
    `id` Int64 NOT NULL,
    `doc` JsonDocument,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
