CREATE TABLE `/Root/foo` (
    `id` Int64 NOT NULL,
    `level` Int32,
    `message` String,
    `payload` JsonDocument,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
