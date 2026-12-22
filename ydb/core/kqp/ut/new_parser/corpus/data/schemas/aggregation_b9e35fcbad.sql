CREATE TABLE `/Root/aggregation` (
    `id` Int64 NOT NULL,
    `k` Int64 NOT NULL,
    `payload` Int64 NOT NULL,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
