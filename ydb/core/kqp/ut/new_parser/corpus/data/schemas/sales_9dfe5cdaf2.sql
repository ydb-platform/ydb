CREATE TABLE `/Root/sales` (
    `id` Int64 NOT NULL,
    `k` Int64 NOT NULL,
    `v` Double,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
