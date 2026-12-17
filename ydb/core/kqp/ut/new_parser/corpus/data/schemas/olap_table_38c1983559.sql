CREATE TABLE `/Root/olap_table` (
    `id` Uint64 NOT NULL,
    `value` Float,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
