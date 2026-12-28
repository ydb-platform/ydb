CREATE TABLE `/Root/floats` (
    `id` Uint64 NOT NULL,
    `k` Int32,
    `f` Float,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
