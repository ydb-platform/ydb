CREATE TABLE `/Root/floats` (
    `id` Uint64 NOT NULL,
    `k` Uint64,
    `f` Float,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
