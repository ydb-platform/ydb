CREATE TABLE `/Root/foo` (
    `id` Uint64 NOT NULL,
    `k` Int32,
    `f` Float,
    `d` Double,
    `g` Float,
    `iv` Interval,
    `v` Int64,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
