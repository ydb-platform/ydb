CREATE TABLE `/Root/t1` (
    `id` Int64 NOT NULL,
    `a` Int64 NOT NULL,
    `b` Int64 NOT NULL,
    `c` Double,
    `d` Int64,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
