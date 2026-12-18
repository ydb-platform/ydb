CREATE TABLE `/Root/t1` (
    `id` Int64 NOT NULL,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/t2` (
    `id` Int64 NOT NULL,
    `value` String NOT NULL,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
