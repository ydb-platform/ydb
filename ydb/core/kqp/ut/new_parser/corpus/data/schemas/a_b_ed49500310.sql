CREATE TABLE `/Root/a` (
    `id` Int64 NOT NULL,
    `payload` Int64 NOT NULL,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/b` (
    `id` Int64 NOT NULL,
    `k` Int64 NOT NULL,
    `payload` Int64 NOT NULL,
    PRIMARY KEY (`id`, `k`)
) WITH (STORE = COLUMN);
