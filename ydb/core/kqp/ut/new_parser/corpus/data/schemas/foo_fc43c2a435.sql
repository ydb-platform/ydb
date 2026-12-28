CREATE TABLE `/Root/foo` (
    `id` Int64 NOT NULL,
    `name` String,
    `b` Int64,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
