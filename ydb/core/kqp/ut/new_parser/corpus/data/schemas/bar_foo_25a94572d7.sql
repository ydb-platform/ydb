CREATE TABLE `/Root/bar` (
    `id` Int64 NOT NULL,
    `id2` Int64 NOT NULL,
    `lastname` String,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/foo` (
    `id` Int64 NOT NULL,
    `id2` Int64 NOT NULL,
    `name` String,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
