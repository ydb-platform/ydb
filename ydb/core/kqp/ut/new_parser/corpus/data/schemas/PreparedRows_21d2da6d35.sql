CREATE TABLE `/Root/PreparedRows` (
    `id` Serial NOT NULL,
    `tag` String,
    `payload` Int32 DEFAULT Int32("7"),
    `g` Int32 GENERATED ALWAYS AS (id * 10 + COALESCE(payload, 0)) STORED,
    PRIMARY KEY (`id`)
);
