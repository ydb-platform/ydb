CREATE TABLE `/Root/foo` (
    `id` Int64 NOT NULL,
    `str` String,
    `u_str` Utf8,
    `json` JsonDocument,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
