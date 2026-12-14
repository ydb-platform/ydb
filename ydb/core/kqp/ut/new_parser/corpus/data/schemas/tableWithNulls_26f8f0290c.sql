CREATE TABLE `/Root/tableWithNulls` (
    `id` Int32 NOT NULL,
    `resource_id` Utf8,
    `level` Int32,
    `binary_str` String,
    `jsonval` Json,
    `jsondoc` JsonDocument,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
