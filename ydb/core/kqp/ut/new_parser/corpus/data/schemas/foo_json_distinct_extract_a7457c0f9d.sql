CREATE TABLE `/Root/foo_json_distinct_extract` (
    `a` Int64 NOT NULL,
    `b` Int32,
    `c` Utf8,
    `payload` JsonDocument,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
