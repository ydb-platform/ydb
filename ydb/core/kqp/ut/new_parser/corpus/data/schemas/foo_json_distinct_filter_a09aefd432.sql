CREATE TABLE `/Root/foo_json_distinct_filter` (
    `a` Int64 NOT NULL,
    `b` Int32,
    `payload` JsonDocument,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
