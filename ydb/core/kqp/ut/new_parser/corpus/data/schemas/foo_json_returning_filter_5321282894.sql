CREATE TABLE `/Root/foo_json_returning_filter` (
    `a` Int64 NOT NULL,
    `payload` JsonDocument,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
