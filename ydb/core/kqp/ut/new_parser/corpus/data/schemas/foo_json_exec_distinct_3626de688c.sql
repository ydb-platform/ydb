CREATE TABLE `/Root/foo_json_exec_distinct` (
    `a` Int64 NOT NULL,
    `b` Int32,
    `payload` JsonDocument,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
