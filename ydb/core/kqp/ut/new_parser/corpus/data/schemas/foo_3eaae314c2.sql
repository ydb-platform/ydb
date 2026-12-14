CREATE TABLE `/Root/foo` (
    `a` Int64 NOT NULL,
    `b` Int32,
    `timestamp` Timestamp,
    `jsonDoc` JsonDocument,
    `jsonDoc1` JsonDocument,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
