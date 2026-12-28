CREATE TABLE `/Root/olapStore/olapTable` (
    `timestamp` Timestamp NOT NULL,
    `resource_id` Utf8,
    `uid` Utf8 NOT NULL,
    `level` Int32,
    `message` Utf8,
    `new_column1` Uint64,
    `json_payload` JsonDocument,
    PRIMARY KEY (`timestamp`, `uid`)
) WITH (STORE = COLUMN);
