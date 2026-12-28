CREATE TABLE `/Root/t` (
    `id` Int64 NOT NULL,
    `i32` Int32,
    `i64` Int64,
    `d` Double,
    `s` String,
    `u` Utf8,
    `j` Json,
    `jd` JsonDocument,
    `ts` Timestamp,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
