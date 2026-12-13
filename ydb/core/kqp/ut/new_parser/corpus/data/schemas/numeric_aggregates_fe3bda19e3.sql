CREATE TABLE `/Root/numeric_aggregates` (
    `k` Uint64 NOT NULL,
    `group_key` Uint64 NOT NULL,
    `unsigned_value` Uint64 NOT NULL,
    `signed_value` Int64 NOT NULL,
    `float_value` Float NOT NULL,
    `large_float` Float NOT NULL,
    `double_value` Double NOT NULL,
    `optional_unsigned` Uint64,
    `optional_signed` Int64,
    `optional_float` Float,
    PRIMARY KEY (`k`)
) WITH (STORE = COLUMN);
