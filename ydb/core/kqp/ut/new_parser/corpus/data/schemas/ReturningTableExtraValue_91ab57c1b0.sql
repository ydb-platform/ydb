CREATE TABLE `/Root/ReturningTableExtraValue` (
    `key` Serial NOT NULL,
    `value` Int32,
    `value2` Int32 DEFAULT Int32("2"),
    PRIMARY KEY (`key`)
);
