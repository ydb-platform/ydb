CREATE TABLE `/Root/RevertKeys` (
    `Key` Uint32,
    `Value` String,
    PRIMARY KEY (`Key`),
    INDEX `by_value` GLOBAL UNIQUE ON (`Value`)
);
