CREATE TABLE `/Root/T` (
    `pk` Int64,
    `s` Int64 DEFAULT Int64("42"),
    `v` Int64,
    PRIMARY KEY (`pk`),
    INDEX `idx` GLOBAL ON (`s`)
);
