CREATE TABLE `/Root/T` (
    `pk` Int64,
    `s` Int64,
    `data` Int64 NOT NULL DEFAULT Int64("42"),
    PRIMARY KEY (`pk`),
    INDEX `idx` GLOBAL ON (`s`) COVER (`data`)
);
