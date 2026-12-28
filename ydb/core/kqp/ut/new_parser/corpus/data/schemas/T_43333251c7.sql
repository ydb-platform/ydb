CREATE TABLE `/Root/T` (
    `pk` Int64,
    `s` Int64,
    `tag` Int64,
    PRIMARY KEY (`pk`),
    INDEX `idx` GLOBAL ON (`s`)
);
