CREATE TABLE `/Root/T` (
    `pk` Int64,
    `u` Int64,
    PRIMARY KEY (`pk`),
    INDEX `idx` GLOBAL UNIQUE ON (`u`)
);
