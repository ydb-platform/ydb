CREATE TABLE `/Root/T` (
    `pk` Int64,
    `a` Int64,
    `b` Int64,
    PRIMARY KEY (`pk`),
    INDEX `idx` GLOBAL UNIQUE ON (`a`, `b`)
);
