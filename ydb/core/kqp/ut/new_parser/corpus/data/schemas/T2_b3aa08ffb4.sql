CREATE TABLE `/Root/T2` (
    `pk` Int64,
    `s1` Int64,
    `s2` Int64,
    `u` Int64,
    `data` Int64,
    PRIMARY KEY (`pk`),
    INDEX `i1` GLOBAL ON (`s1`),
    INDEX `i2` GLOBAL ON (`s2`) COVER (`data`),
    INDEX `iu` GLOBAL UNIQUE ON (`u`)
);
