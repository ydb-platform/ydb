CREATE TABLE `/Root/T` (
    `pk` Int64,
    `u` Int64,
    `payload` Utf8,
    PRIMARY KEY (`pk`),
    INDEX `uniq` GLOBAL UNIQUE ON (`u`)
);
