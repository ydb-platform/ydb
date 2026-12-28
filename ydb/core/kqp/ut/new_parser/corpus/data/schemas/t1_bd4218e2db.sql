CREATE TABLE `/Root/t1` (
    `a` Int64 NOT NULL,
    `s` String NOT NULL,
    `v` Int64,
    PRIMARY KEY (`a`, `s`),
    INDEX `idx_v` GLOBAL ON (`v`)
);
