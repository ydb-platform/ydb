CREATE TABLE `/Root/TestTable` (
    `k` Int32 NOT NULL,
    `a` Int32,
    `r` Uint64 GENERATED ALWAYS AS (RandomNumber(1)) STORED,
    PRIMARY KEY (`k`),
    INDEX `idx_a` GLOBAL ON (`a`) COVER (`r`)
);
