CREATE TABLE `/Root/TestTable` (
    `k` Int32 NOT NULL,
    `a` Int32 NOT NULL,
    `g` Int32 NOT NULL GENERATED ALWAYS AS (a) STORED,
    PRIMARY KEY (`k`),
    INDEX `idx_g` GLOBAL UNIQUE ON (`g`)
);
