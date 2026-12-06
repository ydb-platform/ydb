CREATE TABLE `/Root/TestTable` (
    `k` Int32 NOT NULL,
    `dep` Serial NOT NULL,
    `g` Int32 NOT NULL GENERATED ALWAYS AS (dep * 10) STORED,
    PRIMARY KEY (`k`)
);
