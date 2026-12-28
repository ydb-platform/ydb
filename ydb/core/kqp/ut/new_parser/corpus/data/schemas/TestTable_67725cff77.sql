CREATE TABLE `/Root/TestTable` (
    `k` Int32 NOT NULL,
    `a` Int32 NOT NULL,
    `b` Int32 NOT NULL,
    `g` Int32 NOT NULL GENERATED ALWAYS AS (a * 10 + b) STORED,
    PRIMARY KEY (`k`)
);
