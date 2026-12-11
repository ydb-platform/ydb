CREATE TABLE `/Root/TestTable` (
    `k` Int32 NOT NULL,
    `dep` Int32 DEFAULT Int32("40"),
    `g` Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(dep, 0) + 1) STORED,
    PRIMARY KEY (`k`)
);
