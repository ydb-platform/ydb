CREATE TABLE `/Root/TestTable` (
    `k` Int32 NOT NULL,
    `dep` Int32 DEFAULT Int32("7"),
    `g` Int32 NOT NULL GENERATED ALWAYS AS (k * 100 + COALESCE(dep, 0)) STORED,
    PRIMARY KEY (`k`)
);
