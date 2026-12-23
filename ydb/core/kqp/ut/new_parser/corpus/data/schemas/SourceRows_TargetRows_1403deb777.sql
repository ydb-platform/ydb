CREATE TABLE `/Root/SourceRows` (
    `k` Int32 NOT NULL,
    `a` Int32,
    `b` Int32,
    PRIMARY KEY (`k`)
);

CREATE TABLE `/Root/TargetRows` (
    `k` Int32 NOT NULL,
    `a` Int32,
    `b` Int32,
    `g` Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
    PRIMARY KEY (`k`)
);
