CREATE TABLE `/Root/olap` (
    `a` Int64 NOT NULL,
    `b` Int64 NOT NULL,
    `c` Int64 NOT NULL,
    PRIMARY KEY (`a`, `b`)
) WITH (STORE = COLUMN);
