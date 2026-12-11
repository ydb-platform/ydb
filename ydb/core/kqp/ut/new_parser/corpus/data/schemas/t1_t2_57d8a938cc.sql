CREATE TABLE `/Root/t1` (
    `a` Int64 NOT NULL,
    `b` Int64 NOT NULL,
    `c` Int64,
    PRIMARY KEY (`a`, `b`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/t2` (
    `a` Int64 NOT NULL,
    `b` Int64 NOT NULL,
    `c` Int64,
    PRIMARY KEY (`a`, `b`)
) WITH (STORE = COLUMN);
