CREATE TABLE `/Root/t1` (
    `a` Int64 NOT NULL,
    `b` Int64,
    `c` Int64,
    `d` Int64,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/t2` (
    `a` Int64 NOT NULL,
    `b` Int64,
    `c` Int64,
    `d` Decimal(14,3),
    `e` Decimal(12,2) NOT NULL,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
