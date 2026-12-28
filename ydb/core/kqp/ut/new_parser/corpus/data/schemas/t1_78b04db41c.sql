CREATE TABLE `/Root/t1` (
    `a` Int64 NOT NULL,
    `b` Int64,
    `c` Int64,
    `d` Int64,
    `e` Int64,
    `f` Decimal(22,9),
    `g` Utf8,
    `h` Double,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
