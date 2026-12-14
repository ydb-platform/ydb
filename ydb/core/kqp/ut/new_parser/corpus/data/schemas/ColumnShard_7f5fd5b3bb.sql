CREATE TABLE `/Root/ColumnShard` (
    `a` Uint64 NOT NULL,
    `b` Int32,
    `c` Int64,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
