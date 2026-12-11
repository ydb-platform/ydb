CREATE TABLE `/Root/partsupp` (
    `ps_partkey` Int64 NOT NULL,
    `ps_suppkey` Int64 NOT NULL,
    PRIMARY KEY (`ps_partkey`, `ps_suppkey`)
) WITH (STORE = COLUMN);
