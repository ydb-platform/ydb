CREATE TABLE `/Root/nation` (
    `n_comment` String,
    `n_name` String,
    `n_nationkey` Int32 NOT NULL,
    `n_regionkey` Int32,
    PRIMARY KEY (`n_nationkey`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/partsupp` (
    `ps_availqty` Int32,
    `ps_comment` String,
    `ps_partkey` Int32 NOT NULL,
    `ps_suppkey` Int32 NOT NULL,
    `ps_supplycost` Double,
    PRIMARY KEY (`ps_partkey`, `ps_suppkey`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/supplier` (
    `s_acctbal` Double,
    `s_address` String,
    `s_comment` String,
    `s_name` String,
    `s_nationkey` Int32,
    `s_phone` String,
    `s_suppkey` Int32 NOT NULL,
    PRIMARY KEY (`s_suppkey`)
) WITH (STORE = COLUMN);
