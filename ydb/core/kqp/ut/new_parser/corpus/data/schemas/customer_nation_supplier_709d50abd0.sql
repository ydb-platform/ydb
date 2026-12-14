CREATE TABLE `/Root/customer` (
    `c_acctbal` Decimal(12,2),
    `c_address` Utf8,
    `c_comment` Utf8,
    `c_custkey` Int64 NOT NULL,
    `c_mktsegment` Utf8,
    `c_name` Utf8,
    `c_nationkey` Int32,
    `c_phone` Utf8,
    PRIMARY KEY (`c_custkey`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/nation` (
    `n_comment` Utf8,
    `n_name` Utf8,
    `n_nationkey` Int32 NOT NULL,
    `n_regionkey` Int32,
    PRIMARY KEY (`n_nationkey`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/supplier` (
    `s_acctbal` Decimal(12,2),
    `s_address` Utf8,
    `s_comment` Utf8,
    `s_name` Utf8,
    `s_nationkey` Int32,
    `s_phone` Utf8,
    `s_suppkey` Int64 NOT NULL,
    PRIMARY KEY (`s_suppkey`)
) WITH (STORE = COLUMN);
