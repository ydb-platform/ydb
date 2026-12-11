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

CREATE TABLE `/Root/orders` (
    `o_clerk` Utf8,
    `o_comment` Utf8,
    `o_custkey` Int64,
    `o_orderdate` Date,
    `o_orderkey` Int64 NOT NULL,
    `o_orderpriority` Utf8,
    `o_orderstatus` Utf8,
    `o_shippriority` Int32,
    `o_totalprice` Decimal(12,2),
    PRIMARY KEY (`o_orderkey`)
) WITH (STORE = COLUMN);
