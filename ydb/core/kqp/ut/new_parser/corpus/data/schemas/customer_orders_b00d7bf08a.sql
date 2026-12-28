CREATE TABLE `/Root/customer` (
    `c_acctbal` Double,
    `c_address` String,
    `c_comment` String,
    `c_custkey` Int32 NOT NULL,
    `c_mktsegment` String,
    `c_name` String,
    `c_nationkey` Int32,
    `c_phone` String,
    PRIMARY KEY (`c_custkey`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/orders` (
    `o_clerk` String,
    `o_comment` String,
    `o_custkey` Int32,
    `o_orderdate` Date,
    `o_orderkey` Int32 NOT NULL,
    `o_orderpriority` String,
    `o_orderstatus` String,
    `o_shippriority` Int32,
    `o_totalprice` Double,
    PRIMARY KEY (`o_orderkey`)
) WITH (STORE = COLUMN);
