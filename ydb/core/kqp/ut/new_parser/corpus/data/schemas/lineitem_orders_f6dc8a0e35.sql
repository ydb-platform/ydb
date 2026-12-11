CREATE TABLE `/Root/lineitem` (
    `l_comment` String,
    `l_commitdate` Date,
    `l_discount` Double,
    `l_extendedprice` Double,
    `l_linenumber` Int32 NOT NULL,
    `l_linestatus` String,
    `l_orderkey` Int32 NOT NULL,
    `l_partkey` Int32,
    `l_quantity` Double,
    `l_receiptdate` Date,
    `l_returnflag` String,
    `l_shipdate` Date,
    `l_shipinstruct` String,
    `l_shipmode` String,
    `l_suppkey` Int32,
    `l_tax` Double,
    PRIMARY KEY (`l_orderkey`, `l_linenumber`)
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
