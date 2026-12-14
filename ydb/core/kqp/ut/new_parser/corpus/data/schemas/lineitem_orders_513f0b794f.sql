CREATE TABLE `/Root/lineitem` (
    `l_comment` Utf8,
    `l_commitdate` Date,
    `l_discount` Decimal(12,2),
    `l_extendedprice` Decimal(12,2),
    `l_linenumber` Int32 NOT NULL,
    `l_linestatus` Utf8,
    `l_orderkey` Int64 NOT NULL,
    `l_partkey` Int64,
    `l_quantity` Decimal(12,2),
    `l_receiptdate` Date,
    `l_returnflag` Utf8,
    `l_shipdate` Date,
    `l_shipinstruct` Utf8,
    `l_shipmode` Utf8,
    `l_suppkey` Int64,
    `l_tax` Decimal(12,2),
    PRIMARY KEY (`l_orderkey`, `l_linenumber`)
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
