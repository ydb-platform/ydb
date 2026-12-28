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
