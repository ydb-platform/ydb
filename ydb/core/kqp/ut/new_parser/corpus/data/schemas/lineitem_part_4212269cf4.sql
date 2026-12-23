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

CREATE TABLE `/Root/part` (
    `p_brand` Utf8,
    `p_comment` Utf8,
    `p_container` Utf8,
    `p_mfgr` Utf8,
    `p_name` Utf8,
    `p_partkey` Int64 NOT NULL,
    `p_retailprice` Decimal(12,2),
    `p_size` Int32,
    `p_type` Utf8,
    PRIMARY KEY (`p_partkey`)
) WITH (STORE = COLUMN);
