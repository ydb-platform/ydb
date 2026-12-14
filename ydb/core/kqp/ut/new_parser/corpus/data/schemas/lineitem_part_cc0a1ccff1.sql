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

CREATE TABLE `/Root/part` (
    `p_brand` String,
    `p_comment` String,
    `p_container` String,
    `p_mfgr` String,
    `p_name` String,
    `p_partkey` Int32 NOT NULL,
    `p_retailprice` Double,
    `p_size` Int32,
    `p_type` String,
    PRIMARY KEY (`p_partkey`)
) WITH (STORE = COLUMN);
