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

CREATE TABLE `/Root/nation` (
    `n_comment` String,
    `n_name` String,
    `n_nationkey` Int32 NOT NULL,
    `n_regionkey` Int32,
    PRIMARY KEY (`n_nationkey`)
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

CREATE TABLE `/Root/region` (
    `r_comment` String,
    `r_name` String,
    `r_regionkey` Int32 NOT NULL,
    PRIMARY KEY (`r_regionkey`)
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
