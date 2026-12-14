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

CREATE TABLE `/Root/nation` (
    `n_comment` Utf8,
    `n_name` Utf8,
    `n_nationkey` Int32 NOT NULL,
    `n_regionkey` Int32,
    PRIMARY KEY (`n_nationkey`)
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

CREATE TABLE `/Root/partsupp` (
    `ps_availqty` Int32,
    `ps_comment` Utf8,
    `ps_partkey` Int64 NOT NULL,
    `ps_suppkey` Int64 NOT NULL,
    `ps_supplycost` Decimal(12,2),
    PRIMARY KEY (`ps_partkey`, `ps_suppkey`)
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
