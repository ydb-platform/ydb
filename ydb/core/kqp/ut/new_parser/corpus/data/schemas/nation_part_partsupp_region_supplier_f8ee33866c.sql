CREATE TABLE `/Root/nation` (
    `n_comment` Utf8,
    `n_name` Utf8,
    `n_nationkey` Int32 NOT NULL,
    `n_regionkey` Int32,
    PRIMARY KEY (`n_nationkey`)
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

CREATE TABLE `/Root/region` (
    `r_comment` Utf8,
    `r_name` Utf8,
    `r_regionkey` Int32 NOT NULL,
    PRIMARY KEY (`r_regionkey`)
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
