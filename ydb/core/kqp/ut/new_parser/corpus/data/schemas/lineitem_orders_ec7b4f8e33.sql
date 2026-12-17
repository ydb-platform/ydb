CREATE TABLE `/Root/lineitem` (
    `l_orderkey` Int64 NOT NULL,
    `l_linenumber` Int32 NOT NULL,
    `l_commitdate` Date NOT NULL,
    `l_receiptdate` Date NOT NULL,
    PRIMARY KEY (`l_orderkey`, `l_linenumber`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/orders` (
    `o_orderkey` Int64 NOT NULL,
    `o_orderpriority` Utf8 NOT NULL,
    `o_orderdate` Date NOT NULL,
    PRIMARY KEY (`o_orderkey`)
) WITH (STORE = COLUMN);
