CREATE TABLE `/Root/lineitem` (
    `id` Int64 NOT NULL,
    `l_partkey` Int64 NOT NULL,
    `l_quantity` Double,
    `l_extendedprice` Int64,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/part` (
    `p_partkey` Int64 NOT NULL,
    `p_brand` String,
    `p_container` String,
    PRIMARY KEY (`p_partkey`)
) WITH (STORE = COLUMN);
