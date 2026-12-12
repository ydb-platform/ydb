$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$ss = (
    SELECT
        i_item_id,
        Sum(ss_ext_sales_price) AS total_sales
    FROM
        `store_sales`
    ,
        `date_dim`
    ,
        `customer_address`
    ,
        `item`
    WHERE
        i_item_id IN (
            SELECT
                i_item_id
            FROM
                `item`
            WHERE
                i_color IN ('orchid', 'chiffon', 'lace')
        )
        AND ss_item_sk == i_item_sk
        AND ss_sold_date_sk == d_date_sk
        AND d_year == 2000
        AND d_moy == 1
        AND ss_addr_sk == ca_address_sk
        AND ca_gmt_offset == -8
    GROUP BY
        i_item_id
);

$cs = (
    SELECT
        i_item_id,
        Sum(cs_ext_sales_price) AS total_sales
    FROM
        `catalog_sales`
    ,
        `date_dim`
    ,
        `customer_address`
    ,
        `item`
    WHERE
        i_item_id IN (
            SELECT
                i_item_id
            FROM
                `item`
            WHERE
                i_color IN ('orchid', 'chiffon', 'lace')
        )
        AND cs_item_sk == i_item_sk
        AND cs_sold_date_sk == d_date_sk
        AND d_year == 2000
        AND d_moy == 1
        AND cs_bill_addr_sk == ca_address_sk
        AND ca_gmt_offset == -8
    GROUP BY
        i_item_id
);

$ws = (
    SELECT
        i_item_id,
        Sum(ws_ext_sales_price) AS total_sales
    FROM
        `web_sales`
    ,
        `date_dim`
    ,
        `customer_address`
    ,
        `item`
    WHERE
        i_item_id IN (
            SELECT
                i_item_id
            FROM
                `item`
            WHERE
                i_color IN ('orchid', 'chiffon', 'lace')
        )
        AND ws_item_sk == i_item_sk
        AND ws_sold_date_sk == d_date_sk
        AND d_year == 2000
        AND d_moy == 1
        AND ws_bill_addr_sk == ca_address_sk
        AND ca_gmt_offset == -8
    GROUP BY
        i_item_id
);

SELECT
    i_item_id,
    Sum(total_sales) AS total_sales
FROM (
    SELECT
        *
    FROM
        $ss AS ss
    UNION ALL
    SELECT
        *
    FROM
        $cs AS cs
    UNION ALL
    SELECT
        *
    FROM
        $ws AS ws
) AS tmp1
GROUP BY
    i_item_id
ORDER BY
    total_sales,
    i_item_id
LIMIT 100;
