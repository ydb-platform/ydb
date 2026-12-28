$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: Unknown alias: item */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    dt.d_year,
    item.i_brand_id AS brand_id,
    item.i_brand AS brand,
    Sum(ss_ext_sales_price) AS sum_agg
FROM
    `date_dim` AS dt
,
    `store_sales` as store_sales
,
    `item` as item
WHERE
    dt.d_date_sk == store_sales.ss_sold_date_sk
    AND store_sales.ss_item_sk == item.i_item_sk
    AND item.i_manufact_id == 436
    AND dt.d_moy == 12
GROUP BY
    dt.d_year,
    item.i_brand,
    item.i_brand_id
ORDER BY
    dt.d_year,
    sum_agg DESC,
    brand_id
LIMIT 100;
