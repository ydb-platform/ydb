$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: Unknown alias: store_sales */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    dt.d_year,
    item.i_category_id,
    item.i_category,
    Sum(ss_ext_sales_price)
FROM
    `date_dim` AS dt
,
    `store_sales` as store_sales
,
    `item` as item
WHERE
    dt.d_date_sk == store_sales.ss_sold_date_sk
    AND store_sales.ss_item_sk == item.i_item_sk
    AND item.i_manager_id == 1
    AND dt.d_moy == 12
    AND dt.d_year == 1998
GROUP BY
    dt.d_year,
    item.i_category_id,
    item.i_category
ORDER BY
    Sum(ss_ext_sales_price) DESC,
    dt.d_year,
    item.i_category_id,
    item.i_category
LIMIT 100;
