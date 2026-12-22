$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: Window and aggregation functions are not allowed in this context */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    i_item_id,
    i_item_desc,
    i_category,
    i_class,
    i_current_price,
    Sum(cs_ext_sales_price) AS itemrevenue,
    Sum(cs_ext_sales_price) * 100 / Sum(Sum(cs_ext_sales_price)) OVER (
        PARTITION BY
            i_class
    ) AS revenueratio
FROM
    `catalog_sales`
,
    `item`
,
    `date_dim`
WHERE
    cs_item_sk == i_item_sk
    AND i_category IN ('Jewelry', 'Sports', 'Books')
    AND cs_sold_date_sk == d_date_sk
    AND CAST(d_date AS Date) BETWEEN CAST('2001-01-12' AS Date) AND (
        CAST('2001-01-12' AS Date) + DateTime::IntervalFromDays(30)
    )
GROUP BY
    i_item_id,
    i_item_desc,
    i_category,
    i_class,
    i_current_price
ORDER BY
    i_category,
    i_class,
    i_item_id,
    i_item_desc,
    revenueratio
LIMIT 100;
