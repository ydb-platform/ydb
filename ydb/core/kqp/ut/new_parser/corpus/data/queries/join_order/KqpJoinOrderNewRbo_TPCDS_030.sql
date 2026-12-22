$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    i_item_id,
    i_item_desc,
    i_current_price
FROM
    `item`
,
    `inventory`
,
    `date_dim`
,
    `catalog_sales`
WHERE
    i_current_price BETWEEN 22 AND (22 + 30)
    AND inv_item_sk == i_item_sk
    AND d_date_sk == inv_date_sk
    AND CAST(d_date AS Date) BETWEEN CAST('2001-06-02' AS Date) AND (
        CAST('2001-06-02' AS Date) + DateTime::IntervalFromDays(60)
    )
    AND i_manufact_id IN (678, 964, 918, 849)
    AND inv_quantity_on_hand BETWEEN 100 AND 500
    AND cs_item_sk == i_item_sk
GROUP BY
    i_item_id,
    i_item_desc,
    i_current_price
ORDER BY
    i_item_id
LIMIT 100;
