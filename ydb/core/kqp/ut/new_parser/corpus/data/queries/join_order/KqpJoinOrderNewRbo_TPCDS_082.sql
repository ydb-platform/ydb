$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: muted */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    Sum(ws_ext_discount_amt) AS `Excess Discount Amount`
FROM
    `web_sales`
,
    `item`
,
    `date_dim`
WHERE
    i_manufact_id == 269
    AND i_item_sk == ws_item_sk
    AND CAST(d_date AS Date) BETWEEN CAST('1998-03-18' AS Date) AND (
        CAST('1998-03-18' AS Date) + DateTime::IntervalFromDays(90)
    )
    AND d_date_sk == ws_sold_date_sk
    AND ws_ext_discount_amt > (
        SELECT
            CAST("1.3" as decimal(7,2)) * Avg(ws_ext_discount_amt)
        FROM
            `web_sales`
        ,
            `date_dim`
        WHERE
            ws_item_sk == i_item_sk
            AND CAST(d_date AS Date) BETWEEN CAST('1998-03-18' AS Date) AND (
                CAST('1998-03-18' AS Date) + DateTime::IntervalFromDays(90)
            )
            AND d_date_sk == ws_sold_date_sk
    )
ORDER BY
    Sum(ws_ext_discount_amt)
LIMIT 100;
