$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: Grouping function should have source */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    i_item_id,
    s_state,
    Grouping(s_state) AS g_state,
    Avg(ss_quantity) AS agg1,
    Avg(ss_list_price) AS agg2,
    Avg(ss_coupon_amt) AS agg3,
    Avg(ss_sales_price) AS agg4
FROM
    `store_sales`
,
    `customer_demographics`
,
    `date_dim`
,
    `store`
,
    `item`
WHERE
    ss_sold_date_sk == d_date_sk
    AND ss_item_sk == i_item_sk
    AND ss_store_sk == s_store_sk
    AND ss_cdemo_sk == cd_demo_sk
    AND cd_gender == 'F'
    AND cd_marital_status == 'W'
    AND cd_education_status == 'Primary'
    AND d_year == 1998
    AND s_state IN ('TN', 'TN', 'TN', 'TN', 'TN', 'TN')
GROUP BY
    ROLLUP (i_item_id, s_state)
ORDER BY
    i_item_id,
    s_state
LIMIT 100;
