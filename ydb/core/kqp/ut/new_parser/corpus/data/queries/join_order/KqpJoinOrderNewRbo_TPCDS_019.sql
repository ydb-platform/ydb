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
    Avg(cs_quantity) AS agg1,
    Avg(cs_list_price) AS agg2,
    Avg(cs_coupon_amt) AS agg3,
    Avg(cs_sales_price) AS agg4
FROM
    `catalog_sales`
,
    `customer_demographics`
,
    `date_dim`
,
    `item`
,
    `promotion`
WHERE
    cs_sold_date_sk == d_date_sk
    AND cs_item_sk == i_item_sk
    AND cs_bill_cdemo_sk == cd_demo_sk
    AND cs_promo_sk == p_promo_sk
    AND cd_gender == 'F'
    AND cd_marital_status == 'W'
    AND cd_education_status == 'Primary'
    AND (p_channel_email == 'N' OR p_channel_event == 'N')
    AND d_year == 1998
GROUP BY
    i_item_id
ORDER BY
    i_item_id
LIMIT 100;
