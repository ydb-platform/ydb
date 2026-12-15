$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    Substring(CAST(r_reason_desc AS String), 1, 20) AS reason,
    Avg(ws_quantity) AS avg_ws_q,
    Avg(wr_refunded_cash) AS avg_wr_r,
    Avg(wr_fee) AS avg_wr_f
FROM
    `web_sales`
,
    `web_returns`
,
    `web_page`
,
    `customer_demographics` AS cd1
,
    `customer_demographics` AS cd2
,
    `customer_address`
,
    `date_dim`
,
    `reason`
WHERE
    ws_web_page_sk == wp_web_page_sk
    AND ws_item_sk == wr_item_sk
    AND ws_order_number == wr_order_number
    AND ws_sold_date_sk == d_date_sk AND d_year == 1998
    AND cd1.cd_demo_sk == wr_refunded_cdemo_sk
    AND cd2.cd_demo_sk == wr_returning_cdemo_sk
    AND ca_address_sk == wr_refunded_addr_sk
    AND r_reason_sk == wr_reason_sk
    AND
    (
        (
            cd1.cd_marital_status == 'M'
            AND
            cd1.cd_marital_status == cd2.cd_marital_status
            AND
            cd1.cd_education_status == '4 yr Degree'
            AND
            cd1.cd_education_status == cd2.cd_education_status
            AND
            ws_sales_price BETWEEN $to_decimal(100) AND $to_decimal(150)
        )
        OR
        (
            cd1.cd_marital_status == 'D'
            AND
            cd1.cd_marital_status == cd2.cd_marital_status
            AND
            cd1.cd_education_status == 'Primary'
            AND
            cd1.cd_education_status == cd2.cd_education_status
            AND
            ws_sales_price BETWEEN $to_decimal(50) AND $to_decimal(100)
        )
        OR
        (
            cd1.cd_marital_status == 'U'
            AND
            cd1.cd_marital_status == cd2.cd_marital_status
            AND
            cd1.cd_education_status == 'Advanced Degree'
            AND
            cd1.cd_education_status == cd2.cd_education_status
            AND
            ws_sales_price BETWEEN $to_decimal(150) AND $to_decimal(200)
        )
    )
    AND
    (
        (
            ca_country == 'United States'
            AND
            ca_state IN ('KY', 'GA', 'NM')
            AND ws_net_profit BETWEEN $to_decimal(100) AND $to_decimal(200)
        )
        OR
        (
            ca_country == 'United States'
            AND
            ca_state IN ('MT', 'OR', 'IN')
            AND ws_net_profit BETWEEN $to_decimal(150) AND $to_decimal(300)
        )
        OR
        (
            ca_country == 'United States'
            AND
            ca_state IN ('WI', 'MO', 'WV')
            AND ws_net_profit BETWEEN $to_decimal(50) AND $to_decimal(250)
        )
    )
GROUP BY
    r_reason_desc
ORDER BY
    Substring(CAST(r_reason_desc AS String), 1, 20),
    Avg(ws_quantity),
    Avg(wr_refunded_cash),
    Avg(wr_fee)
LIMIT 100;
