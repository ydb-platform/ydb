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
    Count(DISTINCT ws_order_number) AS `order count`,
    Sum(ws_ext_ship_cost) AS `total shipping cost`,
    Sum(ws_net_profit) AS `total net profit`
FROM
    `web_sales` AS ws1
,
    `date_dim`
,
    `customer_address`
,
    `web_site`
WHERE
    CAST(d_date AS Date) BETWEEN CAST('1999-5-01' AS Date) AND (
        CAST('1999-5-01' AS Date) + DateTime::IntervalFromDays(60)
    )
    AND ws1.ws_ship_date_sk == d_date_sk
    AND ws1.ws_ship_addr_sk == ca_address_sk
    AND ca_state == 'TX'
    AND ws1.ws_web_site_sk == web_site_sk
    AND web_company_name == 'pri'
    AND EXISTS (
        SELECT
            *
        FROM
            `web_sales` AS ws2
        WHERE
            ws1.ws_order_number == ws2.ws_order_number
            AND ws1.ws_warehouse_sk != ws2.ws_warehouse_sk
    )
    AND NOT EXISTS (
        SELECT
            *
        FROM
            `web_returns` AS wr1
        WHERE
            ws1.ws_order_number == wr1.wr_order_number
    )
ORDER BY
    Count(DISTINCT ws_order_number)
LIMIT 100;
