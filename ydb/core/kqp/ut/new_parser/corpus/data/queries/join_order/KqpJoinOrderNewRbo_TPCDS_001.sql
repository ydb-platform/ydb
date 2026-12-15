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
    Count(DISTINCT cs_order_number) AS `order count`,
    Sum(cs_ext_ship_cost) AS `total shipping cost`,
    Sum(cs_net_profit) AS `total net profit`
FROM
    `catalog_sales` AS cs1
,
    `date_dim`
,
    `customer_address`
,
    `call_center`
WHERE
    CAST(d_date AS Date) BETWEEN CAST('1999-2-01' AS Date) AND (
        CAST('1999-2-01' AS Date) + DateTime::IntervalFromDays(60)
    )
    AND cs1.cs_ship_date_sk == d_date_sk
    AND cs1.cs_ship_addr_sk == ca_address_sk
    AND ca_state == 'IL'
    AND cs1.cs_call_center_sk == cc_call_center_sk
    AND cc_county IN (
        'Williamson County', 'Williamson County',
        'Williamson County', 'Williamson County',
        'Williamson County'
    )
    AND EXISTS (
        SELECT
            *
        FROM
            `catalog_sales` AS cs2
        WHERE
            cs1.cs_order_number == cs2.cs_order_number
            AND cs1.cs_warehouse_sk != cs2.cs_warehouse_sk
    )
    AND NOT EXISTS (
        SELECT
            *
        FROM
            `catalog_returns` AS cr1
        WHERE
            cs1.cs_order_number == cr1.cr_order_number
    )
ORDER BY
    Count(DISTINCT cs_order_number)
LIMIT 100;
