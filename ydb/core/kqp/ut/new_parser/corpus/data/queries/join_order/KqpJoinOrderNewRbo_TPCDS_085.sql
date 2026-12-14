$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: YqlSelect unsupported: GROUP BY aliases */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;
PRAGMA YqlSelectAllowUnnamedGroupByExpr;

SELECT
    Substring(CAST(w_warehouse_name AS String), 1, 20),
    sm_type,
    web_name,
    Sum(
        CASE
            WHEN (ws_ship_date_sk - ws_sold_date_sk <= 30) THEN 1
            ELSE 0
        END
    ) AS `30 days`,
    Sum(
        CASE
            WHEN (ws_ship_date_sk - ws_sold_date_sk > 30)
            AND (ws_ship_date_sk - ws_sold_date_sk <= 60) THEN 1
            ELSE 0
        END
    ) AS `31-60 days`,
    Sum(
        CASE
            WHEN (ws_ship_date_sk - ws_sold_date_sk > 60)
            AND (ws_ship_date_sk - ws_sold_date_sk <= 90) THEN 1
            ELSE 0
        END
    ) AS `61-90 days`,
    Sum(
        CASE
            WHEN (ws_ship_date_sk - ws_sold_date_sk > 90)
            AND (ws_ship_date_sk - ws_sold_date_sk <= 120) THEN 1
            ELSE 0
        END
    ) AS `91-120 days`,
    Sum(
        CASE
            WHEN (ws_ship_date_sk - ws_sold_date_sk > 120) THEN 1
            ELSE 0
        END
    ) AS `>120 days`
FROM
    `web_sales`
,
    `warehouse`
,
    `ship_mode`
,
    `web_site`
,
    `date_dim`
WHERE
    d_month_seq BETWEEN 1212 AND 1212 + 11
    AND ws_ship_date_sk == d_date_sk
    AND ws_warehouse_sk == w_warehouse_sk
    AND ws_ship_mode_sk == sm_ship_mode_sk
    AND ws_web_site_sk == web_site_sk
GROUP BY
    Substring(CAST(w_warehouse_name AS String), 1, 20),
    sm_type,
    web_name
ORDER BY
    Substring(CAST(w_warehouse_name AS String), 1, 20),
    sm_type,
    web_name
LIMIT 100;
