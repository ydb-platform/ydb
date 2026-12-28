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
    cc_name,
    Sum(
        CASE
            WHEN (cs_ship_date_sk - cs_sold_date_sk <= 30) THEN 1
            ELSE 0
        END
    ) AS `30 days`,
    Sum(
        CASE
            WHEN (cs_ship_date_sk - cs_sold_date_sk > 30)
            AND (cs_ship_date_sk - cs_sold_date_sk <= 60) THEN 1
            ELSE 0
        END
    ) AS `31-60 days`,
    Sum(
        CASE
            WHEN (cs_ship_date_sk - cs_sold_date_sk > 60)
            AND (cs_ship_date_sk - cs_sold_date_sk <= 90) THEN 1
            ELSE 0
        END
    ) AS `61-90 days`,
    Sum(
        CASE
            WHEN (cs_ship_date_sk - cs_sold_date_sk > 90)
            AND (cs_ship_date_sk - cs_sold_date_sk <= 120) THEN 1
            ELSE 0
        END
    ) AS `91-120 days`,
    Sum(
        CASE
            WHEN (cs_ship_date_sk - cs_sold_date_sk > 120) THEN 1
            ELSE 0
        END
    ) AS `>120 days`
FROM
    `catalog_sales`
,
    `warehouse`
,
    `ship_mode`
,
    `call_center`
,
    `date_dim`
WHERE
    d_month_seq BETWEEN 1212 AND 1212 + 11
    AND cs_ship_date_sk == d_date_sk
    AND cs_warehouse_sk == w_warehouse_sk
    AND cs_ship_mode_sk == sm_ship_mode_sk
    AND cs_call_center_sk == cc_call_center_sk
GROUP BY
    Substring(CAST(w_warehouse_name AS String), 1, 20),
    sm_type,
    cc_name
ORDER BY
    Substring(CAST(w_warehouse_name AS String), 1, 20),
    sm_type,
    cc_name
LIMIT 100;
