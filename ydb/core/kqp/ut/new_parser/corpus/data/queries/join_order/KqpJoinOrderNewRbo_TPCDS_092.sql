$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: Unknown alias: household_demographics */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    Count(*)
FROM
    `store_sales` as store_sales
,
    `household_demographics` as household_demographics
,
    `time_dim` as time_dim
,
    `store` as store
WHERE
    ss_sold_time_sk == time_dim.t_time_sk
    AND ss_hdemo_sk == household_demographics.hd_demo_sk
    AND ss_store_sk == s_store_sk
    AND time_dim.t_hour == 8
    AND time_dim.t_minute >= 30
    AND household_demographics.hd_dep_count == 5
    AND store.s_store_name == 'ese'
ORDER BY
    Count(*)
LIMIT 100;
