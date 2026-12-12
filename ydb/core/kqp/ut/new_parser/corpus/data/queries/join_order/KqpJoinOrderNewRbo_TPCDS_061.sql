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
    c_last_name,
    c_first_name,
    Substring(CAST(s_city AS String), 1, 30),
    ss_ticket_number,
    amt,
    profit
FROM (
    SELECT
        store_sales.ss_ticket_number AS ss_ticket_number,
        store_sales.ss_customer_sk AS ss_customer_sk,
        store.s_city AS s_city,
        Sum(ss_coupon_amt) AS amt,
        Sum(ss_net_profit) AS profit
    FROM
        `store_sales` as store_sales
    ,
        `date_dim` as date_dim
    ,
        `store` as store
    ,
        `household_demographics` as household_demographics
    WHERE
        store_sales.ss_sold_date_sk == date_dim.d_date_sk
        AND store_sales.ss_store_sk == store.s_store_sk
        AND store_sales.ss_hdemo_sk == household_demographics.hd_demo_sk
        AND (household_demographics.hd_dep_count == 8 OR household_demographics.hd_vehicle_count > 0)
        AND date_dim.d_dow == 1
        AND date_dim.d_year IN (1998, 1998 + 1, 1998 + 2)
        AND store.s_number_employees BETWEEN 200 AND 295
    GROUP BY
        ss_ticket_number,
        ss_customer_sk,
        ss_addr_sk,
        store.s_city
) AS ms
,
    `customer` as customer
WHERE
    ss_customer_sk == c_customer_sk
ORDER BY
    c_last_name,
    c_first_name,
    Substring(CAST(s_city AS String), 1, 30),
    profit
LIMIT 100;
