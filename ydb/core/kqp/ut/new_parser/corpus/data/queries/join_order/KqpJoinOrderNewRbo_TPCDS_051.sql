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
    ca_city,
    bought_city,
    ss_ticket_number,
    extended_price,
    extended_tax,
    list_price
FROM (
    SELECT
        ss_ticket_number,
        ss_customer_sk,
        ca_city AS bought_city,
        Sum(ss_ext_sales_price) AS extended_price,
        Sum(ss_ext_list_price) AS list_price,
        Sum(ss_ext_tax) AS extended_tax
    FROM
        `store_sales` as store_sales
    ,
        `date_dim` as date_dim
    ,
        `store` as store
    ,
        `household_demographics` as household_demographics
    ,
        `customer_address` as customer_address
    WHERE
        store_sales.ss_sold_date_sk == date_dim.d_date_sk
        AND store_sales.ss_store_sk == store.s_store_sk
        AND store_sales.ss_hdemo_sk == household_demographics.hd_demo_sk
        AND store_sales.ss_addr_sk == customer_address.ca_address_sk
        AND date_dim.d_dom BETWEEN 1 AND 2
        AND (
            household_demographics.hd_dep_count == 5
            OR household_demographics.hd_vehicle_count == 3
        )
        AND date_dim.d_year IN (1999, 1999 + 1, 1999 + 2)
        AND store.s_city IN ('Midway', 'Fairview')
    GROUP BY
        ss_ticket_number,
        ss_customer_sk,
        ss_addr_sk,
        ca_city
) AS dn
,
    `customer` as customer
,
    `customer_address` AS current_addr
WHERE
    ss_customer_sk == c_customer_sk
    AND customer.c_current_addr_sk == current_addr.ca_address_sk
    AND current_addr.ca_city != bought_city
ORDER BY
    c_last_name,
    ss_ticket_number
LIMIT 100;
