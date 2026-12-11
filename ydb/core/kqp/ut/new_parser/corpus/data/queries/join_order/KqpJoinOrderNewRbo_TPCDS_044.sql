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
    Sum(ss_quantity)
FROM
    `store_sales`
,
    `store`
,
    `customer_demographics`
,
    `customer_address`
,
    `date_dim`
WHERE
    s_store_sk == ss_store_sk
    AND ss_sold_date_sk == d_date_sk AND d_year == 1998
    AND
    (
        (
            cd_demo_sk == ss_cdemo_sk
            AND
            cd_marital_status == 'M'
            AND
            cd_education_status == '4 yr Degree'
            AND
            ss_sales_price BETWEEN $to_decimal(100) AND $to_decimal(150)
        )
        OR
        (
            cd_demo_sk == ss_cdemo_sk
            AND
            cd_marital_status == 'D'
            AND
            cd_education_status == 'Primary'
            AND
            ss_sales_price BETWEEN $to_decimal(50) AND $to_decimal(100)
        )
        OR
        (
            cd_demo_sk == ss_cdemo_sk
            AND
            cd_marital_status == 'U'
            AND
            cd_education_status == 'Advanced Degree'
            AND
            ss_sales_price BETWEEN $to_decimal(150) AND $to_decimal(200)
        )
    )
    AND
    (
        (
            ss_addr_sk == ca_address_sk
            AND
            ca_country == 'United States'
            AND
            ca_state IN ('KY', 'GA', 'NM')
            AND ss_net_profit BETWEEN $to_decimal(0) AND $to_decimal(2000)
        )
        OR
        (
            ss_addr_sk == ca_address_sk
            AND
            ca_country == 'United States'
            AND
            ca_state IN ('MT', 'OR', 'IN')
            AND ss_net_profit BETWEEN $to_decimal(150) AND $to_decimal(3000)
        )
        OR
        (
            ss_addr_sk == ca_address_sk
            AND
            ca_country == 'United States'
            AND
            ca_state IN ('WI', 'MO', 'WV')
            AND ss_net_profit BETWEEN $to_decimal(50) AND $to_decimal(25000)
        )
    )
;
