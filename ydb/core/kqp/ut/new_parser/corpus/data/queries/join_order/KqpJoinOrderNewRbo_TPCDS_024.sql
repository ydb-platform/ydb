$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    ca_zip,
    Sum(cs_sales_price)
FROM
    `catalog_sales`
,
    `customer`
,
    `customer_address`
,
    `date_dim`
WHERE
    cs_bill_customer_sk == c_customer_sk
    AND c_current_addr_sk == ca_address_sk
    AND (
        Substring(CAST(ca_zip AS String), 1, 5) IN (
            '85669', '86197', '88274', '83405', '86475',
            '85392', '85460', '80348', '81792'
        )
        OR ca_state IN ('CA', 'WA', 'GA')
        OR cs_sales_price > 500
    )
    AND cs_sold_date_sk == d_date_sk
    AND d_qoy == 2 AND d_year == 2000
GROUP BY
    ca_zip
ORDER BY
    ca_zip
LIMIT 100;
