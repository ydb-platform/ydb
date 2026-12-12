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
    ca_county,
    Sum(ws_sales_price)
FROM
    `web_sales`
,
    `customer`
,
    `customer_address`
,
    `date_dim`
,
    `item`
WHERE
    ws_bill_customer_sk == c_customer_sk
    AND c_current_addr_sk == ca_address_sk
    AND ws_item_sk == i_item_sk
    AND (
        Substring(CAST(ca_zip AS String), 1, 5) IN ('85669', '86197', '88274', '83405', '86475', '85392', '85460', '80348', '81792')
        OR
        i_item_id IN (
            SELECT
                i_item_id
            FROM
                `item`
            WHERE
                i_item_sk IN (2, 3, 5, 7, 11, 13, 17, 19, 23, 29)
        )
    )
    AND ws_sold_date_sk == d_date_sk
    AND d_qoy == 2 AND d_year == 2000
GROUP BY
    ca_zip,
    ca_county
ORDER BY
    ca_zip,
    ca_county
LIMIT 100;
