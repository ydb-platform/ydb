$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    i_brand_id AS brand_id,
    i_brand AS brand,
    i_manufact_id,
    i_manufact,
    Sum(ss_ext_sales_price) AS ext_price
FROM
    `date_dim`
,
    `store_sales`
,
    `item`
,
    `customer`
,
    `customer_address`
,
    `store`
WHERE
    d_date_sk == ss_sold_date_sk
    AND ss_item_sk == i_item_sk
    AND i_manager_id == 7
    AND d_moy == 11
    AND d_year == 1999
    AND ss_customer_sk == c_customer_sk
    AND c_current_addr_sk == ca_address_sk
    AND Substring(CAST(ca_zip AS String), 1, 5) != Substring(CAST(s_zip AS String), 1, 5)
    AND ss_store_sk == s_store_sk
GROUP BY
    i_brand,
    i_brand_id,
    i_manufact_id,
    i_manufact
ORDER BY
    ext_price DESC,
    i_brand,
    i_brand_id,
    i_manufact_id,
    i_manufact
LIMIT 100;
