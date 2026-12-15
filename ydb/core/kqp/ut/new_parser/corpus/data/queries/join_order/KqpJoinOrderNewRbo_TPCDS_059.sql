$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$ssales = (
    SELECT
        c_last_name,
        c_first_name,
        s_store_name,
        ca_state,
        s_state,
        i_color,
        i_current_price,
        i_manager_id,
        i_units,
        i_size,
        Sum(ss_sales_price) AS netpaid
    FROM
        `store_sales`
    ,
        `store_returns`
    ,
        `store`
    ,
        `item`
    ,
        `customer`
    ,
        `customer_address`
    WHERE
        ss_ticket_number == sr_ticket_number
        AND ss_item_sk == sr_item_sk
        AND ss_customer_sk == c_customer_sk
        AND ss_item_sk == i_item_sk
        AND ss_store_sk == s_store_sk
        AND c_current_addr_sk == ca_address_sk
        AND c_birth_country != Unicode::ToUpper(CAST(ca_country AS Utf8))
        AND s_zip == ca_zip
        AND s_market_id == 7
    GROUP BY
        c_last_name,
        c_first_name,
        s_store_name,
        ca_state,
        s_state,
        i_color,
        i_current_price,
        i_manager_id,
        i_units,
        i_size
);

SELECT
    c_last_name,
    c_first_name,
    s_store_name,
    Sum(netpaid) AS paid
FROM
    $ssales AS ssales
WHERE
    i_color == 'orchid'
GROUP BY
    c_last_name,
    c_first_name,
    s_store_name
HAVING
    Sum(netpaid) > (
        SELECT
            cast("0.05" as decimal(35,2)) * Avg(netpaid)
        FROM
            $ssales AS ssales
    )
ORDER BY
    c_last_name,
    c_first_name,
    s_store_name
;
