$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: YqlSelect unsupported: opt_set_quantifier */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    a.ca_state AS state,
    Count(*) AS cnt
FROM
    `customer_address` AS a
,
    `customer` AS c
,
    `store_sales` AS s
,
    `date_dim` AS d
,
    `item` AS i
WHERE
    a.ca_address_sk == c.c_current_addr_sk
    AND c.c_customer_sk == s.ss_customer_sk
    AND s.ss_sold_date_sk == d.d_date_sk
    AND s.ss_item_sk == i.i_item_sk
    AND d.d_month_seq == (
        SELECT DISTINCT
            (d_month_seq)
        FROM
            `date_dim` as date_dim
        WHERE
            d_year == 2000
            AND d_moy == 2
    )
    AND i.i_current_price > cast("1.2" as decimal(7,2)) * (
        SELECT
            Avg(j.i_current_price)
        FROM
            `item` as j
        WHERE
            j.i_category == i.i_category
    )
GROUP BY
    a.ca_state
HAVING
    Count(*) >= 10
ORDER BY
    cnt,
    a.ca_state
LIMIT 100;
