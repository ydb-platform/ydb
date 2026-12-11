$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$customer_total_return = (
    SELECT
        sr_customer_sk AS ctr_customer_sk,
        sr_store_sk AS ctr_store_sk,
        Sum(sr_fee) AS ctr_total_return
    FROM
        `store_returns` as store_returns
    ,
        `date_dim` as date_dim
    WHERE
        sr_returned_date_sk == d_date_sk
        AND d_year == 2000
    GROUP BY
        sr_customer_sk,
        sr_store_sk
);

SELECT
    c_customer_id
FROM
    $customer_total_return AS ctr1
,
    `store` as store
,
    `customer` as customer
WHERE
    ctr1.ctr_total_return > (
        SELECT
            Avg(ctr_total_return) * cast("1.2" as decimal(35,2))
        FROM
            $customer_total_return AS ctr2
        WHERE
            ctr1.ctr_store_sk == ctr2.ctr_store_sk
    )
    AND s_store_sk == ctr1.ctr_store_sk
    AND s_state == 'TN'
    AND ctr1.ctr_customer_sk == c_customer_sk
ORDER BY
    c_customer_id
LIMIT 100;
