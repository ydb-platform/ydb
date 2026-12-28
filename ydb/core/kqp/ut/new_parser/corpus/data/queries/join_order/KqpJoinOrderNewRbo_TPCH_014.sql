$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
PRAGMA YqlSelect = 'force';

SELECT
    o_orderpriority,
    Count(*) AS order_count
FROM
    `orders` as orders
WHERE
    o_orderdate >= Date('1993-07-01')
    AND o_orderdate < DateTime::MakeDate(DateTime::ShiftMonths(Date('1993-07-01'), 3))
    AND EXISTS (
        SELECT
            *
        FROM
            `lineitem` as lineitem
        WHERE
            l_orderkey == o_orderkey
            AND l_commitdate < l_receiptdate
    )
GROUP BY
    o_orderpriority
ORDER BY
    o_orderpriority
;
