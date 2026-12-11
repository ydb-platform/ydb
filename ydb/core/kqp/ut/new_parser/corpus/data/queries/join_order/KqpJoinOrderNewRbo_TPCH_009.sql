$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
PRAGMA YqlSelect = 'force';

SELECT
    l_returnflag,
    l_linestatus,
    Sum(l_quantity) AS sum_qty,
    Sum(l_extendedprice) AS sum_base_price,
    Sum(l_extendedprice * ($to_decimal(1) - l_discount)) AS sum_disc_price,
    Sum(l_extendedprice * ($to_decimal(1) - l_discount) * ($to_decimal(1) + l_tax)) AS sum_charge,
    Avg(l_quantity) AS avg_qty,
    Avg(l_extendedprice) AS avg_price,
    Avg(l_discount) AS avg_disc,
    Count(*) AS count_order
FROM
    `lineitem` as lineitem
WHERE
    l_shipdate <= Date('1998-12-01') - Interval('P90D')
GROUP BY
    l_returnflag,
    l_linestatus
ORDER BY
    l_returnflag,
    l_linestatus
;
