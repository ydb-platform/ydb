$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    n_name,
    Sum(l_extendedprice * ($to_decimal(1) - l_discount)) AS revenue
FROM
    `customer` as customer
,
    `orders` as orders
,
    `lineitem` as lineitem
,
    `supplier` as supplier
,
    `nation` as nation
,
    `region` as region
WHERE
    c_custkey == o_custkey
    AND l_orderkey == o_orderkey
    AND l_suppkey == s_suppkey
    AND c_nationkey == s_nationkey
    AND s_nationkey == n_nationkey
    AND n_regionkey == r_regionkey
    AND r_name == 'ASIA'
    AND o_orderdate >= Date('1994-01-01')
    AND o_orderdate < DateTime::MakeDate(DateTime::ShiftYears(Date('1994-01-01'), 1))
GROUP BY
    n_name
ORDER BY
    revenue DESC
;
