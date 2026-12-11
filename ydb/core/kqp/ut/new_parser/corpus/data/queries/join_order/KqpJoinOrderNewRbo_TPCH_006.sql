$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    l_orderkey,
    Sum(l_extendedprice * ($to_decimal(1) - l_discount)) AS revenue,
    o_orderdate,
    o_shippriority
FROM
    `customer` as customer
,
    `orders` as orders
,
    `lineitem` as lineitem
WHERE
    c_mktsegment == 'BUILDING'
    AND c_custkey == o_custkey
    AND l_orderkey == o_orderkey
    AND o_orderdate < Date('1995-03-15')
    AND l_shipdate > Date('1995-03-15')
GROUP BY
    l_orderkey,
    o_orderdate,
    o_shippriority
ORDER BY
    revenue DESC,
    o_orderdate
LIMIT 10;
