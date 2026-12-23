$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    Sum(l_extendedprice * ($to_decimal(1) - l_discount)) AS revenue
FROM
    `lineitem` as lineitem
,
    `part` as part
WHERE
    (
        p_partkey == l_partkey
        AND p_brand == 'Brand#12'
        AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
        AND l_quantity >= $to_decimal(1) AND l_quantity <= $to_decimal((1 + 10))
        AND p_size BETWEEN 1 AND 5
        AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct == 'DELIVER IN PERSON'
    )
    OR
    (
        p_partkey == l_partkey
        AND p_brand == 'Brand#23'
        AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
        AND l_quantity >= $to_decimal(10) AND l_quantity <= $to_decimal((10 + 10))
        AND p_size BETWEEN 1 AND 10
        AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct == 'DELIVER IN PERSON'
    )
    OR
    (
        p_partkey == l_partkey
        AND p_brand == 'Brand#34'
        AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
        AND l_quantity >= $to_decimal(20) AND l_quantity <= $to_decimal((20 + 10))
        AND p_size BETWEEN 1 AND 15
        AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct == 'DELIVER IN PERSON'
    )
;
