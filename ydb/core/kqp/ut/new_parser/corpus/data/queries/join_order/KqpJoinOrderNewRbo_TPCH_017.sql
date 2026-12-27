$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    Sum(l_extendedprice) / $to_decimal_max_precision("7.0") AS avg_yearly
FROM
    `lineitem` as lineitem
,
    `part` as part
WHERE
    p_partkey == l_partkey
    AND p_brand == 'Brand#23'
    AND p_container == 'MED BOX'
    AND l_quantity < (
        SELECT
            $to_decimal("0.2") * Avg(l_quantity)
        FROM
            `lineitem` as lineitem
        WHERE
            l_partkey == p_partkey
    )
;
