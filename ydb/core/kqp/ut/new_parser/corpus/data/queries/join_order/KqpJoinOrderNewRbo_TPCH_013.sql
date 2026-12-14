$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    s_name,
    s_address
FROM
    `supplier` as supplier
,
    `nation` as nation
WHERE
    s_suppkey IN (
        SELECT
            ps_suppkey
        FROM
            `partsupp` as partsupp
        WHERE
            ps_partkey IN (
                SELECT
                    p_partkey
                FROM
                    `part` as part
                WHERE
                    p_name LIKE 'forest%'
            )
            AND ps_availqty > (
                SELECT
                    $to_decimal_max_precision("0.5") * Sum(l_quantity)
                FROM
                    `lineitem` as lineitem
                WHERE
                    l_partkey == ps_partkey
                    AND l_suppkey == ps_suppkey
                    AND l_shipdate >= Date('1994-01-01')
                    AND l_shipdate < DateTime::MakeDate(DateTime::ShiftYears(Date('1994-01-01'), 1))
            )
    )
    AND s_nationkey == n_nationkey
    AND n_name == 'CANADA'
ORDER BY
    s_name
;
