$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    ps_partkey,
    Sum(ps_supplycost * ps_availqty) AS value
FROM
    `partsupp` as partsupp
,
    `supplier` as supplier
,
    `nation` as nation
WHERE
    ps_suppkey == s_suppkey
    AND s_nationkey == n_nationkey
    AND n_name == 'GERMANY'
GROUP BY
    ps_partkey
HAVING
    Sum(ps_supplycost * ps_availqty) > (
        SELECT
            Sum(ps_supplycost * ps_availqty) * $to_decimal_max_precision("0.0001")
        FROM
            `partsupp` as partsupp
        ,
            `supplier` as supplier
        ,
            `nation` as nation
        WHERE
            ps_suppkey == s_suppkey
            AND s_nationkey == n_nationkey
            AND n_name == 'GERMANY'
    )
ORDER BY
    value DESC
;
