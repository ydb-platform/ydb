$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    nation,
    o_year,
    Sum(amount) AS sum_profit
FROM (
    SELECT
        n_name AS nation,
        DateTime::GetYear(CAST(o_orderdate AS Timestamp)) AS o_year,
        l_extendedprice * ($to_decimal(1) - l_discount) - ps_supplycost * l_quantity AS amount
    FROM
        `part` as part
    ,
        `supplier` as supplier
    ,
        `lineitem` as lineitem
    ,
        `partsupp` as partsupp
    ,
        `orders` as orders
    ,
        `nation` as nation
    WHERE
        s_suppkey == l_suppkey
        AND ps_suppkey == l_suppkey
        AND ps_partkey == l_partkey
        AND p_partkey == l_partkey
        AND o_orderkey == l_orderkey
        AND s_nationkey == n_nationkey
        AND p_name LIKE '%green%'
) AS profit
GROUP BY
    nation,
    o_year
ORDER BY
    nation,
    o_year DESC
;
