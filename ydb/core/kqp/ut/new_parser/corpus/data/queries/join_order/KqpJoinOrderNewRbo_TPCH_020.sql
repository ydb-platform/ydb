$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    s_acctbal,
    s_name,
    n_name,
    p_partkey,
    p_mfgr,
    s_address,
    s_phone,
    s_comment
FROM
    `part` as part
,
    `supplier` as supplier
,
    `partsupp` as partsupp
,
    `nation` as nation
,
    `region` as region
WHERE
    p_partkey == ps_partkey
    AND s_suppkey == ps_suppkey
    AND p_size == 15
    AND p_type LIKE '%BRASS'
    AND s_nationkey == n_nationkey
    AND n_regionkey == r_regionkey
    AND r_name == 'EUROPE'
    AND ps_supplycost == (
        SELECT
            min(ps_supplycost)
        FROM
            `partsupp` as partsupp
        ,
            `supplier` as supplier
        ,
            `nation` as nation
        ,
            `region` as region
        WHERE
            p_partkey == ps_partkey
            AND s_suppkey == ps_suppkey
            AND s_nationkey == n_nationkey
            AND n_regionkey == r_regionkey
            AND r_name == 'EUROPE'
    )
ORDER BY
    s_acctbal DESC,
    n_name,
    s_name,
    p_partkey
LIMIT 100;
