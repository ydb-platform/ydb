PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    SUM(l_extendedprice) AS total
FROM
    `/Root/lineitem` AS lineitem,
    `/Root/part` AS part
WHERE
    p_partkey == l_partkey
    AND p_brand == 'Brand#23'
    AND p_container == 'MED BOX'
    AND l_quantity < (
        SELECT
            AVG(l_quantity)
        FROM
            `/Root/lineitem` AS lineitem
        WHERE
            l_partkey == p_partkey
    );
