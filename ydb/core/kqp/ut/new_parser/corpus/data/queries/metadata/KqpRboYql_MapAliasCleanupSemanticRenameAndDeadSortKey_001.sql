PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$cte = (
    SELECT a1.id2 AS id2, a1.join_id AS join_id
    FROM (
        SELECT c.c_custkey AS id2, c.c_nationkey AS join_id
        FROM `/Root/customer` AS c
    ) AS a1
);

$joined = (
    SELECT X1.id2 AS left_id, X2.id2 AS right_id, X1.id2 + X2.id2 AS sort_key
    FROM
       (
           SELECT cte.id2 AS id2
           FROM `/Root/supplier` AS supplier, $cte AS cte
           WHERE supplier.s_nationkey == cte.join_id
       ) AS X1,
       (
           SELECT cte.id2 AS id2
           FROM `/Root/nation` AS nation, $cte AS cte
           WHERE nation.n_nationkey == cte.join_id
       ) AS X2
);

SELECT left_id, right_id
FROM $joined
ORDER BY sort_key
LIMIT 10;
