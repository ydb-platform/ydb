PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

WITH cte as (
    SELECT a1.id2, join_id FROM (SELECT id as id2, join_id FROM `/Root/foo_0` as foo_0) as a1)

SELECT X1.id2, X2.id2
FROM
   (SELECT id2
    FROM `/Root/foo_1` as foo_1, cte
    WHERE foo_1.join_id = cte.join_id) as X1,

   (SELECT id2
    FROM `/Root/foo_2` as foo_2, cte
    WHERE foo_2.join_id = cte.join_id) as X2

ORDER BY X1.id2, X2.id2;
