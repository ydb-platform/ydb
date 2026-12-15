PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT count(*)
FROM `/Root/t1` AS t1, `/Root/t2` AS t2
WHERE
    (t1.a = t2.a AND t1.b = 1)
    OR
    (t1.a = t2.a AND t2.b = 2);
