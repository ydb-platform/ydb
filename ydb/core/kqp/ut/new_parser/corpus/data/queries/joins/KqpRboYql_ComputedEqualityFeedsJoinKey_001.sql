PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT count(*)
FROM `/Root/t1` AS t1, `/Root/t2` AS t2
WHERE t1.a + 1 = t2.a;
