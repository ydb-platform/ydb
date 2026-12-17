PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT SUM(d) AS total
FROM `/Root/t1` AS t1, `/Root/t2` AS t2
WHERE t1.a == t2.a
  AND d == (SELECT MAX(d) FROM `/Root/t1` AS t3);
