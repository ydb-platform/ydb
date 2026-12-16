PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT SUM(d) AS total
FROM `/Root/t1` AS t1, `/Root/t2` AS t2
WHERE t1.a == t2.a
  AND c < (SELECT AVG(t3.c) FROM `/Root/t1` AS t3
           WHERE t3.a == t2.a AND t3.b != t1.b);
