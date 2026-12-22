PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT SUM(d) AS total
FROM `/Root/t1` AS t1, `/Root/t2` AS t2
WHERE t1.a == t2.a
  AND EXISTS (SELECT * FROM `/Root/t1` AS t3
              WHERE t3.a == t1.a AND t3.b != t1.b AND t3.c > t1.c)
  AND NOT EXISTS (SELECT * FROM `/Root/t1` AS t4
                  WHERE t4.a == t1.a AND t4.b != t1.b AND t4.d > 1500);
