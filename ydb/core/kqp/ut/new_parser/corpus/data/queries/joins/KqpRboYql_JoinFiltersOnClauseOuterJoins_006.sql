PRAGMA YqlSelect = 'force';
SELECT t1.a, t1.b, t2.a, t2.b FROM `/Root/t1` AS t1
LEFT JOIN `/Root/t2` AS t2 ON t1.a = t2.a AND t1.b > 2 ORDER BY t1.a, t2.a;
