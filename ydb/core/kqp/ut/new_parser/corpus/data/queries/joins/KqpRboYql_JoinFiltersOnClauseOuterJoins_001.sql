PRAGMA YqlSelect = 'force';
SELECT t1.a, t1.b FROM `/Root/t1` AS t1
WHERE NOT EXISTS (SELECT 1 FROM `/Root/t2` AS t2 WHERE t2.a = t1.a AND t2.b > 2) ORDER BY t1.a;
