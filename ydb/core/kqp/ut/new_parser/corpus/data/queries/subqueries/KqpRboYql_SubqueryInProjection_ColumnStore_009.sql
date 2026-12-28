SELECT t1.a, t1.b IN (SELECT t3.e FROM `/Root/t3` as t3 WHERE t3.a < 3) AS result
FROM `/Root/t1` as t1
ORDER BY t1.a;
