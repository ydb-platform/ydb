SELECT t1.c, t1.a IN (SELECT t2.a FROM `/Root/t2` as t2 WHERE t1.b = t2.b) AS result
FROM `/Root/t1` as t1
ORDER BY t1.c;
