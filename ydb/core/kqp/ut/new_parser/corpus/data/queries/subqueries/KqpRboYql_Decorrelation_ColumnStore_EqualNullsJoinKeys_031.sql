SELECT t1.a FROM `/Root/t1` as t1
WHERE NOT (t1.c > 100) AND t1.a IN (SELECT t2.a FROM `/Root/t2` as t2 WHERE t2.a <= 3)
ORDER BY t1.a;
