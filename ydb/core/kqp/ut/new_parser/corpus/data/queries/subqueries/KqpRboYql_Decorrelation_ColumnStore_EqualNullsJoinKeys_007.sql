SELECT t1.a FROM `/Root/t1` as t1
WHERE (t1.b NOT IN (SELECT IF(t2.a == 1, NULL, t2.b) FROM `/Root/t2` as t2)) OR t1.a == 3
ORDER BY t1.a;
