SELECT t1.a FROM `/Root/t1` as t1
WHERE (NOT EXISTS (SELECT t2.a FROM `/Root/t2` as t2 WHERE t2.a == t1.a AND t2.b == 0)) OR t1.a == 1
ORDER BY t1.a;
