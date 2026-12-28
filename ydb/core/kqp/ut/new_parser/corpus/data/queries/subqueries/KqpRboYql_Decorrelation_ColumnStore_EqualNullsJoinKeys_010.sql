SELECT t1.a FROM `/Root/t1` as t1
WHERE (SELECT max(t2.c) FROM `/Root/t2` as t2 WHERE t1.e IS NULL OR t2.b == t1.e) == 144
ORDER BY t1.a;
