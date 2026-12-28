SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.c > (SELECT min(t2.c) FROM `/Root/t2` as t2 WHERE t2.b == COALESCE(t1.e, 0))
ORDER BY t1.a;
