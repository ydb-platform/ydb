SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.c > (SELECT max(t2.c - t1.b) FROM `/Root/t2` as t2 WHERE t2.a <= t1.a)
ORDER BY t1.a;
