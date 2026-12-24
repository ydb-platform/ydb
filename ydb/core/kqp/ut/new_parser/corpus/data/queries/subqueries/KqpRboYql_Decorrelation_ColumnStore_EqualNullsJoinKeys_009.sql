SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.c > (SELECT t2.c FROM `/Root/t2` as t2 WHERE t2.b == t1.b ORDER BY t2.c DESC LIMIT 1 OFFSET 1)
ORDER BY t1.a;
