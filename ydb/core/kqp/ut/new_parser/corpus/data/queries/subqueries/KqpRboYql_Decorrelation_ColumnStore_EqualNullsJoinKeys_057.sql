SELECT t1.a FROM `/Root/t1` as t1
WHERE EXISTS (SELECT 1 FROM `/Root/t2` as t2 WHERE t2.b == t1.b ORDER BY t2.c)
ORDER BY t1.a;
