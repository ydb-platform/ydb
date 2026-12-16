SELECT t1.a FROM `/Root/t1` as t1
WHERE t1.c > (SELECT max(t2.c) - 44 FROM `/Root/t2` as t2)
ORDER BY t1.a;
