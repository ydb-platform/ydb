SELECT t1.a FROM `/Root/t1` as t1
WHERE (SELECT count(*) FROM `/Root/t2` as t2 WHERE t2.b == t1.b) == 4
ORDER BY t1.a;
